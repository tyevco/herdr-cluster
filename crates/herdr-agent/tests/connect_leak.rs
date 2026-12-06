//! A `cmd:` core (like `hc connect`) is one child process per forwarded
//! stream. When the cluster is done with a stream the child must get EOF,
//! exit and be reaped; before this was fixed every call leaked a child, its
//! pipes and a yamux stream until yamux's stream limit ended the whole link.

use std::time::{Duration, Instant};

use herdr_agent::proxy::{serve_inbound, CoreTarget};
use herdr_proto::{spawn_mux, StreamHeader};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Children of this process running `prog`, zombies included.
fn children(prog: &str) -> usize {
    let me = std::process::id().to_string();
    let out = std::process::Command::new("ps")
        .args(["-A", "-o", "ppid=,comm="])
        .output()
        .expect("ps");
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter(|l| {
            let mut it = l.split_whitespace();
            it.next() == Some(me.as_str()) && it.next().is_some_and(|c| c.contains(prog))
        })
        .count()
}

fn open_fds() -> usize {
    std::fs::read_dir("/dev/fd").map(|d| d.count()).unwrap_or(0)
}

async fn settle(what: &str, mut ok: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !ok() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forwarded_streams_do_not_leak_core_children() {
    let (cluster_io, agent_io) = tokio::io::duplex(1 << 20);
    let (opener, _cluster_in, cluster_mux) = spawn_mux(cluster_io, yamux::Mode::Server);
    let (_agent_out, agent_in, agent_mux) = spawn_mux(agent_io, yamux::Mode::Client);
    // `cat` stands in for `hc connect`: it echoes and exits on stdin EOF.
    tokio::spawn(serve_inbound(
        agent_in,
        CoreTarget::Command(vec!["cat".into()]),
    ));

    let fds_before = open_fds();
    for i in 0..300 {
        let mut s = opener
            .open_with(&StreamHeader::ProxyUds)
            .await
            .unwrap_or_else(|e| {
                panic!(
                    "open #{i} failed with {} cat children alive: {e}",
                    children("cat")
                )
            });
        s.write_all(b"ping").await.unwrap();
        s.flush().await.unwrap();
        let mut buf = [0u8; 4];
        s.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ping");
        // What the cluster does after a call: drop the stream.
        drop(s);
    }

    settle("every core child to exit and be reaped", || {
        children("cat") == 0
    })
    .await;
    settle("fds to return to where they started", || {
        open_fds() <= fds_before + 8
    })
    .await;
    assert!(
        !cluster_mux.is_finished() && !agent_mux.is_finished(),
        "link still up"
    );
    settle("the agent to release its streams", || {
        opener.open_streams() == 0
    })
    .await;

    // And it still serves calls.
    let mut s = opener.open_with(&StreamHeader::ProxyUds).await.unwrap();
    s.write_all(b"pong").await.unwrap();
    let mut buf = [0u8; 4];
    s.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"pong");
}

/// A core child that ignores EOF is killed after the grace and reaped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn core_child_ignoring_eof_is_killed_after_grace() {
    let (cluster_io, agent_io) = tokio::io::duplex(1 << 20);
    let (opener, _cluster_in, _cm) = spawn_mux(cluster_io, yamux::Mode::Server);
    let (_agent_out, agent_in, _am) = spawn_mux(agent_io, yamux::Mode::Client);
    // Ignores stdin entirely and would run for a long time.
    tokio::spawn(serve_inbound(
        agent_in,
        CoreTarget::Command(vec!["sleep".into(), "3600".into()]),
    ));
    let mut s = opener.open_with(&StreamHeader::ProxyUds).await.unwrap();
    s.flush().await.unwrap();
    settle("the child to start", || children("sleep") == 1).await;
    drop(s);
    let t0 = Instant::now();
    settle("the child to be killed and reaped", || {
        children("sleep") == 0
    })
    .await;
    assert!(t0.elapsed() < Duration::from_secs(14));
}
