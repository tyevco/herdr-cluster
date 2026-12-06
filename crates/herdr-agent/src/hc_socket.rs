//! The pod's cluster-wide `hc` socket.
//!
//! herdr-core gives every terminal `HC_TERMINAL_SOCKET`, its own core, so an
//! `hc` run inside a session would only see this pod. The worker image's `hc`
//! shim sets `HC_SOCKET` to this socket inside terminals instead. Each
//! connection is forwarded over the agent's authenticated link to
//! herdr-cluster as a `ClientRpc` stream, where the frontend serves it with
//! this pod as its origin.
//!
//! The agent's own core link (`hc connect`) and `hc server start` run outside
//! any terminal, so they keep talking to the local core.
//!
//! hc names its caller `ppid:N` when it talks to a socket other than its own
//! core's, and a core honours that only from a connection inside the caller's
//! process tree. So the agent finds the caller's terminal itself: the client's
//! pid from the socket, then up its parents to a pid one of the core's
//! terminals runs as.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use herdr_proto::coreclient::LineClient;
use herdr_proto::{MuxOpener, StreamHeader};
use serde_json::{json, Value};
use tokio::sync::watch;

use crate::proxy::CoreTarget;

/// How long a client waits for the cluster link before it is turned away.
const WAIT_FOR_LINK: Duration = Duration::from_secs(5);

/// The current cluster link; `None` while reconnecting.
pub type LinkWatch = watch::Receiver<Option<MuxOpener>>;

/// How long finding the caller's terminal may take before the call goes
/// ahead without one.
const CALLER_LOOKUP: Duration = Duration::from_secs(2);

/// Serve `path` until the task is dropped.
#[cfg(unix)]
pub async fn serve(path: PathBuf, link: LinkWatch, core: CoreTarget) -> std::io::Result<()> {
    let listener = bind(&path)?;
    tracing::info!(socket = %path.display(), "serving cluster hc socket");
    loop {
        let (client, _) = listener.accept().await?;
        let link = link.clone();
        let core = core.clone();
        tokio::spawn(async move {
            let caller =
                match tokio::time::timeout(CALLER_LOOKUP, caller_terminal(&client, &core)).await {
                    Ok(Ok(t)) => t,
                    Ok(Err(e)) => {
                        tracing::debug!("hc client's terminal: {e}");
                        None
                    }
                    Err(_) => {
                        tracing::warn!("hc client's terminal: lookup timed out");
                        None
                    }
                };
            if let Err(e) = forward(client, link, caller).await {
                tracing::debug!("hc client: {e}");
            }
        });
    }
}

#[cfg(not(unix))]
pub async fn serve(path: PathBuf, _link: LinkWatch, _core: CoreTarget) -> std::io::Result<()> {
    tracing::warn!(socket = %path.display(), "the cluster hc socket needs a unix host; not serving it");
    std::future::pending().await
}

/// Binds `path`, replacing a stale socket left by an earlier run. Any other
/// kind of file there is an error, not something to delete.
#[cfg(unix)]
fn bind(path: &Path) -> std::io::Result<tokio::net::UnixListener> {
    use std::os::unix::fs::{FileTypeExt, PermissionsExt};

    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    match std::fs::symlink_metadata(path) {
        Ok(m) if m.file_type().is_socket() => std::fs::remove_file(path)?,
        Ok(_) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!("{} exists and is not a socket", path.display()),
            ))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let listener = tokio::net::UnixListener::bind(path)?;
    // Only the pod's own user (the one running the sessions) may connect.
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    Ok(listener)
}

/// The local terminal the connected client runs in, if any.
#[cfg(unix)]
async fn caller_terminal(
    client: &tokio::net::UnixStream,
    core: &CoreTarget,
) -> anyhow::Result<Option<String>> {
    let Some(pid) = client.peer_cred()?.pid() else {
        return Ok(None);
    };
    // The core's terminals first, so the walk up from the client can stop at
    // the nearest one instead of reading every ancestor up to init.
    let pids = terminal_pids(core).await?;
    if pids.is_empty() {
        return Ok(None);
    }
    Ok(tokio::task::spawn_blocking(move || nearest_in(pid as u32, &pids)).await?)
}

/// The value of the nearest of `pid` and its ancestors that is in `pids`.
fn nearest_in(pid: u32, pids: &HashMap<u32, String>) -> Option<String> {
    let mut seen = 0;
    let mut p = pid;
    while p > 1 && seen < 64 {
        if let Some(t) = pids.get(&p) {
            return Some(t.clone());
        }
        seen += 1;
        p = parent_of(p)?;
    }
    None
}

/// The live terminals of the local core, by the pid each runs as.
async fn terminal_pids(core: &CoreTarget) -> anyhow::Result<HashMap<u32, String>> {
    let mut c = LineClient::new(core.connect().await?);
    let list = c.call("terminal.list", json!({"all": false})).await?;
    let mut out = HashMap::new();
    for addr in list["terminals"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|t| t["address"].as_str())
    {
        let t = c.call("terminal.get", json!({"terminal": addr})).await?;
        if let Some(pid) = t.get("pid").and_then(Value::as_u64) {
            out.insert(pid as u32, addr.to_string());
        }
    }
    Ok(out)
}

#[cfg(target_os = "linux")]
fn parent_of(pid: u32) -> Option<u32> {
    parse_stat_ppid(&std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?)
}

/// macOS (dev machines) asks the kernel directly. This used to spawn `ps`
/// once per ancestor, which under load (a full test run) could outlast
/// [`CALLER_LOOKUP`] and drop the caller.
#[cfg(target_os = "macos")]
fn parent_of(pid: u32) -> Option<u32> {
    let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::zeroed();
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
    // SAFETY: `info` is a writable buffer of exactly `size` bytes, and
    // PROC_PIDTBSDINFO fills a `proc_bsdinfo`.
    let n = unsafe {
        libc::proc_pidinfo(
            pid as libc::c_int,
            libc::PROC_PIDTBSDINFO,
            0,
            info.as_mut_ptr().cast(),
            size,
        )
    };
    if n != size {
        return None;
    }
    // SAFETY: proc_pidinfo wrote the whole struct (n == size).
    Some(unsafe { info.assume_init() }.pbi_ppid)
}

/// Other unixes ask `ps`.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn parent_of(pid: u32) -> Option<u32> {
    let out = std::process::Command::new("ps")
        .args(["-o", "ppid=", "-p", &pid.to_string()])
        .output()
        .ok()?;
    String::from_utf8_lossy(&out.stdout).trim().parse().ok()
}

/// The parent pid in a `/proc/<pid>/stat` line. The command name sits in
/// parentheses and may hold spaces or `)`, so parse from the last `)`.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn parse_stat_ppid(stat: &str) -> Option<u32> {
    stat[stat.rfind(')')? + 1..]
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

#[cfg(unix)]
async fn forward(
    mut client: tokio::net::UnixStream,
    mut link: LinkWatch,
    caller_terminal: Option<String>,
) -> std::io::Result<()> {
    let opener = tokio::time::timeout(WAIT_FOR_LINK, link.wait_for(Option::is_some))
        .await
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "herdr-cluster is not reachable",
            )
        })?
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::NotConnected, "agent stopped"))?
        .clone()
        .expect("waited for Some");
    let mut upstream = opener
        .open_with(&StreamHeader::ClientRpc { caller_terminal })
        .await?;
    match tokio::io::copy_bidirectional(&mut client, &mut upstream).await {
        Ok(_) => Ok(()),
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
            ) =>
        {
            Ok(())
        }
        Err(e) => Err(e),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rebinds_stale_sockets_but_not_files() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("run/hc.sock");
        drop(bind(&sock).unwrap());
        assert!(sock.exists());
        // A leftover socket from a crashed agent is replaced.
        drop(bind(&sock).unwrap());

        let file = dir.path().join("not-a-socket");
        std::fs::write(&file, b"keep me").unwrap();
        assert!(bind(&file).is_err());
        assert_eq!(std::fs::read(&file).unwrap(), b"keep me");
    }

    #[tokio::test]
    async fn turns_clients_away_without_a_link() {
        let (_tx, rx) = watch::channel(None);
        let (a, _b) = tokio::net::UnixStream::pair().unwrap();
        let err = forward(a, rx, None).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::NotConnected);
    }

    #[test]
    fn stat_parent_survives_odd_command_names() {
        assert_eq!(
            parse_stat_ppid("4242 (sleep) S 4100 4242 4100 0 -1"),
            Some(4100)
        );
        assert_eq!(parse_stat_ppid("77 (a) b (c)) R 12 77 12 0"), Some(12));
        assert_eq!(parse_stat_ppid("garbage"), None);
    }

    #[test]
    fn parent_of_this_process_is_its_parent() {
        assert_eq!(
            parent_of(std::process::id()),
            Some(std::os::unix::process::parent_id())
        );
        assert_eq!(parent_of(u32::MAX >> 1), None);
    }

    #[test]
    fn nearest_terminal_in_the_ancestry_wins() {
        let me = std::process::id();
        let parent = std::os::unix::process::parent_id();
        let pids = |v: &[(u32, &str)]| -> HashMap<u32, String> {
            v.iter().map(|(p, t)| (*p, t.to_string())).collect()
        };
        assert_eq!(
            nearest_in(me, &pids(&[(me, "t1"), (parent, "t2")])),
            Some("t1".into())
        );
        assert_eq!(nearest_in(me, &pids(&[(parent, "t2")])), Some("t2".into()));
        // Not an ancestor: never matched, however the walk ends.
        assert_eq!(nearest_in(me, &pids(&[(u32::MAX >> 1, "t9")])), None);
    }
}
