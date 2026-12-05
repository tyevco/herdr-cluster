//! Tailnet clients: a PROXY header names the peer, the LocalAPI's WhoIs names
//! the person, and a grant capability gives the role. Everything else is
//! refused.
#![cfg(unix)]

mod common;

use common::*;
use herdr_cluster::identity::ClientAuthMode;
use herdr_cluster::ClusterConfig;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const CAP: &str = "example.com/cap/herdr";

async fn cluster(dir: &tempfile::TempDir, ts: &StubLocalApi) -> herdr_cluster::Running {
    let mut cfg = ClusterConfig::for_tests(dir.path().join("state.redb"));
    cfg.client_auth = ClientAuthMode::Tailscale;
    cfg.ts_listen = Some("127.0.0.1:0".into());
    cfg.ts_socket = ts.path.clone();
    cfg.ts_capability = CAP.into();
    herdr_cluster::start(cfg, None).await.unwrap()
}

fn refused(h: &serde_json::Value) -> bool {
    h["error"]["data"]["kind"] == "unauthenticated"
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_granted_people_get_in() {
    let dir = tempfile::tempdir().unwrap();
    let ts = StubLocalApi::start(dir.path()).await;
    ts.person("100.64.0.1", "alice@example.com", CAP, Some("user"));
    ts.person("100.64.0.2", "bob@example.com", CAP, None);
    ts.person("100.64.0.3", "root@example.com", CAP, Some("superuser"));
    ts.tagged("100.64.0.4", CAP);
    let c = cluster(&dir, &ts).await;
    let addr = c.ts_addr.unwrap();

    let (mut alice, h) = Client::connect_tailnet(addr, "100.64.0.1:40001".parse().unwrap()).await;
    assert!(h.get("result").is_some(), "{h}");
    let ls = alice.call("terminal.list", json!({})).await;
    assert!(ls.get("result").is_some(), "{ls}");
    // WhoIs was asked about the address in the PROXY header.
    assert!(ts
        .asked
        .lock()
        .unwrap()
        .contains(&"100.64.0.1:40001".to_string()));

    for (ip, why) in [
        ("100.64.0.2:1", "no grant"),
        ("100.64.0.3:1", "unknown role"),
        ("100.64.0.4:1", "tagged node"),
        ("100.64.0.9:1", "unknown peer"),
    ] {
        let (_, h) = Client::connect_tailnet(addr, ip.parse().unwrap()).await;
        assert!(refused(&h), "{why}: {h}");
    }

    // tailscaled down: refused too.
    ts.down.store(true, std::sync::atomic::Ordering::SeqCst);
    let (_, h) = Client::connect_tailnet(addr, "100.64.0.1:40002".parse().unwrap()).await;
    assert!(refused(&h), "WhoIs down: {h}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_proxy_header_no_service() {
    let dir = tempfile::tempdir().unwrap();
    let ts = StubLocalApi::start(dir.path()).await;
    ts.person("127.0.0.1", "alice@example.com", CAP, Some("admin"));
    let c = cluster(&dir, &ts).await;
    // A client straight to the port (not through tailscale serve).
    let mut s = tokio::net::TcpStream::connect(c.ts_addr.unwrap())
        .await
        .unwrap();
    s.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"hello\",\"params\":{}}\n")
        .await
        .unwrap();
    let mut buf = Vec::new();
    let n = tokio::time::timeout(std::time::Duration::from_secs(10), s.read_to_end(&mut buf))
        .await
        .expect("closed")
        .unwrap_or(0);
    assert_eq!(
        n,
        0,
        "answered without a PROXY header: {:?}",
        String::from_utf8_lossy(&buf)
    );
    assert!(ts.asked.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_localapi_socket_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = ClusterConfig::for_tests(dir.path().join("state.redb"));
    cfg.client_auth = ClientAuthMode::Tailscale;
    cfg.ts_listen = Some("127.0.0.1:0".into());
    cfg.ts_socket = dir.path().join("nope.sock");
    cfg.ts_capability = CAP.into();
    let c = herdr_cluster::start(cfg, None).await.unwrap();
    let (_, h) = Client::connect_tailnet(c.ts_addr.unwrap(), "100.64.0.1:1".parse().unwrap()).await;
    assert!(refused(&h), "{h}");
}
