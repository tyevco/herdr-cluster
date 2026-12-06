//! Lane 2: workloads (services) on their own listener, identified by a
//! projected ServiceAccount token checked with TokenReview, confined to their
//! pools. Fails closed.
#![cfg(unix)]

mod common;

use std::sync::atomic::Ordering;
use std::sync::Arc;

use common::*;
use herdr_cluster::auth::StaticReviewer;
use herdr_cluster::identity::ClientAuthMode;
use herdr_cluster::workload::{WorkloadMap, DEFAULT_AUDIENCE};
use herdr_cluster::ClusterConfig;
use serde_json::{json, Value};

const CAP: &str = "example.com/cap/herdr";
const ALICE: &str = "100.64.0.1:40001";
const CAROL: &str = "100.64.0.3:40003";

struct Lane2 {
    c: herdr_cluster::Running,
    reviews: Arc<StaticReviewer>,
    _ts: StubLocalApi,
}

async fn setup(dir: &tempfile::TempDir) -> Lane2 {
    let ts = StubLocalApi::start(dir.path()).await;
    ts.person("100.64.0.1", "alice@example.com", CAP, Some("user"));
    ts.person("100.64.0.3", "carol@example.com", CAP, Some("admin"));
    let reviews = Arc::new(StaticReviewer::default());
    {
        let mut t = reviews.tokens.lock().unwrap();
        t.insert(
            "tok-a".into(),
            sa_review("agents", "runner-a", DEFAULT_AUDIENCE),
        );
        t.insert(
            "tok-b".into(),
            sa_review("agents", "runner-b", DEFAULT_AUDIENCE),
        );
        // Right ServiceAccount, the agents' audience.
        t.insert(
            "tok-a-agent-aud".into(),
            sa_review("agents", "runner-a", herdr_cluster::auth::AUDIENCE),
        );
        // A ServiceAccount the pool map does not name.
        t.insert(
            "tok-stranger".into(),
            sa_review("agents", "stranger", DEFAULT_AUDIENCE),
        );
        // A worker pod's own token.
        t.insert(
            "tok-worker".into(),
            sa_review("herdr", "herdr-worker", herdr_cluster::auth::AUDIENCE),
        );
    }
    let mut cfg = ClusterConfig::for_tests(dir.path().join("state.redb"));
    cfg.client_auth = ClientAuthMode::Tailscale;
    cfg.client_listen = None;
    cfg.ts_listen = Some("127.0.0.1:0".into());
    cfg.ts_socket = ts.path.clone();
    cfg.ts_capability = CAP.into();
    cfg.workload_listen = Some("127.0.0.1:0".into());
    cfg.workload_pools =
        WorkloadMap::parse("agents/runner-a=pool-a agents/runner-b=pool-b").unwrap();
    let c = herdr_cluster::start_full(cfg, None, None, Some(Box::new(reviews.clone())))
        .await
        .unwrap();
    Lane2 {
        c,
        reviews,
        _ts: ts,
    }
}

fn kind(v: &Value) -> &str {
    v["error"]["data"]["kind"].as_str().unwrap_or("")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_workload_is_known_by_its_service_account_and_nothing_else() {
    let dir = tempfile::tempdir().unwrap();
    let l = setup(&dir).await;
    let addr = l.c.workload_addr.unwrap();

    let (_a, auth) = Client::connect_workload(addr, "tok-a").await;
    assert_eq!(
        auth["result"]["service_account"], "system:serviceaccount:agents:runner-a",
        "{auth}"
    );
    assert_eq!(auth["result"]["pools"], json!(["pool-a"]));

    // Wrong audience, unknown ServiceAccount, a worker's token, no token, a
    // token nobody issued: refused, and the connection closes.
    for tok in [
        "tok-a-agent-aud",
        "tok-stranger",
        "tok-worker",
        "",
        "forged",
    ] {
        let (mut c, auth) = Client::connect_workload(addr, tok).await;
        assert_eq!(kind(&auth), "unauthenticated", "{tok}: {auth}");
        assert!(c.closed().await, "{tok}: still open");
    }

    // The API server cannot be asked: refused.
    l.reviews.fail.store(true, Ordering::SeqCst);
    let (mut c, auth) = Client::connect_workload(addr, "tok-b").await;
    assert_eq!(kind(&auth), "unauthenticated", "{auth}");
    assert!(auth["error"]["message"]
        .as_str()
        .unwrap()
        .contains("review failed"));
    assert!(c.closed().await);
    l.reviews.fail.store(false, Ordering::SeqCst);
    // ... and not remembered: once it answers again, the workload gets in.
    let (_b, auth) = Client::connect_workload(addr, "tok-b").await;
    assert!(auth.get("result").is_some(), "{auth}");

    // Anything but cluster.authenticate first: refused.
    let s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut raw = tokio_util::codec::Framed::new(s, herdr_proto::hcwire::LineCodec::default());
    use futures::{SinkExt, StreamExt};
    raw.send(herdr_proto::hcwire::request(
        1,
        "hello",
        json!({"generation": 1}),
    ))
    .await
    .unwrap();
    let r: Value = serde_json::from_slice(&raw.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(kind(&r), "unauthenticated", "{r}");
    assert!(raw.next().await.is_none(), "still open");

    // Audit: refusals and the workload, never the token.
    let lines = l.c.shared.audit.lines();
    assert!(lines
        .iter()
        .any(|a| a["login"] == "system:serviceaccount:agents:runner-a"
            && a["role"] == "workload"
            && a["outcome"] == "ok"));
    assert!(lines.iter().any(|a| a["outcome"] == "unauthenticated"));
    assert!(!lines.iter().any(|a| a.to_string().contains("tok-")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workload_tokens_open_nothing_on_the_tailnet() {
    let dir = tempfile::tempdir().unwrap();
    let l = setup(&dir).await;
    let ts = l.c.ts_addr.unwrap();
    for src in [ALICE, CAROL] {
        let (mut p, h) = Client::connect_tailnet(ts, src.parse().unwrap()).await;
        assert!(h.get("result").is_some(), "{h}");
        let r = p
            .call("cluster.authenticate", json!({"token": "tok-a"}))
            .await;
        assert!(matches!(kind(&r), "forbidden" | "refused"), "{src}: {r}");
        // Still who they were: a user sees only their own status.
        let st = p.call("cluster.status", json!({})).await;
        if src == ALICE {
            assert_eq!(st["result"]["you"]["login"], "alice@example.com", "{st}");
        }
    }
    // The workload listener never asked the tailnet: a token is all it takes.
    assert_eq!(l.reviews.calls.load(Ordering::SeqCst), 0);
}
