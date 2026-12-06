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
use herdr_cluster::registry::WorkerSet;
use herdr_cluster::workload::{WorkloadMap, DEFAULT_AUDIENCE};
use herdr_cluster::ClusterConfig;
use serde_json::{json, Value};

const CAP: &str = "example.com/cap/herdr";
const ALICE: &str = "100.64.0.1:40001";
const CAROL: &str = "100.64.0.3:40003";
const A_POD: &str = "herdr-worker-alice-0";
const PA_POD: &str = "herdr-worker-pool-a-0";
/// The legacy set's (the admin's pool).
const L_POD: &str = "herdr-worker-0";

fn pool_set(pool: &str, replicas: i32) -> WorkerSet {
    WorkerSet {
        name: format!("herdr-worker-{pool}"),
        // A person's annotation on a pool never counts.
        owner: Some("alice@example.com".into()),
        replicas: Some(replicas),
        pool: Some(pool.into()),
        brokered: true,
        ..Default::default()
    }
}

fn owner_set(slug: &str, login: &str) -> WorkerSet {
    WorkerSet {
        name: format!("herdr-worker-{slug}"),
        owner: Some(login.into()),
        slug: Some(slug.into()),
        replicas: Some(1),
        ..Default::default()
    }
}

struct Worker {
    core: MockCore,
    sock: std::path::PathBuf,
    _task: tokio::task::JoinHandle<anyhow::Result<()>>,
    _ws: tempfile::TempDir,
}

/// A worker pod's agent, with its in-pod hc socket on.
async fn worker(c: &herdr_cluster::Running, pod: &str) -> Worker {
    let core = MockCore::start().await;
    let ws = tempfile::tempdir().unwrap();
    let sock = ws.path().join("run/hc.sock");
    let mut cfg = agent_config(&c.agent_addr.to_string(), pod, &core, ws.path(), 0.1);
    cfg.hc_socket = Some(sock.clone());
    let task = tokio::spawn(herdr_agent::run(cfg));
    let shared = c.shared.clone();
    let p = pod.to_string();
    eventually(10, "worker ready", || {
        let shared = shared.clone();
        let p = p.clone();
        async move {
            shared
                .registry
                .with_pod(&p, |e| e.health.is_some())
                .unwrap_or(false)
                .then_some(())
        }
    })
    .await;
    Worker {
        core,
        sock,
        _task: task,
        _ws: ws,
    }
}

/// One request the way hc sends it from inside a pod.
async fn in_pod(sock: &std::path::Path, method: &str, params: Value) -> Value {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    let mut s = eventually(10, "hc socket", || async {
        tokio::net::UnixStream::connect(sock).await.ok()
    })
    .await;
    let req = json!({"id": 1, "jsonrpc": "2.0", "method": method, "params": params});
    s.write_all(format!("{req}\n").as_bytes()).await.unwrap();
    let mut line = String::new();
    tokio::io::BufReader::new(s)
        .read_line(&mut line)
        .await
        .unwrap();
    serde_json::from_str(&line).unwrap_or_else(|e| panic!("bad reply {line:?}: {e}"))
}

fn ok(v: &Value) -> &Value {
    assert!(v.get("error").is_none(), "unexpected error: {v}");
    &v["result"]
}

async fn person(c: &herdr_cluster::Running, src: &str) -> Client {
    let (cl, h) = Client::connect_tailnet(c.ts_addr.unwrap(), src.parse().unwrap()).await;
    assert!(h.get("result").is_some(), "{h}");
    cl
}

fn leased(c: &herdr_cluster::Running, pod: &str) {
    c.shared.registry.set_account(
        pod,
        Some(herdr_cluster::registry::AccountState {
            healthy: true,
            account: Some(format!("{pod}-seat")),
        }),
    );
}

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
    cfg.sched.max_sessions = 50;
    cfg.admission_timeout = std::time::Duration::from_secs(2);
    let c = herdr_cluster::start_full(cfg, None, None, Some(Box::new(reviews.clone())))
        .await
        .unwrap();
    // What the StatefulSet watch would find: Alice's own set, two pools and
    // a pool no workload is given (pool-z).
    c.shared.registry.set_worker_sets(vec![
        owner_set("alice", "alice@example.com"),
        pool_set("pool-a", 1),
        pool_set("pool-b", 1),
        pool_set("pool-z", 1),
    ]);
    leased(&c, A_POD);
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pools_are_brokered_and_never_for_people() {
    let dir = tempfile::tempdir().unwrap();
    let l = setup(&dir).await;
    let c = &l.c;
    // Pools are the workloads', whatever the set's own annotation says.
    let reg = &c.shared.registry;
    assert_eq!(
        reg.owner_of_pod(PA_POD).as_deref(),
        Some("system:serviceaccount:agents:runner-a")
    );
    assert_eq!(reg.owner_of_pod("herdr-worker-pool-z-0"), None);
    assert!(reg
        .sets_of_owner("alice@example.com")
        .iter()
        .all(|s| s.pool.is_none()));

    let pa = worker(c, PA_POD).await;
    let pz = worker(c, "herdr-worker-pool-z-0").await;
    let a = worker(c, A_POD).await;
    let lg = worker(c, L_POD).await;

    // hc inside a pool's pod never reaches the cluster.
    for w in [&pa, &pz] {
        let r = in_pod(&w.sock, "terminal.list", json!({})).await;
        assert_eq!(kind(&r), "forbidden", "{r}");
        let r = in_pod(
            &w.sock,
            "terminal.run",
            json!({"argv": ["bash"], "caller": "ppid:1"}),
        )
        .await;
        assert_eq!(kind(&r), "forbidden", "{r}");
    }
    assert!(pa.core.terminals.lock().unwrap().is_empty());
    // Lane 1 pods keep theirs.
    ok(&in_pod(&a.sock, "terminal.list", json!({})).await);

    // An admin without a set of their own runs on the legacy pool, never a
    // pool, and may not pin to one (or to a pool nobody is given).
    let mut carol = person(c, CAROL).await;
    for _ in 0..3 {
        let r = carol.call("terminal.run", json!({"argv": ["bash"]})).await;
        assert!(
            ok(&r)["address"].as_str().unwrap().starts_with(L_POD),
            "{r}"
        );
    }
    assert_eq!(lg.core.terminals.lock().unwrap().len(), 3);
    for pod in [PA_POD, "herdr-worker-pool-z-0"] {
        let r = carol
            .call("terminal.run", json!({"argv": ["bash"], "on": pod}))
            .await;
        assert_eq!(kind(&r), "forbidden", "{pod}: {r}");
        let r = carol
            .call(
                "terminal.run",
                json!({"argv": ["bash"], "labels": {"herdr-cluster/on": pod}}),
            )
            .await;
        assert_eq!(kind(&r), "forbidden", "{pod}: {r}");
    }
    // A user neither.
    let mut alice = person(c, ALICE).await;
    let r = alice
        .call("terminal.run", json!({"argv": ["bash"], "on": PA_POD}))
        .await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    let r = alice.call("terminal.run", json!({"argv": ["bash"]})).await;
    assert!(
        ok(&r)["address"].as_str().unwrap().starts_with(A_POD),
        "{r}"
    );
    assert!(pa.core.terminals.lock().unwrap().is_empty());
    assert!(pz.core.terminals.lock().unwrap().is_empty());
}
