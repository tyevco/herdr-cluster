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
const PA1_POD: &str = "herdr-worker-pool-a-1";
const PB_POD: &str = "herdr-worker-pool-b-0";
const RUNNER_A: &str = "system:serviceaccount:agents:runner-a";
const RUNNER_B: &str = "system:serviceaccount:agents:runner-b";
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

fn addresses(ls: &Value) -> Vec<String> {
    ok(ls)["terminals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["address"].as_str().unwrap().to_string())
        .collect()
}

async fn workload(c: &herdr_cluster::Running, token: &str) -> Client {
    let (cl, a) = Client::connect_workload(c.workload_addr.unwrap(), token).await;
    assert!(a.get("result").is_some(), "{a}");
    cl
}

fn run(name: &str) -> Value {
    json!({"argv": ["claude"], "name": name, "cwd": "/workspace/job", "no_parent": true,
           "labels": {"job": name}})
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
    setup_with(dir, None).await
}

async fn setup_with(
    dir: &tempfile::TempDir,
    scaler: Option<(
        Arc<dyn herdr_cluster::k8s::Scaler>,
        herdr_cluster::k8s::ScaleConfig,
    )>,
) -> Lane2 {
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
    let scaler = scaler.map(|(s, sc)| {
        cfg.scale = Some(sc);
        cfg.admission_timeout = std::time::Duration::from_secs(20);
        s
    });
    let c = herdr_cluster::start_full(cfg, scaler, None, Some(Box::new(reviews.clone())))
        .await
        .unwrap();
    // What the StatefulSet watch would find: Alice's own set, two pools and
    // a pool no workload is given (pool-z).
    let mut pa = pool_set("pool-a", 2);
    pa.max_replicas = Some(2);
    c.shared.registry.set_worker_sets(vec![
        owner_set("alice", "alice@example.com"),
        pa,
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workloads_reach_only_their_own_pools() {
    let dir = tempfile::tempdir().unwrap();
    let l = setup(&dir).await;
    let c = &l.c;
    let pa = worker(c, PA_POD).await;
    let _pb = worker(c, PB_POD).await;
    let _a = worker(c, A_POD).await;
    let _lg = worker(c, L_POD).await;
    let mut wa = workload(c, "tok-a").await;
    let mut wb = workload(c, "tok-b").await;
    let mut alice = person(c, ALICE).await;
    let mut carol = person(c, CAROL).await;

    // Runs go to the workload's own pool; started-by is the workload,
    // whatever it sends.
    let mut p = run("j-1");
    p["labels"]["started-by"] = json!("Mallory <mallory@example.com>");
    p["env"] = json!({"HERDR_STARTED_BY": "Mallory <mallory@example.com>"});
    let r = wa.call("terminal.run", p).await;
    let ja = ok(&r)["address"].as_str().unwrap().to_string();
    assert!(ja.starts_with(&format!("{PA_POD}/")), "{r}");
    let t = pa.core.terminals.lock().unwrap()[0].clone();
    let who = "agents/runner-a <system:serviceaccount:agents:runner-a>";
    assert_eq!(t["labels"]["started-by"], who, "{t}");
    assert_eq!(t["env"]["HERDR_STARTED_BY"], who, "{t}");
    let jb = ok(&wb.call("terminal.run", run("j-2")).await)["address"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(jb.starts_with(&format!("{PB_POD}/")));
    let mine = ok(&alice.call("terminal.run", json!({"argv": ["bash"]})).await)["address"]
        .as_str()
        .unwrap()
        .to_string();

    // Pins outside its pools: another pool, a person's pod, the legacy pool.
    for pod in [PB_POD, A_POD, L_POD, "herdr-worker-pool-z-0"] {
        let r = wa
            .call("terminal.run", json!({"argv": ["bash"], "on": pod}))
            .await;
        assert_eq!(kind(&r), "forbidden", "{pod}: {r}");
    }
    let r = wa
        .call(
            "terminal.run",
            json!({"argv": ["bash"], "on": PA_POD, "name": "pinned"}),
        )
        .await;
    ok(&r);

    // It sees and reaches only its own sessions.
    let ls = addresses(&wa.call("terminal.list", json!({"all": true})).await);
    assert!(
        ls.contains(&ja) && !ls.contains(&jb) && !ls.contains(&mine),
        "{ls:?}"
    );
    for other in [&jb, &mine] {
        for m in [
            "terminal.get",
            "terminal.read",
            "terminal.send",
            "terminal.kill",
            "terminal.rm",
            "terminal.wait",
        ] {
            let r = wa.call(m, json!({"terminal": other, "text": "x"})).await;
            assert_eq!(kind(&r), "forbidden", "{m} {other}: {r}");
        }
    }
    // A bare name means its own session, never someone else's.
    assert_eq!(
        kind(&wa.call("terminal.get", json!({"terminal": "j-2"})).await),
        "not_found"
    );
    ok(&wa.call("terminal.get", json!({"terminal": "j-1"})).await);
    ok(&wa
        .call("terminal.read", json!({"terminal": ja, "lines": 10}))
        .await);
    ok(&wa.call("terminal.kill", json!({"terminal": ja})).await);

    // People: a user never sees or reaches a workload's session; an admin does.
    let ls = addresses(&alice.call("terminal.list", json!({"all": true})).await);
    assert_eq!(ls, std::slice::from_ref(&mine));
    assert_eq!(
        kind(&alice.call("terminal.get", json!({"terminal": ja})).await),
        "forbidden"
    );
    let ls = addresses(&carol.call("terminal.list", json!({"all": true})).await);
    assert!(
        ls.contains(&ja) && ls.contains(&jb) && ls.contains(&mine),
        "{ls:?}"
    );

    // machine.exec and file.* only on its pools' pods, and always with `on`.
    ok(&wa
        .call("machine.exec", json!({"argv": ["true"], "on": PA_POD}))
        .await);
    for p in [
        json!({"argv": ["true"], "on": PB_POD}),
        json!({"argv": ["true"], "on": A_POD}),
        json!({"argv": ["true"]}),
    ] {
        assert_eq!(
            kind(&wa.call("machine.exec", p.clone()).await),
            "forbidden",
            "{p}"
        );
    }
    assert_eq!(
        kind(
            &wa.call("file.read", json!({"path": "/etc/hostname", "on": PB_POD}))
                .await
        ),
        "forbidden"
    );

    // Never: documents, the admission switch, relocation, attach, puts, keep.
    let denied = [
        ("doc.get", json!({"name": "x"})),
        ("doc.set", json!({"name": "x", "value": 1})),
        ("cluster.admission", json!({"open": false})),
        (
            "cluster.resume",
            json!({"terminal": ja, "allow_relocate": true}),
        ),
        ("terminal.attach", json!({"terminal": ja})),
        (
            "terminal.put_begin",
            json!({"terminal": ja, "transfer": "x"}),
        ),
        ("terminal.keep", json!({"terminal": ja})),
        ("machine.add", json!({})),
        ("server.stop", json!({})),
    ];
    for (m, p) in denied {
        assert_eq!(kind(&wa.call(m, p).await), "forbidden", "{m}");
    }

    // Its own view of the cluster: its pools and quota, nobody else's.
    let st = ok(&wa.call("cluster.status", json!({})).await).clone();
    assert_eq!(st["you"]["service_account"], RUNNER_A);
    assert_eq!(st["max_sessions"], 2, "{st}");
    assert!(st.get("pods").is_none(), "{st}");
    let ms = ok(&wa.call("machine.list", json!({})).await).clone();
    let names: Vec<&str> = ms["machines"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, [PA_POD]);

    // Events: only its own sessions.
    let r = wb.call("events.subscribe", json!({})).await;
    let snap: Vec<&str> = ok(&r)["terminals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["address"].as_str().unwrap())
        .collect();
    assert_eq!(snap, [jb.as_str()]);

    // Audit: the workload, its pool, never the payload.
    let lines = c.shared.audit.lines();
    let run_line = lines
        .iter()
        .find(|a| a["login"] == RUNNER_A && a["method"] == "terminal.run" && a["outcome"] == "ok")
        .unwrap();
    assert_eq!(run_line["role"], "workload");
    assert_eq!(run_line["pool"], "pool-a");
    assert!(lines.iter().any(|a| a["login"] == RUNNER_A
        && a["method"] == "machine.exec"
        && a["target"] == PB_POD
        && a["pool"] == "pool-b"
        && a["outcome"] == "forbidden"));
    assert!(!lines.iter().any(|a| a.to_string().contains("Mallory")));
    // Lane 1 lines are as they were.
    assert!(lines
        .iter()
        .filter(|a| a["role"] == "user")
        .all(|a| a.get("pool").is_none()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quota_capacity_and_the_admission_switch_are_backpressure() {
    let dir = tempfile::tempdir().unwrap();
    let l = setup(&dir).await;
    let c = &l.c;
    // pool-a: 2 replicas x 1 slot, so a quota of 2; one pod up for now.
    let _pa = worker(c, PA_POD).await;
    let mut wa = workload(c, "tok-a").await;
    ok(&wa.call("terminal.run", run("j-1")).await);

    // The pod's one slot is taken (an idle agent holds it too): the run
    // waits for room, then says so in a way a runner can requeue on.
    let r = wa.call("terminal.run", run("j-2")).await;
    assert_eq!(kind(&r), "unavailable", "{r}");
    assert_eq!(r["error"]["data"]["reason"], "capacity", "{r}");

    // A second pod: room for one more; then the pool's quota is spent.
    let _pa1 = worker(c, PA1_POD).await;
    let r = wa.call("terminal.run", run("j-3")).await;
    assert!(
        ok(&r)["address"].as_str().unwrap().starts_with(PA1_POD),
        "{r}"
    );
    let r = wa.call("terminal.run", run("j-4")).await;
    assert_eq!(kind(&r), "quota", "{r}");

    // An operator's admission switch stops workloads too.
    let mut carol = person(c, CAROL).await;
    ok(&carol
        .call("cluster.admission", json!({"open": false}))
        .await);
    let mut wb = workload(c, "tok-b").await;
    let r = wb.call("terminal.run", run("j-5")).await;
    assert_eq!(kind(&r), "closed", "{r}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pool_grows_on_demand_to_its_max_and_drains_back_to_zero() {
    use herdr_cluster::k8s::{self, MemScaler, ScaleConfig, Scaler};
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let scaler = Arc::new(MemScaler::new(1));
    for s in [
        "herdr-worker-alice",
        "herdr-worker-pool-a",
        "herdr-worker-pool-b",
        "herdr-worker-pool-z",
    ] {
        scaler.put(s, 0);
    }
    let sc = ScaleConfig {
        namespace: "herdr".into(),
        statefulset: "herdr-worker".into(),
        min_replicas: 1,
        max_replicas: 4,
        cooldown: Duration::from_secs(30),
        scale_down_every: Duration::from_secs(3600),
        scale_down_mem: 0.35,
        drain_grace: Duration::from_millis(200),
        owner_idle: Duration::ZERO,
    };
    let l = setup_with(&dir, Some((scaler.clone() as Arc<dyn Scaler>, sc.clone()))).await;
    let c = &l.c;
    let wl = c.workload_addr.unwrap();
    let pool_a = |n: i32| {
        let s = scaler.clone();
        async move { (s.get("herdr-worker-pool-a") == n).then_some(()) }
    };

    // pool-a is at 0: the run waits and the pool goes to 1, nothing else moves.
    let first = tokio::spawn(async move {
        let (mut w, _) = Client::connect_workload(wl, "tok-a").await;
        let r = w.call("terminal.run", run("j-1")).await;
        (w, r)
    });
    eventually(10, "pool-a at 1", || pool_a(1)).await;
    let p0 = worker(c, PA_POD).await;
    let (mut wa, r) = first.await.unwrap();
    assert!(
        ok(&r)["address"].as_str().unwrap().starts_with(PA_POD),
        "{r}"
    );
    assert_eq!(scaler.get("herdr-worker-pool-b"), 0);
    assert_eq!(scaler.get("herdr-worker-alice"), 0);
    assert_eq!(scaler.get("herdr-worker"), 1);

    // Its one slot is taken: the next run grows it to 2, its max.
    let second = tokio::spawn(async move {
        let r = wa.call("terminal.run", run("j-2")).await;
        (wa, r)
    });
    eventually(10, "pool-a at 2", || pool_a(2)).await;
    let p1 = worker(c, PA1_POD).await;
    let (mut wa, r) = second.await.unwrap();
    assert!(
        ok(&r)["address"].as_str().unwrap().starts_with(PA1_POD),
        "{r}"
    );
    // At its max (and its quota): no further.
    assert_eq!(kind(&wa.call("terminal.run", run("j-3")).await), "quota");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(scaler.get("herdr-worker-pool-a"), 2);

    // Jobs end: the highest pod drains first, then the other, down to 0.
    let mut idle = std::collections::HashMap::new();
    assert!(
        k8s::scale_down_owners(&c.shared, scaler.as_ref(), &sc, &mut idle)
            .await
            .unwrap()
            .is_empty()
    );
    for w in [&p0, &p1] {
        w.core.terminals.lock().unwrap()[0]["state"] = json!("finished");
    }
    for (pod, to) in [(PA1_POD, 1), (PA_POD, 0)] {
        eventually(10, "the pod to report idle", || {
            let s = c.shared.clone();
            async move {
                s.registry
                    .views()
                    .iter()
                    .any(|v| {
                        v.pod == pod
                            && v.pending == 0
                            && v.health.as_ref().is_some_and(|h| h.active_sessions == 0)
                    })
                    .then_some(())
            }
        })
        .await;
        let down = k8s::scale_down_owners(&c.shared, scaler.as_ref(), &sc, &mut idle)
            .await
            .unwrap();
        assert_eq!(down, ["herdr-worker-pool-a"], "{pod}");
        assert_eq!(scaler.get("herdr-worker-pool-a"), to);
        // The drain handshake ran: the pod was told to drain.
        assert!(c
            .shared
            .registry
            .with_pod(pod, |p| p.drain
                != herdr_cluster::registry::DrainState::Active)
            .unwrap_or(true));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_bridge_serves_a_local_hc_socket_as_the_workload() {
    use futures::{SinkExt, StreamExt};
    use herdr_proto::hcwire::{self, LineCodec};
    let dir = tempfile::tempdir().unwrap();
    let l = setup(&dir).await;
    let c = &l.c;
    let _pa = worker(c, PA_POD).await;
    let addr = c.workload_addr.unwrap().to_string();

    // What a runner pod runs: the token file the kubelet keeps fresh, and a
    // socket for HC_SOCKET.
    let token = dir.path().join("token");
    std::fs::write(&token, "tok-a\n").unwrap();
    let sock = dir.path().join("run/hc.sock");
    let (s2, a2, t2) = (sock.clone(), addr.clone(), token.clone());
    tokio::spawn(async move { herdr_bridge::serve_unix(&s2, &a2, &t2).await });
    use std::os::unix::fs::PermissionsExt;
    let mode = eventually(10, "bridge socket", || {
        let sock = sock.clone();
        async move {
            std::fs::metadata(&sock)
                .ok()
                .map(|m| m.permissions().mode() & 0o777)
        }
    })
    .await;
    assert_eq!(mode, 0o600);

    let connect = || async {
        let s = tokio::net::UnixStream::connect(&sock).await.unwrap();
        tokio_util::codec::Framed::new(s, LineCodec::default())
    };
    let mut hc = connect().await;
    let req = hcwire::request(1, "hello", json!({"generation": 1}));
    hc.send(req).await.unwrap();
    let h: Value = serde_json::from_slice(&hc.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(h["result"]["generation"], 1, "{h}");
    let req = hcwire::request(2, "terminal.run", run("j-1"));
    hc.send(req).await.unwrap();
    let r: Value = serde_json::from_slice(&hc.next().await.unwrap().unwrap()).unwrap();
    assert!(
        ok(&r)["address"].as_str().unwrap().starts_with(PA_POD),
        "{r}"
    );
    assert!(c
        .shared
        .audit
        .lines()
        .iter()
        .any(|a| a["login"] == RUNNER_A && a["method"] == "terminal.run" && a["outcome"] == "ok"));

    // The token is read again for every connection: a token the cluster does
    // not accept closes the next one without an answer.
    std::fs::write(&token, "tok-stranger").unwrap();
    let mut hc = connect().await;
    let req = hcwire::request(1, "hello", json!({"generation": 1}));
    let _ = hc.send(req).await;
    assert!(hc.next().await.is_none());

    // And the one-shot form: an error answer is an error.
    let mut s = tokio::net::TcpStream::connect(&addr).await.unwrap();
    let e = herdr_bridge::authenticate(&mut s, &token)
        .await
        .unwrap_err();
    assert!(e.to_string().contains("not a workload"), "{e}");
}

/// Wait until the cluster has heard `pod`'s core announce `version` (it
/// records it on the `hello` of each call it makes to the pod).
async fn core_heard(c: &herdr_cluster::Running, pod: &str, version: &str) {
    let shared = c.shared.clone();
    eventually(10, "core version heard", || {
        let shared = shared.clone();
        async move {
            (shared
                .registry
                .with_pod(pod, |e| e.core_version.clone())
                .flatten()
                .as_deref()
                == Some(version))
            .then_some(())
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_workload_is_told_its_own_pools_core_version() {
    let dir = tempfile::tempdir().unwrap();
    let l = setup(&dir).await;
    let c = &l.c;
    let pinned = herdr_cluster::HC_COMPAT_VERSION;

    // No pool pod connected: the compiled-in pin, and an empty pool.
    let mut wa = workload(c, "tok-a").await;
    let h = ok(&wa.call("hello", json!({"generation": 1})).await).clone();
    assert_eq!(h["version"], pinned, "{h}");
    let st = ok(&wa.call("cluster.status", json!({})).await).clone();
    assert_eq!(
        st["pools"],
        json!([{"name": "pool-a", "core_version": null, "pods": 0,
                "slots_used": 0, "slots_total": 0}]),
        "{st}"
    );

    // A lane 1 pod on an older core: the cluster-wide version drops, a
    // workload's does not.
    let legacy = worker(c, L_POD).await;
    *legacy.core.version.lock().unwrap() = "0.1.9".into();
    let mut carol = person(c, CAROL).await;
    ok(&carol.call("terminal.list", json!({})).await);
    core_heard(c, L_POD, "0.1.9").await;
    let h = ok(&carol.call("hello", json!({"generation": 1})).await).clone();
    assert_eq!(h["version"], "0.1.9", "{h}");
    let h = ok(&wa.call("hello", json!({"generation": 1})).await).clone();
    assert_eq!(h["version"], pinned, "{h}");

    // Pool pods on mixed versions: the oldest of them (0.1.23 < 0.1.30,
    // compared as numbers, not text).
    let pa = worker(c, PA_POD).await;
    let pa1 = worker(c, PA1_POD).await;
    *pa.core.version.lock().unwrap() = "0.1.30".into();
    *pa1.core.version.lock().unwrap() = "0.1.23".into();
    ok(&wa.call("terminal.list", json!({})).await);
    core_heard(c, PA_POD, "0.1.30").await;
    core_heard(c, PA1_POD, "0.1.23").await;
    let h = ok(&wa.call("hello", json!({"generation": 1})).await).clone();
    assert_eq!(h["version"], "0.1.23", "{h}");
    let st = ok(&wa.call("cluster.status", json!({})).await).clone();
    assert_eq!(
        st["pools"],
        json!([{"name": "pool-a", "core_version": "0.1.23", "pods": 2,
                "slots_used": 0, "slots_total": 2}]),
        "{st}"
    );
    // Existing fields are kept.
    assert_eq!(st["you"]["pools"], json!(["pool-a"]), "{st}");

    // Another workload's pools are its own business: runner-b has no pod up.
    let mut wb = workload(c, "tok-b").await;
    let h = ok(&wb.call("hello", json!({"generation": 1})).await).clone();
    assert_eq!(h["version"], pinned, "{h}");
}

/// A holder session: a run with `herdr.dev/holder=true`.
fn holder(name: &str) -> Value {
    let mut p = run(name);
    p["labels"]["herdr.dev/holder"] = json!("true");
    p
}

/// `addr`'s state on its mock core (`live` / `finished`).
fn core_state(w: &Worker, addr: &str) -> String {
    let local = addr.rsplit('/').next().unwrap();
    w.core
        .terminals
        .lock()
        .unwrap()
        .iter()
        .find(|t| t["address"] == local)
        .map(|t| t["state"].as_str().unwrap().to_string())
        .unwrap_or_default()
}

/// Wait until `pod`'s heartbeat counts `n` holders (so they take no slot).
async fn holders_counted(c: &herdr_cluster::Running, pod: &str, n: u32) {
    let shared = c.shared.clone();
    eventually(10, "holders counted", || {
        let shared = shared.clone();
        async move {
            shared
                .registry
                .views()
                .iter()
                .any(|v| v.pod == pod && v.holders == n)
                .then_some(())
        }
    })
    .await;
}

async fn holder_finished(w: &Worker, addr: &str) {
    eventually(10, "holder killed", || async {
        (core_state(w, addr) == "finished").then_some(())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_holder_takes_no_quota_and_goes_when_its_pinned_run_starts() {
    let dir = tempfile::tempdir().unwrap();
    let l = setup(&dir).await;
    let c = &l.c;
    // pool-b: 1 replica x 1 slot, so a quota of 1.
    let pb = worker(c, PB_POD).await;
    let mut wb = workload(c, "tok-b").await;

    let r = wb.call("terminal.run", holder("h-1")).await;
    let h1 = ok(&r)["address"].as_str().unwrap().to_string();
    assert!(h1.starts_with(&format!("{PB_POD}/")), "{r}");
    assert!(c.shared.store.get(&h1).unwrap().unwrap().holder);

    // One holder per pod per workload.
    let mut second = holder("h-2");
    second["on"] = json!(PB_POD);
    let r = wb.call("terminal.run", second.clone()).await;
    assert_eq!(kind(&r), "usage", "{r}");

    // The holder took none of the quota: the pinned run starts, and the
    // cluster kills the holder.
    let mut job = run("j-1");
    job["on"] = json!(PB_POD);
    let r = wb.call("terminal.run", job).await;
    let j1 = ok(&r)["address"].as_str().unwrap().to_string();
    assert!(j1.starts_with(&format!("{PB_POD}/")), "{r}");
    holder_finished(&pb, &h1).await;
    assert_eq!(core_state(&pb, &j1), "live");
    assert!(c.shared.registry.holder_pods(RUNNER_B).is_empty());

    // Its holder gone, the workload may hold the pod again; the runner may
    // also end a holder itself, which frees the pod for the next one.
    let r = wb.call("terminal.run", second.clone()).await;
    let h2 = ok(&r)["address"].as_str().unwrap().to_string();
    assert_eq!(c.shared.registry.holder_pods(RUNNER_B), [PB_POD]);
    ok(&wb.call("terminal.kill", json!({"terminal": h2})).await);
    assert!(c.shared.registry.holder_pods(RUNNER_B).is_empty());
    second["name"] = json!("h-3");
    ok(&wb.call("terminal.run", second).await);

    // The pinned job holds the quota; the new holder does not.
    let r = wb.call("terminal.run", run("j-2")).await;
    assert_eq!(kind(&r), "quota", "{r}");
    assert_eq!(c.shared.registry.holder_pods(RUNNER_B), [PB_POD]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_holder_takes_no_slot() {
    let dir = tempfile::tempdir().unwrap();
    let l = setup(&dir).await;
    let c = &l.c;
    // pool-a: 1 slot a pod, one pod up.
    let pa = worker(c, PA_POD).await;
    let mut wa = workload(c, "tok-a").await;
    let r = wa.call("terminal.run", holder("h-1")).await;
    let h1 = ok(&r)["address"].as_str().unwrap().to_string();
    assert!(h1.starts_with(&format!("{PA_POD}/")), "{r}");
    holders_counted(c, PA_POD, 1).await;

    // The pod's one slot is still free: a scheduled run lands there, and
    // (not pinned) leaves the holder running.
    let r = wa.call("terminal.run", run("j-1")).await;
    assert!(
        ok(&r)["address"].as_str().unwrap().starts_with(PA_POD),
        "{r}"
    );
    assert_eq!(core_state(&pa, &h1), "live");
    // Now the slot is taken.
    let r = wa.call("terminal.run", run("j-2")).await;
    assert_eq!(kind(&r), "unavailable", "{r}");
    assert_eq!(r["error"]["data"]["reason"], "capacity", "{r}");
    // Once the placement grace is over, the job is the only slot used.
    let shared = c.shared.clone();
    eventually(10, "one slot used", || {
        let shared = shared.clone();
        async move {
            shared
                .registry
                .views()
                .iter()
                .any(|v| v.pod == PA_POD && v.pending == 0 && v.sessions() == 1)
                .then_some(())
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_holder_label_from_people_is_only_a_label() {
    let dir = tempfile::tempdir().unwrap();
    let l = setup(&dir).await;
    let c = &l.c;
    let a = worker(c, A_POD).await;
    let _lg = worker(c, L_POD).await;
    let mut alice = person(c, ALICE).await;
    let mut carol = person(c, CAROL).await;
    for (cl, pod, who) in [
        (&mut alice, A_POD, "alice@example.com"),
        (&mut carol, L_POD, "carol@example.com"),
    ] {
        let r = cl
            .call(
                "terminal.run",
                json!({"argv": ["bash"], "labels": {"herdr.dev/holder": "true"}}),
            )
            .await;
        let h = ok(&r)["address"].as_str().unwrap().to_string();
        assert!(h.starts_with(&format!("{pod}/")), "{r}");
        assert!(!c.shared.store.get(&h).unwrap().unwrap().holder, "{who}");
        assert!(c.shared.registry.holder_pods(who).is_empty(), "{who}");
        // It counts like any session.
        if who == "alice@example.com" {
            assert_eq!(c.shared.store.live_owned(who).unwrap(), 1);
        }
        // A pinned run of theirs kills nothing.
        let r = cl
            .call("terminal.run", json!({"argv": ["bash"], "on": pod}))
            .await;
        ok(&r);
        if who == "alice@example.com" {
            assert_eq!(core_state(&a, &h), "live");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_holder_starts_a_pool_from_zero() {
    use herdr_cluster::k8s::{MemScaler, ScaleConfig, Scaler};
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let scaler = Arc::new(MemScaler::new(1));
    for s in [
        "herdr-worker-alice",
        "herdr-worker-pool-a",
        "herdr-worker-pool-b",
        "herdr-worker-pool-z",
    ] {
        scaler.put(s, 0);
    }
    let sc = ScaleConfig {
        namespace: "herdr".into(),
        statefulset: "herdr-worker".into(),
        min_replicas: 1,
        max_replicas: 4,
        cooldown: Duration::from_secs(30),
        scale_down_every: Duration::from_secs(3600),
        scale_down_mem: 0.35,
        drain_grace: Duration::from_millis(200),
        owner_idle: Duration::ZERO,
    };
    let l = setup_with(&dir, Some((scaler.clone() as Arc<dyn Scaler>, sc))).await;
    let c = &l.c;
    let wl = c.workload_addr.unwrap();

    // No pod yet: the holder waits while the pool grows to 1.
    let first = tokio::spawn(async move {
        let (mut w, _) = Client::connect_workload(wl, "tok-a").await;
        let r = w.call("terminal.run", holder("h-1")).await;
        (w, r)
    });
    let s = scaler.clone();
    eventually(10, "pool-a at 1", || {
        let s = s.clone();
        async move { (s.get("herdr-worker-pool-a") == 1).then_some(()) }
    })
    .await;
    let pa = worker(c, PA_POD).await;
    let (mut wa, r) = first.await.unwrap();
    let h1 = ok(&r)["address"].as_str().unwrap().to_string();
    assert!(h1.starts_with(&format!("{PA_POD}/")), "{r}");

    // The prepared job goes onto the pod the holder kept; the holder goes.
    let mut job = run("j-1");
    job["on"] = json!(PA_POD);
    ok(&wa.call("terminal.run", job).await);
    holder_finished(&pa, &h1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_gone_pod_is_offline_and_a_full_pool_is_capacity() {
    let dir = tempfile::tempdir().unwrap();
    let l = setup(&dir).await;
    let c = &l.c;
    let pa = worker(c, PA_POD).await;
    let mut wa = workload(c, "tok-a").await;
    let j1 = ok(&wa.call("terminal.run", run("j-1")).await)["address"]
        .as_str()
        .unwrap()
        .to_string();

    // The pod goes away.
    pa._task.abort();
    let shared = c.shared.clone();
    eventually(10, "pod gone", || {
        let shared = shared.clone();
        async move { (!shared.registry.contains(PA_POD)).then_some(()) }
    })
    .await;

    let offline = |r: &Value| {
        assert_eq!(kind(r), "unavailable", "{r}");
        assert_eq!(r["error"]["data"]["reason"], "offline", "{r}");
    };
    // The pod that went, and a pool pod never connected, by name.
    for pod in [PA_POD, PA1_POD] {
        offline(
            &wa.call("machine.exec", json!({"argv": ["true"], "on": pod}))
                .await,
        );
        offline(
            &wa.call("file.read", json!({"path": "/etc/hostname", "on": pod}))
                .await,
        );
        offline(
            &wa.call("terminal.run", json!({"argv": ["bash"], "on": pod}))
                .await,
        );
    }
    // Calls on a terminal whose pod is gone, by address and by name.
    for t in [j1.as_str(), "j-1"] {
        offline(&wa.call("terminal.read", json!({"terminal": t})).await);
        offline(
            &wa.call("terminal.send", json!({"terminal": t, "text": "x"}))
                .await,
        );
    }
    offline(&wa.call("cluster.resume", json!({"terminal": j1})).await);

    // No pod has room (none is up): capacity, not offline.
    let r = wa.call("terminal.run", run("j-2")).await;
    assert_eq!(kind(&r), "unavailable", "{r}");
    assert_eq!(r["error"]["data"]["reason"], "capacity", "{r}");
}
