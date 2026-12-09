//! Tailnet users own their sessions: A cannot see or touch B's, started-by is
//! who they are, quotas and the admission switch hold; admins see everything.
#![cfg(unix)]

mod common;

use common::*;
use herdr_cluster::identity::ClientAuthMode;
use herdr_cluster::registry::WorkerSet;
use herdr_cluster::ClusterConfig;
use serde_json::{json, Value};

const CAP: &str = "example.com/cap/herdr";
const ALICE: &str = "100.64.0.1:40001";
const BOB: &str = "100.64.0.2:40002";
const CAROL: &str = "100.64.0.3:40003";
const DAVE: &str = "100.64.0.4:40004";
const A_POD: &str = "herdr-worker-alice-0";
const B_POD: &str = "herdr-worker-bob-0";
/// The legacy pool (the admin's).
const L_POD: &str = "herdr-worker-0";

fn owner_set(slug: &str, login: &str, replicas: i32) -> WorkerSet {
    WorkerSet {
        name: format!("herdr-worker-{slug}"),
        owner: Some(login.into()),
        slug: Some(slug.into()),
        replicas: Some(replicas),
        ..Default::default()
    }
}

struct Worker {
    core: MockCore,
    _task: tokio::task::JoinHandle<anyhow::Result<()>>,
    _ws: tempfile::TempDir,
}

async fn worker(cluster: &herdr_cluster::Running, pod: &str) -> Worker {
    let core = MockCore::start().await;
    let ws = tempfile::tempdir().unwrap();
    let cfg = agent_config(&cluster.agent_addr.to_string(), pod, &core, ws.path(), 0.1);
    let task = tokio::spawn(herdr_agent::run(cfg));
    Worker {
        core,
        _task: task,
        _ws: ws,
    }
}

async fn until_ready(cluster: &herdr_cluster::Running, pod: &str) {
    let shared = cluster.shared.clone();
    let pod = pod.to_string();
    eventually(10, "worker ready", || {
        let shared = shared.clone();
        let pod = pod.clone();
        async move {
            shared
                .registry
                .with_pod(&pod, |e| e.health.is_some())
                .unwrap_or(false)
                .then_some(())
        }
    })
    .await;
}

async fn setup(dir: &tempfile::TempDir, max: usize) -> (herdr_cluster::Running, StubLocalApi) {
    setup_with(dir, max, |_| {}, None).await
}

async fn setup_with(
    dir: &tempfile::TempDir,
    max: usize,
    tweak: impl FnOnce(&mut ClusterConfig),
    scaler: Option<std::sync::Arc<dyn herdr_cluster::k8s::Scaler>>,
) -> (herdr_cluster::Running, StubLocalApi) {
    let ts = StubLocalApi::start(dir.path()).await;
    ts.person("100.64.0.4", "dave@example.com", CAP, Some("user"));
    ts.person("100.64.0.1", "alice@example.com", CAP, Some("user"));
    ts.person("100.64.0.2", "bob@example.com", CAP, Some("user"));
    ts.person("100.64.0.3", "carol@example.com", CAP, Some("admin"));
    let mut cfg = ClusterConfig::for_tests(dir.path().join("state.redb"));
    cfg.client_auth = ClientAuthMode::Tailscale;
    cfg.ts_listen = Some("127.0.0.1:0".into());
    cfg.ts_socket = ts.path.clone();
    cfg.ts_capability = CAP.into();
    cfg.max_sessions_per_user = max;
    cfg.sched.max_sessions = 50;
    cfg.admission_timeout = std::time::Duration::from_secs(2);
    tweak(&mut cfg);
    let c = herdr_cluster::start(cfg, scaler).await.unwrap();
    // What the StatefulSet watch would find: Alice's and Bob's own sets.
    c.shared.registry.set_worker_sets(vec![
        owner_set("alice", "alice@example.com", 1),
        owner_set("bob", "bob@example.com", 1),
    ]);
    // cluster-swap has leased each of them an account of their own.
    for p in [A_POD, B_POD] {
        leased(&c, p);
    }
    (c, ts)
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

async fn person(c: &herdr_cluster::Running, src: &str) -> Client {
    let (cl, h) = Client::connect_tailnet(c.ts_addr.unwrap(), src.parse().unwrap()).await;
    assert!(h.get("result").is_some(), "{h}");
    cl
}

fn ok(v: &Value) -> &Value {
    assert!(v.get("error").is_none(), "unexpected error: {v}");
    &v["result"]
}

fn kind(v: &Value) -> &str {
    v["error"]["data"]["kind"].as_str().unwrap_or("")
}

fn addresses(ls: &Value) -> Vec<String> {
    ok(ls)["terminals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["address"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn users_reach_only_their_own_sessions() {
    let dir = tempfile::tempdir().unwrap();
    let (c, _ts) = setup(&dir, 3).await;
    let w = worker(&c, A_POD).await;
    let wb = worker(&c, B_POD).await;
    let wl = worker(&c, L_POD).await;
    for p in [A_POD, B_POD, L_POD] {
        until_ready(&c, p).await;
    }
    let mut alice = person(&c, ALICE).await;
    let mut bob = person(&c, BOB).await;
    let mut carol = person(&c, CAROL).await;

    // Alice tries to be someone else: started-by is who she is anyway.
    let r = alice
        .call(
            "terminal.run",
            json!({"argv": ["claude"], "name": "a-task",
                   "labels": {"started-by": "Mallory <m@example.com>"},
                   "env": {"HERDR_STARTED_BY": "Mallory <m@example.com>"}}),
        )
        .await;
    let a = ok(&r)["address"].as_str().unwrap().to_string();
    // On her own pod.
    assert_eq!(a, format!("{A_POD}/t1"));
    let t = w.core.terminals.lock().unwrap()[0].clone();
    let me = "User alice@example.com <alice@example.com>";
    assert_eq!(t["labels"]["started-by"], me, "{t}");
    assert_eq!(t["env"]["HERDR_STARTED_BY"], me, "{t}");
    assert_eq!(
        c.shared.store.get(&a).unwrap().unwrap().owner.as_deref(),
        Some("alice@example.com")
    );

    let r = bob
        .call("terminal.run", json!({"argv": ["bash"], "name": "b-task"}))
        .await;
    let b = ok(&r)["address"].as_str().unwrap().to_string();
    assert_eq!(b, format!("{B_POD}/t1"));
    assert_eq!(wb.core.terminals.lock().unwrap().len(), 1);
    // Nobody runs on someone else's pod, nor on the admin's.
    for on in [B_POD, L_POD] {
        let r = alice
            .call("terminal.run", json!({"argv": ["bash"], "on": on}))
            .await;
        assert_eq!(kind(&r), "forbidden", "{on}: {r}");
        let r = alice
            .call(
                "terminal.run",
                json!({"argv": ["bash"], "labels": {"herdr-cluster/on": on}}),
            )
            .await;
        assert_eq!(kind(&r), "forbidden", "{on}: {r}");
    }
    // An admin without a set of their own runs in the legacy pool.
    let r = carol.call("terminal.run", json!({"argv": ["bash"]})).await;
    assert_eq!(ok(&r)["address"], format!("{L_POD}/t1"));
    assert_eq!(wl.core.terminals.lock().unwrap().len(), 1);
    // Someone with a grant but no StatefulSet yet is not onboarded.
    let mut dave = person(&c, DAVE).await;
    let r = dave.call("terminal.run", json!({"argv": ["bash"]})).await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    assert!(
        r["error"]["message"]
            .as_str()
            .unwrap()
            .contains("not onboarded"),
        "{r}"
    );
    // Users see only their own workers.
    let m = alice.call("machine.list", json!({})).await;
    let names: Vec<&str> = ok(&m)["machines"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, [A_POD]);

    // Each sees only their own.
    assert_eq!(
        addresses(&alice.call("terminal.list", json!({})).await),
        std::slice::from_ref(&a)
    );
    assert_eq!(
        addresses(&bob.call("terminal.list", json!({})).await),
        std::slice::from_ref(&b)
    );
    // An admin sees all.
    let all = addresses(&carol.call("terminal.list", json!({})).await);
    assert!(all.contains(&a) && all.contains(&b), "{all:?}");

    // Bob cannot reach Alice's session, by address or name.
    for m in [
        "terminal.get",
        "terminal.read",
        "terminal.send",
        "terminal.keys",
        "terminal.kill",
        "terminal.rm",
        "terminal.wait",
        "terminal.label",
    ] {
        let r = bob.call(m, json!({"terminal": a, "text": "x"})).await;
        assert_eq!(kind(&r), "forbidden", "{m}: {r}");
    }
    let r = bob
        .call("terminal.read", json!({"terminal": "a-task"}))
        .await;
    assert_eq!(kind(&r), "not_found", "{r}");
    let r = bob.call("cluster.resume", json!({"terminal": a})).await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    // Nor wait on someone's children by naming a caller.
    let r = bob.call("terminal.wait", json!({"caller": a})).await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    // Nor subscribe to them.
    let r = bob.call("events.subscribe", json!({"terminal": a})).await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    let r = bob.call("events.subscribe", json!({})).await;
    let seen: Vec<&str> = ok(&r)["terminals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["address"].as_str().unwrap())
        .collect();
    assert_eq!(seen, [b.as_str()]);
    // Nor attach.
    let mut bob_f = Client::connect_tailnet_framed(c.ts_addr.unwrap(), BOB.parse().unwrap()).await;
    let r = bob_f.call("terminal.attach", json!({"terminal": a})).await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    let r = bob_f.call("terminal.attach", json!({"terminal": b})).await;
    assert!(r.get("result").is_some(), "{r}");

    // Alice reaches hers, by name too; the session is still live.
    let r = alice
        .call("terminal.read", json!({"terminal": "a-task"}))
        .await;
    assert!(ok(&r)["text"].as_str().unwrap().starts_with("screen of"));
    assert_eq!(w.core.terminals.lock().unwrap()[0]["state"], "live");

    // What only admins do.
    for (m, p) in [
        ("machine.exec", json!({"on": A_POD, "line": "id"})),
        ("file.read", json!({"on": A_POD, "path": "/etc/passwd"})),
        ("doc.get", json!({"name": "x"})),
        ("doc.set", json!({"name": "x", "value": 1})),
        ("cluster.admission", json!({"open": false})),
        ("server.stop", json!({})),
    ] {
        let r = alice.call(m, p).await;
        assert_eq!(kind(&r), "forbidden", "{m}: {r}");
    }
    let r = carol
        .call("machine.exec", json!({"on": A_POD, "line": "id"}))
        .await;
    ok(&r);
    let r = carol.call("terminal.read", json!({"terminal": a})).await;
    ok(&r);
    // cluster.status: the user's own view; an admin's full one.
    let s = alice.call("cluster.status", json!({})).await;
    assert!(ok(&s).get("pods").is_none(), "{s}");
    assert_eq!(ok(&s)["sessions"]["running"], 1);
    let s = carol.call("cluster.status", json!({})).await;
    assert!(ok(&s)["pods"].is_array(), "{s}");

    // The audit trail: who, what, the outcome; never argv.
    let lines = c.shared.audit.lines();
    assert!(lines.iter().any(|l| l["login"] == "bob@example.com"
        && l["method"] == "terminal.read"
        && l["target"] == a.as_str()
        && l["outcome"] == "forbidden"
        && l["role"] == "user"));
    assert!(lines.iter().any(|l| l["login"] == "carol@example.com"
        && l["role"] == "admin"
        && l["outcome"] == "ok"));
    // What tells polling sources apart: the connection, and the request's
    // shape (argv[0] only, parameter names, never their values).
    let run = lines
        .iter()
        .find(|l| l["login"] == "alice@example.com" && l["method"] == "terminal.run")
        .unwrap();
    assert_eq!(run["shape"]["argv0"], "claude", "{run}");
    assert_eq!(
        run["shape"]["keys"],
        json!(["argv", "env", "labels", "name"]),
        "{run}"
    );
    let conn_of = |login: &str| {
        lines
            .iter()
            .find(|l| l["login"] == login)
            .map(|l| l["conn"].clone())
            .unwrap()
    };
    assert!(conn_of("alice@example.com").is_u64());
    assert_ne!(conn_of("alice@example.com"), conn_of("bob@example.com"));
    let text = serde_json::to_string(&lines).unwrap();
    assert!(!text.contains("Mallory"), "{text}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quotas_and_the_admission_switch() {
    let dir = tempfile::tempdir().unwrap();
    let (c, _ts) = setup(&dir, 2).await;
    let w = [
        worker(&c, A_POD).await,
        worker(&c, B_POD).await,
        worker(&c, L_POD).await,
    ];
    for p in [A_POD, B_POD, L_POD] {
        until_ready(&c, p).await;
    }
    let mut alice = person(&c, ALICE).await;
    let mut bob = person(&c, BOB).await;
    let mut carol = person(&c, CAROL).await;

    let first = ok(&alice
        .call("terminal.run", json!({"argv": ["claude"]}))
        .await)["address"]
        .as_str()
        .unwrap()
        .to_string();
    ok(&alice
        .call("terminal.run", json!({"argv": ["claude"]}))
        .await);
    let r = alice
        .call("terminal.run", json!({"argv": ["claude"]}))
        .await;
    assert_eq!(kind(&r), "quota", "{r}");
    // Others are not held by Alice's quota; admins have none.
    ok(&bob.call("terminal.run", json!({"argv": ["bash"]})).await);
    for _ in 0..3 {
        ok(&carol.call("terminal.run", json!({"argv": ["bash"]})).await);
    }
    // One of hers ends: room again.
    ok(&alice
        .call("terminal.kill", json!({"terminal": first}))
        .await);
    eventually(10, "the kill to reach the WAL", || {
        let s = c.shared.clone();
        let first = first.clone();
        async move {
            (s.store.get(&first).unwrap().unwrap().state
                != herdr_cluster::store::SessionState::Running)
                .then_some(())
        }
    })
    .await;
    ok(&alice
        .call("terminal.run", json!({"argv": ["claude"]}))
        .await);

    // The kill switch: users refused, admins not.
    let r = bob.call("cluster.admission", json!({"open": false})).await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    let r = carol
        .call("cluster.admission", json!({"open": false}))
        .await;
    assert_eq!(ok(&r)["open"], false);
    let r = bob.call("terminal.run", json!({"argv": ["bash"]})).await;
    assert_eq!(kind(&r), "closed", "{r}");
    ok(&carol.call("terminal.run", json!({"argv": ["bash"]})).await);
    // Kept in the store (the_admission_switch_survives_a_restart).
    assert_eq!(
        c.shared
            .store
            .doc_get(herdr_cluster::ADMISSION_DOC)
            .unwrap()
            .0["open"],
        false
    );
    ok(&carol.call("cluster.admission", json!({"open": true})).await);
    ok(&bob.call("terminal.run", json!({"argv": ["bash"]})).await);
    let _ = w;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_runs_take_turns_across_owners() {
    use herdr_cluster::scheduler::RunRequest;
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = ClusterConfig::for_tests(dir.path().join("state.redb"));
    cfg.sched.max_sessions = 1;
    cfg.admission_timeout = std::time::Duration::from_secs(20);
    let c = herdr_cluster::start(cfg, None).await.unwrap();
    let _w = worker(&c, "w0").await;
    until_ready(&c, "w0").await;
    // Fill the pod, then queue three of A's runs before one of B's.
    let hold = c.shared.registry.reserve_on("w0").unwrap();
    let order = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut tasks = Vec::new();
    for (i, who) in ["a", "a", "a", "b"].into_iter().enumerate() {
        let s = c.shared.clone();
        let order = order.clone();
        tasks.push(tokio::spawn(async move {
            let req = RunRequest {
                owner: Some(who.into()),
                ..Default::default()
            };
            let r = s.admission.admit(&req).await.unwrap();
            order.lock().unwrap().push(who);
            // Hold the slot briefly, then free it for the next.
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            drop(r);
            i
        }));
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(c.shared.admission.queued(), 4);
    drop(hold);
    for t in tasks {
        t.await.unwrap();
    }
    let order = order.lock().unwrap().clone();
    // A's first run, then B's (served longest ago), then A's others.
    assert_eq!(order, ["a", "b", "a", "a"]);
}

/// One request the way hc sends it from inside a terminal.
async fn hc(sock: &std::path::Path, method: &str, params: Value) -> Value {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let mut s = eventually(10, "hc socket", || async {
        tokio::net::UnixStream::connect(sock).await.ok()
    })
    .await;
    let req = json!({"id": 1, "jsonrpc": "2.0", "method": method, "params": params});
    s.write_all(format!("{req}\n").as_bytes()).await.unwrap();
    let mut line = String::new();
    BufReader::new(s).read_line(&mut line).await.unwrap();
    serde_json::from_str(&line).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sub_agents_belong_to_whoever_started_the_tree() {
    let dir = tempfile::tempdir().unwrap();
    let (c, _ts) = setup(&dir, 3).await;
    let core = MockCore::start().await;
    let ws = tempfile::tempdir().unwrap();
    let sock = ws.path().join("run/hc.sock");
    let mut acfg = agent_config(&c.agent_addr.to_string(), A_POD, &core, ws.path(), 0.1);
    acfg.hc_socket = Some(sock.clone());
    let _agent = tokio::spawn(herdr_agent::run(acfg));
    until_ready(&c, A_POD).await;
    let _b = worker(&c, B_POD).await;
    until_ready(&c, B_POD).await;

    let mut alice = person(&c, ALICE).await;
    let mut bob = person(&c, BOB).await;
    let r = alice
        .call("terminal.run", json!({"argv": ["claude"], "name": "orch"}))
        .await;
    assert_eq!(ok(&r)["address"], format!("{A_POD}/t1"));
    // That terminal runs this test process, so the agent finds hc's caller.
    core.terminals.lock().unwrap()[0]["pid"] = json!(std::process::id());

    let r = hc(
        &sock,
        "terminal.run",
        json!({"argv": ["claude"], "caller": "ppid:1", "name": "kid",
               "labels": {"started-by": "Bob <bob@example.com>"}}),
    )
    .await;
    let kid = ok(&r)["address"].as_str().unwrap().to_string();
    assert!(kid.starts_with(A_POD), "{kid}");
    let row = c.shared.store.get(&kid).unwrap().unwrap();
    assert_eq!(row.owner.as_deref(), Some("alice@example.com"));
    assert_eq!(
        row.started_by.as_deref(),
        Some("User alice@example.com <alice@example.com>")
    );
    // So Alice reaches it, and Bob does not.
    assert!(addresses(&alice.call("terminal.list", json!({})).await).contains(&kid));
    let r = bob.call("terminal.read", json!({"terminal": kid})).await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    // A sub-agent stays in its owner's pool: not on Bob's pod.
    let r = hc(
        &sock,
        "terminal.run",
        json!({"argv": ["bash"], "caller": "ppid:1", "on": B_POD}),
    )
    .await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    // It counts toward her quota (3): orch + kid + one more.
    ok(&alice.call("terminal.run", json!({"argv": ["bash"]})).await);
    let r = hc(
        &sock,
        "terminal.run",
        json!({"argv": ["claude"], "caller": "ppid:1"}),
    )
    .await;
    assert_eq!(kind(&r), "quota", "{r}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owners_pod_starts_on_demand_and_stops_when_idle() {
    use herdr_cluster::k8s::{self, MemScaler, ScaleConfig, Scaler};
    use std::sync::Arc;
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let scaler = Arc::new(MemScaler::new(1));
    scaler.put("herdr-worker-alice", 0);
    scaler.put("herdr-worker-bob", 0);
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
    let sc2 = sc.clone();
    let (c, _ts) = setup_with(
        &dir,
        3,
        move |cfg| {
            cfg.scale = Some(sc2);
            cfg.admission_timeout = Duration::from_secs(20);
        },
        Some(scaler.clone() as Arc<dyn Scaler>),
    )
    .await;
    let _l = worker(&c, L_POD).await;
    until_ready(&c, L_POD).await;
    let ts_addr = c.ts_addr.unwrap();

    // Alice's set is at 0: her run waits, and the set goes to 1.
    let pending = tokio::spawn(async move {
        let (mut alice, _) = Client::connect_tailnet(ts_addr, ALICE.parse().unwrap()).await;
        alice
            .call("terminal.run", json!({"argv": ["claude"]}))
            .await
    });
    let s2 = scaler.clone();
    eventually(10, "alice's set scaled to 1", || {
        let s = s2.clone();
        async move { (s.get("herdr-worker-alice") == 1).then_some(()) }
    })
    .await;
    // Nothing else moved: not Bob's set, not the legacy pool.
    assert_eq!(scaler.get("herdr-worker-bob"), 0);
    assert_eq!(scaler.get("herdr-worker"), 1);
    // "Kubernetes" starts her pod; the run lands there and nowhere else.
    let wa = worker(&c, A_POD).await;
    let r = pending.await.unwrap();
    let a = ok(&r)["address"].as_str().unwrap().to_string();
    assert_eq!(a, format!("{A_POD}/t1"));

    // While her session lives, the pod stays.
    let mut idle = std::collections::HashMap::new();
    let down = k8s::scale_down_owners(&c.shared, scaler.as_ref(), &sc, &mut idle)
        .await
        .unwrap();
    assert!(down.is_empty(), "{down:?}");
    assert_eq!(scaler.get("herdr-worker-alice"), 1);
    // It ends: drained, and the set goes back to 0.
    wa.core.terminals.lock().unwrap()[0]["state"] = json!("finished");
    eventually(10, "the pod to report idle", || {
        let s = c.shared.clone();
        async move {
            // No live terminal, and the run's placement grace is over.
            s.registry
                .views()
                .iter()
                .any(|v| {
                    v.pod == A_POD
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
    assert_eq!(down, ["herdr-worker-alice"]);
    assert_eq!(scaler.get("herdr-worker-alice"), 0);
    // The legacy pool is the legacy autoscaler's, never scaled to 0 here.
    assert_eq!(scaler.get("herdr-worker"), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_room_for_an_owners_pod_means_capacity() {
    let dir = tempfile::tempdir().unwrap();
    let (c, _ts) = setup(&dir, 3).await;
    // Bob's set exists but its pod never connects (Pending: no room).
    let _l = worker(&c, L_POD).await;
    until_ready(&c, L_POD).await;
    let mut bob = person(&c, BOB).await;
    let r = bob.call("terminal.run", json!({"argv": ["bash"]})).await;
    assert_eq!(kind(&r), "unavailable", "{r}");
    assert!(
        r["error"]["message"]
            .as_str()
            .unwrap()
            .contains("cluster at capacity"),
        "{r}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_is_placed_until_the_worker_sets_are_known() {
    let dir = tempfile::tempdir().unwrap();
    let ts = StubLocalApi::start(dir.path()).await;
    ts.person("100.64.0.3", "carol@example.com", CAP, Some("admin"));
    let mut cfg = ClusterConfig::for_tests(dir.path().join("state.redb"));
    cfg.client_auth = ClientAuthMode::Tailscale;
    cfg.ts_listen = Some("127.0.0.1:0".into());
    cfg.ts_socket = ts.path.clone();
    cfg.ts_capability = CAP.into();
    cfg.follow_worker_sets = true;
    let c = herdr_cluster::start(cfg, None).await.unwrap();
    // Alice's pod connects before the StatefulSet watch has said whose it is.
    let _a = worker(&c, A_POD).await;
    until_ready(&c, A_POD).await;
    let mut carol = person(&c, CAROL).await;
    let r = carol.call("terminal.run", json!({"argv": ["bash"]})).await;
    assert_eq!(kind(&r), "unavailable", "{r}");
    let mut op = Client::connect(c.client_addr.unwrap()).await;
    let r = op.call("terminal.run", json!({"argv": ["bash"]})).await;
    assert_eq!(kind(&r), "unavailable", "{r}");
    // Listed: Alice's pod is hers, and no admin's run goes there.
    c.shared
        .registry
        .set_worker_sets(vec![owner_set("alice", "alice@example.com", 1)]);
    let r = carol.call("terminal.run", json!({"argv": ["bash"]})).await;
    assert_eq!(kind(&r), "unavailable", "{r}");
    assert!(
        r["error"]["message"]
            .as_str()
            .unwrap()
            .contains("cluster at capacity"),
        "{r}"
    );
    let _l = worker(&c, L_POD).await;
    until_ready(&c, L_POD).await;
    let r = carol.call("terminal.run", json!({"argv": ["bash"]})).await;
    assert!(
        ok(&r)["address"].as_str().unwrap().starts_with(L_POD),
        "{r}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_in_pod_run_with_no_recorded_owner_is_the_pods_owners() {
    let dir = tempfile::tempdir().unwrap();
    let (c, _ts) = setup(&dir, 3).await;
    let core = MockCore::start().await;
    let ws = tempfile::tempdir().unwrap();
    let sock = ws.path().join("run/hc.sock");
    let mut acfg = agent_config(&c.agent_addr.to_string(), A_POD, &core, ws.path(), 0.1);
    acfg.hc_socket = Some(sock.clone());
    let _agent = tokio::spawn(herdr_agent::run(acfg));
    until_ready(&c, A_POD).await;
    let _l = worker(&c, L_POD).await;
    until_ready(&c, L_POD).await;

    let mut alice = person(&c, ALICE).await;
    let mut carol = person(&c, CAROL).await;
    let root = ok(&alice
        .call("terminal.run", json!({"argv": ["claude"], "name": "orch"}))
        .await)["address"]
        .as_str()
        .unwrap()
        .to_string();
    core.terminals.lock().unwrap()[0]["pid"] = json!(std::process::id());
    // The WAL lost the tree's owner (recorded before the pod's owner was
    // known): the run is still Alice's, not an operator's.
    c.shared.store.set_lineage(&root, None, None, None).unwrap();
    assert_eq!(c.shared.store.get(&root).unwrap().unwrap().owner, None);
    ok(&carol
        .call("cluster.admission", json!({"open": false}))
        .await);
    let r = hc(
        &sock,
        "terminal.run",
        json!({"argv": ["bash"], "caller": "ppid:1"}),
    )
    .await;
    assert_eq!(kind(&r), "closed", "{r}");
    ok(&carol.call("cluster.admission", json!({"open": true})).await);
    // Not the admin's pool either.
    let r = hc(
        &sock,
        "terminal.run",
        json!({"argv": ["bash"], "caller": "ppid:1", "on": L_POD}),
    )
    .await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    // No row at all (the WAL was full): the same.
    c.shared.store.remove(&root).unwrap();
    let r = hc(
        &sock,
        "terminal.run",
        json!({"argv": ["bash"], "caller": "ppid:1"}),
    )
    .await;
    let kid = ok(&r)["address"].as_str().unwrap().to_string();
    assert!(kid.starts_with(A_POD), "{kid}");
    let row = c.shared.store.get(&kid).unwrap().unwrap();
    assert_eq!(row.owner.as_deref(), Some("alice@example.com"));
    assert!(!row.owner_admin);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admins_do_not_pin_runs_to_someone_elses_pod() {
    let dir = tempfile::tempdir().unwrap();
    let (c, _ts) = setup(&dir, 3).await;
    let _b = worker(&c, B_POD).await;
    let _l = worker(&c, L_POD).await;
    for p in [B_POD, L_POD] {
        until_ready(&c, p).await;
    }
    let mut carol = person(&c, CAROL).await;
    let r = carol
        .call("terminal.run", json!({"argv": ["bash"], "on": B_POD}))
        .await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    let r = carol
        .call("terminal.run", json!({"argv": ["bash"], "on": L_POD}))
        .await;
    assert!(ok(&r)["address"].as_str().unwrap().starts_with(L_POD));
    // Operators (the unix socket; here the dev listener) pin anywhere.
    let mut op = Client::connect(c.client_addr.unwrap()).await;
    let r = op
        .call("terminal.run", json!({"argv": ["bash"], "on": B_POD}))
        .await;
    assert!(ok(&r)["address"].as_str().unwrap().starts_with(B_POD));
}

/// Where an answer from a mock core came from.
fn answered_by(r: &Value) -> &str {
    ok(r)["mock"].as_str().unwrap_or("")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exec_without_on_goes_to_the_terminals_pod_or_the_callers_only_one() {
    let dir = tempfile::tempdir().unwrap();
    let (c, _ts) = setup(&dir, 3).await;
    let a = worker(&c, A_POD).await;
    let _b = worker(&c, B_POD).await;
    let l0 = worker(&c, L_POD).await;
    for p in [A_POD, B_POD, L_POD] {
        until_ready(&c, p).await;
    }
    let mut alice = person(&c, ALICE).await;
    let mut bob = person(&c, BOB).await;
    let mut carol = person(&c, CAROL).await;
    let r = alice
        .call("terminal.run", json!({"argv": ["bash"], "cwd": "/w/alice"}))
        .await;
    assert!(ok(&r)["address"].as_str().unwrap().starts_with(A_POD));

    // Carol (admin) has one pod of her own (the legacy pool's): exec and
    // file.* without `on` or a matching cwd go there.
    let r = carol.call("machine.exec", json!({"argv": ["id"]})).await;
    assert_eq!(answered_by(&r), l0.core.addr, "{r}");
    let r = carol
        .call("file.read", json!({"path": "relative.txt"}))
        .await;
    assert_eq!(answered_by(&r), l0.core.addr, "{r}");

    // A cwd in someone else's terminal is never routed to that pod, nor
    // silently to her own one.
    let r = carol
        .call("machine.exec", json!({"argv": ["id"], "cwd": "/w/alice"}))
        .await;
    assert_eq!(kind(&r), "usage", "{r}");
    assert!(
        r["error"]["message"].as_str().unwrap().contains(A_POD),
        "{r}"
    );
    // Naming the pod still works for an admin.
    let r = carol
        .call(
            "machine.exec",
            json!({"argv": ["id"], "cwd": "/w/alice", "on": A_POD}),
        )
        .await;
    assert_eq!(answered_by(&r), a.core.addr, "{r}");

    // Users still cannot exec at all: no default widens that, not even
    // through a cwd in their own terminal or someone else's.
    for p in [
        json!({"argv": ["id"]}),
        json!({"argv": ["id"], "cwd": "/w/alice"}),
    ] {
        assert_eq!(
            kind(&alice.call("machine.exec", p.clone()).await),
            "forbidden",
            "{p}"
        );
    }
    let r = bob
        .call(
            "machine.exec",
            json!({"argv": ["id"], "cwd": "/w/alice/src"}),
        )
        .await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    let r = bob
        .call("file.read", json!({"path": "/w/alice/secret"}))
        .await;
    assert_eq!(kind(&r), "forbidden", "{r}");

    // A second pod of hers: a call naming no folder goes to her home pod
    // (her default pool's lowest), one naming a folder no terminal of hers
    // is in still needs `on`.
    const L1_POD: &str = "herdr-worker-1";
    let l1 = worker(&c, L1_POD).await;
    until_ready(&c, L1_POD).await;
    let r = carol.call("machine.exec", json!({"argv": ["id"]})).await;
    assert_eq!(answered_by(&r), l0.core.addr, "{r}");
    let r = carol
        .call("machine.exec", json!({"argv": ["id"], "cwd": "/nowhere"}))
        .await;
    assert_eq!(kind(&r), "usage", "{r}");
    let msg = r["error"]["message"].as_str().unwrap();
    assert!(msg.contains(L_POD) && msg.contains(L1_POD), "{msg}");

    // The terminal the call is about decides: a cwd (or a file.* path)
    // under her terminal's cwd on L1 goes to L1.
    let r = carol
        .call(
            "terminal.run",
            json!({"argv": ["bash"], "cwd": "/w/repo", "on": L1_POD}),
        )
        .await;
    assert!(ok(&r)["address"].as_str().unwrap().starts_with(L1_POD));
    for p in [
        json!({"argv": ["git", "status"], "cwd": "/w/repo"}),
        json!({"argv": ["git", "status"], "cwd": "/w/repo/src/"}),
    ] {
        let r = carol.call("machine.exec", p.clone()).await;
        assert_eq!(answered_by(&r), l1.core.addr, "{p}: {r}");
    }
    let r = carol
        .call("file.read", json!({"path": "/w/repo/README.md"}))
        .await;
    assert_eq!(answered_by(&r), l1.core.addr, "{r}");
    // A sibling folder is not under it.
    let r = carol
        .call(
            "machine.exec",
            json!({"argv": ["id"], "cwd": "/w/repository"}),
        )
        .await;
    assert_eq!(kind(&r), "usage", "{r}");

    // The same folder on two pods is ambiguous; a deeper one wins.
    let r = carol
        .call(
            "terminal.run",
            json!({"argv": ["bash"], "cwd": "/w/repo", "on": L_POD}),
        )
        .await;
    ok(&r);
    let r = carol
        .call(
            "machine.exec",
            json!({"argv": ["id"], "cwd": "/w/repo/src"}),
        )
        .await;
    assert_eq!(kind(&r), "ambiguous", "{r}");
    let r = carol
        .call(
            "terminal.run",
            json!({"argv": ["bash"], "cwd": "/w/repo/deep", "on": L_POD}),
        )
        .await;
    ok(&r);
    let r = carol
        .call(
            "machine.exec",
            json!({"argv": ["id"], "cwd": "/w/repo/deep/x"}),
        )
        .await;
    assert_eq!(answered_by(&r), l0.core.addr, "{r}");

    // An operator pins anywhere, so a cwd in Alice's terminal reaches her pod.
    let mut op = Client::connect(c.client_addr.unwrap()).await;
    let r = op
        .call(
            "machine.exec",
            json!({"argv": ["id"], "cwd": "/w/alice/src"}),
        )
        .await;
    assert_eq!(answered_by(&r), a.core.addr, "{r}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_is_a_new_run_for_the_switch_and_the_quota() {
    let dir = tempfile::tempdir().unwrap();
    let (c, _ts) = setup(&dir, 1).await;
    let wb = worker(&c, B_POD).await;
    until_ready(&c, B_POD).await;
    let mut bob = person(&c, BOB).await;
    let mut carol = person(&c, CAROL).await;
    let t = ok(&bob.call("terminal.run", json!({"argv": ["bash"]})).await)["address"]
        .as_str()
        .unwrap()
        .to_string();
    wb.core.terminals.lock().unwrap()[0]["state"] = json!("finished");
    eventually(10, "the exit to reach the WAL", || {
        let s = c.shared.clone();
        let t = t.clone();
        async move {
            (s.store.get(&t).unwrap().unwrap().state != herdr_cluster::store::SessionState::Running)
                .then_some(())
        }
    })
    .await;
    ok(&carol
        .call("cluster.admission", json!({"open": false}))
        .await);
    let r = bob.call("cluster.resume", json!({"terminal": t})).await;
    assert_eq!(kind(&r), "closed", "{r}");
    ok(&carol.call("cluster.admission", json!({"open": true})).await);
    // At his quota (1) with another live session: no restart either.
    ok(&bob.call("terminal.run", json!({"argv": ["bash"]})).await);
    let r = bob.call("cluster.resume", json!({"terminal": t})).await;
    assert_eq!(kind(&r), "quota", "{r}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_admission_switch_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    {
        let (c, _ts) = setup(&dir, 3).await;
        let mut carol = person(&c, CAROL).await;
        ok(&carol
            .call("cluster.admission", json!({"open": false}))
            .await);
    }
    // Same state file, a new cluster (once the old one has let go of it).
    let tsdir = tempfile::tempdir().unwrap();
    let ts = StubLocalApi::start(tsdir.path()).await;
    ts.person("100.64.0.2", "bob@example.com", CAP, Some("user"));
    ts.person("100.64.0.3", "carol@example.com", CAP, Some("admin"));
    let ts_path = ts.path.clone();
    let c = eventually(10, "the cluster to restart", || async {
        let mut cfg = ClusterConfig::for_tests(dir.path().join("state.redb"));
        cfg.client_auth = ClientAuthMode::Tailscale;
        cfg.ts_listen = Some("127.0.0.1:0".into());
        cfg.ts_socket = ts_path.clone();
        cfg.ts_capability = CAP.into();
        let c = herdr_cluster::start(cfg, None).await.ok()?;
        c.shared
            .registry
            .set_worker_sets(vec![owner_set("bob", "bob@example.com", 1)]);
        Some(c)
    })
    .await;
    let _b = worker(&c, B_POD).await;
    until_ready(&c, B_POD).await;
    let mut carol = person(&c, CAROL).await;
    let mut bob = person(&c, BOB).await;
    let r = carol.call("cluster.admission", json!({})).await;
    assert_eq!(ok(&r)["open"], false, "{r}");
    let r = bob.call("terminal.run", json!({"argv": ["bash"]})).await;
    assert_eq!(kind(&r), "closed", "{r}");
}

fn scale_cfg() -> herdr_cluster::k8s::ScaleConfig {
    use std::time::Duration;
    herdr_cluster::k8s::ScaleConfig {
        namespace: "herdr".into(),
        statefulset: "herdr-worker".into(),
        min_replicas: 1,
        max_replicas: 4,
        cooldown: Duration::from_secs(30),
        scale_down_every: Duration::from_secs(3600),
        scale_down_mem: 0.35,
        drain_grace: Duration::from_millis(1500),
        owner_idle: Duration::ZERO,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owned_legacy_set_still_scales_up_for_its_owner() {
    use herdr_cluster::k8s::{MemScaler, Scaler};
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    let scaler = Arc::new(MemScaler::new(1));
    let sc = scale_cfg();
    let (c, _ts) = setup_with(
        &dir,
        3,
        move |cfg| {
            cfg.scale = Some(sc);
            cfg.sched.max_sessions = 1;
            cfg.admission_timeout = std::time::Duration::from_secs(20);
        },
        Some(scaler.clone() as Arc<dyn Scaler>),
    )
    .await;
    // The legacy set has become Alice's own (label and annotation added).
    c.shared.registry.set_worker_sets(vec![WorkerSet {
        name: "herdr-worker".into(),
        owner: Some("alice@example.com".into()),
        slug: Some("alice".into()),
        replicas: Some(1),
        ..Default::default()
    }]);
    let _l = worker(&c, L_POD).await;
    until_ready(&c, L_POD).await;
    let mut alice = person(&c, ALICE).await;
    let first = ok(&alice.call("terminal.run", json!({"argv": ["bash"]})).await)["address"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(first.starts_with(L_POD), "{first}");
    // Her pod is full: the next run waits, and the legacy set grows for it.
    let ts_addr = c.ts_addr.unwrap();
    let _pending = tokio::spawn(async move {
        let (mut alice, _) = Client::connect_tailnet(ts_addr, ALICE.parse().unwrap()).await;
        alice.call("terminal.run", json!({"argv": ["bash"]})).await
    });
    let s2 = scaler.clone();
    eventually(10, "the legacy set scaled to 2", || {
        let s = s2.clone();
        async move { (s.get("herdr-worker") == 2).then_some(()) }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_started_during_the_drain_keeps_the_owners_pod() {
    use herdr_cluster::k8s::{self, MemScaler, Scaler};
    use herdr_cluster::registry::DrainState;
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    let scaler = Arc::new(MemScaler::new(1));
    scaler.put("herdr-worker-alice", 1);
    scaler.put("herdr-worker-bob", 0);
    let (c, _ts) = setup_with(
        &dir,
        3,
        |cfg| cfg.admission_timeout = std::time::Duration::from_secs(20),
        None,
    )
    .await;
    let _a = worker(&c, A_POD).await;
    until_ready(&c, A_POD).await;
    let sc = scale_cfg();
    let (shared, sc2, s2) = (c.shared.clone(), sc.clone(), scaler.clone());
    let down = tokio::spawn(async move {
        let mut idle = std::collections::HashMap::new();
        k8s::scale_down_owners(&shared, s2.as_ref() as &dyn Scaler, &sc2, &mut idle).await
    });
    eventually(10, "the drain to be acknowledged", || {
        let s = c.shared.clone();
        async move {
            s.registry
                .with_pod(A_POD, |p| matches!(p.drain, DrainState::Acked(_)))
                .unwrap_or(false)
                .then_some(())
        }
    })
    .await;
    // Alice starts a run now: it cannot go to the draining pod, so it waits.
    let ts_addr = c.ts_addr.unwrap();
    let pending = tokio::spawn(async move {
        let (mut alice, _) = Client::connect_tailnet(ts_addr, ALICE.parse().unwrap()).await;
        alice.call("terminal.run", json!({"argv": ["bash"]})).await
    });
    let down = down.await.unwrap().unwrap();
    assert!(down.is_empty(), "{down:?}");
    assert_eq!(scaler.get("herdr-worker-alice"), 1);
    // Undrained: the waiting run lands on her pod.
    let r = pending.await.unwrap();
    assert!(
        ok(&r)["address"].as_str().unwrap().starts_with(A_POD),
        "{r}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owners_pod_waits_for_its_account() {
    let dir = tempfile::tempdir().unwrap();
    let (c, _ts) = setup_with(
        &dir,
        3,
        |cfg| cfg.admission_timeout = std::time::Duration::from_secs(20),
        None,
    )
    .await;
    // Not annotated by cluster-swap yet: no account of Alice's leased.
    c.shared.registry.set_account(A_POD, None);
    let _a = worker(&c, A_POD).await;
    until_ready(&c, A_POD).await;
    let ts_addr = c.ts_addr.unwrap();
    let pending = tokio::spawn(async move {
        let (mut alice, _) = Client::connect_tailnet(ts_addr, ALICE.parse().unwrap()).await;
        alice.call("terminal.run", json!({"argv": ["bash"]})).await
    });
    let s = c.shared.clone();
    eventually(10, "the run to queue", || {
        let s = s.clone();
        async move { (s.admission.queued() == 1).then_some(()) }
    })
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!pending.is_finished());
    leased(&c, A_POD);
    let r = pending.await.unwrap();
    assert!(
        ok(&r)["address"].as_str().unwrap().starts_with(A_POD),
        "{r}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn whoami_shows_a_person_their_own_pods() {
    let dir = tempfile::tempdir().unwrap();
    let (c, _ts) = setup(&dir, 3).await;
    let _wa = worker(&c, A_POD).await;
    let _wb = worker(&c, B_POD).await;
    for p in [A_POD, B_POD] {
        until_ready(&c, p).await;
    }
    // Bob's seat is gone: his pod waits for an account.
    c.shared.registry.set_account(
        B_POD,
        Some(herdr_cluster::registry::AccountState {
            healthy: false,
            account: None,
        }),
    );
    let mut alice = person(&c, ALICE).await;
    let w = ok(&alice.call("cluster.whoami", json!({})).await).clone();
    assert_eq!(w["you"]["kind"], "person", "{w}");
    assert_eq!(w["you"]["login"], "alice@example.com");
    assert_eq!(w["you"]["role"], "user");
    let pods = w["pods"].as_array().unwrap();
    assert_eq!(pods.len(), 1, "only her own: {w}");
    assert_eq!(pods[0]["pod"], A_POD);
    assert_eq!(pods[0]["account_healthy"], true);
    assert_eq!(pods[0]["drain"], "active");
    assert!(pods[0]["heartbeat_age_ms"].as_u64().unwrap() < 5_000);
    assert_eq!(w["max_sessions"], 3);
    let mut bob = person(&c, BOB).await;
    let w = ok(&bob.call("cluster.whoami", json!({})).await).clone();
    assert_eq!(w["pods"][0]["account_healthy"], false, "{w}");
    // An admin is still shown as themselves, with their own pods.
    let mut carol = person(&c, CAROL).await;
    let w = ok(&carol.call("cluster.whoami", json!({})).await).clone();
    assert_eq!(w["you"]["role"], "admin", "{w}");
    assert_eq!(w["pods"], json!([]));
}

/// A tiny webhook receiver: each POST's JSON body, answered 200.
async fn webhook_sink() -> (String, tokio::sync::mpsc::UnboundedReceiver<Value>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/hook", l.local_addr().unwrap());
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((mut s, _)) = l.accept().await {
            let tx = tx.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    let n = s.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    let text = String::from_utf8_lossy(&buf).to_string();
                    let Some((head, body)) = text.split_once("\r\n\r\n") else {
                        continue;
                    };
                    let len = head
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .map(|v| v.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    if body.len() < len {
                        continue;
                    }
                    let _ = tx.send(serde_json::from_str(&body[..len]).unwrap());
                    let _ = s
                        .write_all(
                            b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                        )
                        .await;
                    return;
                }
            });
        }
    });
    (url, rx)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn owners_hear_when_their_agents_are_done_or_blocked() {
    let dir = tempfile::tempdir().unwrap();
    let (url, mut hooks) = webhook_sink().await;
    let file = dir.path().join("webhooks.json");
    std::fs::write(&file, json!({"alice@example.com": url}).to_string()).unwrap();
    let (c, _ts) = setup_with(
        &dir,
        3,
        |cfg| cfg.notify_webhooks_file = Some(file.clone()),
        None,
    )
    .await;
    let w = worker(&c, A_POD).await;
    let wb = worker(&c, B_POD).await;
    for p in [A_POD, B_POD] {
        until_ready(&c, p).await;
    }
    let mut alice = person(&c, ALICE).await;
    let mut bob = person(&c, BOB).await;
    let a = ok(&alice
        .call(
            "terminal.run",
            json!({"argv": ["claude"], "name": "a-task"}),
        )
        .await)["address"]
        .as_str()
        .unwrap()
        .to_string();
    ok(&bob.call("terminal.run", json!({"argv": ["claude"]})).await);
    let set = |core: &MockCore, status: &str| {
        for t in core.terminals.lock().unwrap().iter_mut() {
            t["status"] = json!({"app": "claude-code", "state": status});
        }
    };
    // Working first, so the cluster knows the session before it turns.
    set(&w.core, "working");
    set(&wb.core, "working");
    let shared = c.shared.clone();
    let status_is = |want: &'static str| {
        let s = shared.clone();
        move || {
            let s = s.clone();
            async move {
                s.registry
                    .with_pod(A_POD, |p| {
                        p.sessions.iter().any(|x| x.status.as_deref() == Some(want))
                    })
                    .filter(|b| *b)
                    .map(|_| ())
            }
        }
    };
    eventually(10, "working seen", status_is("working")).await;

    // Done: the status reaches the cluster within about a heartbeat (150 ms
    // here), not the next 20-heartbeat resync, and Alice's hook hears.
    let t = std::time::Instant::now();
    set(&w.core, "done");
    set(&wb.core, "done");
    eventually(10, "done seen", status_is("done")).await;
    let took = t.elapsed();
    eprintln!("status change reached the cluster in {took:?} (heartbeat 150 ms, resync 3 s)");
    assert!(took < std::time::Duration::from_millis(1500), "{took:?}");
    let msg = tokio::time::timeout(std::time::Duration::from_secs(5), hooks.recv())
        .await
        .expect("webhook")
        .unwrap();
    assert_eq!(msg["event"], "done", "{msg}");
    assert_eq!(msg["terminal"], a.as_str());
    assert_eq!(msg["name"], "a-task");
    assert_eq!(msg["owner"], "alice@example.com");
    assert!(msg["text"].as_str().unwrap().contains("a-task"), "{msg}");

    set(&w.core, "blocked");
    let msg = tokio::time::timeout(std::time::Duration::from_secs(5), hooks.recv())
        .await
        .expect("webhook")
        .unwrap();
    assert_eq!(msg["event"], "blocked", "{msg}");
    // Bob has no hook: nothing else arrived.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(hooks.try_recv().is_err());
}

// ---------------------------------------------------------------------------
// Toolchain variants: one StatefulSet per variant, picked per run.

const AR_POD: &str = "herdr-worker-alice-rust-0";
const CR_POD: &str = "herdr-worker-carol-rust-0";

fn variant_set(slug: &str, login: &str, variant: &str, replicas: i32) -> WorkerSet {
    WorkerSet {
        name: format!("herdr-worker-{slug}-{variant}"),
        variant: Some(variant.into()),
        ..owner_set(slug, login, replicas)
    }
}

/// Alice: default and rust sets; Bob: default only; Carol (admin): a rust
/// set, with the unowned legacy set as her default.
fn with_variants(c: &herdr_cluster::Running, alice_rust: i32) {
    c.shared.registry.set_worker_sets(vec![
        owner_set("alice", "alice@example.com", 1),
        variant_set("alice", "alice@example.com", "rust", alice_rust),
        owner_set("bob", "bob@example.com", 1),
        variant_set("carol", "carol@example.com", "rust", 1),
    ]);
    for p in [AR_POD, CR_POD] {
        leased(c, p);
    }
}

fn run_variant(argv: &str, variant: &str) -> Value {
    json!({"argv": [argv], "labels": {"herdr.dev/variant": variant}})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_variant_label_picks_the_callers_set_of_that_variant() {
    let dir = tempfile::tempdir().unwrap();
    let (c, _ts) = setup(&dir, 5).await;
    with_variants(&c, 1);
    let mut ws = Vec::new();
    for p in [A_POD, AR_POD, B_POD, CR_POD, L_POD] {
        ws.push(worker(&c, p).await);
        until_ready(&c, p).await;
    }
    let mut alice = person(&c, ALICE).await;
    let mut bob = person(&c, BOB).await;
    let mut carol = person(&c, CAROL).await;

    // No label: her default set. `rust`: her rust set. `default` says so.
    let at = |r: &Value| ok(r)["address"].as_str().unwrap().to_string();
    let a = at(&alice.call("terminal.run", json!({"argv": ["bash"]})).await);
    assert!(a.starts_with(A_POD), "{a}");
    let ar = at(&alice
        .call("terminal.run", run_variant("cargo", "rust"))
        .await);
    assert!(ar.starts_with(AR_POD), "{ar}");
    let ad = at(&alice
        .call("terminal.run", run_variant("bash", "default"))
        .await);
    assert!(ad.starts_with(A_POD), "{ad}");
    // Both sets are her own: she sees and reaches the rust session, Bob not.
    assert!(addresses(&alice.call("terminal.list", json!({})).await).contains(&ar));
    let r = bob.call("terminal.read", json!({"terminal": ar})).await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    // A pin to her rust pod is her own pool too, unless the run asked for
    // another variant.
    let r = alice
        .call("terminal.run", json!({"argv": ["bash"], "on": AR_POD}))
        .await;
    assert!(at(&r).starts_with(AR_POD), "{r}");
    let mut pinned = run_variant("bash", "default");
    pinned["on"] = json!(AR_POD);
    assert_eq!(kind(&alice.call("terminal.run", pinned).await), "forbidden");

    // A variant she has no set of: forbidden, naming hers.
    let r = alice.call("terminal.run", run_variant("go", "go")).await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    let msg = r["error"]["message"].as_str().unwrap();
    assert!(msg.contains("no go pool; ask your admin"), "{msg}");
    assert_eq!(r["error"]["data"]["variants"], json!(["default", "rust"]));
    let r = bob.call("terminal.run", run_variant("cargo", "rust")).await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    assert_eq!(r["error"]["data"]["variants"], json!(["default"]));

    // The admin's legacy set is her default variant; her rust set is hers.
    let r = carol.call("terminal.run", json!({"argv": ["bash"]})).await;
    assert!(at(&r).starts_with(L_POD), "{r}");
    let r = carol
        .call("terminal.run", run_variant("cargo", "rust"))
        .await;
    assert!(at(&r).starts_with(CR_POD), "{r}");

    // whoami lists each variant and its state.
    let w = ok(&alice.call("cluster.whoami", json!({})).await).clone();
    let vs: Vec<(String, String)> = w["variants"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| {
            (
                v["variant"].as_str().unwrap().into(),
                v["state"].as_str().unwrap().into(),
            )
        })
        .collect();
    assert_eq!(
        vs,
        [
            ("default".into(), "up".into()),
            ("rust".into(), "up".into())
        ],
        "{w}"
    );
    assert_eq!(
        w["variants"][1]["sets"][0]["set"],
        "herdr-worker-alice-rust"
    );
    let w = ok(&carol.call("cluster.whoami", json!({})).await).clone();
    assert_eq!(w["variants"][0]["sets"][0]["set"], "herdr-worker", "{w}");
    assert_eq!(w["variants"][1]["variant"], "rust", "{w}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_quota_counts_every_variant() {
    let dir = tempfile::tempdir().unwrap();
    let (c, _ts) = setup(&dir, 2).await;
    with_variants(&c, 1);
    let _wa = worker(&c, A_POD).await;
    let _war = worker(&c, AR_POD).await;
    for p in [A_POD, AR_POD] {
        until_ready(&c, p).await;
    }
    let mut alice = person(&c, ALICE).await;
    ok(&alice.call("terminal.run", json!({"argv": ["bash"]})).await);
    ok(&alice
        .call("terminal.run", run_variant("cargo", "rust"))
        .await);
    // Two live across her sets: a third is over quota in either.
    for p in [run_variant("cargo", "rust"), json!({"argv": ["bash"]})] {
        let r = alice.call("terminal.run", p).await;
        assert_eq!(kind(&r), "quota", "{r}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sub_agent_stays_on_its_parents_variant() {
    let dir = tempfile::tempdir().unwrap();
    let (c, _ts) = setup(&dir, 5).await;
    with_variants(&c, 1);
    let core = MockCore::start().await;
    let ws = tempfile::tempdir().unwrap();
    let sock = ws.path().join("run/hc.sock");
    let mut acfg = agent_config(&c.agent_addr.to_string(), AR_POD, &core, ws.path(), 0.1);
    acfg.hc_socket = Some(sock.clone());
    let _agent = tokio::spawn(herdr_agent::run(acfg));
    until_ready(&c, AR_POD).await;
    let _wa = worker(&c, A_POD).await;
    until_ready(&c, A_POD).await;

    let mut alice = person(&c, ALICE).await;
    let r = alice
        .call("terminal.run", run_variant("claude", "rust"))
        .await;
    assert_eq!(ok(&r)["address"], format!("{AR_POD}/t1"));
    core.terminals.lock().unwrap()[0]["pid"] = json!(std::process::id());

    // No label: the parent's variant (and pod), not her default set.
    let r = hc(
        &sock,
        "terminal.run",
        json!({"argv": ["cargo"], "caller": "ppid:1"}),
    )
    .await;
    let kid = ok(&r)["address"].as_str().unwrap().to_string();
    assert!(kid.starts_with(AR_POD), "{kid}");
    // A label picks another of her variants.
    let mut p = run_variant("bash", "default");
    p["caller"] = json!("ppid:1");
    let r = hc(&sock, "terminal.run", p).await;
    let other = ok(&r)["address"].as_str().unwrap().to_string();
    assert!(other.starts_with(A_POD), "{other}");
    assert_eq!(
        c.shared
            .store
            .get(&other)
            .unwrap()
            .unwrap()
            .owner
            .as_deref(),
        Some("alice@example.com")
    );
    // Not one she lacks.
    let mut p = run_variant("go", "go");
    p["caller"] = json!("ppid:1");
    assert_eq!(kind(&hc(&sock, "terminal.run", p).await), "forbidden");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_variant_set_scales_up_for_a_run_and_back_down() {
    use herdr_cluster::k8s::{self, MemScaler, Scaler};
    use std::sync::Arc;
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let scaler = Arc::new(MemScaler::new(1));
    scaler.put("herdr-worker-alice", 0);
    scaler.put("herdr-worker-alice-rust", 0);
    scaler.put("herdr-worker-bob", 0);
    scaler.put("herdr-worker-carol-rust", 0);
    let sc = scale_cfg();
    let sc2 = sc.clone();
    let (c, _ts) = setup_with(
        &dir,
        3,
        move |cfg| {
            cfg.scale = Some(sc2);
            cfg.admission_timeout = Duration::from_secs(20);
        },
        Some(scaler.clone() as Arc<dyn Scaler>),
    )
    .await;
    with_variants(&c, 0);
    let ts_addr = c.ts_addr.unwrap();

    // Her rust set is at 0: a rust run waits and that set (only) goes to 1.
    let pending = tokio::spawn(async move {
        let (mut alice, _) = Client::connect_tailnet(ts_addr, ALICE.parse().unwrap()).await;
        alice
            .call("terminal.run", run_variant("cargo", "rust"))
            .await
    });
    let s2 = scaler.clone();
    eventually(10, "alice's rust set scaled to 1", || {
        let s = s2.clone();
        async move { (s.get("herdr-worker-alice-rust") == 1).then_some(()) }
    })
    .await;
    assert_eq!(scaler.get("herdr-worker-alice"), 0);
    assert_eq!(scaler.get("herdr-worker-carol-rust"), 0);
    let war = worker(&c, AR_POD).await;
    let r = pending.await.unwrap();
    assert!(
        ok(&r)["address"].as_str().unwrap().starts_with(AR_POD),
        "{r}"
    );

    // It ends: the rust set alone goes back to 0.
    war.core.terminals.lock().unwrap()[0]["state"] = json!("finished");
    eventually(10, "the rust pod to report idle", || {
        let s = c.shared.clone();
        async move {
            s.registry
                .views()
                .iter()
                .any(|v| {
                    v.pod == AR_POD
                        && v.pending == 0
                        && v.health.as_ref().is_some_and(|h| h.active_sessions == 0)
                })
                .then_some(())
        }
    })
    .await;
    let mut idle = std::collections::HashMap::new();
    let down = k8s::scale_down_owners(&c.shared, scaler.as_ref(), &sc, &mut idle)
        .await
        .unwrap();
    assert_eq!(down, ["herdr-worker-alice-rust"]);
    assert_eq!(scaler.get("herdr-worker-alice-rust"), 0);
}

const AN_POD: &str = "herdr-worker-alice-node-03-0";

/// A node set: her default set pinned to node-03 (`herdr.dev/node`).
fn node_set(slug: &str, login: &str, node: &str, replicas: i32) -> WorkerSet {
    WorkerSet {
        name: format!("herdr-worker-{slug}-{node}"),
        node: Some(node.into()),
        ..owner_set(slug, login, replicas)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_label_picks_and_wakes_the_callers_set_on_that_node() {
    use herdr_cluster::k8s::{MemScaler, Scaler};
    use std::sync::Arc;
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let scaler = Arc::new(MemScaler::new(1));
    scaler.put("herdr-worker-alice", 1);
    scaler.put("herdr-worker-alice-node-03", 0);
    let sc = scale_cfg();
    let (c, _ts) = setup_with(
        &dir,
        3,
        move |cfg| {
            cfg.scale = Some(sc);
            cfg.admission_timeout = Duration::from_secs(20);
        },
        Some(scaler.clone() as Arc<dyn Scaler>),
    )
    .await;
    c.shared.registry.set_worker_sets(vec![
        owner_set("alice", "alice@example.com", 1),
        node_set("alice", "alice@example.com", "node-03", 0),
    ]);
    leased(&c, AN_POD);
    let _wa = worker(&c, A_POD).await;
    until_ready(&c, A_POD).await;
    let mut alice = person(&c, ALICE).await;
    let at = |r: &Value| ok(r)["address"].as_str().unwrap().to_string();

    // No label: her default set, and the node set is never woken for it.
    let a = at(&alice.call("terminal.run", json!({"argv": ["bash"]})).await);
    assert!(a.starts_with(A_POD), "{a}");
    assert_eq!(scaler.get("herdr-worker-alice-node-03"), 0);

    // whoami lists her node set, off.
    let w = ok(&alice.call("cluster.whoami", json!({})).await).clone();
    assert_eq!(w["nodes"][0]["node"], "node-03", "{w}");
    assert_eq!(w["nodes"][0]["set"], "herdr-worker-alice-node-03", "{w}");
    assert_eq!(w["nodes"][0]["state"], "off", "{w}");
    // ... and not as a variant of its own.
    assert_eq!(w["variants"].as_array().unwrap().len(), 1, "{w}");

    // A node she has no set on: forbidden, naming hers.
    let r = alice
        .call(
            "terminal.run",
            json!({"argv": ["bash"], "labels": {"herdr-cluster/node": "node-04"}}),
        )
        .await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    assert_eq!(r["error"]["data"]["nodes"], json!(["node-03"]), "{r}");

    // node-03: the run waits, that set alone goes to 1, and the run lands on its pod.
    let ts_addr = c.ts_addr.unwrap();
    let pending = tokio::spawn(async move {
        let (mut alice, _) = Client::connect_tailnet(ts_addr, ALICE.parse().unwrap()).await;
        alice
            .call(
                "terminal.run",
                json!({"argv": ["bash"], "labels": {"herdr-cluster/node": "node-03"}}),
            )
            .await
    });
    let s2 = scaler.clone();
    eventually(10, "alice's node-03 set scaled to 1", || {
        let s = s2.clone();
        async move { (s.get("herdr-worker-alice-node-03") == 1).then_some(()) }
    })
    .await;
    let _wn = worker(&c, AN_POD).await;
    let r = pending.await.unwrap();
    assert!(
        ok(&r)["address"].as_str().unwrap().starts_with(AN_POD),
        "{r}"
    );
}

/// `~/` documents are a person's own (user/<login>/...): kept by the cluster
/// itself (no pod needed), listed with doc.list, and nobody else's, admins
/// included. Users get these and no other documents.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tilde_documents_are_a_persons_own() {
    let dir = tempfile::tempdir().unwrap();
    let (c, _ts) = setup(&dir, 3).await;
    let mut alice = person(&c, ALICE).await;
    let mut bob = person(&c, BOB).await;
    let mut carol = person(&c, CAROL).await;

    for (n, v) in [("~/ice/a", json!({"x": 1})), ("~/ice/b", json!("two"))] {
        ok(&alice.call("doc.set", json!({"name": n, "value": v})).await);
    }
    let g = alice.call("doc.get", json!({"name": "~/ice/a"})).await;
    assert_eq!(ok(&g)["value"], json!({"x": 1}));
    // The same document by its full name.
    let g = alice
        .call("doc.get", json!({"name": "user/alice@example.com/ice/b"}))
        .await;
    assert_eq!(ok(&g)["value"], "two");
    let l = alice.call("doc.list", json!({"prefix": "~/ice/"})).await;
    let names: Vec<&str> = ok(&l)["docs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["~/ice/a", "~/ice/b"], "{l}");

    // Bob's ~/ is his own; Alice's are not his, nor the admin's.
    let g = bob.call("doc.get", json!({"name": "~/ice/a"})).await;
    assert_eq!(ok(&g)["value"], Value::Null);
    for who in [&mut bob, &mut carol] {
        let r = who
            .call("doc.get", json!({"name": "user/alice@example.com/ice/a"}))
            .await;
        assert_eq!(kind(&r), "forbidden", "{r}");
        let r = who
            .call("doc.list", json!({"prefix": "user/alice@example.com/"}))
            .await;
        assert_eq!(kind(&r), "forbidden", "{r}");
    }
    // An admin listing everything sees shared documents, not people's.
    ok(&carol
        .call("doc.set", json!({"name": "shared", "value": 1}))
        .await);
    let l = carol.call("doc.list", json!({})).await;
    let names: Vec<&str> = ok(&l)["docs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"shared"), "{l}");
    assert!(!names.iter().any(|n| n.starts_with("user/")), "{l}");
    // Users still get no other documents.
    let r = alice.call("doc.get", json!({"name": "shared"})).await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    // Deleting: a null value, gone from the list.
    ok(&alice
        .call("doc.set", json!({"name": "~/ice/a", "value": null}))
        .await);
    let l = alice.call("doc.list", json!({"prefix": "~/"})).await;
    assert_eq!(ok(&l)["docs"].as_array().unwrap().len(), 1, "{l}");
}

/// A second tailnet (HERDR_TS2_*, e.g. a person's own): its own tailscaled
/// says who a client is, and only HERDR_TS2_LOGINS get in, as themselves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_tailnet_lets_in_only_its_listed_logins() {
    let dir = tempfile::tempdir().unwrap();
    let ts = StubLocalApi::start(dir.path()).await;
    ts.person("100.64.0.1", "alice@example.com", CAP, Some("user"));
    let dir2 = dir.path().join("second");
    std::fs::create_dir_all(&dir2).unwrap();
    let ts2 = StubLocalApi::start(&dir2).await;
    ts2.person("100.80.0.1", "me@github", CAP, Some("admin"));
    ts2.person("100.80.0.2", "guest@github", CAP, Some("admin"));
    let mut cfg = ClusterConfig::for_tests(dir.path().join("state.redb"));
    cfg.client_auth = ClientAuthMode::Tailscale;
    cfg.ts_listen = Some("127.0.0.1:0".into());
    cfg.ts_socket = ts.path.clone();
    cfg.ts_capability = CAP.into();
    cfg.ts2 = Some(herdr_cluster::config::SecondTailnet {
        listen: "127.0.0.1:0".into(),
        socket: ts2.path.clone(),
        capability: CAP.into(),
        logins: vec!["me@github".into()],
    });
    let c = herdr_cluster::start(cfg, None).await.unwrap();
    let ts2_addr = c.ts2_addr.expect("second tailnet listener");

    // The listed login, as itself (and its own role there).
    let (mut me, h) = Client::connect_tailnet(ts2_addr, "100.80.0.1:5000".parse().unwrap()).await;
    assert!(h.get("result").is_some(), "{h}");
    let w = me.call("cluster.whoami", json!({})).await;
    assert_eq!(ok(&w)["you"]["login"], "me@github", "{w}");
    assert_eq!(ok(&w)["you"]["role"], "admin", "{w}");

    // Another core to its people: its own id, its own shared documents
    // (the app's layout), the person's own ~/ ones unchanged.
    let (mut first, h1) =
        Client::connect_tailnet(c.ts_addr.unwrap(), "100.64.0.1:5001".parse().unwrap()).await;
    let id1 = h1["result"]["core"]["id"].as_str().unwrap().to_string();
    let (_m2, h2) = Client::connect_tailnet(ts2_addr, "100.80.0.1:5001".parse().unwrap()).await;
    let id2 = h2["result"]["core"]["id"].as_str().unwrap().to_string();
    assert_ne!(id1, id2, "the second tailnet must look like another core");
    assert_eq!(
        id2,
        id1.chars().rev().collect::<String>(),
        "and the same one every time"
    );
    ok(&me
        .call(
            "doc.set",
            json!({"name": "herdr-app", "value": {"who": "personal"}}),
        )
        .await);
    let g = me.call("doc.get", json!({"name": "herdr-app"})).await;
    assert_eq!(ok(&g)["value"], json!({"who": "personal"}));
    let l = me.call("doc.list", json!({"prefix": "herdr-"})).await;
    assert_eq!(ok(&l)["docs"][0]["name"], "herdr-app", "{l}");
    // Alice (a user on the first) gets no shared documents at all; the
    // operator socket sees the second tailnet's copy apart from its own.
    let r = first.call("doc.get", json!({"name": "herdr-app"})).await;
    assert_eq!(kind(&r), "forbidden", "{r}");
    assert_eq!(
        c.shared.store.doc_get("tailnet2/herdr-app").unwrap().0,
        json!({"who": "personal"})
    );
    assert_eq!(c.shared.store.doc_get("herdr-app").unwrap().0, Value::Null);

    // Someone else on that tailnet, even with the grant: refused.
    let (_g, h) = Client::connect_tailnet(ts2_addr, "100.80.0.2:5000".parse().unwrap()).await;
    assert!(
        h["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("HERDR_TS2_LOGINS"),
        "{h}"
    );
    // The first tailnet is unchanged: its own people, by its own tailscaled.
    let (_a, h) =
        Client::connect_tailnet(c.ts_addr.unwrap(), "100.64.0.1:5000".parse().unwrap()).await;
    assert!(h.get("result").is_some(), "{h}");
    let (_x, h) =
        Client::connect_tailnet(c.ts_addr.unwrap(), "100.80.0.1:5000".parse().unwrap()).await;
    assert!(
        h.get("error").is_some(),
        "the second tailnet's address is nobody on the first: {h}"
    );
}
