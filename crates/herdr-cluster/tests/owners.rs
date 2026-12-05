//! Tailnet users own their sessions: A cannot see or touch B's, started-by is
//! who they are, quotas and the admission switch hold; admins see everything.
#![cfg(unix)]

mod common;

use common::*;
use herdr_cluster::identity::ClientAuthMode;
use herdr_cluster::ClusterConfig;
use serde_json::{json, Value};

const CAP: &str = "example.com/cap/herdr";
const ALICE: &str = "100.64.0.1:40001";
const BOB: &str = "100.64.0.2:40002";
const CAROL: &str = "100.64.0.3:40003";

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
    let ts = StubLocalApi::start(dir.path()).await;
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
    (herdr_cluster::start(cfg, None).await.unwrap(), ts)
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
    let w = worker(&c, "w0").await;
    until_ready(&c, "w0").await;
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

    // Each sees only their own.
    assert_eq!(
        addresses(&alice.call("terminal.list", json!({})).await),
        std::slice::from_ref(&a)
    );
    assert_eq!(
        addresses(&bob.call("terminal.list", json!({})).await),
        std::slice::from_ref(&b)
    );
    // An admin sees both.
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
        ("machine.exec", json!({"on": "w0", "line": "id"})),
        ("file.read", json!({"on": "w0", "path": "/etc/passwd"})),
        ("doc.get", json!({"name": "x"})),
        ("doc.set", json!({"name": "x", "value": 1})),
        ("cluster.admission", json!({"open": false})),
        ("server.stop", json!({})),
    ] {
        let r = alice.call(m, p).await;
        assert_eq!(kind(&r), "forbidden", "{m}: {r}");
    }
    let r = carol
        .call("machine.exec", json!({"on": "w0", "line": "id"}))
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
    let text = serde_json::to_string(&lines).unwrap();
    assert!(
        !text.contains("Mallory") && !text.contains("claude"),
        "{text}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quotas_and_the_admission_switch() {
    let dir = tempfile::tempdir().unwrap();
    let (c, _ts) = setup(&dir, 2).await;
    let w = worker(&c, "w0").await;
    until_ready(&c, "w0").await;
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
    // It survives a restart (kept in the store).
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
    let mut acfg = agent_config(&c.agent_addr.to_string(), "w0", &core, ws.path(), 0.1);
    acfg.hc_socket = Some(sock.clone());
    let _agent = tokio::spawn(herdr_agent::run(acfg));
    until_ready(&c, "w0").await;

    let mut alice = person(&c, ALICE).await;
    let mut bob = person(&c, BOB).await;
    let r = alice
        .call("terminal.run", json!({"argv": ["claude"], "name": "orch"}))
        .await;
    assert_eq!(ok(&r)["address"], "w0/t1");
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
