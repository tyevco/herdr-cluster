//! `hc` inside a worker pod, through herdr-agent's cluster socket: requests
//! are shaped like the ones hc 0.1.23 sends from a terminal (no `hello`,
//! `caller: "ppid:N"`).
#![cfg(unix)]

mod common;

use std::path::{Path, PathBuf};

use common::*;
use herdr_cluster::ClusterConfig;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

struct Worker {
    core: MockCore,
    sock: PathBuf,
    _task: tokio::task::JoinHandle<anyhow::Result<()>>,
    _ws: tempfile::TempDir,
}

async fn worker(cluster: &herdr_cluster::Running, pod: &str, mem_ratio: f64) -> Worker {
    let core = MockCore::start().await;
    let ws = tempfile::tempdir().unwrap();
    let sock = ws.path().join("run/hc.sock");
    let mut cfg = agent_config(
        &cluster.agent_addr.to_string(),
        pod,
        &core,
        ws.path(),
        mem_ratio,
    );
    cfg.hc_socket = Some(sock.clone());
    let task = tokio::spawn(herdr_agent::run(cfg));
    Worker {
        core,
        sock,
        _task: task,
        _ws: ws,
    }
}

async fn until_ready(cluster: &herdr_cluster::Running, pods: &[&str]) {
    let shared = cluster.shared.clone();
    let pods: Vec<String> = pods.iter().map(|p| p.to_string()).collect();
    eventually(10, "workers ready", || {
        let shared = shared.clone();
        let pods = pods.clone();
        async move {
            pods.iter()
                .all(|p| {
                    shared
                        .registry
                        .with_pod(p, |e| e.health.is_some())
                        .unwrap_or(false)
                })
                .then_some(())
        }
    })
    .await;
}

/// One request the way hc sends it: a line, no hello, one line back.
async fn hc(sock: &Path, method: &str, params: Value) -> Value {
    let mut s = eventually(10, "hc socket", || async {
        tokio::net::UnixStream::connect(sock).await.ok()
    })
    .await;
    let req = json!({"id": 1, "jsonrpc": "2.0", "method": method, "params": params});
    s.write_all(format!("{req}\n").as_bytes()).await.unwrap();
    let mut line = String::new();
    BufReader::new(s).read_line(&mut line).await.unwrap();
    serde_json::from_str(&line).unwrap_or_else(|e| panic!("bad reply {line:?}: {e}"))
}

fn ok(v: &Value) -> &Value {
    assert!(v.get("error").is_none(), "unexpected error: {v}");
    &v["result"]
}

fn run_params(name: &str) -> Value {
    json!({"argv": ["claude"], "caller": "ppid:4242", "cwd": "/workspace/app", "name": name,
           "die_with_parent": true, "env": {}, "labels": {}, "parent": null})
}

async fn cluster(dir: &tempfile::TempDir) -> herdr_cluster::Running {
    herdr_cluster::start(
        ClusterConfig::for_tests(dir.path().join("state.redb")),
        None,
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runs_stay_on_their_pod_and_bare_names_mean_this_pod() {
    let dir = tempfile::tempdir().unwrap();
    let c = cluster(&dir).await;
    let w0 = worker(&c, "w0", 0.2).await;
    let w1 = worker(&c, "w1", 0.1).await;
    until_ready(&c, &["w0", "w1"]).await;

    // w1 is emptier, so the scheduler alone would pick it; give it a t1 too.
    let mut client = Client::connect(c.client_addr.unwrap()).await;
    ok(&client
        .call("terminal.run", json!({"argv": ["bash"], "on": "w1"}))
        .await);

    // The "terminal" this test's hc calls come from: w0's t1 runs as this
    // process, so the agent finds it by walking up from the client's pid.
    w0.core.terminals.lock().unwrap().push(json!({
        "address": "t1", "name": "orch", "argv": ["claude"], "cwd": "/workspace/app",
        "state": "live", "pid": std::process::id(), "parent": null,
    }));

    // From inside w0, a run with no `on` stays on w0, and its caller (hc's
    // `ppid:N`) arrives as the terminal it came from.
    let r = hc(&w0.sock, "terminal.run", run_params("kid")).await;
    assert_eq!(ok(&r)["address"], "w0/t2");
    let t = w0.core.terminals.lock().unwrap()[1].clone();
    assert_eq!(t["parent"], "t1");
    assert_eq!(w1.core.terminals.lock().unwrap().len(), 1);

    // A bare `t1` from w0 means w0's t1, not w1's.
    let r = hc(&w0.sock, "terminal.get", json!({"terminal": "t1"})).await;
    assert_eq!(ok(&r)["address"], "w0/t1");
    assert_eq!(ok(&r)["name"], "orch");
    // So does a name.
    let r = hc(
        &w0.sock,
        "terminal.read",
        json!({"terminal": "kid", "caller": "ppid:4242"}),
    )
    .await;
    assert_eq!(ok(&r)["text"], "screen of t2");
    // w1's t1 is not this session's: a qualified address does not reach it.
    let r = hc(&w0.sock, "terminal.get", json!({"terminal": "w1/t1"})).await;
    assert_eq!(r["error"]["data"]["kind"], "forbidden", "{r}");

    // The listing shows this session's own run tree.
    let r = hc(
        &w0.sock,
        "terminal.list",
        json!({"all": false, "labels": {}}),
    )
    .await;
    assert_eq!(addresses(&r), ["w0/t1", "w0/t2"]);
}

fn addresses(r: &Value) -> Vec<String> {
    let mut a: Vec<String> = ok(r)["terminals"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["address"].as_str().map(String::from))
        .collect();
    a.sort();
    a
}

/// The terminal this test's hc calls come from: `pod`'s `addr` runs as
/// this process, so the agent finds it by walking up from the client's pid.
fn caller_here(core: &MockCore, addr: &str, name: &str) {
    core.terminals.lock().unwrap().push(json!({
        "address": addr, "name": name, "argv": ["claude"], "cwd": "/workspace/app",
        "state": "live", "pid": std::process::id(), "parent": null, "created_ms": 1,
    }));
}

/// In-pod `hc` reaches its own run tree and nothing else: not another
/// session's terminals (on this pod or another), not other pods' machines,
/// not the cluster's documents. The children it starts, wherever they land,
/// stay reachable, also after the cluster restarts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_pod_hc_reaches_only_its_own_run_tree() {
    let dir = tempfile::tempdir().unwrap();
    let c = cluster(&dir).await;
    let w0 = worker(&c, "w0", 0.2).await;
    let _w1 = worker(&c, "w1", 0.1).await;
    until_ready(&c, &["w0", "w1"]).await;

    // Someone else's work: a laptop runs w1/t1 and w0/t1.
    let mut laptop = Client::connect(c.client_addr.unwrap()).await;
    ok(&laptop
        .call(
            "terminal.run",
            json!({"argv": ["bash"], "on": "w1", "name": "secret"}),
        )
        .await);
    ok(&laptop
        .call(
            "terminal.run",
            json!({"argv": ["bash"], "on": "w0", "name": "neighbour"}),
        )
        .await);
    // This session is w0/t2.
    caller_here(&w0.core, "t2", "orch");

    // Its child spills to w1 (pinned), and that child's child is in the tree too.
    let r = hc(
        &w0.sock,
        "terminal.run",
        json!({"argv": ["claude"], "caller": "ppid:1", "on": "w1", "name": "kid"}),
    )
    .await;
    assert_eq!(ok(&r)["address"], "w1/t2");

    // Reaches itself and its child, by address or name.
    for t in ["t2", "orch", "w1/t2", "kid"] {
        let r = hc(&w0.sock, "terminal.read", json!({"terminal": t})).await;
        assert!(r.get("result").is_some(), "{t}: {r}");
    }
    // Not the neighbours, however named; caller cannot be forged either.
    for (method, params) in [
        ("terminal.read", json!({"terminal": "w1/t1"})),
        ("terminal.read", json!({"terminal": "secret"})),
        (
            "terminal.send",
            json!({"terminal": "neighbour", "text": "rm -rf /"}),
        ),
        (
            "terminal.keys",
            json!({"terminal": "w0/t1", "keys": ["C-c"]}),
        ),
        ("terminal.kill", json!({"terminal": "t1"})),
        (
            "terminal.read",
            json!({"terminal": "w1/t1", "caller": "w1/t1"}),
        ),
        ("terminal.run", json!({"argv": ["x"], "parent": "w1/t1"})),
        ("events.subscribe", json!({"terminal": "w1/t1"})),
        ("cluster.resume", json!({"terminal": "w1/t1"})),
        ("cluster.status", json!({})),
        ("machine.exec", json!({"argv": ["id"], "on": "w1"})),
        ("file.read", json!({"path": "/etc/passwd", "on": "w1"})),
        ("doc.set", json!({"name": "ui", "value": 1})),
        ("doc.get", json!({"name": "ui"})),
    ] {
        let r = hc(&w0.sock, method, params.clone()).await;
        assert_eq!(
            r["error"]["data"]["kind"], "forbidden",
            "{method} {params}: {r}"
        );
    }
    // Its own pod's machine is fine (it has a shell there), `on` or not.
    let r = hc(&w0.sock, "machine.exec", json!({"argv": ["id"]})).await;
    assert_eq!(ok(&r)["code"], 0);
    let r = hc(
        &w0.sock,
        "machine.exec",
        json!({"argv": ["id"], "on": "w0"}),
    )
    .await;
    assert_eq!(ok(&r)["code"], 0);

    // The listing is its tree; the laptop still sees everything.
    let r = hc(&w0.sock, "terminal.list", json!({})).await;
    assert_eq!(addresses(&r), ["w0/t2", "w1/t2"]);
    let r = laptop.call("terminal.list", json!({})).await;
    assert_eq!(addresses(&r), ["w0/t1", "w0/t2", "w1/t1", "w1/t2"]);

    // The lineage is in the WAL (redb), so it outlives a cluster restart.
    let s = &c.shared.store;
    assert_eq!(
        s.get("w1/t2").unwrap().unwrap().parent.as_deref(),
        Some("w0/t2")
    );
    assert!(!s.in_tree("w0/t2", "w1/t1").unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_pod_spills_to_the_scheduler_without_its_caller() {
    let dir = tempfile::tempdir().unwrap();
    let c = cluster(&dir).await;
    // w0 is over the memory ceiling, so it takes no new work.
    let w0 = worker(&c, "w0", 0.95).await;
    let w1 = worker(&c, "w1", 0.1).await;
    until_ready(&c, &["w0", "w1"]).await;
    caller_here(&w0.core, "t1", "orch");

    let r = hc(&w0.sock, "terminal.run", run_params("kid")).await;
    assert_eq!(ok(&r)["address"], "w1/t1");
    assert_eq!(w0.core.terminals.lock().unwrap().len(), 1);
    // w0's caller means nothing on w1: the child starts without a parent.
    let t = w1.core.terminals.lock().unwrap()[0].clone();
    assert_eq!(t["parent"], Value::Null);
}

/// `started-by` on a run reaches the session's environment, and sub-agents
/// an agent starts from inside the pod inherit it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn started_by_reaches_the_session_and_its_sub_agents() {
    let dir = tempfile::tempdir().unwrap();
    let c = cluster(&dir).await;
    let w0 = worker(&c, "w0", 0.2).await;
    until_ready(&c, &["w0"]).await;
    let who = "Ty Coles <ty@example.com>";

    // From a laptop: the label becomes HERDR_STARTED_BY.
    let mut client = Client::connect(c.client_addr.unwrap()).await;
    let r = client
        .call(
            "terminal.run",
            json!({"argv": ["claude"], "labels": {"started-by": who}}),
        )
        .await;
    assert_eq!(ok(&r)["address"], "w0/t1");
    let t1 = w0.core.terminals.lock().unwrap()[0].clone();
    assert_eq!(t1["env"]["HERDR_STARTED_BY"], who);

    // That agent (w0's t1, running as this process) starts a sub-agent with
    // no label: it inherits the label and the environment variable.
    w0.core.terminals.lock().unwrap()[0]["pid"] = json!(std::process::id());
    let r = hc(&w0.sock, "terminal.run", run_params("sub")).await;
    assert_eq!(ok(&r)["address"], "w0/t2");
    let t2 = w0.core.terminals.lock().unwrap()[1].clone();
    assert_eq!(t2["labels"]["started-by"], who);
    assert_eq!(t2["env"]["HERDR_STARTED_BY"], who);

    // A sub-agent cannot name someone else: the label and variable it sends
    // are replaced by its caller's.
    let mut forged = run_params("forged");
    forged["labels"] = json!({"started-by": "Mallory <m@evil.example>"});
    forged["env"] = json!({"HERDR_STARTED_BY": "Mallory <m@evil.example>"});
    let r = hc(&w0.sock, "terminal.run", forged).await;
    assert_eq!(ok(&r)["address"], "w0/t3");
    let t = w0.core.terminals.lock().unwrap()[2].clone();
    assert_eq!(t["labels"]["started-by"], who);
    assert_eq!(t["env"]["HERDR_STARTED_BY"], who);

    // A label that is not `Name <email>` on one line is refused.
    let r = client
        .call(
            "terminal.run",
            json!({"argv": ["claude"], "labels": {"started-by": "Ty\nCo-authored-by: X <x@y.z>"}}),
        )
        .await;
    assert_eq!(r["error"]["data"]["kind"], "usage", "{r}");

    // Nobody named: no variable, so no co-author.
    let r = client
        .call("terminal.run", json!({"argv": ["claude"]}))
        .await;
    let t3 = w0.core.terminals.lock().unwrap()[3].clone();
    assert!(
        ok(&r).is_object() && t3["env"].get("HERDR_STARTED_BY").is_none(),
        "{t3}"
    );
}
