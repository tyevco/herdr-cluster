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
    // A qualified address still reaches the other pod.
    let r = hc(&w0.sock, "terminal.get", json!({"terminal": "w1/t1"})).await;
    assert_eq!(ok(&r)["address"], "w1/t1");

    // The listing is cluster-wide.
    let r = hc(
        &w0.sock,
        "terminal.list",
        json!({"all": false, "labels": {}}),
    )
    .await;
    let addrs: Vec<&str> = ok(&r)["terminals"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["address"].as_str())
        .collect();
    assert!(
        addrs.contains(&"w0/t1") && addrs.contains(&"w1/t1"),
        "{addrs:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_pod_spills_to_the_scheduler_without_its_caller() {
    let dir = tempfile::tempdir().unwrap();
    let c = cluster(&dir).await;
    // w0 is over the memory ceiling, so it takes no new work.
    let w0 = worker(&c, "w0", 0.95).await;
    let w1 = worker(&c, "w1", 0.1).await;
    until_ready(&c, &["w0", "w1"]).await;

    let r = hc(&w0.sock, "terminal.run", run_params("kid")).await;
    assert_eq!(ok(&r)["address"], "w1/t1");
    assert!(w0.core.terminals.lock().unwrap().is_empty());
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

    // Nobody named: no variable, so no co-author.
    let r = client
        .call("terminal.run", json!({"argv": ["claude"]}))
        .await;
    let t3 = w0.core.terminals.lock().unwrap()[2].clone();
    assert!(
        ok(&r).is_object() && t3["env"].get("HERDR_STARTED_BY").is_none(),
        "{t3}"
    );
}
