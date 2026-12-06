//! Round trips to a worker across a slow link: a delay relay between the
//! agent and the cluster stands in for a cross-node hop.

mod common;

use std::time::{Duration, Instant};

use common::*;
use herdr_cluster::ClusterConfig;
use serde_json::{json, Value};

/// One-way delay of the agent link (a 2*ONE_WAY round trip).
const ONE_WAY: Duration = Duration::from_millis(25);
const SAMPLES: usize = 15;

struct Slow {
    c: herdr_cluster::Running,
    core: MockCore,
    _ws: tempfile::TempDir,
    _dir: tempfile::TempDir,
}

async fn slow_worker() -> Slow {
    let dir = tempfile::tempdir().unwrap();
    let cfg = ClusterConfig::for_tests(dir.path().join("state.redb"));
    let c = herdr_cluster::start(cfg, None).await.unwrap();
    let core = MockCore::start().await;
    let ws = tempfile::tempdir().unwrap();
    let relay = delay_proxy(c.agent_addr.to_string(), ONE_WAY).await;
    let cfg = agent_config(&relay, "herdr-worker-0", &core, ws.path(), 0.1);
    tokio::spawn(herdr_agent::run(cfg));
    let shared = c.shared.clone();
    eventually(10, "worker ready", || {
        let shared = shared.clone();
        async move {
            shared
                .registry
                .with_pod("herdr-worker-0", |p| p.health.is_some())
                .filter(|ok| *ok)
        }
    })
    .await;
    Slow {
        c,
        core,
        _ws: ws,
        _dir: dir,
    }
}

async fn time_calls(cl: &mut Client, method: &str, params: Value) -> Duration {
    let mut samples = Vec::new();
    for _ in 0..SAMPLES {
        let t = Instant::now();
        let v = cl.call(method, params.clone()).await;
        assert!(v.get("error").is_none(), "{v}");
        samples.push(t.elapsed());
    }
    p50(&mut samples)
}

/// A call the cluster forwards to a worker costs one round trip on the
/// worker link: `hello` and the request travel together.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forwarded_calls_cost_one_round_trip() {
    let s = slow_worker().await;
    s.core.terminals.lock().unwrap().push(json!({
        "address": "t1", "argv": ["bash"], "cwd": "/w", "state": "live",
        "created_ms": 1, "labels": {}, "exit_code": null,
    }));
    let mut cl = Client::connect(s.c.client_addr.unwrap()).await;
    let rtt = ONE_WAY * 2;
    let get = time_calls(
        &mut cl,
        "terminal.get",
        json!({"terminal": "herdr-worker-0/t1"}),
    )
    .await;
    let read = time_calls(
        &mut cl,
        "terminal.read",
        json!({"terminal": "herdr-worker-0/t1"}),
    )
    .await;
    eprintln!("link rtt {rtt:?}: terminal.get p50 {get:?}, terminal.read p50 {read:?}");
    for (m, d) in [("terminal.get", get), ("terminal.read", read)] {
        assert!(
            d < rtt * 8 / 5,
            "{m} p50 {d:?} on a {rtt:?} link: more than one round trip"
        );
    }
}

/// Calls reuse idle line clients: no new stream, no new core connection,
/// no `hello` per call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_reuse_pooled_line_clients() {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let cfg = ClusterConfig::for_tests(dir.path().join("state.redb"));
    let c = herdr_cluster::start(cfg, None).await.unwrap();
    let core = MockCore::start().await;
    core.terminals.lock().unwrap().push(json!({
        "address": "t1", "argv": ["bash"], "cwd": "/w", "state": "live",
        "created_ms": 1, "labels": {}, "exit_code": null,
    }));
    let ws = tempfile::tempdir().unwrap();
    let cfg = agent_config(
        &c.agent_addr.to_string(),
        "herdr-worker-0",
        &core,
        ws.path(),
        0.1,
    );
    tokio::spawn(herdr_agent::run(cfg));
    let shared = c.shared.clone();
    eventually(10, "worker ready", || {
        let shared = shared.clone();
        async move {
            shared
                .registry
                .with_pod("herdr-worker-0", |p| p.health.is_some())
                .filter(|ok| *ok)
        }
    })
    .await;
    let mut cl = Client::connect(c.client_addr.unwrap()).await;
    let get = json!({"terminal": "herdr-worker-0/t1"});
    cl.call("terminal.get", get.clone()).await;
    let before = core.conns.load(Ordering::SeqCst);
    let mut samples = Vec::new();
    for _ in 0..200 {
        let t = Instant::now();
        let v = cl.call("terminal.get", get.clone()).await;
        assert!(v.get("error").is_none(), "{v}");
        samples.push(t.elapsed());
    }
    let after = core.conns.load(Ordering::SeqCst);
    eprintln!("local terminal.get p50 {:?}", p50(&mut samples));
    // The agent's own poller may open one; calls open none.
    assert!(
        after - before <= 1,
        "{} new core connections for 200 calls",
        after - before
    );
    assert!(c.shared.lines.idle_count("herdr-worker-0") >= 1);

    // A core that hangs up after each answer: broken idle clients are
    // dropped (or retried on a fresh one), never handed a call twice.
    core.hangup.store(true, Ordering::SeqCst);
    for _ in 0..5 {
        let v = cl.call("terminal.get", get.clone()).await;
        assert!(v.get("error").is_none(), "{v}");
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

/// `terminal.list` answers from the lists the agents report, without asking
/// the pods, yet never misses what a call through the cluster just changed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn terminal_list_answers_from_the_agents_reports() {
    use std::sync::atomic::Ordering;
    let s = slow_worker().await;
    let mut cl = Client::connect(s.c.client_addr.unwrap()).await;
    let shared = s.c.shared.clone();

    // A run through the cluster shows at once (the pod is asked while its
    // report predates the run).
    let r = cl
        .call(
            "terminal.run",
            json!({"argv": ["bash"], "on": "herdr-worker-0"}),
        )
        .await;
    let addr = r["result"]["address"].as_str().unwrap().to_string();
    let v = cl.call("terminal.list", json!({})).await;
    assert!(
        v["result"]["terminals"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["address"] == addr.as_str()),
        "{v}"
    );

    // Once a report covers it, listing asks no pod.
    eventually(10, "a fresh report", || {
        let shared = shared.clone();
        async move { shared.registry.cached_terminals("herdr-worker-0") }
    })
    .await;
    let before = s.core.client_lists.load(Ordering::SeqCst);
    let mut cached = Vec::new();
    for _ in 0..SAMPLES {
        let t = Instant::now();
        let v = cl.call("terminal.list", json!({})).await;
        cached.push(t.elapsed());
        assert_eq!(v["result"]["terminals"][0]["address"], addr.as_str(), "{v}");
        assert_eq!(v["result"]["machines"][0]["state"], "connected");
    }
    assert_eq!(
        s.core.client_lists.load(Ordering::SeqCst),
        before,
        "no pod asked"
    );

    // Something the cluster did not do (the core alone) shows within a
    // heartbeat or so.
    s.core.terminals.lock().unwrap().push(json!({
        "address": "t99", "argv": ["sh"], "cwd": "/", "state": "live",
        "created_ms": 2, "labels": {"k": "v"}, "exit_code": null,
    }));
    let end = Instant::now() + Duration::from_secs(5);
    loop {
        let v = cl
            .call("terminal.list", json!({"labels": {"k": "v"}}))
            .await;
        if v["result"]["terminals"].as_array().unwrap().len() == 1 {
            break;
        }
        assert!(Instant::now() < end, "the core's own change never showed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Requests the cache cannot answer go to the pod.
    let before = s.core.client_lists.load(Ordering::SeqCst);
    cl.call("terminal.list", json!({"unknown": 1})).await;
    assert_eq!(s.core.client_lists.load(Ordering::SeqCst), before + 1);

    let mut fanned = Vec::new();
    for _ in 0..SAMPLES {
        let t = Instant::now();
        cl.call("terminal.list", json!({"unknown": 1})).await;
        fanned.push(t.elapsed());
    }
    eprintln!(
        "link rtt {:?}: terminal.list p50 asking the pod {:?}, from reports {:?}",
        ONE_WAY * 2,
        p50(&mut fanned),
        p50(&mut cached)
    );
}

/// `events.subscribe` opens every pod's subscription at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscribing_waits_for_the_slowest_pod_not_the_sum() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = ClusterConfig::for_tests(dir.path().join("state.redb"));
    let c = herdr_cluster::start(cfg, None).await.unwrap();
    let mut keep = Vec::new();
    let pods = [
        "herdr-worker-0",
        "herdr-worker-1",
        "herdr-worker-2",
        "herdr-worker-3",
    ];
    for pod in pods {
        let core = MockCore::start().await;
        let ws = tempfile::tempdir().unwrap();
        let relay = delay_proxy(c.agent_addr.to_string(), ONE_WAY).await;
        tokio::spawn(herdr_agent::run(agent_config(
            &relay,
            pod,
            &core,
            ws.path(),
            0.1,
        )));
        keep.push((core, ws));
    }
    let shared = c.shared.clone();
    eventually(10, "workers ready", || {
        let shared = shared.clone();
        async move {
            pods.iter()
                .all(|p| shared.registry.with_pod(p, |e| e.health.is_some()) == Some(true))
                .then_some(())
        }
    })
    .await;
    let mut samples = Vec::new();
    for _ in 0..5 {
        let mut cl = Client::connect(c.client_addr.unwrap()).await;
        let t = Instant::now();
        let v = cl.call("events.subscribe", json!({})).await;
        samples.push(t.elapsed());
        assert!(v.get("error").is_none(), "{v}");
    }
    let rtt = ONE_WAY * 2;
    let d = p50(&mut samples);
    eprintln!(
        "link rtt {rtt:?}: events.subscribe over {} pods p50 {d:?}",
        pods.len()
    );
    assert!(
        d < rtt * 2,
        "subscribe p50 {d:?}: pods asked one after another"
    );
}
