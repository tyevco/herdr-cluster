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
