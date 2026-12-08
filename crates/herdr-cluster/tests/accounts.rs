//! cluster-swap's account annotations steer placement: a pod waiting for a
//! Claude account takes no runs, and the cluster does not scale up for them.

mod common;

use std::collections::BTreeMap;
use std::time::Duration;

use common::*;
use herdr_cluster::k8s::{account_state, scale_up, MemScaler, ScaleConfig, Scaler};
use herdr_cluster::registry::AccountState;
use herdr_cluster::ClusterConfig;
use serde_json::{json, Value};

struct Worker {
    _core: MockCore,
    _task: tokio::task::JoinHandle<anyhow::Result<()>>,
    _ws: tempfile::TempDir,
}

async fn worker(cluster: &herdr_cluster::Running, pod: &str) -> Worker {
    let core = MockCore::start().await;
    let ws = tempfile::tempdir().unwrap();
    let cfg = agent_config(&cluster.agent_addr.to_string(), pod, &core, ws.path(), 0.1);
    let task = tokio::spawn(herdr_agent::run(cfg));
    Worker {
        _core: core,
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

fn unhealthy() -> Option<AccountState> {
    Some(AccountState {
        healthy: false,
        account: None,
    })
}

fn healthy(slot: &str) -> Option<AccountState> {
    Some(AccountState {
        healthy: true,
        account: Some(slot.into()),
    })
}

fn address(v: &Value) -> &str {
    assert!(v.get("error").is_none(), "unexpected error: {v}");
    v["result"]["address"].as_str().unwrap()
}

#[test]
fn reads_cluster_swaps_annotations() {
    let mut a = BTreeMap::new();
    assert_eq!(account_state(&a), None);
    a.insert(
        "cluster-swap.dev/account-healthy".to_string(),
        "true".to_string(),
    );
    a.insert(
        "cluster-swap.dev/active-account".to_string(),
        "acct-primary-1".to_string(),
    );
    assert_eq!(account_state(&a), healthy("acct-primary-1"));
    a.insert(
        "cluster-swap.dev/account-healthy".to_string(),
        "false".to_string(),
    );
    a.remove("cluster-swap.dev/active-account");
    assert_eq!(account_state(&a), unhealthy());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runs_avoid_pods_without_an_account_and_wait_for_one() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = ClusterConfig::for_tests(dir.path().join("state.redb"));
    cfg.admission_timeout = Duration::from_secs(10);
    let c = herdr_cluster::start(cfg, None).await.unwrap();
    let _w0 = worker(&c, "herdr-worker-0").await;
    let _w1 = worker(&c, "herdr-worker-1").await;
    until_ready(&c, &["herdr-worker-0", "herdr-worker-1"]).await;
    let reg = c.shared.registry.clone();
    let mut client = Client::connect(c.client_addr.unwrap()).await;

    // Unannotated pods are fine; an unhealthy one is skipped.
    reg.set_account("herdr-worker-0", unhealthy());
    reg.set_account("herdr-worker-1", healthy("acct-1"));
    for _ in 0..3 {
        let r = client
            .call("terminal.run", json!({"argv": ["claude"]}))
            .await;
        assert!(address(&r).starts_with("herdr-worker-1/"), "{r}");
    }

    // An explicit pin still goes where it is told.
    let r = client
        .call(
            "terminal.run",
            json!({"argv": ["bash"], "on": "herdr-worker-0"}),
        )
        .await;
    assert!(address(&r).starts_with("herdr-worker-0/"));

    // With no pod holding an account, a run waits; it goes as soon as one
    // gets an account.
    reg.set_account("herdr-worker-1", unhealthy());
    let addr = c.client_addr.unwrap();
    let waiting = tokio::spawn(async move {
        let mut c2 = Client::connect(addr).await;
        c2.call("terminal.run", json!({"argv": ["claude"]})).await
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!waiting.is_finished(), "run should be queued");
    assert_eq!(c.shared.admission.queued(), 1);
    reg.set_account("herdr-worker-0", healthy("acct-2"));
    let r = tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .unwrap()
        .unwrap();
    assert!(address(&r).starts_with("herdr-worker-0/"), "{r}");

    // cluster.status shows each pod's account.
    let st = client.call("cluster.status", json!({})).await;
    let pods = st["result"]["pods"].as_array().unwrap();
    let w0 = pods.iter().find(|p| p["pod"] == "herdr-worker-0").unwrap();
    assert_eq!(w0["account"], json!({"healthy": true, "slot": "acct-2"}));
}

#[tokio::test]
async fn no_scale_up_while_pods_wait_for_accounts() {
    let dir = tempfile::tempdir().unwrap();
    let c = herdr_cluster::start(
        ClusterConfig::for_tests(dir.path().join("state.redb")),
        None,
    )
    .await
    .unwrap();
    let scaler = MemScaler::new(1);
    let cfg = ScaleConfig {
        namespace: "herdr".into(),
        statefulset: "herdr-worker".into(),
        min_replicas: 1,
        max_replicas: 3,
        cooldown: Duration::from_secs(30),
        scale_down_every: Duration::from_secs(3600),
        scale_down_mem: 0.35,
        drain_grace: Duration::from_millis(200),
        owner_idle: Duration::from_secs(900),
    };

    c.shared.registry.set_account("herdr-worker-0", unhealthy());
    let mut last = None;
    assert!(!scale_up(&c.shared, &scaler, &cfg, &mut last).await.unwrap());
    assert_eq!(scaler.replicas("herdr-worker").await.unwrap(), 1);

    // Once the pod has an account, queued runs mean real demand again.
    c.shared
        .registry
        .set_account("herdr-worker-0", healthy("acct-1"));
    assert!(scale_up(&c.shared, &scaler, &cfg, &mut last).await.unwrap());
    assert_eq!(scaler.replicas("herdr-worker").await.unwrap(), 2);
}

#[tokio::test]
async fn no_scale_up_without_a_free_worker_slot() {
    let dir = tempfile::tempdir().unwrap();
    let c = herdr_cluster::start(
        ClusterConfig::for_tests(dir.path().join("state.redb")),
        None,
    )
    .await
    .unwrap();
    let scaler = MemScaler::new(1);
    let cfg = ScaleConfig {
        namespace: "herdr".into(),
        statefulset: "herdr-worker".into(),
        min_replicas: 1,
        max_replicas: 5,
        cooldown: Duration::ZERO,
        scale_down_every: Duration::from_secs(3600),
        scale_down_mem: 0.35,
        drain_grace: Duration::from_millis(200),
        owner_idle: Duration::from_secs(900),
    };
    c.shared
        .registry
        .set_account("herdr-worker-0", healthy("acct-1"));

    // Every node's herdr.dev/max-workers is taken: under max replicas, but held.
    scaler.set_free_slots(Some(0));
    let mut last = None;
    assert!(!scale_up(&c.shared, &scaler, &cfg, &mut last).await.unwrap());
    assert_eq!(scaler.replicas("herdr-worker").await.unwrap(), 1);
    assert_eq!(c.shared.scaler_status()["last"], "no free worker slot");

    // A node with room (or no node offering slots at all) lets it grow.
    scaler.set_free_slots(Some(1));
    assert!(scale_up(&c.shared, &scaler, &cfg, &mut last).await.unwrap());
    assert_eq!(scaler.replicas("herdr-worker").await.unwrap(), 2);
    scaler.set_free_slots(None);
    assert!(scale_up(&c.shared, &scaler, &cfg, &mut last).await.unwrap());
    assert_eq!(scaler.replicas("herdr-worker").await.unwrap(), 3);
}

/// A client treats a feature missing from `hello` as an older core: without
/// `shell`, hc refuses to start a terminal with the machine's own shell.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hello_announces_what_a_real_core_does() {
    let dir = tempfile::tempdir().unwrap();
    let c = herdr_cluster::start(
        ClusterConfig::for_tests(dir.path().join("state.redb")),
        None,
    )
    .await
    .unwrap();
    let mut client = Client::connect(c.client_addr.unwrap()).await;
    let h = client.call("hello", json!({"generation": 1})).await;
    let features: Vec<&str> = h["result"]["features"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    for f in [
        "framed",
        "attach",
        "events",
        "shell",
        "restart_environment",
        "put_chunks",
    ] {
        assert!(features.contains(&f), "missing {f} in {features:?}");
    }
}
