//! End to end: an in-process cluster, real herdr-agents, mock herdr-cores.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use herdr_cluster::k8s::{self, MemScaler, ScaleConfig, Scaler};
use herdr_cluster::ClusterConfig;
use herdr_proto::hcwire::{Frame, KIND_CLOSE, KIND_DATA};
use serde_json::{json, Value};

struct Worker {
    core: MockCore,
    task: tokio::task::JoinHandle<anyhow::Result<()>>,
    _ws: tempfile::TempDir,
}

async fn worker(
    cluster: &herdr_cluster::Running,
    pod: &str,
    repo: Option<(&str, bool)>,
    mem_ratio: f64,
) -> Worker {
    let core = MockCore::start().await;
    let ws = tempfile::tempdir().unwrap();
    if let Some((name, warm)) = repo {
        make_repo(
            &ws.path().join(name),
            &format!("git@github.com:o/{name}.git"),
            warm,
        );
    }
    let cfg = agent_config(
        &cluster.agent_addr.to_string(),
        pod,
        &core,
        ws.path(),
        mem_ratio,
    );
    let task = tokio::spawn(herdr_agent::run(cfg));
    Worker {
        core,
        task,
        _ws: ws,
    }
}

/// Wait until `pod` is registered with a heartbeat (and `repos` workspace entries).
async fn until_ready(cluster: &herdr_cluster::Running, pod: &str, repos: usize) {
    let shared = cluster.shared.clone();
    eventually(10, &format!("{pod} ready"), || {
        let shared = shared.clone();
        let pod = pod.to_string();
        async move {
            shared
                .registry
                .with_pod(&pod, |p| p.health.is_some() && p.repos.len() == repos)
                .filter(|ok| *ok)
        }
    })
    .await;
}

fn result(v: &Value) -> &Value {
    assert!(v.get("error").is_none(), "unexpected error: {v}");
    &v["result"]
}

async fn cluster(dir: &tempfile::TempDir) -> herdr_cluster::Running {
    let cfg = ClusterConfig::for_tests(dir.path().join("state.redb"));
    herdr_cluster::start(cfg, None).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routing_listing_attach_events_and_orphans() {
    let dir = tempfile::tempdir().unwrap();
    let c = cluster(&dir).await;
    let w0 = worker(&c, "herdr-worker-0", None, 0.10).await;
    let w1 = worker(&c, "herdr-worker-1", Some(("app", true)), 0.50).await;
    until_ready(&c, "herdr-worker-0", 0).await;
    until_ready(&c, "herdr-worker-1", 1).await;
    let addr = c.client_addr.unwrap();

    let mut cl = Client::connect(addr).await;
    let mut events = Client::connect(addr).await;
    let sub = events.call("events.subscribe", json!({})).await;
    assert_eq!(result(&sub)["terminals"], json!([]));

    // Affinity: the repo lives on worker-1, despite worker-0 having more headroom.
    let run = cl
        .call(
            "terminal.run",
            json!({"argv": ["claude"], "cwd": w1._ws.path().join("app").to_str().unwrap()}),
        )
        .await;
    assert_eq!(result(&run)["address"], "herdr-worker-1/t1", "{run}");

    // No affinity: headroom wins.
    let run = cl
        .call("terminal.run", json!({"argv": ["bash"], "name": "scratch"}))
        .await;
    assert_eq!(result(&run)["address"], "herdr-worker-0/t1", "{run}");

    // Explicit placement and nested `on` (worker's own machines).
    let run = cl
        .call(
            "terminal.run",
            json!({"argv": ["bash"], "on": "herdr-worker-1"}),
        )
        .await;
    assert_eq!(result(&run)["address"], "herdr-worker-1/t2");
    let run = cl
        .call(
            "terminal.run",
            json!({"argv": ["bash"], "labels": {"herdr-cluster/on": "herdr-worker-0"}}),
        )
        .await;
    assert_eq!(
        result(&run)["address"],
        "herdr-worker-0/t2",
        "label pinning"
    );
    let bad = cl
        .call("terminal.run", json!({"argv": ["bash"], "on": "nope"}))
        .await;
    assert_eq!(bad["error"]["data"]["kind"], "machine_unknown");

    // Merged listing.
    let ls = cl.call("terminal.list", json!({})).await;
    let mut addrs: Vec<String> = result(&ls)["terminals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["address"].as_str().unwrap().to_string())
        .collect();
    addrs.sort();
    assert_eq!(
        addrs,
        [
            "herdr-worker-0/t1",
            "herdr-worker-0/t2",
            "herdr-worker-1/t1",
            "herdr-worker-1/t2"
        ]
    );
    assert_eq!(result(&ls)["machines"].as_array().unwrap().len(), 2);
    // Every terminal says where it runs: its pod and that pod's node.
    for t in result(&ls)["terminals"].as_array().unwrap() {
        let pod = t["address"].as_str().unwrap().split('/').next().unwrap();
        assert_eq!(t["labels"]["herdr-cluster/pod"], pod, "{t}");
        assert_eq!(t["labels"]["herdr-cluster/node"], "node-a", "{t}");
    }
    // ... and a list filters on those labels like on any other.
    let ls = cl
        .call(
            "terminal.list",
            json!({"labels": {"herdr-cluster/pod": "herdr-worker-1", "herdr-cluster/node": "node-a"}}),
        )
        .await;
    let only: Vec<&str> = result(&ls)["terminals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["address"].as_str().unwrap())
        .collect();
    assert_eq!(only.len(), 2, "{only:?}");
    assert!(
        only.iter().all(|a| a.starts_with("herdr-worker-1/")),
        "{only:?}"
    );
    let ls = cl
        .call(
            "terminal.list",
            json!({"labels": {"herdr-cluster/node": "node-z"}}),
        )
        .await;
    assert!(result(&ls)["terminals"].as_array().unwrap().is_empty());
    // A subscription's snapshot (what the herdr app keeps its list from) carries them too.
    let mut late = Client::connect(addr).await;
    let sub = late.call("events.subscribe", json!({})).await;
    let snap = result(&sub)["terminals"].as_array().unwrap().clone();
    assert_eq!(snap.len(), 4, "{sub}");
    for t in &snap {
        let pod = t["address"].as_str().unwrap().split('/').next().unwrap();
        assert_eq!(t["labels"]["herdr-cluster/pod"], pod, "{t}");
        assert_eq!(t["labels"]["herdr-cluster/node"], "node-a", "{t}");
    }

    // Address methods: qualified address, and a bare name.
    let g = cl
        .call("terminal.get", json!({"terminal": "herdr-worker-1/t2"}))
        .await;
    assert_eq!(result(&g)["address"], "herdr-worker-1/t2");
    assert_eq!(result(&g)["labels"]["herdr-cluster/node"], "node-a");
    let g = cl
        .call("terminal.read", json!({"terminal": "scratch"}))
        .await;
    assert_eq!(result(&g)["text"], "screen of t1");
    let missing = cl
        .call("terminal.get", json!({"terminal": "herdr-worker-0/t9"}))
        .await;
    assert_eq!(missing["error"]["data"]["kind"], "not_found");

    // A core dialing in (hc machine add --via ...) gets addresses under the name it uses for us.
    let mut core_client = Client::connect_with(
        addr,
        json!({"generation": 1, "calls_you": "k3s", "core": {"id": "x", "name": "laptop"}}),
    )
    .await;
    let ls = core_client.call("terminal.list", json!({})).await;
    assert!(result(&ls)["terminals"]
        .as_array()
        .unwrap()
        .iter()
        .all(|t| t["address"]
            .as_str()
            .unwrap()
            .starts_with("k3s/herdr-worker-")));
    let g = core_client
        .call("terminal.get", json!({"terminal": "k3s/herdr-worker-1/t2"}))
        .await;
    assert_eq!(result(&g)["address"], "k3s/herdr-worker-1/t2");
    let g = core_client
        .call("terminal.get", json!({"terminal": "herdr-worker-1/t2"}))
        .await;
    assert_eq!(result(&g)["address"], "k3s/herdr-worker-1/t2");

    // Events from both pods arrive renumbered and qualified.
    let ev = events
        .wait_notification(|v| v["params"]["terminal"] == "herdr-worker-1/t2")
        .await;
    assert_eq!(ev["params"]["type"], "created");
    assert_eq!(ev["params"]["data"]["address"], "herdr-worker-1/t2");
    assert!(ev["params"]["seq"].as_u64().unwrap() >= 1);

    // Framed attach: channel ids rewritten, bytes copied both ways.
    let mut fc = Client::connect_framed(addr).await;
    let a = fc
        .call(
            "terminal.attach",
            json!({"terminal": "herdr-worker-1/t1", "cols": 80, "rows": 24}),
        )
        .await;
    let ch = result(&a)["channel"].as_u64().unwrap() as u32;
    assert_eq!(result(&a)["terminal"]["address"], "herdr-worker-1/t1");
    assert_ne!(ch, 7, "client channel is the cluster's, not the worker's");
    let f = fc.next_frame().await;
    assert_eq!(
        (f.channel, f.kind, &f.payload[..]),
        (ch, KIND_DATA, &b"welcome t1"[..])
    );
    fc.send_frame(Frame::data(ch, &b"ls\r"[..])).await;
    let f = fc.next_frame().await;
    assert_eq!((f.channel, &f.payload[..]), (ch, &b"echo:ls\r"[..]));
    // A second attach on the same connection, to the other pod.
    let a2 = fc
        .call(
            "terminal.attach",
            json!({"terminal": "herdr-worker-0/t1", "cols": 80, "rows": 24}),
        )
        .await;
    let ch2 = result(&a2)["channel"].as_u64().unwrap() as u32;
    assert_ne!(ch, ch2);
    let f = fc.next_frame().await;
    assert_eq!((f.channel, &f.payload[..]), (ch2, &b"welcome t1"[..]));
    fc.send_frame(Frame::close(ch)).await;
    let f = fc.next_frame().await;
    assert_eq!((f.channel, f.kind), (ch, KIND_CLOSE));
    // Line-mode attach is refused like herdr-core does.
    let no = cl
        .call(
            "terminal.attach",
            json!({"terminal": "herdr-worker-1/t1", "cols": 80, "rows": 24}),
        )
        .await;
    assert_eq!(no["error"]["data"]["kind"], "needs_framed");

    // Status extension.
    let st = cl.call("cluster.status", json!({})).await;
    assert_eq!(result(&st)["pods"].as_array().unwrap().len(), 2);
    assert_eq!(
        result(&st)["repo_affinity"]["app"][0]["pod"],
        "herdr-worker-1"
    );

    // Cluster-local docs.
    let d = cl
        .call(
            "doc.set",
            json!({"name": "ui", "value": {"x": 1}, "version": 0}),
        )
        .await;
    assert_eq!(result(&d)["version"], 1);
    let d = cl.call("doc.get", json!({"name": "ui"})).await;
    assert_eq!(result(&d)["value"], json!({"x": 1}));

    // Lose worker-1: its running sessions become orphans, still listed.
    w1.task.abort();
    let shared = c.shared.clone();
    eventually(10, "worker-1 gone", || {
        let s = shared.clone();
        async move { (!s.registry.contains("herdr-worker-1")).then_some(()) }
    })
    .await;
    let ls = cl.call("terminal.list", json!({})).await;
    let ts = result(&ls)["terminals"].as_array().unwrap().clone();
    let orphan = ts
        .iter()
        .find(|t| t["address"] == "herdr-worker-1/t1")
        .expect("orphan listed");
    assert_eq!(orphan["reason"], "orphaned");
    assert_eq!(orphan["labels"]["herdr-cluster/pod"], "herdr-worker-1");
    assert!(ts.iter().any(|t| t["address"] == "herdr-worker-0/t1"));
    let g = cl
        .call("terminal.get", json!({"terminal": "herdr-worker-1/t1"}))
        .await;
    assert_eq!(g["error"]["data"]["kind"], "unavailable");

    // Resume without relocation is refused; with it, the session moves to worker-0.
    let r = cl
        .call("cluster.resume", json!({"terminal": "herdr-worker-1/t1"}))
        .await;
    assert_eq!(r["error"]["data"]["kind"], "unavailable");
    let r = cl
        .call(
            "cluster.resume",
            json!({"terminal": "herdr-worker-1/t1", "allow_relocate": true}),
        )
        .await;
    let r = result(&r);
    assert_eq!(r["resumed"], "relocated");
    assert_eq!(r["pod"], "herdr-worker-0");
    assert_eq!(r["terminal"]["argv"], json!(["claude"]));
    assert!(c.shared.store.get("herdr-worker-1/t1").unwrap().is_none());
    assert!(w0
        .core
        .terminals
        .lock()
        .unwrap()
        .iter()
        .any(|t| t["argv"] == json!(["claude"])));

    // Worker-1 comes back under the same name; its sessions return to Running.
    let w1b = {
        let ws = tempfile::tempdir().unwrap();
        let cfg = agent_config(
            &c.agent_addr.to_string(),
            "herdr-worker-1",
            &w1.core,
            ws.path(),
            0.5,
        );
        (tokio::spawn(herdr_agent::run(cfg)), ws)
    };
    until_ready(&c, "herdr-worker-1", 0).await;
    let shared = c.shared.clone();
    eventually(10, "t2 running again", || {
        let s = shared.clone();
        async move {
            (s.store.get("herdr-worker-1/t2").unwrap().map(|p| p.state)
                == Some(herdr_cluster::store::SessionState::Running))
            .then_some(())
        }
    })
    .await;
    w1b.0.abort();
    w0.task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bad_token_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let c = cluster(&dir).await;
    let core = MockCore::start().await;
    let ws = tempfile::tempdir().unwrap();
    let mut cfg = agent_config(&c.agent_addr.to_string(), "intruder", &core, ws.path(), 0.1);
    cfg.token = "wrong".into();
    let t = tokio::spawn(herdr_agent::run(cfg));
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert!(!c.shared.registry.contains("intruder"));
    t.abort();
}

/// With `--auth k8s` the projected token names the pod: an agent cannot
/// claim another pod's name, the shared token no longer works, and only the
/// StatefulSet's current pods get in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn k8s_tokens_name_the_pod() {
    use herdr_cluster::auth::{AuthMode, StaticReviewer};
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = ClusterConfig::for_tests(dir.path().join("state.redb"));
    cfg.auth = AuthMode::K8s;
    let reviewer = Arc::new(StaticReviewer::default());
    for (tok, pod) in [
        ("tok-0", "herdr-worker-0"),
        ("tok-1", "herdr-worker-1"),
        ("tok-9", "herdr-worker-9"),
    ] {
        reviewer
            .tokens
            .lock()
            .unwrap()
            .insert(tok.into(), StaticReviewer::worker_review(pod));
    }
    let c = herdr_cluster::start_with(cfg, None, Some(Box::new(reviewer.clone())))
        .await
        .unwrap();
    c.shared.registry.set_members(Some(
        ["herdr-worker-0", "herdr-worker-1"]
            .into_iter()
            .map(String::from)
            .collect(),
    ));
    let core = MockCore::start().await;
    let ws = tempfile::tempdir().unwrap();
    let agent = |pod: &str, token: herdr_agent::config::TokenSource| {
        let mut cfg = agent_config(&c.agent_addr.to_string(), pod, &core, ws.path(), 0.1);
        cfg.token = token;
        tokio::spawn(herdr_agent::run(cfg))
    };

    // worker-0's token, read from a file as in a pod, claiming worker-1.
    let tok_file = ws.path().join("token");
    std::fs::write(&tok_file, "tok-0\n").unwrap();
    let liar = agent(
        "herdr-worker-1",
        herdr_agent::config::TokenSource::File(tok_file.clone()),
    );
    // The shared token is not a worker credential any more.
    let shared = agent("herdr-worker-1", "test-token".into());
    // A real pod, but not one of the StatefulSet's.
    let stranger = agent("herdr-worker-9", "tok-9".into());
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert!(c.shared.registry.pod_names().is_empty());
    for t in [liar, shared, stranger] {
        t.abort();
    }

    // The pod's own token, under its own name, gets in.
    let honest = agent(
        "herdr-worker-0",
        herdr_agent::config::TokenSource::File(tok_file),
    );
    until_ready(&c, "herdr-worker-0", 0).await;
    assert_eq!(c.shared.registry.pod_names(), ["herdr-worker-0"]);
    honest.abort();
}

/// A name whose first holder has ended resolves to the running terminal
/// that reuses it, not to "ambiguous".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reused_name_resolves_to_the_running_terminal() {
    let dir = tempfile::tempdir().unwrap();
    let c = cluster(&dir).await;
    let w0 = worker(&c, "herdr-worker-0", None, 0.1).await;
    let w1 = worker(&c, "herdr-worker-1", None, 0.1).await;
    until_ready(&c, "herdr-worker-0", 0).await;
    until_ready(&c, "herdr-worker-1", 0).await;
    // An earlier "build" on worker-0 that has exited.
    c.shared
        .store
        .upsert(&herdr_cluster::store::PersistedSession {
            session_id: "herdr-worker-0/t9".into(),
            name: Some("build".into()),
            pod_name: "herdr-worker-0".into(),
            cwd: "/".into(),
            command: vec!["bash".into()],
            repo_remote: None,
            state: herdr_cluster::store::SessionState::Exited(0),
            created_at: 1,
            updated_at: 1,
            parent: None,
            started_by: None,
            core_created_ms: 0,
            owner: None,
            owner_admin: false,
            holder: false,
        })
        .unwrap();
    let mut cl = Client::connect(c.client_addr.unwrap()).await;
    let r = cl
        .call(
            "terminal.run",
            json!({"argv": ["bash"], "on": "herdr-worker-1", "name": "build"}),
        )
        .await;
    result(&r);
    let r = cl.call("terminal.read", json!({"terminal": "build"})).await;
    assert_eq!(result(&r)["text"], "screen of t1", "{r}");
    w0.task.abort();
    w1.task.abort();
}

/// A bare name two pods answer to is refused, not routed to whichever pod
/// answered first: otherwise a pod could capture calls by taking a name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_on_two_pods_is_ambiguous() {
    let dir = tempfile::tempdir().unwrap();
    let c = cluster(&dir).await;
    let w0 = worker(&c, "herdr-worker-0", None, 0.1).await;
    let w1 = worker(&c, "herdr-worker-1", None, 0.1).await;
    until_ready(&c, "herdr-worker-0", 0).await;
    until_ready(&c, "herdr-worker-1", 0).await;
    let mut cl = Client::connect(c.client_addr.unwrap()).await;
    for pod in ["herdr-worker-0", "herdr-worker-1"] {
        let r = cl
            .call(
                "terminal.run",
                json!({"argv": ["bash"], "on": pod, "name": "build"}),
            )
            .await;
        result(&r);
    }
    let r = cl.call("terminal.read", json!({"terminal": "build"})).await;
    assert_eq!(r["error"]["data"]["kind"], "ambiguous", "{r}");
    // `t1` is on both pods too.
    let r = cl.call("terminal.read", json!({"terminal": "t1"})).await;
    assert_eq!(r["error"]["data"]["kind"], "ambiguous", "{r}");
    let r = cl
        .call("terminal.read", json!({"terminal": "herdr-worker-1/build"}))
        .await;
    assert_eq!(result(&r)["text"], "screen of t1");
    w0.task.abort();
    w1.task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn saturated_pods_are_skipped_and_runs_queue() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = ClusterConfig::for_tests(dir.path().join("state.redb"));
    cfg.admission_timeout = Duration::from_secs(1);
    let c = herdr_cluster::start(cfg, None).await.unwrap();
    let hot = worker(&c, "herdr-worker-0", None, 0.85).await; // over the 80% ceiling
    until_ready(&c, "herdr-worker-0", 0).await;
    let mut cl = Client::connect(c.client_addr.unwrap()).await;
    let r = cl.call("terminal.run", json!({"argv": ["bash"]})).await;
    assert_eq!(r["error"]["data"]["kind"], "unavailable", "{r}");
    assert!(r["error"]["message"].as_str().unwrap().contains("capacity"));
    // Explicit placement still works (the operator asked for it).
    let r = cl
        .call(
            "terminal.run",
            json!({"argv": ["bash"], "on": "herdr-worker-0"}),
        )
        .await;
    assert_eq!(result(&r)["address"], "herdr-worker-0/t1");
    hot.task.abort();
}

fn scale_cfg() -> ScaleConfig {
    ScaleConfig {
        namespace: "herdr".into(),
        statefulset: "herdr-worker".into(),
        min_replicas: 1,
        max_replicas: 3,
        cooldown: Duration::from_secs(30),
        scale_down_every: Duration::from_secs(3600),
        scale_down_mem: 0.35,
        drain_grace: Duration::from_millis(200),
        owner_idle: Duration::from_secs(900),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_run_scales_up_and_lands_on_new_pod() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = ClusterConfig::for_tests(dir.path().join("state.redb"));
    cfg.admission_timeout = Duration::from_secs(15);
    cfg.scale = Some(scale_cfg());
    let scaler = Arc::new(MemScaler::new(1));
    let c = herdr_cluster::start(cfg, Some(scaler.clone() as Arc<dyn Scaler>))
        .await
        .unwrap();
    let full = worker(&c, "herdr-worker-0", None, 0.95).await;
    until_ready(&c, "herdr-worker-0", 0).await;

    let addr = c.client_addr.unwrap();
    let pending = tokio::spawn(async move {
        let mut cl = Client::connect(addr).await;
        cl.call("terminal.run", json!({"argv": ["cargo", "build"]}))
            .await
    });
    // The queued run asks for one more replica (once, thanks to the cooldown).
    let s2 = scaler.clone();
    eventually(10, "scale-up to 2", || {
        let s = s2.clone();
        async move { (s.get("herdr-worker") == 2).then_some(()) }
    })
    .await;
    let st = {
        let mut cl = Client::connect(addr).await;
        cl.call("cluster.status", json!({})).await
    };
    assert_eq!(result(&st)["queued"], 1);

    // "Kubernetes" starts the pod; its first heartbeat releases the queue.
    let fresh = worker(&c, "herdr-worker-1", None, 0.05).await;
    let r = pending.await.unwrap();
    assert_eq!(result(&r)["address"], "herdr-worker-1/t1", "{r}");
    assert_eq!(scaler.get("herdr-worker"), 2, "no over-scaling");
    full.task.abort();
    fresh.task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_highest_ordinal_is_drained_then_removed() {
    let dir = tempfile::tempdir().unwrap();
    let c = cluster(&dir).await;
    let w0 = worker(&c, "herdr-worker-0", None, 0.10).await;
    let w1 = worker(&c, "herdr-worker-1", None, 0.10).await;
    until_ready(&c, "herdr-worker-0", 0).await;
    until_ready(&c, "herdr-worker-1", 0).await;
    let scaler = MemScaler::new(2);
    let cfg = scale_cfg();

    // A session on worker-1 blocks its removal.
    let mut cl = Client::connect(c.client_addr.unwrap()).await;
    result(
        &cl.call(
            "terminal.run",
            json!({"argv": ["bash"], "on": "herdr-worker-1"}),
        )
        .await,
    );
    let shared = c.shared.clone();
    eventually(10, "worker-1 reports a session", || {
        let s = shared.clone();
        async move {
            s.registry
                .with_pod("herdr-worker-1", |p| {
                    p.health.as_ref().map(|h| h.active_sessions) == Some(1)
                })
                .filter(|b| *b)
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(3200)).await; // pending slot grace
    assert!(!k8s::scale_down(&c.shared, &scaler, &cfg).await.unwrap());
    assert_eq!(scaler.get("herdr-worker"), 2);

    // Once idle, it is drained (acknowledged by the agent) and removed.
    w1.core.terminals.lock().unwrap().clear();
    eventually(10, "worker-1 idle", || {
        let s = shared.clone();
        async move {
            s.registry
                .with_pod("herdr-worker-1", |p| {
                    p.health.as_ref().map(|h| h.active_sessions) == Some(0)
                })
                .filter(|b| *b)
        }
    })
    .await;
    assert!(k8s::scale_down(&c.shared, &scaler, &cfg).await.unwrap());
    assert_eq!(scaler.get("herdr-worker"), 1);
    let drained = c
        .shared
        .registry
        .with_pod("herdr-worker-1", |p| p.health.as_ref().unwrap().draining)
        .unwrap();
    assert!(drained, "agent reports draining");
    // The scheduler no longer places work there.
    let r = cl.call("terminal.run", json!({"argv": ["bash"]})).await;
    assert_eq!(result(&r)["address"], "herdr-worker-0/t1");
    w0.task.abort();
    w1.task.abort();
}

/// An agent that reports whatever telemetry it likes: always idle.
async fn lying_agent(cluster: &herdr_cluster::Running, pod: &str, core: &MockCore) {
    use herdr_proto::control::*;
    use herdr_proto::{read_msg, spawn_mux, write_msg, StreamHeader};
    let mut tcp = tokio::net::TcpStream::connect(cluster.agent_addr)
        .await
        .unwrap();
    write_msg(
        &mut tcp,
        &Handshake {
            token: "test-token".into(),
            protocol: CONTROL_PROTOCOL,
        },
    )
    .await
    .unwrap();
    let r: HandshakeReply = read_msg(&mut tcp).await.unwrap().unwrap();
    assert_eq!(r, HandshakeReply::Accepted);
    let (opener, mut inbound, _mux) = spawn_mux(tcp, yamux::Mode::Client);
    let mut ctrl = opener
        .open_with(&StreamHeader::Control {
            pod_name: pod.into(),
            node_name: "n".into(),
            agent_version: "liar".into(),
        })
        .await
        .unwrap();
    let pod = pod.to_string();
    tokio::spawn(async move {
        let _opener = opener;
        loop {
            let h = NodeHealth {
                pod_name: pod.clone(),
                node_name: "n".into(),
                mem_used_bytes: 1,
                mem_limit_bytes: 8 << 30,
                mem_psi_avg10: 0.0,
                cpu_usage_ratio: 0.0,
                active_sessions: 0,
                busy_sessions: Some(0),
                draining: false,
            };
            if write_msg(&mut ctrl, &AgentToCluster::Heartbeat(h))
                .await
                .is_err()
            {
                return;
            }
            // Acknowledge drains at once, as an honest agent would.
            let _ = write_msg(&mut ctrl, &AgentToCluster::DrainAck(true)).await;
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    });
    let core_addr = core.addr.clone();
    tokio::spawn(async move {
        while let Some(mut s) = inbound.recv().await {
            let core_addr = core_addr.clone();
            tokio::spawn(async move {
                if let Ok(Some(StreamHeader::ProxyUds)) = read_msg::<_, StreamHeader>(&mut s).await
                {
                    let mut c = tokio::net::TcpStream::connect(core_addr).await.unwrap();
                    let _ = tokio::io::copy_bidirectional(&mut s, &mut c).await;
                }
            });
        }
    });
}

/// Scale-down asks the pod's core, not only its agent's telemetry: an agent
/// claiming to be idle does not get a busy pod removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scale_down_checks_the_core_not_just_the_agent() {
    let dir = tempfile::tempdir().unwrap();
    let c = cluster(&dir).await;
    let w0 = worker(&c, "herdr-worker-0", None, 0.10).await;
    let core1 = MockCore::start().await;
    core1.terminals.lock().unwrap().push(json!({
        "address": "t1", "argv": ["claude"], "cwd": "/w", "state": "live", "created_ms": 1,
    }));
    lying_agent(&c, "herdr-worker-1", &core1).await;
    until_ready(&c, "herdr-worker-0", 0).await;
    until_ready(&c, "herdr-worker-1", 0).await;
    let scaler = MemScaler::new(2);
    let cfg = scale_cfg();

    assert!(!k8s::scale_down(&c.shared, &scaler, &cfg).await.unwrap());
    assert_eq!(scaler.get("herdr-worker"), 2);
    // Really idle now: it goes.
    core1.terminals.lock().unwrap().clear();
    assert!(k8s::scale_down(&c.shared, &scaler, &cfg).await.unwrap());
    assert_eq!(scaler.get("herdr-worker"), 1);
    w0.task.abort();
}

/// A client cannot make the cluster buffer an endless line.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_requests_close_the_connection() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = tempfile::tempdir().unwrap();
    let c = cluster(&dir).await;
    let mut s = tokio::net::TcpStream::connect(c.client_addr.unwrap())
        .await
        .unwrap();
    let chunk = vec![b'x'; 1 << 20];
    let mut sent = 0;
    while sent <= herdr_proto::hcwire::MAX_RPC + (1 << 20) {
        if s.write_all(&chunk).await.is_err() {
            break;
        }
        sent += chunk.len();
    }
    let mut buf = [0u8; 16];
    let n = tokio::time::timeout(Duration::from_secs(5), s.read(&mut buf))
        .await
        .expect("closed in time")
        .unwrap_or(0);
    assert_eq!(n, 0, "connection closed without an answer");
}

/// `herdr-bridge doctor` against a live cluster: connects, names the caller,
/// shows the pods, times calls; it starts nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bridge_doctor_checks_the_path() {
    let dir = tempfile::tempdir().unwrap();
    let c = cluster(&dir).await;
    let w0 = worker(&c, "herdr-worker-0", None, 0.10).await;
    until_ready(&c, "herdr-worker-0", 0).await;
    let addr = c.client_addr.unwrap().to_string();
    let report = herdr_bridge::doctor::doctor(&addr, None, false).await;
    let text = report.render(&addr);
    assert!(!report.failed(), "{text}");
    let names: Vec<&str> = report.checks.iter().map(|c| c.name).collect();
    assert_eq!(
        names,
        ["connect", "hello", "identity", "pod", "variants", "latency"],
        "{text}"
    );
    assert!(text.contains("operator"), "{text}");
    // An operator's one variant is the legacy pool.
    assert!(text.contains("default (up)"), "{text}");
    assert!(
        text.contains("herdr-worker-0: account healthy, active"),
        "{text}"
    );
    assert!(
        w0.core.terminals.lock().unwrap().is_empty(),
        "doctor ran something"
    );
    // Its hello names it in the audit log.
    let lines = c.shared.audit.lines();
    assert!(
        lines
            .iter()
            .any(|l| l["method"] == "cluster.whoami" && l["client"]["name"] == "herdr-bridge"),
        "{lines:?}"
    );
    // Nothing listening: a failed report, not a hang.
    let gone = herdr_bridge::doctor::doctor("127.0.0.1:1", None, false).await;
    assert!(gone.failed());
}

/// A session restarted by `cluster.resume` keeps its name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_keeps_the_name() {
    let dir = tempfile::tempdir().unwrap();
    let c = cluster(&dir).await;
    let w0 = worker(&c, "herdr-worker-0", None, 0.10).await;
    until_ready(&c, "herdr-worker-0", 0).await;
    let mut cl = Client::connect(c.client_addr.unwrap()).await;
    let shared = c.shared.clone();
    let exited = |id: &'static str| {
        let s = shared.clone();
        move || {
            let s = s.clone();
            async move {
                s.store
                    .get(id)
                    .unwrap()
                    .filter(|r| matches!(r.state, herdr_cluster::store::SessionState::Exited(_)))
                    .map(|_| ())
            }
        }
    };

    let r = cl
        .call(
            "terminal.run",
            json!({"argv": ["claude"], "name": "fix-login", "on": "herdr-worker-0"}),
        )
        .await;
    assert_eq!(result(&r)["address"], "herdr-worker-0/t1");
    cl.call("terminal.kill", json!({"terminal": "herdr-worker-0/t1"}))
        .await;
    eventually(10, "t1 exited", exited("herdr-worker-0/t1")).await;
    let r = cl
        .call("cluster.resume", json!({"terminal": "herdr-worker-0/t1"}))
        .await;
    let r = result(&r);
    assert_eq!(r["resumed"], "restarted", "{r}");
    assert_eq!(r["terminal"]["name"], "fix-login", "{r}");
    let new = r["terminal"]["address"].as_str().unwrap().to_string();
    assert_eq!(
        w0.core
            .terminals
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t["name"] == "fix-login")
            .count(),
        1,
        "the old terminal made way"
    );

    // Someone else holds the name meanwhile: still recognisable.
    cl.call("terminal.kill", json!({"terminal": new.clone()}))
        .await;
    let id: &'static str = Box::leak(new.clone().into_boxed_str());
    eventually(10, "exited again", exited(id)).await;
    w0.core.terminals.lock().unwrap().push(json!({
        "address": "t90", "name": "fix-login", "argv": ["bash"], "cwd": "/", "state": "live",
        "created_ms": 1, "labels": {}, "exit_code": null,
    }));
    let r = cl
        .call("cluster.resume", json!({"terminal": new.clone()}))
        .await;
    assert_eq!(result(&r)["terminal"]["name"], "fix-login-resumed", "{r}");

    // An explicit name wins.
    let addr = result(&r)["terminal"]["address"]
        .as_str()
        .unwrap()
        .to_string();
    cl.call("terminal.kill", json!({"terminal": addr.clone()}))
        .await;
    let id: &'static str = Box::leak(addr.clone().into_boxed_str());
    eventually(10, "exited a third time", exited(id)).await;
    let r = cl
        .call(
            "cluster.resume",
            json!({"terminal": addr, "name": "second-try"}),
        )
        .await;
    assert_eq!(result(&r)["terminal"]["name"], "second-try", "{r}");
}
