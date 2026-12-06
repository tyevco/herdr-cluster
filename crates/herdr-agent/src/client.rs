//! Outbound connection to herdr-cluster: handshake, yamux, control stream,
//! heartbeats, and the reconnect loop.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use herdr_proto::control::*;
// What goes on the wire: `AgentToCluster`'s variants, with a heartbeat that
// can carry the core's terminal list (see `AgentMessage`).
use herdr_proto::control::AgentMessage as AgentToCluster;
use herdr_proto::coreclient::LineClient;
use herdr_proto::{read_msg, spawn_mux, write_msg, StreamHeader};
use rand::Rng;
use serde_json::{json, Value};
use tokio::sync::mpsc;

use crate::cgroup::CgroupSampler;
use crate::config::AgentConfig;
use crate::proxy::{serve_inbound, CoreConn};
use crate::workspace;

/// Run forever: connect, serve, and reconnect with exponential backoff.
pub async fn run(cfg: AgentConfig) -> anyhow::Result<()> {
    let cfg = Arc::new(cfg);
    let draining = Arc::new(AtomicBool::new(false));

    // Workspace snapshots outlive individual connections.
    let (ws_tx, ws_rx) = mpsc::channel(4);
    tokio::spawn(workspace::watch(
        cfg.workspace.clone(),
        Duration::from_secs(2),
        Duration::from_secs(60),
        ws_tx,
    ));
    let latest_repos = Arc::new(tokio::sync::watch::channel(Vec::<RepoInfo>::new()));
    {
        let latest = latest_repos.clone();
        let mut ws_rx = ws_rx;
        tokio::spawn(async move {
            while let Some(r) = ws_rx.recv().await {
                latest.0.send_replace(r);
            }
        });
    }

    // In-pod `hc` clients ride whichever cluster link is current.
    let (link_tx, link_rx) = tokio::sync::watch::channel(None);
    if let Some(path) = cfg.hc_socket.clone() {
        let core = cfg.core.clone();
        tokio::spawn(async move {
            if let Err(e) = crate::hc_socket::serve(path.clone(), link_rx, core).await {
                tracing::error!(socket = %path.display(), "cluster hc socket stopped: {e}");
            }
        });
    }

    let mut backoff = cfg.backoff_min;
    loop {
        let started = Instant::now();
        let result = session(&cfg, &draining, latest_repos.0.subscribe(), &link_tx).await;
        link_tx.send_replace(None);
        match result {
            Ok(()) => tracing::info!("cluster connection closed"),
            Err(e) => tracing::warn!("cluster connection failed: {e:#}"),
        }
        if started.elapsed() > Duration::from_secs(30) {
            backoff = cfg.backoff_min;
        }
        let jitter = rand::rng().random_range(0.8..1.2);
        let wait = backoff.mul_f64(jitter);
        tracing::info!("reconnecting in {wait:?}");
        tokio::time::sleep(wait).await;
        backoff = (backoff * 2).min(cfg.backoff_max);
    }
}

async fn session(
    cfg: &Arc<AgentConfig>,
    draining: &Arc<AtomicBool>,
    mut repos_rx: tokio::sync::watch::Receiver<Vec<RepoInfo>>,
    link: &tokio::sync::watch::Sender<Option<herdr_proto::MuxOpener>>,
) -> anyhow::Result<()> {
    let token = cfg.token.read()?;
    let mut tcp = tokio::net::TcpStream::connect(&cfg.cluster_addr).await?;
    tcp.set_nodelay(true)?;
    write_msg(
        &mut tcp,
        &Handshake {
            token,
            protocol: CONTROL_PROTOCOL,
        },
    )
    .await?;
    match read_msg::<_, HandshakeReply>(&mut tcp).await? {
        Some(HandshakeReply::Accepted) => {}
        Some(HandshakeReply::Rejected(why)) => anyhow::bail!("cluster rejected handshake: {why}"),
        None => anyhow::bail!("cluster closed during handshake"),
    }
    let (opener, inbound, mux_task) = spawn_mux(tcp, yamux::Mode::Client);
    // Every task of this session dies with it, however the session ends.
    let mut tasks = TaskSet::default();
    let mux_abort = mux_task.abort_handle();
    tasks.abort_handles.push(mux_abort);
    let ctrl = opener
        .open_with(&StreamHeader::Control {
            pod_name: cfg.pod_name.clone(),
            node_name: cfg.node_name.clone(),
            agent_version: env!("CARGO_PKG_VERSION").to_string(),
        })
        .await?;
    tracing::info!(pod = %cfg.pod_name, addr = %cfg.cluster_addr, "connected to cluster");
    link.send_replace(Some(opener.clone()));
    let (mut ctrl_rd, mut ctrl_wr) = tokio::io::split(ctrl);

    // Single writer for the control stream.
    let (out_tx, mut out_rx) = mpsc::channel::<AgentToCluster>(64);
    let writer = tokio::spawn(async move {
        while let Some(m) = out_rx.recv().await {
            if let Err(e) = write_msg(&mut ctrl_wr, &m).await {
                tracing::debug!("control write failed: {e}");
                break;
            }
        }
    });

    // Data streams opened by the cluster.
    let core = cfg.core.clone();
    let acceptor = tokio::spawn(serve_inbound(inbound, core));

    // Workspace snapshots: the current one now, then every change.
    let snap = repos_rx.borrow_and_update().clone();
    out_tx
        .send(AgentToCluster::WorkspaceSnapshot(snap))
        .await
        .ok();
    let ws_tx = out_tx.clone();
    let ws_task = tokio::spawn(async move {
        while repos_rx.changed().await.is_ok() {
            let snap = repos_rx.borrow_and_update().clone();
            if ws_tx
                .send(AgentToCluster::WorkspaceSnapshot(snap))
                .await
                .is_err()
            {
                break;
            }
        }
    });

    // Heartbeats + session tracking.
    let (sync_tx, sync_rx) = mpsc::channel::<()>(4);
    let hb_task = tokio::spawn(heartbeat_loop(
        cfg.clone(),
        draining.clone(),
        out_tx.clone(),
        sync_rx,
    ));

    // Commands from the cluster.
    let reader = async {
        loop {
            match read_msg::<_, ClusterToAgent>(&mut ctrl_rd).await {
                Ok(Some(ClusterToAgent::SetDrain(d))) => {
                    draining.store(d, Ordering::SeqCst);
                    tracing::info!(draining = d, "drain state set by cluster");
                    out_tx.send(AgentToCluster::DrainAck(d)).await.ok();
                }
                Ok(Some(ClusterToAgent::RequestSync)) => {
                    sync_tx.try_send(()).ok();
                }
                Ok(Some(ClusterToAgent::Ack)) => {}
                Ok(None) => return Ok::<_, anyhow::Error>(()),
                Err(e) => return Err(e.into()),
            }
        }
    };
    for t in [&writer, &acceptor, &ws_task, &hb_task] {
        tasks.abort_handles.push(t.abort_handle());
    }
    tokio::select! {
        r = reader => r,
        _ = mux_task => Ok(()),
    }
}

#[derive(Default)]
struct TaskSet {
    abort_handles: Vec<tokio::task::AbortHandle>,
}

impl Drop for TaskSet {
    fn drop(&mut self) {
        for h in &self.abort_handles {
            h.abort();
        }
    }
}

async fn heartbeat_loop(
    cfg: Arc<AgentConfig>,
    draining: Arc<AtomicBool>,
    out: mpsc::Sender<AgentToCluster>,
    mut sync_rx: mpsc::Receiver<()>,
) {
    let mut sampler = CgroupSampler::new(&cfg.cgroup_root, cfg.mock_health);
    let mut tracker = SessionTracker::default();
    let mut tick = tokio::time::interval(cfg.heartbeat);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut first = true;
    let mut ticks: u64 = 0;
    // The list hash the cluster holds the list for.
    let mut sent_hash: Option<u64> = None;
    loop {
        let force_sync = tokio::select! {
            _ = tick.tick() => false,
            Some(()) = sync_rx.recv() => true,
        };
        ticks += 1;
        let poll = tracker.poll(&cfg.core).await;
        let s = sampler.sample();
        let health = NodeHealth {
            pod_name: cfg.pod_name.clone(),
            node_name: cfg.node_name.clone(),
            mem_used_bytes: s.mem_used_bytes,
            mem_limit_bytes: s.mem_limit_bytes,
            mem_psi_avg10: s.mem_psi_avg10,
            cpu_usage_ratio: s.cpu_usage_ratio,
            active_sessions: tracker.live_count(),
            busy_sessions: Some(tracker.busy_count()),
            draining: draining.load(Ordering::SeqCst),
        };
        // A full sync on connect, on request, every ~30 s as a safety net,
        // and as soon as an agent's status changes (its turn ended, it is
        // blocked), so the cluster hears it within a heartbeat. A sync is
        // what every cluster understands; no new message is needed.
        let resync =
            first || force_sync || ticks.is_multiple_of(20) || tracker.take_status_changed();
        let terminals = match (&poll, tracker.snapshot()) {
            (Ok(()), Some((hash, raw, polled))) if raw.len() <= MAX_TERMINAL_SNAPSHOT => {
                let send_list = resync || sent_hash != Some(hash);
                sent_hash = Some(hash);
                Some(TerminalSnapshot {
                    hash,
                    age_ms: polled.elapsed().as_millis().min(u32::MAX as u128) as u32,
                    list: send_list.then(|| raw.to_string()),
                })
            }
            _ => {
                sent_hash = None;
                None
            }
        };
        if poll.is_ok() {
            if resync {
                if out
                    .send(AgentToCluster::SessionSync(tracker.sessions()))
                    .await
                    .is_err()
                {
                    return;
                }
                first = false;
            }
            for ev in tracker.take_events() {
                if out.send(AgentToCluster::SessionEvent(ev)).await.is_err() {
                    return;
                }
            }
        }
        if out
            .send(AgentToCluster::Heartbeat(Heartbeat { health, terminals }))
            .await
            .is_err()
        {
            return;
        }
    }
}

/// Largest terminal list a heartbeat carries; past it the cluster asks the
/// core itself.
pub const MAX_TERMINAL_SNAPSHOT: usize = 4 * 1024 * 1024;

/// Polls the local core's `terminal.list` and diffs it into session events.
#[derive(Default)]
pub struct SessionTracker {
    client: Option<LineClient<CoreConn>>,
    known: BTreeMap<String, RemoteSession>,
    events: Vec<SessionEvent>,
    /// The last good poll's `terminals` as JSON, its hash, and when that
    /// poll started.
    raw: Option<(u64, String, Instant)>,
    /// A known live session's status changed since the last look.
    status_changed: bool,
}

impl SessionTracker {
    pub async fn poll(&mut self, core: &crate::proxy::CoreTarget) -> anyhow::Result<()> {
        if self.client.is_none() {
            let mut c = LineClient::new(core.connect().await?);
            c.hello().await?;
            self.client = Some(c);
        }
        let c = self.client.as_mut().expect("client");
        let started = Instant::now();
        let res = tokio::time::timeout(
            Duration::from_secs(5),
            c.call("terminal.list", json!({"all": true})),
        )
        .await;
        let list = match res {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => {
                self.client = None;
                self.raw = None;
                return Err(e.into());
            }
            Err(_) => {
                self.client = None;
                self.raw = None;
                anyhow::bail!("terminal.list timed out");
            }
        };
        let raw = list["terminals"].to_string();
        let hash = {
            use std::hash::{Hash, Hasher};
            let mut h = std::collections::hash_map::DefaultHasher::new();
            raw.hash(&mut h);
            h.finish()
        };
        self.raw = Some((hash, raw, started));
        let now: BTreeMap<String, RemoteSession> = list["terminals"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(remote_session)
                    .map(|s| (s.address.clone(), s))
                    .collect()
            })
            .unwrap_or_default();
        self.diff(now);
        Ok(())
    }

    fn diff(&mut self, now: BTreeMap<String, RemoteSession>) {
        for (addr, s) in &now {
            match self.known.get(addr) {
                None => {
                    self.events.push(SessionEvent::Created(s.clone()));
                    if s.state == "finished" {
                        self.events.push(SessionEvent::Finished {
                            address: addr.clone(),
                            exit_code: s.exit_code,
                        });
                    }
                }
                Some(old) if old.state != "finished" && s.state == "finished" => {
                    self.events.push(SessionEvent::Finished {
                        address: addr.clone(),
                        exit_code: s.exit_code,
                    });
                }
                Some(old) if old.status != s.status => self.status_changed = true,
                _ => {}
            }
        }
        for addr in self.known.keys() {
            if !now.contains_key(addr) {
                self.events.push(SessionEvent::Removed {
                    address: addr.clone(),
                });
            }
        }
        self.known = now;
    }

    pub fn live_count(&self) -> u32 {
        self.known.values().filter(|s| s.state == "live").count() as u32
    }

    /// Live terminals whose agent isn't sitting idle after its turn.
    pub fn busy_count(&self) -> u32 {
        self.known
            .values()
            .filter(|s| s.state == "live" && !matches!(s.status.as_deref(), Some("done" | "idle")))
            .count() as u32
    }

    /// The last good poll's list: its hash, its JSON, when the poll started.
    pub fn snapshot(&self) -> Option<(u64, &str, Instant)> {
        self.raw.as_ref().map(|(h, r, t)| (*h, r.as_str(), *t))
    }

    pub fn sessions(&self) -> Vec<RemoteSession> {
        self.known.values().cloned().collect()
    }

    /// Whether a session's status changed since the last call.
    pub fn take_status_changed(&mut self) -> bool {
        std::mem::take(&mut self.status_changed)
    }

    pub fn take_events(&mut self) -> Vec<SessionEvent> {
        std::mem::take(&mut self.events)
    }
}

/// Convert a herdr-core `Terminal` object.
pub fn remote_session(t: &Value) -> Option<RemoteSession> {
    Some(RemoteSession {
        address: t.get("address")?.as_str()?.to_string(),
        name: t.get("name").and_then(Value::as_str).map(String::from),
        argv: t
            .get("argv")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default(),
        cwd: t
            .get("cwd")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        state: t
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or("live")
            .to_string(),
        // After `hello` (generation 1) the core reports
        // {"app": "claude-code", "state": "done"}; older clients get "done".
        status: match t.get("status") {
            Some(Value::String(s)) => Some(s.clone()),
            Some(Value::Object(o)) => o.get("state").and_then(Value::as_str).map(String::from),
            _ => None,
        },
        exit_code: t.get("exit_code").and_then(Value::as_i64).map(|c| c as i32),
        created_ms: t.get("created_ms").and_then(Value::as_u64).unwrap_or(0),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rs(addr: &str, state: &str) -> RemoteSession {
        RemoteSession {
            address: addr.into(),
            name: None,
            argv: vec![],
            cwd: "/".into(),
            state: state.into(),
            status: None,
            exit_code: if state == "finished" { Some(0) } else { None },
            created_ms: 0,
        }
    }

    #[test]
    fn tracker_diffs() {
        let mut t = SessionTracker::default();
        t.diff([("t1".into(), rs("t1", "live"))].into());
        assert_eq!(
            t.take_events(),
            vec![SessionEvent::Created(rs("t1", "live"))]
        );
        assert_eq!(t.live_count(), 1);
        t.diff(
            [
                ("t1".into(), rs("t1", "finished")),
                ("t2".into(), rs("t2", "live")),
            ]
            .into(),
        );
        let ev = t.take_events();
        assert!(ev.contains(&SessionEvent::Finished {
            address: "t1".into(),
            exit_code: Some(0)
        }));
        assert!(ev.contains(&SessionEvent::Created(rs("t2", "live"))));
        assert_eq!(t.live_count(), 1);
        assert!(!t.take_status_changed());
        t.take_events();
        let done = RemoteSession {
            status: Some("done".into()),
            ..rs("t2", "live")
        };
        t.diff(
            [
                ("t1".into(), rs("t1", "finished")),
                ("t2".into(), done.clone()),
            ]
            .into(),
        );
        assert!(t.take_status_changed(), "working -> done is news");
        assert!(!t.take_status_changed());
        t.diff([("t2".into(), rs("t2", "live"))].into());
        assert_eq!(
            t.take_events(),
            vec![SessionEvent::Removed {
                address: "t1".into()
            }]
        );
    }

    #[test]
    fn idle_agents_are_live_but_not_busy() {
        let mut t = SessionTracker::default();
        let with = |addr: &str, state: &str, status: Option<&str>| RemoteSession {
            status: status.map(String::from),
            ..rs(addr, state)
        };
        t.diff(
            [
                ("t1".into(), with("t1", "live", Some("working"))),
                ("t2".into(), with("t2", "live", Some("done"))),
                ("t3".into(), with("t3", "live", Some("idle"))),
                ("t4".into(), with("t4", "live", Some("blocked"))),
                ("t5".into(), with("t5", "live", None)),
                ("t6".into(), with("t6", "finished", Some("done"))),
            ]
            .into(),
        );
        assert_eq!(
            t.live_count(),
            5,
            "scale-down still sees every live terminal"
        );
        assert_eq!(
            t.busy_count(),
            3,
            "working, blocked and a plain shell take slots"
        );
        let v = json!({"address":"t9","state":"live","status":"done"});
        assert_eq!(remote_session(&v).unwrap().status.as_deref(), Some("done"));
        // The shape a core sends after `hello`, which the agent always sends.
        let v =
            json!({"address":"t9","state":"live","status":{"app":"claude-code","state":"done"}});
        assert_eq!(remote_session(&v).unwrap().status.as_deref(), Some("done"));
        let v = json!({"address":"t9","state":"live","status":null});
        assert_eq!(remote_session(&v).unwrap().status, None);
    }

    #[test]
    fn terminal_json() {
        let v = json!({"address":"t3","argv":["bash"],"cwd":"/w","state":"finished","exit_code":2,"created_ms":5,"name":null});
        let s = remote_session(&v).unwrap();
        assert_eq!(s.address, "t3");
        assert_eq!(s.exit_code, Some(2));
        assert_eq!(s.name, None);
    }
}
