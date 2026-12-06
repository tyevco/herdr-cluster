//! Agent listener: token handshake, yamux, and the per-pod control loop.

use std::sync::Arc;
use std::time::Duration;

use herdr_proto::control::*;
use herdr_proto::{read_msg, spawn_mux, write_msg, StreamHeader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

use crate::registry::{DrainState, PodEntry};
use crate::store::{now_ms, Batch, PersistedSession, SessionState};
use crate::Shared;

pub async fn serve(listener: TcpListener, shared: Arc<Shared>) {
    let slots = Arc::new(tokio::sync::Semaphore::new(crate::MAX_AGENT_CONNS));
    loop {
        match listener.accept().await {
            Ok((sock, peer)) => {
                let Ok(slot) = slots.clone().try_acquire_owned() else {
                    tracing::warn!(%peer, "agent refused: {} connections already open", crate::MAX_AGENT_CONNS);
                    continue;
                };
                let shared = shared.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle(sock, shared).await {
                        tracing::warn!(%peer, "agent connection: {e:#}");
                    }
                    drop(slot);
                });
            }
            Err(e) => {
                tracing::warn!("agent accept: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// Constant-time token comparison.
fn token_ok(given: &str, want: &str) -> bool {
    let (a, b) = (given.as_bytes(), want.as_bytes());
    let mut diff = a.len() ^ b.len();
    for i in 0..a.len().max(b.len()) {
        diff |= (*a.get(i).unwrap_or(&0) ^ *b.get(i).unwrap_or(&0)) as usize;
    }
    diff == 0
}

/// Refuse a handshake with `why`, telling the agent.
async fn refuse(sock: &mut TcpStream, why: String) -> anyhow::Error {
    write_msg(sock, &HandshakeReply::Rejected(why.clone()))
        .await
        .ok();
    anyhow::anyhow!("rejected agent: {why}")
}

async fn handle(mut sock: TcpStream, shared: Arc<Shared>) -> anyhow::Result<()> {
    sock.set_nodelay(true)?;
    let hs: Handshake = tokio::time::timeout(Duration::from_secs(5), read_msg(&mut sock))
        .await??
        .ok_or_else(|| anyhow::anyhow!("closed before handshake"))?;
    if hs.protocol != CONTROL_PROTOCOL {
        return Err(refuse(&mut sock, format!("protocol {} unsupported", hs.protocol)).await);
    }
    // Who is this? With k8s auth the token names the pod; the agent's own
    // claim (below) must agree with it.
    let verified: Option<String> = match &shared.auth {
        Some(auth) => match auth.pod_for(&hs.token).await {
            Ok(pod) => Some(pod),
            Err(why) => return Err(refuse(&mut sock, why).await),
        },
        None => {
            if shared.cfg.token.is_empty() || !token_ok(&hs.token, &shared.cfg.token) {
                return Err(refuse(&mut sock, "bad token".into()).await);
            }
            None
        }
    };
    if let Some(pod) = &verified {
        if !shared.registry.is_member(pod) {
            return Err(refuse(
                &mut sock,
                format!("{pod} is not a pod of a worker StatefulSet"),
            )
            .await);
        }
    }
    write_msg(&mut sock, &HandshakeReply::Accepted).await?;

    let (opener, mut inbound, mux_task) = spawn_mux(sock, yamux::Mode::Server);
    let mut ctrl = tokio::time::timeout(Duration::from_secs(10), inbound.recv())
        .await?
        .ok_or_else(|| anyhow::anyhow!("no control stream"))?;
    let (pod, node, version) = match read_msg::<_, StreamHeader>(&mut ctrl).await? {
        Some(StreamHeader::Control {
            pod_name,
            node_name,
            agent_version,
        }) => (pod_name, node_name, agent_version),
        other => anyhow::bail!("first stream was not Control: {other:?}"),
    };
    anyhow::ensure!(
        crate::auth::valid_pod_name(&pod),
        "invalid pod name {pod:?}"
    );
    if let Some(v) = &verified {
        anyhow::ensure!(
            &pod == v,
            "agent with {v}'s token claimed to be {pod:?}; dropped"
        );
    }
    // Without k8s auth the claim is all there is, but it must still name a
    // worker pod when the pod watch follows them.
    anyhow::ensure!(
        shared.registry.is_member(&pod),
        "{pod} is not a pod of a worker StatefulSet"
    );

    // A newer verified connection for the same pod replaces the old one (see
    // `Registry::insert`): only that pod holds a token for its name, so the
    // newcomer is the pod's own agent reconnecting before the old link timed
    // out, or something already in control of that pod.
    let conn_id = shared.registry.next_conn_id();
    let (ctl_tx, mut ctl_rx) = mpsc::channel::<ClusterToAgent>(32);
    shared.registry.insert(PodEntry::new(
        pod.clone(),
        node.clone(),
        version.clone(),
        conn_id,
        opener,
        ctl_tx,
    ));
    tracing::info!(%pod, %node, %version, "worker connected");

    let (mut rd, mut wr) = tokio::io::split(ctrl);
    let writer = tokio::spawn(async move {
        while let Some(m) = ctl_rx.recv().await {
            if write_msg(&mut wr, &m).await.is_err() {
                break;
            }
        }
    });

    let s2 = shared.clone();
    let pod2 = pod.clone();
    let reader = tokio::spawn(async move {
        loop {
            match read_msg::<_, AgentMessage>(&mut rd).await {
                Ok(Some(msg)) => on_message(&s2, &pod2, conn_id, msg).await,
                Ok(None) => break,
                Err(e) => {
                    tracing::warn!(pod = %pod2, "control stream: {e}");
                    break;
                }
            }
        }
    });
    shared
        .registry
        .set_abort(&pod, conn_id, reader.abort_handle());

    // Streams the agent opens later: `hc` clients inside the pod.
    let s3 = shared.clone();
    let pod3 = pod.clone();
    let rpc_slots = Arc::new(tokio::sync::Semaphore::new(crate::MAX_CLIENT_RPC_PER_POD));
    let drain_inbound = tokio::spawn(async move {
        while let Some(mut s) = inbound.recv().await {
            let shared = s3.clone();
            let pod = pod3.clone();
            let Ok(slot) = rpc_slots.clone().try_acquire_owned() else {
                tracing::warn!(%pod, "hc client refused: {} already open from this pod", crate::MAX_CLIENT_RPC_PER_POD);
                continue;
            };
            tokio::spawn(async move {
                let _slot = slot;
                match read_msg::<_, StreamHeader>(&mut s).await {
                    Ok(Some(StreamHeader::ClientRpc { .. }))
                        if shared.registry.pool_of_pod(&pod).is_some() =>
                    {
                        tracing::warn!(%pod, "in-pod hc refused: the pod belongs to a brokered pool");
                        shared.audit.record(
                            &format!("pod:{pod}"),
                            "pod",
                            "hc",
                            Some(&pod),
                            "forbidden",
                        );
                        crate::frontend::refuse_in_pod(s, &pod).await;
                    }
                    Ok(Some(StreamHeader::ClientRpc { caller_terminal })) => {
                        let origin = crate::frontend::Origin {
                            pod,
                            caller_terminal,
                        };
                        crate::frontend::serve_conn_from(s, shared, Some(origin)).await;
                    }
                    Ok(Some(other)) => tracing::warn!(%pod, "unexpected agent stream {other:?}"),
                    Ok(None) => {}
                    Err(e) => tracing::warn!(%pod, "bad agent stream header: {e}"),
                }
            });
        }
    });

    let _ = reader.await;
    writer.abort();
    drain_inbound.abort();
    mux_task.abort();
    disconnected(&shared, &pod, conn_id, "connection closed");
    Ok(())
}

/// A pod is gone: unregister and orphan its running sessions.
pub fn disconnected(shared: &Shared, pod: &str, conn_id: u64, why: &str) {
    // Orphan the sessions before the pod leaves the registry: a listing in
    // between would otherwise see neither the pod's live sessions nor the
    // orphans. If the pod reconnects meanwhile, its next sync marks the
    // sessions still alive Running again.
    if !shared.registry.is_current(pod, conn_id) {
        return;
    }
    let n = shared.store.mark_orphaned(pod).unwrap_or_else(|e| {
        tracing::error!("store: {e}");
        0
    });
    if shared.registry.remove(pod, conn_id) {
        tracing::warn!(%pod, orphaned = n, "worker lost: {why}");
    }
}

async fn on_message(shared: &Arc<Shared>, pod: &str, conn_id: u64, msg: AgentMessage) {
    let reg = &shared.registry;
    match msg {
        AgentMessage::Heartbeat(Heartbeat {
            health: h,
            terminals,
        }) => {
            let parsed = terminals
                .as_ref()
                .and_then(|t| t.list.as_deref())
                .and_then(
                    |l| match serde_json::from_str::<Vec<serde_json::Value>>(l) {
                        Ok(v) => Some(v),
                        Err(e) => {
                            tracing::warn!(%pod, "unreadable terminal list in heartbeat: {e}");
                            None
                        }
                    },
                );
            let usable = terminals
                .as_ref()
                .filter(|t| t.list.is_none() || parsed.is_some());
            reg.note_terminals(pod, conn_id, usable, parsed);
            reg.update(pod, conn_id, |p| {
                p.health = Some(h);
                p.last_heartbeat = Some(std::time::Instant::now());
            });
        }
        AgentMessage::WorkspaceSnapshot(repos) => {
            tracing::debug!(%pod, repos = repos.len(), "workspace snapshot");
            reg.update(pod, conn_id, |p| p.repos = repos);
        }
        AgentMessage::DrainAck(d) => {
            reg.update(pod, conn_id, |p| {
                p.drain = if d {
                    DrainState::Acked(std::time::Instant::now())
                } else {
                    DrainState::Active
                };
            });
        }
        AgentMessage::SessionSync(mut list) => {
            let cap = shared.cfg.wal_sessions_per_pod;
            if list.len() > cap {
                tracing::warn!(%pod, sessions = list.len(), cap, "session list over the cap; keeping the first {cap}");
                list.truncate(cap);
            }
            let repos = reg.with_pod(pod, |p| p.repos.clone()).unwrap_or_default();
            let (s2, p2, l2) = (shared.clone(), pod.to_string(), list.clone());
            let res =
                tokio::task::spawn_blocking(move || sync_sessions(&s2, &p2, &l2, &repos)).await;
            match res {
                Ok(Err(e)) => tracing::error!("store: {e}"),
                Err(e) => tracing::error!("store task: {e}"),
                Ok(Ok(())) => {}
            }
            // Holders: keep those still live; take up any the WAL knows of
            // (the cluster restarted, or the pod reconnected).
            let live: Vec<String> = list
                .iter()
                .filter(|s| s.state != "finished")
                .map(|s| s.address.clone())
                .collect();
            reg.retain_holders(pod, &live);
            for row in shared.store.list_pod(pod).unwrap_or_default() {
                let local = row.session_id.rsplit('/').next().unwrap_or("");
                if row.holder
                    && row.state == SessionState::Running
                    && live.iter().any(|a| a == local)
                {
                    if let Some(owner) = &row.owner {
                        reg.restore_holder(pod, owner, local);
                    }
                }
            }
            // Agents whose turn just ended or who wait for an answer: tell
            // their owners (sessions this connection already knew of only).
            let changed = reg
                .update(pod, conn_id, |p| {
                    let turned: Vec<RemoteSession> = list
                        .iter()
                        .filter(|s| s.state == "live")
                        .filter(|s| {
                            let now = s.status.as_deref().unwrap_or("");
                            crate::notify::worth_telling(now)
                                && p.sessions.iter().any(|o| {
                                    o.address == s.address && o.status.as_deref() != Some(now)
                                })
                        })
                        .cloned()
                        .collect();
                    p.sessions = list;
                    turned
                })
                .unwrap_or_default();
            if shared.notifier.enabled() {
                for s in changed {
                    let id = format!("{pod}/{}", s.address);
                    let Some(owner) = crate::frontend::terminal_owner(shared, &id) else {
                        continue;
                    };
                    shared.notifier.tell(
                        &shared.cfg.name,
                        &owner,
                        &id,
                        s.name.as_deref(),
                        s.status.as_deref().unwrap_or(""),
                    );
                }
            }
        }
        AgentMessage::SessionEvent(ev) => {
            match &ev {
                SessionEvent::Finished { address, .. } | SessionEvent::Removed { address } => {
                    reg.holder_gone(pod, address)
                }
                SessionEvent::Created(_) => {}
            }
            let repos = reg.with_pod(pod, |p| p.repos.clone()).unwrap_or_default();
            let owner = reg.owner_of_pod(pod);
            let (shared, pod) = (shared.clone(), pod.to_string());
            let res = tokio::task::spawn_blocking(move || {
                let cap = shared.cfg.wal_sessions_per_pod;
                shared.store.batch(|b| match ev {
                    SessionEvent::Created(s) => {
                        record_in(b, &pod, &s, &repos, cap, owner.as_deref())
                    }
                    SessionEvent::Finished { address, exit_code } => {
                        let id = format!("{pod}/{address}");
                        if let Some(mut row) = b.get(&id)? {
                            row.state = SessionState::Exited(exit_code.unwrap_or(-1));
                            row.updated_at = now_ms();
                            b.put(&row)?;
                        }
                        Ok(())
                    }
                    SessionEvent::Removed { address } => {
                        b.remove(&format!("{pod}/{address}")).map(|_| ())
                    }
                })
            })
            .await;
            match res {
                Ok(Err(e)) => tracing::error!("store: {e}"),
                Err(e) => tracing::error!("store task: {e}"),
                Ok(Ok(())) => {}
            }
        }
    }
}

fn state_of(s: &RemoteSession) -> SessionState {
    if s.state == "finished" {
        SessionState::Exited(s.exit_code.unwrap_or(-1))
    } else {
        SessionState::Running
    }
}

/// Insert or refresh one session in the WAL.
pub fn record(
    shared: &Shared,
    pod: &str,
    s: &RemoteSession,
    repos: &[RepoInfo],
) -> crate::store::Result<()> {
    let cap = shared.cfg.wal_sessions_per_pod;
    let owner = shared.registry.owner_of_pod(pod);
    shared
        .store
        .batch(|b| record_in(b, pod, s, repos, cap, owner.as_deref()))
}

/// [`record`] inside a transaction. A pod has at most `cap` rows: a new one
/// past that displaces the pod's oldest finished row, or is not recorded.
/// A new row belongs to `default_owner` (the pod's owner) until the cluster
/// records who started it.
pub fn record_in(
    b: &mut Batch<'_, '_>,
    pod: &str,
    s: &RemoteSession,
    repos: &[RepoInfo],
    cap: usize,
    default_owner: Option<&str>,
) -> crate::store::Result<()> {
    let id = format!("{pod}/{}", s.address);
    let existing = b.get(&id)?;
    // The same address with another creation time is a new terminal (the
    // pod's core restarted and counts from t1 again): it inherits nothing,
    // above all not the old one's place in someone's run tree.
    // The old row goes the usual way: its children move up to its parent.
    let existing = match existing {
        Some(e)
            if e.core_created_ms != 0 && s.created_ms != 0 && e.core_created_ms != s.created_ms =>
        {
            b.remove(&id)?;
            None
        }
        e => e,
    };
    if existing.is_none() {
        let rows = b.pod_rows(pod)?;
        if rows.len() >= cap {
            let oldest_done = rows
                .iter()
                .filter(|r| r.state != SessionState::Running)
                .min_by_key(|r| r.updated_at);
            match oldest_done {
                Some(r) => {
                    let gone = r.session_id.clone();
                    b.remove(&gone)?;
                }
                None => {
                    tracing::warn!(%pod, cap, "WAL full for this pod; not recording {id}");
                    return Ok(());
                }
            }
        }
    }
    let repo_remote = existing
        .as_ref()
        .and_then(|e| e.repo_remote.clone())
        .or_else(|| repo_for_cwd(repos, &s.cwd));
    let now = now_ms();
    let p = PersistedSession {
        session_id: id,
        name: s.name.clone(),
        pod_name: pod.to_string(),
        cwd: s.cwd.clone(),
        command: s.argv.clone(),
        repo_remote,
        state: state_of(s),
        created_at: existing
            .as_ref()
            .map(|e| e.created_at)
            .unwrap_or(if s.created_ms > 0 { s.created_ms } else { now }),
        updated_at: existing
            .as_ref()
            .filter(|e| e.state == state_of(s))
            .map(|e| e.updated_at)
            .unwrap_or(now),
        parent: existing.as_ref().and_then(|e| e.parent.clone()),
        started_by: existing.as_ref().and_then(|e| e.started_by.clone()),
        core_created_ms: if s.created_ms > 0 {
            s.created_ms
        } else {
            existing.as_ref().map(|e| e.core_created_ms).unwrap_or(0)
        },
        owner: match &existing {
            // A row recorded before the pod's owner was known takes it now.
            Some(e) => e.owner.clone().or_else(|| default_owner.map(String::from)),
            None => default_owner.map(String::from),
        },
        owner_admin: existing.as_ref().is_some_and(|e| e.owner_admin),
        holder: existing.as_ref().is_some_and(|e| e.holder),
    };
    if existing.as_ref() != Some(&p) {
        b.put(&p)?;
    }
    Ok(())
}

pub fn repo_for_cwd(repos: &[RepoInfo], cwd: &str) -> Option<String> {
    let cwd = cwd.trim_end_matches('/');
    repos
        .iter()
        .find(|r| {
            let p = r.path.trim_end_matches('/');
            cwd == p || cwd.starts_with(&format!("{p}/"))
        })
        .and_then(|r| r.remote.clone())
}

/// Reconcile the WAL with a pod's full session list, in one transaction.
fn sync_sessions(
    shared: &Shared,
    pod: &str,
    list: &[RemoteSession],
    repos: &[RepoInfo],
) -> crate::store::Result<()> {
    let cap = shared.cfg.wal_sessions_per_pod;
    let owner = shared.registry.owner_of_pod(pod);
    shared.store.batch(|b| {
        for s in list {
            record_in(b, pod, s, repos, cap, owner.as_deref())?;
        }
        // Running sessions the pod no longer reports were lost.
        for mut row in b.pod_rows(pod)? {
            let local = row
                .session_id
                .strip_prefix(&format!("{pod}/"))
                .unwrap_or(&row.session_id);
            let present = list.iter().any(|s| s.address == local);
            if !present && row.state == SessionState::Running {
                row.state = SessionState::Orphaned;
                row.updated_at = now_ms();
                b.put(&row)?;
            }
        }
        Ok(())
    })
}

/// Every second: pods without a heartbeat for `orphan_after` are cut off.
/// Every minute: old finished and orphaned rows leave the WAL.
pub async fn reaper(shared: Arc<Shared>) {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut n: u64 = 0;
    loop {
        tick.tick().await;
        n += 1;
        if n >= 60 {
            n = 0;
            let s = shared.clone();
            let pruned = tokio::task::spawn_blocking(move || {
                let now = now_ms();
                let ms = |d: Duration| now.saturating_sub(d.as_millis() as u64);
                s.store
                    .prune(ms(s.cfg.wal_exited_ttl), ms(s.cfg.wal_orphaned_ttl))
            })
            .await;
            match pruned {
                Ok(Ok(0)) => {}
                Ok(Ok(k)) => tracing::info!(rows = k, "pruned old sessions from the WAL"),
                Ok(Err(e)) => tracing::error!("store: {e}"),
                Err(e) => tracing::error!("prune task: {e}"),
            }
        }
        for (pod, conn_id) in shared.registry.stale(shared.cfg.orphan_after) {
            if let Some(Some(a)) = shared.registry.with_pod(&pod, |p| p.abort.clone()) {
                a.abort();
            }
            disconnected(&shared, &pod, conn_id, "heartbeat timeout");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_compare() {
        assert!(token_ok("abc", "abc"));
        assert!(!token_ok("abd", "abc"));
        assert!(!token_ok("ab", "abc"));
        assert!(!token_ok("", "abc"));
    }

    #[test]
    fn cwd_repo() {
        let repos = vec![RepoInfo {
            path: "/workspace/app".into(),
            remote: Some("r".into()),
            branch: None,
            has_warm_cache: false,
        }];
        assert_eq!(repo_for_cwd(&repos, "/workspace/app/src"), Some("r".into()));
        assert_eq!(repo_for_cwd(&repos, "/workspace/apple"), None);
    }
}
