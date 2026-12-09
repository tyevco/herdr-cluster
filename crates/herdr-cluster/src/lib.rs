//! herdr-cluster: one herdr-core endpoint in front of many worker pods.

pub mod agents;
pub mod audit;
pub mod auth;
pub mod config;
pub mod frontend;
pub mod identity;
pub mod k8s;
pub mod notify;
pub mod registry;
pub mod scheduler;
pub mod store;
pub mod upstream;
pub mod workload;

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use serde_json::{json, Value};
use tokio::net::TcpListener;

pub use config::ClusterConfig;

/// Client connections (TCP and unix socket together) served at once.
pub const MAX_CLIENT_CONNS: usize = 256;
/// Agent connections (pods, and handshakes in progress) at once.
pub const MAX_AGENT_CONNS: usize = 256;
/// `hc` clients one pod may have connected through its agent at once.
pub const MAX_CLIENT_RPC_PER_POD: usize = 32;

/// Version reported to clients until a worker's core tells us its own.
pub const HC_COMPAT_VERSION: &str = "0.1.23";

/// State shared by every listener and task.
pub struct Shared {
    pub cfg: ClusterConfig,
    pub registry: Arc<registry::Registry>,
    pub store: store::Store,
    pub admission: scheduler::Admission,
    pub started: Instant,
    pub core_id: String,
    /// Checks worker tokens (`--auth k8s`); `None` in shared-token mode.
    pub auth: Option<auth::Authenticator>,
    /// Identifies tailnet clients (`--client-auth tailscale`).
    pub clients: Option<identity::ClientAuth>,
    /// Identifies clients on the second tailnet (`HERDR_TS2_*`).
    pub clients2: Option<identity::ClientAuth>,
    /// Verifies workloads on `HERDR_WORKLOAD_LISTEN` (lane 2).
    pub workloads: Option<workload::WorkloadAuth>,
    /// Admission for users' runs (`cluster.admission`); kept in the store.
    pub admission_open: std::sync::atomic::AtomicBool,
    /// Runs being placed (queued or starting), per owner: they count toward
    /// the owner's quota until the WAL has them.
    pub placing: Mutex<std::collections::HashMap<String, usize>>,
    pub audit: audit::Audit,
    /// Idle line clients to the workers' cores.
    pub lines: upstream::LinePool,
    /// Owners' done/blocked webhooks.
    pub notifier: notify::Notifier,
    scaler_status: Mutex<Value>,
}

impl Shared {
    /// The herdr-core version reported to clients (they compare versions on
    /// `hello`): `--core-version`, else the oldest the workers' cores run,
    /// else hc 0.1.23's. One worker cannot raise it for the rest.
    pub fn core_version(&self) -> String {
        if let Some(v) = &self.cfg.core_version {
            return v.clone();
        }
        oldest_version(self.registry.core_versions())
            .unwrap_or_else(|| HC_COMPAT_VERSION.to_string())
    }

    /// The herdr-core version a workload (lane 2) is told on `hello`: the
    /// oldest its own pools' connected pods run, so a lane 1 pod on an older
    /// core does not hold a pool back (nor a newer one push it forward).
    /// `--core-version` still wins; with no pool pod heard from, hc 0.1.23's.
    pub fn core_version_of_pools(&self, pools: &[String]) -> String {
        if let Some(v) = &self.cfg.core_version {
            return v.clone();
        }
        oldest_version(self.registry.core_versions_of_pools(pools))
            .unwrap_or_else(|| HC_COMPAT_VERSION.to_string())
    }

    /// The features every connected worker's core announces (a client treats
    /// a missing one as an older core), or hc 0.1.23's until one has been
    /// heard from. One worker can take a feature away, never add one.
    pub fn core_features(&self) -> Vec<String> {
        let mut sets = self.registry.core_features().into_iter();
        let Some(first) = sets.next() else {
            return frontend::FEATURES.iter().map(|f| f.to_string()).collect();
        };
        sets.fold(first, |acc, s| {
            acc.into_iter().filter(|f| s.contains(f)).collect()
        })
    }

    pub fn scaler_status(&self) -> Value {
        self.scaler_status.lock().expect("lock").clone()
    }

    pub fn set_scaler_status(&self, v: Value) {
        *self.scaler_status.lock().expect("lock") = v;
    }
}

/// A running cluster (listeners bound, tasks spawned).
pub struct Running {
    pub shared: Arc<Shared>,
    pub agent_addr: SocketAddr,
    pub client_addr: Option<SocketAddr>,
    /// The tailnet (PROXY protocol) listener, with `--client-auth tailscale`.
    pub ts_addr: Option<SocketAddr>,
    /// The second tailnet's listener (`HERDR_TS2_LISTEN`).
    pub ts2_addr: Option<SocketAddr>,
    /// The workload listener (`HERDR_WORKLOAD_LISTEN`).
    pub workload_addr: Option<SocketAddr>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Running {
    /// Resolves when any listener task exits (they only exit on fatal errors).
    pub async fn wait(&mut self) {
        let (r, _, _) = futures::future::select_all(self.tasks.iter_mut()).await;
        if let Err(e) = r {
            tracing::error!("cluster task failed: {e}");
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        for t in &self.tasks {
            t.abort();
        }
    }
}

/// The oldest of `versions` (by [`version_key`]).
pub(crate) fn oldest_version(versions: impl IntoIterator<Item = String>) -> Option<String> {
    versions.into_iter().min_by_key(|v| version_key(v))
}

/// `0.1.23` -> `[0, 1, 23]`; text that is not a number sorts last.
fn version_key(v: &str) -> Vec<u64> {
    v.split(['.', '-', '+'])
        .map(|p| p.parse().unwrap_or(u64::MAX))
        .collect()
}

fn load_core_id(store: &store::Store) -> String {
    const KEY: &str = "__herdr_cluster/core_id";
    if let Ok((Value::String(id), _)) = store.doc_get(KEY) {
        return id;
    }
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos(),
    );
    h.write_u32(std::process::id());
    let a = h.finish();
    let mut h2 = std::collections::hash_map::RandomState::new().build_hasher();
    h2.write_u64(a);
    let id = format!("{:016x}{:016x}", a, h2.finish());
    let _ = store.doc_set(KEY, &Value::String(id.clone()), None);
    id
}

/// Where `cluster.admission` keeps its state.
pub const ADMISSION_DOC: &str = "__herdr_cluster/admission";

fn load_admission(store: &store::Store) -> bool {
    match store.doc_get(ADMISSION_DOC) {
        Ok((v, _)) => v.get("open").and_then(Value::as_bool).unwrap_or(true),
        // Unreadable state: closed, so an operator looks.
        Err(_) => false,
    }
}

/// Bind listeners and start every background task (shared-token agents).
pub async fn start(
    cfg: ClusterConfig,
    scaler: Option<Arc<dyn k8s::Scaler>>,
) -> anyhow::Result<Running> {
    start_with(cfg, scaler, None).await
}

/// [`start`], with what checks worker tokens in `--auth k8s` mode.
pub async fn start_with(
    cfg: ClusterConfig,
    scaler: Option<Arc<dyn k8s::Scaler>>,
    reviewer: Option<Box<dyn auth::TokenReviewer>>,
) -> anyhow::Result<Running> {
    start_full(cfg, scaler, reviewer, None).await
}

/// [`start_with`], with what checks workload tokens on
/// `HERDR_WORKLOAD_LISTEN` (needed when it is set).
pub async fn start_full(
    cfg: ClusterConfig,
    scaler: Option<Arc<dyn k8s::Scaler>>,
    reviewer: Option<Box<dyn auth::TokenReviewer>>,
    workload_reviewer: Option<Box<dyn auth::TokenReviewer>>,
) -> anyhow::Result<Running> {
    let store = store::Store::open(&cfg.db)?;
    let core_id = cfg.core_id.clone().unwrap_or_else(|| load_core_id(&store));
    let registry = registry::Registry::new();
    registry.set_legacy(&cfg.statefulset);
    registry.set_pool_owners(cfg.workload_pools.pool_owners());
    if !cfg.follow_worker_sets {
        registry.mark_fleet_loaded();
    }
    let auth = match cfg.auth {
        auth::AuthMode::K8s => {
            let r =
                reviewer.ok_or_else(|| anyhow::anyhow!("--auth k8s needs a TokenReview client"))?;
            // Until the pod watch lists the StatefulSet, no pod is a member.
            registry.set_members(Some(Default::default()));
            Some(auth::Authenticator::new(
                r,
                &cfg.worker_service_account,
                &cfg.namespace,
            ))
        }
        auth::AuthMode::Shared => None,
    };
    let admission_open = load_admission(&store);
    let clients = match cfg.client_auth {
        identity::ClientAuthMode::Tailscale => {
            anyhow::ensure!(
                !cfg.ts_capability.is_empty(),
                "--client-auth tailscale needs HERDR_TS_CAPABILITY"
            );
            Some(identity::ClientAuth {
                whois: Box::new(identity::LocalApi::new(cfg.ts_socket.clone())),
                capability: cfg.ts_capability.clone(),
                logins: None,
            })
        }
        identity::ClientAuthMode::None => None,
    };
    let clients2 = cfg.ts2.as_ref().map(|t| identity::ClientAuth {
        whois: Box::new(identity::LocalApi::new(t.socket.clone())),
        capability: t.capability.clone(),
        logins: Some(t.logins.clone()),
    });
    let workloads = match &cfg.workload_listen {
        Some(_) => {
            let r = workload_reviewer.ok_or_else(|| {
                anyhow::anyhow!("HERDR_WORKLOAD_LISTEN needs a TokenReview client")
            })?;
            Some(workload::WorkloadAuth::new(
                r,
                &cfg.workload_audience,
                cfg.workload_pools.clone(),
            ))
        }
        None => None,
    };
    let admission =
        scheduler::Admission::new(registry.clone(), cfg.sched.clone(), cfg.admission_timeout);
    let shared = Arc::new(Shared {
        registry,
        store,
        admission,
        started: Instant::now(),
        core_id,
        auth,
        clients,
        clients2,
        workloads,
        admission_open: std::sync::atomic::AtomicBool::new(admission_open),
        placing: Mutex::new(Default::default()),
        audit: if cfg.audit_stdout {
            audit::Audit::Stdout
        } else {
            audit::Audit::Memory(Mutex::new(Vec::new()))
        },
        lines: Default::default(),
        notifier: notify::Notifier::new(cfg.notify_webhooks_file.clone()),
        scaler_status: Mutex::new(json!({"enabled": scaler.is_some()})),
        cfg,
    });

    // Sessions marked Running from a previous run of the cluster have no live
    // pod until their agents reconnect; their sync will set them right.
    let mut tasks = Vec::new();

    let agent_l = TcpListener::bind(&shared.cfg.agent_listen).await?;
    let agent_addr = agent_l.local_addr()?;
    tracing::info!(%agent_addr, "agent listener");
    tasks.push(tokio::spawn(agents::serve(agent_l, shared.clone())));
    tasks.push(tokio::spawn(agents::reaper(shared.clone())));
    {
        let s = shared.clone();
        tasks.push(tokio::spawn(async move {
            let mut tick = tokio::time::interval(upstream::POOL_IDLE / 2);
            loop {
                tick.tick().await;
                s.lines.sweep(|pod| s.registry.with_pod(pod, |p| p.conn_id));
            }
        }));
    }

    let client_slots = Arc::new(tokio::sync::Semaphore::new(MAX_CLIENT_CONNS));
    let mut client_addr = None;
    if let Some(addr) = &shared.cfg.client_listen {
        let l = TcpListener::bind(addr).await?;
        client_addr = Some(l.local_addr()?);
        tracing::info!(addr = %l.local_addr()?, "client TCP listener");
        let s = shared.clone();
        let slots = client_slots.clone();
        tasks.push(tokio::spawn(async move {
            loop {
                match l.accept().await {
                    Ok((sock, peer)) => {
                        let Ok(slot) = slots.clone().try_acquire_owned() else {
                            tracing::warn!(%peer, "client refused: {MAX_CLIENT_CONNS} connections already open");
                            continue;
                        };
                        let _ = sock.set_nodelay(true);
                        let s = s.clone();
                        tokio::spawn(async move {
                            frontend::serve_conn(sock, s).await;
                            drop(slot);
                        });
                    }
                    Err(e) => {
                        tracing::warn!("client accept: {e}");
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                }
            }
        }));
    }

    let mut ts_addr = None;
    if let (Some(addr), Some(_)) = (&shared.cfg.ts_listen, &shared.clients) {
        let l = TcpListener::bind(addr).await?;
        ts_addr = Some(l.local_addr()?);
        tracing::info!(addr = %l.local_addr()?, "tailnet client listener (PROXY protocol, WhoIs)");
        let s = shared.clone();
        let slots = client_slots.clone();
        tasks.push(tokio::spawn(async move {
            loop {
                match l.accept().await {
                    Ok((sock, peer)) => {
                        let Ok(slot) = slots.clone().try_acquire_owned() else {
                            tracing::warn!(%peer, "client refused: {MAX_CLIENT_CONNS} connections already open");
                            continue;
                        };
                        let _ = sock.set_nodelay(true);
                        let s = s.clone();
                        tokio::spawn(async move {
                            frontend::serve_tailnet(sock, s, false).await;
                            drop(slot);
                        });
                    }
                    Err(e) => {
                        tracing::warn!("tailnet accept: {e}");
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                }
            }
        }));
    }

    let mut ts2_addr = None;
    if let (Some(t), Some(_)) = (&shared.cfg.ts2, &shared.clients2) {
        let l = TcpListener::bind(&t.listen).await?;
        ts2_addr = Some(l.local_addr()?);
        tracing::info!(addr = %l.local_addr()?, logins = ?t.logins, "second tailnet's client listener (PROXY protocol, WhoIs)");
        let s = shared.clone();
        let slots = client_slots.clone();
        tasks.push(tokio::spawn(async move {
            loop {
                match l.accept().await {
                    Ok((sock, peer)) => {
                        let Ok(slot) = slots.clone().try_acquire_owned() else {
                            tracing::warn!(%peer, "client refused: {MAX_CLIENT_CONNS} connections already open");
                            continue;
                        };
                        let _ = sock.set_nodelay(true);
                        let s = s.clone();
                        tokio::spawn(async move {
                            frontend::serve_tailnet(sock, s, true).await;
                            drop(slot);
                        });
                    }
                    Err(e) => {
                        tracing::warn!("second tailnet accept: {e}");
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                }
            }
        }));
    }

    let mut workload_addr = None;
    if let (Some(addr), Some(_)) = (&shared.cfg.workload_listen, &shared.workloads) {
        let l = TcpListener::bind(addr).await?;
        workload_addr = Some(l.local_addr()?);
        tracing::info!(addr = %l.local_addr()?, audience = %shared.cfg.workload_audience, "workload listener (ServiceAccount tokens, TokenReview)");
        let s = shared.clone();
        let slots = client_slots.clone();
        tasks.push(tokio::spawn(async move {
            loop {
                match l.accept().await {
                    Ok((sock, peer)) => {
                        let Ok(slot) = slots.clone().try_acquire_owned() else {
                            tracing::warn!(%peer, "workload refused: {MAX_CLIENT_CONNS} connections already open");
                            continue;
                        };
                        let _ = sock.set_nodelay(true);
                        let s = s.clone();
                        tokio::spawn(async move {
                            frontend::serve_workload(sock, s).await;
                            drop(slot);
                        });
                    }
                    Err(e) => {
                        tracing::warn!("workload accept: {e}");
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                }
            }
        }));
    }

    #[cfg(unix)]
    if let Some(path) = &shared.cfg.client_sock {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let _ = std::fs::remove_file(path);
        let l = tokio::net::UnixListener::bind(path)?;
        tracing::info!(path = %path.display(), "client unix socket (HC_SOCKET)");
        let s = shared.clone();
        let slots = client_slots.clone();
        tasks.push(tokio::spawn(async move {
            loop {
                match l.accept().await {
                    Ok((sock, _)) => {
                        let Ok(slot) = slots.clone().try_acquire_owned() else {
                            tracing::warn!(
                                "unix client refused: {MAX_CLIENT_CONNS} connections already open"
                            );
                            continue;
                        };
                        let s = s.clone();
                        tokio::spawn(async move {
                            frontend::serve_conn(sock, s).await;
                            drop(slot);
                        });
                    }
                    Err(e) => {
                        tracing::warn!("unix accept: {e}");
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                }
            }
        }));
    }

    if let (Some(scaler), Some(sc)) = (scaler, shared.cfg.scale.clone()) {
        tasks.push(tokio::spawn(k8s::run_autoscaler(
            shared.clone(),
            scaler,
            sc,
        )));
    }

    Ok(Running {
        shared,
        agent_addr,
        client_addr,
        ts_addr,
        ts2_addr,
        workload_addr,
        tasks,
    })
}

#[cfg(test)]
mod tests {
    use super::version_key;

    #[test]
    fn oldest_version_sorts_first() {
        let mut v = vec!["0.1.30", "0.1.23", "0.2.0", "junk"];
        v.sort_by_key(|v| version_key(v));
        assert_eq!(v, ["0.1.23", "0.1.30", "0.2.0", "junk"]);
    }
}
