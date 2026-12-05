//! herdr-cluster: one herdr-core endpoint in front of many worker pods.

pub mod agents;
pub mod config;
pub mod frontend;
pub mod k8s;
pub mod registry;
pub mod scheduler;
pub mod store;
pub mod upstream;

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;

use serde_json::{json, Value};
use tokio::net::TcpListener;

pub use config::ClusterConfig;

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
    core_version: RwLock<Option<String>>,
    core_features: RwLock<Option<Vec<String>>>,
    scaler_status: Mutex<Value>,
}

impl Shared {
    /// The herdr-core version the workers run (clients compare versions on `hello`).
    pub fn core_version(&self) -> String {
        self.core_version
            .read()
            .expect("lock")
            .clone()
            .unwrap_or_else(|| HC_COMPAT_VERSION.to_string())
    }

    /// The features the workers' cores announce, or hc 0.1.23's until one
    /// has been heard from.
    pub fn core_features(&self) -> Vec<String> {
        self.core_features
            .read()
            .expect("lock")
            .clone()
            .unwrap_or_else(|| frontend::FEATURES.iter().map(|f| f.to_string()).collect())
    }

    pub fn note_core_features(&self, f: Vec<String>) {
        let mut cur = self.core_features.write().expect("lock");
        if cur.as_ref() != Some(&f) {
            *cur = Some(f);
        }
    }

    pub fn note_core_version(&self, v: &str) {
        let mut cur = self.core_version.write().expect("lock");
        if cur.as_deref() != Some(v) {
            *cur = Some(v.to_string());
        }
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

/// Bind listeners and start every background task.
pub async fn start(
    cfg: ClusterConfig,
    scaler: Option<Arc<dyn k8s::Scaler>>,
) -> anyhow::Result<Running> {
    let store = store::Store::open(&cfg.db)?;
    let core_id = cfg.core_id.clone().unwrap_or_else(|| load_core_id(&store));
    let registry = registry::Registry::new();
    let admission =
        scheduler::Admission::new(registry.clone(), cfg.sched.clone(), cfg.admission_timeout);
    let shared = Arc::new(Shared {
        registry,
        store,
        admission,
        started: Instant::now(),
        core_id,
        core_version: RwLock::new(None),
        core_features: RwLock::new(None),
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

    let mut client_addr = None;
    if let Some(addr) = &shared.cfg.client_listen {
        let l = TcpListener::bind(addr).await?;
        client_addr = Some(l.local_addr()?);
        tracing::info!(addr = %l.local_addr()?, "client TCP listener");
        let s = shared.clone();
        tasks.push(tokio::spawn(async move {
            loop {
                match l.accept().await {
                    Ok((sock, _)) => {
                        let _ = sock.set_nodelay(true);
                        tokio::spawn(frontend::serve_conn(sock, s.clone()));
                    }
                    Err(e) => {
                        tracing::warn!("client accept: {e}");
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
        tasks.push(tokio::spawn(async move {
            loop {
                match l.accept().await {
                    Ok((sock, _)) => {
                        tokio::spawn(frontend::serve_conn(sock, s.clone()));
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
        tasks,
    })
}
