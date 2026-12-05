//! Control-plane messages exchanged on the persistent control stream.

use serde::{Deserialize, Serialize};

/// First frame on a fresh agent TCP connection, before the socket becomes yamux.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Handshake {
    pub token: String,
    pub protocol: u32,
}

/// The cluster's answer to [`Handshake`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum HandshakeReply {
    Accepted,
    Rejected(String),
}

pub const CONTROL_PROTOCOL: u32 = 1;

/// Cgroup v2 telemetry for one worker pod.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeHealth {
    pub pod_name: String,
    pub node_name: String,
    pub mem_used_bytes: u64,
    pub mem_limit_bytes: u64,
    pub mem_psi_avg10: f32,
    pub cpu_usage_ratio: f32,
    /// Live terminals: what scale-down checks before removing a pod.
    pub active_sessions: u32,
    /// Live terminals not sitting idle: an agent that finished its turn
    /// (status `done` or `idle`) still has a terminal but needs no slot, so
    /// placement counts only these. `None` from agents that predate it.
    #[serde(default)]
    pub busy_sessions: Option<u32>,
    pub draining: bool,
}

impl NodeHealth {
    pub fn mem_ratio(&self) -> f64 {
        if self.mem_limit_bytes == 0 {
            return 1.0;
        }
        self.mem_used_bytes as f64 / self.mem_limit_bytes as f64
    }
}

/// A git checkout found under the worker's workspace volume.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepoInfo {
    /// Absolute path of the working tree.
    pub path: String,
    /// `remote.origin.url`, if any.
    pub remote: Option<String>,
    /// Current branch (`HEAD` when detached).
    pub branch: Option<String>,
    /// `target/`, `node_modules/`, `.venv/`, ... present.
    pub has_warm_cache: bool,
}

impl RepoInfo {
    /// Short repository name: last remote path segment without `.git`, else the dir name.
    pub fn name(&self) -> String {
        if let Some(r) = &self.remote {
            let seg = r
                .trim_end_matches('/')
                .rsplit(['/', ':'])
                .next()
                .unwrap_or(r);
            return seg.trim_end_matches(".git").to_string();
        }
        self.path
            .trim_end_matches(['/', '\\'])
            .rsplit(['/', '\\'])
            .next()
            .unwrap_or(&self.path)
            .to_string()
    }
}

/// A terminal as reported by a worker's local herdr-core (`terminal.list`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RemoteSession {
    /// Local address on that core (`t7`).
    pub address: String,
    pub name: Option<String>,
    pub argv: Vec<String>,
    pub cwd: String,
    /// `live` or `finished`.
    pub state: String,
    /// What an agent in it is doing (`working`, `idle`, `done`, `blocked`),
    /// when the core can tell.
    #[serde(default)]
    pub status: Option<String>,
    pub exit_code: Option<i32>,
    pub created_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SessionEvent {
    Created(RemoteSession),
    Finished {
        address: String,
        exit_code: Option<i32>,
    },
    Removed {
        address: String,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum AgentToCluster {
    Heartbeat(NodeHealth),
    WorkspaceSnapshot(Vec<RepoInfo>),
    SessionSync(Vec<RemoteSession>),
    SessionEvent(SessionEvent),
    /// Confirms a `SetDrain`; carries the state now in force.
    DrainAck(bool),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ClusterToAgent {
    Ack,
    SetDrain(bool),
    RequestSync,
}
