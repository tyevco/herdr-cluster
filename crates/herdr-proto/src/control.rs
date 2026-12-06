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

/// [`AgentToCluster`] as agents send it now: the same variants, with a
/// heartbeat that may carry the core's terminal list. It encodes exactly
/// like `AgentToCluster` plus one optional map key in the heartbeat, which
/// an older cluster ignores; an older agent's heartbeat decodes with
/// `terminals: None`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum AgentMessage {
    Heartbeat(Heartbeat),
    WorkspaceSnapshot(Vec<RepoInfo>),
    SessionSync(Vec<RemoteSession>),
    SessionEvent(SessionEvent),
    DrainAck(bool),
}

/// A heartbeat: telemetry, and what the core's terminal list looks like.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Heartbeat {
    #[serde(flatten)]
    pub health: NodeHealth,
    /// The core's `terminal.list {all: true}` as of this heartbeat, so the
    /// cluster can answer `terminal.list` without asking every pod. `None`
    /// when the agent's last poll failed, and from older agents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminals: Option<TerminalSnapshot>,
}

/// What a heartbeat says about the core's terminal list.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TerminalSnapshot {
    /// Hash of the list's JSON: equal hashes, same list.
    pub hash: u64,
    /// How long before the heartbeat was sent its poll started.
    pub age_ms: u32,
    /// The core's `terminals` array as JSON. Sent when the hash changed, on
    /// connect and at every resync; otherwise left out (the hash vouches for
    /// the list the cluster already holds).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub list: Option<String>,
}

impl From<AgentToCluster> for AgentMessage {
    fn from(m: AgentToCluster) -> Self {
        match m {
            AgentToCluster::Heartbeat(health) => AgentMessage::Heartbeat(Heartbeat {
                health,
                terminals: None,
            }),
            AgentToCluster::WorkspaceSnapshot(r) => AgentMessage::WorkspaceSnapshot(r),
            AgentToCluster::SessionSync(s) => AgentMessage::SessionSync(s),
            AgentToCluster::SessionEvent(e) => AgentMessage::SessionEvent(e),
            AgentToCluster::DrainAck(d) => AgentMessage::DrainAck(d),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ClusterToAgent {
    Ack,
    SetDrain(bool),
    RequestSync,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream::{decode, encode};

    fn health() -> NodeHealth {
        NodeHealth {
            pod_name: "herdr-worker-0".into(),
            node_name: "n1".into(),
            mem_used_bytes: 1 << 30,
            mem_limit_bytes: 4 << 30,
            mem_psi_avg10: 1.5,
            cpu_usage_ratio: 0.25,
            active_sessions: 3,
            busy_sessions: Some(1),
            draining: false,
        }
    }

    #[test]
    fn heartbeats_cross_versions() {
        let snap = TerminalSnapshot {
            hash: 7,
            age_ms: 3,
            list: Some(r#"[{"address":"t1"}]"#.into()),
        };
        let new = AgentMessage::Heartbeat(Heartbeat {
            health: health(),
            terminals: Some(snap),
        });
        let bytes = encode(&new).unwrap();
        // A new cluster reads it whole.
        assert_eq!(decode::<AgentMessage>(&bytes[4..]).unwrap(), new);
        // An older cluster reads the telemetry and skips the list.
        assert_eq!(
            decode::<AgentToCluster>(&bytes[4..]).unwrap(),
            AgentToCluster::Heartbeat(health())
        );
        // An older agent's heartbeat reads with no list.
        let old = encode(&AgentToCluster::Heartbeat(health())).unwrap();
        assert_eq!(
            decode::<AgentMessage>(&old[4..]).unwrap(),
            AgentToCluster::Heartbeat(health()).into()
        );
        // The other messages are byte for byte the same.
        let sync = AgentToCluster::DrainAck(true);
        assert_eq!(
            encode(&sync).unwrap(),
            encode(&AgentMessage::from(sync)).unwrap()
        );
    }
}
