use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;

use crate::cgroup::MockHealth;
use crate::proxy::CoreTarget;

#[derive(Debug, Clone, Parser)]
#[command(name = "herdr-agent", version, about = "herdr-cluster worker sidecar")]
pub struct Cli {
    /// herdr-cluster agent endpoint (host:port).
    #[arg(long, env = "HERDR_CLUSTER_ADDR", default_value = "herdr-cluster:9477")]
    pub cluster_addr: String,

    /// Shared token for the agent handshake (development and tests). In a
    /// cluster, use `--token-file` instead.
    #[arg(long, env = "HERDR_CLUSTER_TOKEN", hide_env_values = true)]
    pub token: Option<String>,

    /// The pod's projected ServiceAccount token (audience `herdr-cluster`),
    /// re-read on every connection because the kubelet rotates it. Takes
    /// precedence over `--token`.
    #[arg(long, env = "HERDR_CLUSTER_TOKEN_FILE")]
    pub token_file: Option<PathBuf>,

    /// This pod's name (Downward API `metadata.name`).
    #[arg(long, env = "POD_NAME")]
    pub pod_name: Option<String>,

    /// The node the pod runs on (Downward API `spec.nodeName`).
    #[arg(long, env = "NODE_NAME", default_value = "")]
    pub node_name: String,

    /// How to reach the local herdr-core: a socket path, `unix:<path>`,
    /// `tcp:<host:port>` or `cmd:<program args...>`. Default: `cmd:hc connect`.
    #[arg(long, env = "HERDR_CORE_SOCK")]
    pub core: Option<String>,

    /// Workspace volume scanned for git checkouts.
    #[arg(long, env = "WORKSPACE_DIR", default_value = "/workspace")]
    pub workspace: PathBuf,

    /// cgroup v2 mount.
    #[arg(long, env = "HERDR_CGROUP_ROOT", default_value = "/sys/fs/cgroup")]
    pub cgroup_root: PathBuf,

    /// Heartbeat period in milliseconds.
    #[arg(long, env = "HERDR_HEARTBEAT_MS", default_value_t = 1500)]
    pub heartbeat_ms: u64,

    /// Socket where `hc` inside this pod's terminals reaches the whole
    /// cluster (the worker image's `hc` shim points them here). Empty: off.
    #[arg(long, env = "HERDR_HC_SOCKET", default_value = "/run/herdr/hc.sock")]
    pub hc_socket: String,
}

#[derive(Debug, Clone)]
pub struct AgentConfig {
    pub cluster_addr: String,
    pub token: TokenSource,
    pub pod_name: String,
    pub node_name: String,
    pub core: CoreTarget,
    pub workspace: PathBuf,
    pub cgroup_root: PathBuf,
    pub heartbeat: Duration,
    /// Where in-pod `hc` clients reach the cluster; `None` serves nothing.
    pub hc_socket: Option<PathBuf>,
    /// Fixed telemetry instead of cgroup files (tests, non-Linux dev).
    pub mock_health: Option<MockHealth>,
    pub backoff_min: Duration,
    pub backoff_max: Duration,
}

impl AgentConfig {
    pub fn from_cli(cli: Cli) -> anyhow::Result<Self> {
        let pod_name = match cli.pod_name {
            Some(p) => p,
            None => hostname(),
        };
        Ok(AgentConfig {
            cluster_addr: cli.cluster_addr,
            token: match (cli.token_file, cli.token) {
                (Some(f), _) if !f.as_os_str().is_empty() => TokenSource::File(f),
                (_, Some(t)) if !t.is_empty() => TokenSource::Literal(t),
                _ => anyhow::bail!(
                    "set HERDR_CLUSTER_TOKEN_FILE (or HERDR_CLUSTER_TOKEN outside Kubernetes)"
                ),
            },
            pod_name,
            node_name: cli.node_name,
            core: match cli.core {
                Some(s) => CoreTarget::parse(&s)?,
                None => CoreTarget::default_target(),
            },
            workspace: cli.workspace,
            cgroup_root: cli.cgroup_root,
            heartbeat: Duration::from_millis(cli.heartbeat_ms.max(100)),
            hc_socket: Some(PathBuf::from(cli.hc_socket)).filter(|p| !p.as_os_str().is_empty()),
            mock_health: None,
            backoff_min: Duration::from_millis(250),
            backoff_max: Duration::from_secs(10),
        })
    }
}

/// What the agent presents in the handshake.
#[derive(Debug, Clone)]
pub enum TokenSource {
    Literal(String),
    /// A projected token file; read again for every connection.
    File(PathBuf),
}

impl TokenSource {
    pub fn read(&self) -> anyhow::Result<String> {
        match self {
            TokenSource::Literal(t) => Ok(t.clone()),
            TokenSource::File(p) => {
                let t = std::fs::read_to_string(p).map_err(|e| {
                    anyhow::anyhow!("reading the cluster token {}: {e}", p.display())
                })?;
                Ok(t.trim().to_string())
            }
        }
    }
}

impl From<&str> for TokenSource {
    fn from(t: &str) -> Self {
        TokenSource::Literal(t.to_string())
    }
}

fn hostname() -> String {
    std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .ok()
        .or_else(|| {
            std::fs::read_to_string("/etc/hostname")
                .ok()
                .map(|s| s.trim().to_string())
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "herdr-worker".to_string())
}
