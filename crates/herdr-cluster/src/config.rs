use std::path::PathBuf;
use std::time::Duration;

use clap::{Parser, Subcommand};

#[derive(Debug, Clone, Parser)]
#[command(
    name = "herdr-cluster",
    version,
    about = "One herdr-core endpoint for a fleet of K3s worker pods",
    args_conflicts_with_subcommands = true
)]
pub struct Cli {
    #[command(subcommand)]
    pub cmd: Option<Command>,
    #[command(flatten)]
    pub serve: ServeArgs,
}

#[derive(Debug, Clone, Subcommand)]
pub enum Command {
    /// Run the control plane (default when no subcommand is given).
    Serve(Box<ServeArgs>),
    /// Pipe stdin/stdout to a herdr-cluster client listener, like `hc connect`.
    /// Lets a local hc add the cluster as a machine:
    /// `hc machine add --via "herdr-cluster bridge --addr host:9478" --name k3s`.
    Bridge {
        /// `host:port` of the client TCP listener, or a unix socket path.
        #[arg(long, env = "HERDR_CLUSTER_CLIENT_ADDR")]
        addr: String,
        /// Ignored: the remote shell line hc appends when dialing a machine.
        #[arg(trailing_var_arg = true, hide = true)]
        rest: Vec<String>,
    },
}

#[derive(Debug, Clone, clap::Args)]
pub struct ServeArgs {
    /// Where worker agents connect.
    #[arg(long, env = "HERDR_AGENT_LISTEN", default_value = "0.0.0.0:9477")]
    pub agent_listen: String,

    /// Unauthenticated TCP listener for hc clients: every client on it is an
    /// operator. Only with `--client-auth none` (`--no-k8s`, tests).
    #[arg(long, env = "HERDR_CLIENT_LISTEN")]
    pub client_listen: Option<String>,

    /// How TCP clients are identified: `tailscale` (the default with
    /// Kubernetes) or `none` (the default with `--no-k8s`).
    #[arg(long, env = "HERDR_CLIENT_AUTH", value_enum)]
    pub client_auth: Option<crate::identity::ClientAuthMode>,

    /// Allow `--client-auth none` with Kubernetes.
    #[arg(long, env = "HERDR_INSECURE_CLIENTS", value_parser = clap::builder::FalseyValueParser::new())]
    pub insecure_clients: bool,

    /// The listener `tailscale serve --proxy-protocol=2 --tcp=<port>` forwards
    /// to (each connection starts with a PROXY header).
    #[arg(
        long = "client-proxy-listen",
        env = "HERDR_CLIENT_PROXY_LISTEN",
        default_value = "127.0.0.1:9479"
    )]
    pub ts_listen: String,

    /// tailscaled's LocalAPI socket (the sidecar's, on a shared volume).
    #[arg(
        long = "ts-localapi-sock",
        env = "HERDR_TS_LOCALAPI_SOCK",
        default_value = "/run/tailscale/tailscaled.sock"
    )]
    pub ts_socket: PathBuf,

    /// The tailnet grant capability that lets a person in, valued
    /// `[{"role": "user"|"admin"}]` (e.g. `example.com/cap/herdr`).
    #[arg(long, env = "HERDR_TS_CAPABILITY", default_value = "")]
    pub ts_capability: String,

    /// Unix socket for hc clients (`HC_SOCKET=<this> hc ls`).
    #[arg(
        long,
        env = "HERDR_CLIENT_SOCK",
        default_value = "/run/herdr/cluster.sock"
    )]
    pub client_sock: PathBuf,

    /// Disable the unix socket listener.
    #[arg(long)]
    pub no_client_sock: bool,

    /// The shared token: what agents present in `--auth shared` mode
    /// (development, tests). Never give it to worker pods.
    #[arg(
        long,
        env = "HERDR_CLUSTER_TOKEN",
        hide_env_values = true,
        default_value = ""
    )]
    pub token: String,

    /// How agents prove which pod they are: `k8s` (projected ServiceAccount
    /// tokens checked with TokenReview; the default with Kubernetes) or
    /// `shared` (the shared token; the default with `--no-k8s`).
    #[arg(long, env = "AUTH_MODE", value_enum)]
    pub auth: Option<crate::auth::AuthMode>,

    /// The ServiceAccount worker pods run as: a name in `--namespace`, or a
    /// full `system:serviceaccount:<ns>:<name>`.
    #[arg(long, env = "WORKER_SERVICE_ACCOUNT", default_value = "herdr-worker")]
    pub worker_service_account: String,

    /// The herdr-core version this cluster reports to clients. Default: the
    /// oldest version among the connected workers' cores.
    #[arg(long, env = "HERDR_CORE_VERSION")]
    pub core_version: Option<String>,

    /// redb state file (session WAL, docs).
    #[arg(
        long,
        env = "HERDR_CLUSTER_DB",
        default_value = "/var/lib/herdr-cluster/state.redb"
    )]
    pub db: PathBuf,

    /// Name this cluster reports as its core name.
    #[arg(long, env = "HERDR_CLUSTER_NAME", default_value = "herdr-cluster")]
    pub name: String,

    /// Permanent core id clients pin this cluster to (`hc machine add` refuses a
    /// different one later). Default: generated once and kept in the state file.
    #[arg(long, env = "HERDR_CLUSTER_CORE_ID")]
    pub core_id: Option<String>,

    /// Live and queued sessions one tailnet user may have at once.
    #[arg(long, env = "HERDR_MAX_SESSIONS_PER_USER", default_value_t = 3)]
    pub max_sessions_per_user: usize,

    #[arg(long, env = "HERDR_MAX_SESSIONS_PER_POD", default_value_t = 12)]
    pub max_sessions_per_pod: u32,

    /// Sessions the WAL keeps per pod; past that a new one displaces the
    /// pod's oldest finished session.
    #[arg(long, env = "HERDR_WAL_SESSIONS_PER_POD", default_value_t = 512)]
    pub wal_sessions_per_pod: usize,

    /// Memory use ratio at or above which a pod takes no new sessions.
    #[arg(long, default_value_t = 0.80)]
    pub mem_ceiling: f64,

    /// Memory PSI `some avg10` at or above which a pod takes no new sessions.
    #[arg(long, default_value_t = 15.0)]
    pub psi_max: f32,

    /// Seconds a queued run waits for capacity.
    #[arg(long, env = "HERDR_ADMISSION_TIMEOUT", default_value_t = 45)]
    pub admission_timeout_secs: u64,

    /// Turn off the StatefulSet autoscaler (outside Kubernetes).
    #[arg(long, env = "HERDR_NO_K8S")]
    pub no_k8s: bool,

    #[arg(long, env = "POD_NAMESPACE", default_value = "herdr")]
    pub namespace: String,

    #[arg(long, env = "HERDR_WORKER_STATEFULSET", default_value = "herdr-worker")]
    pub statefulset: String,

    #[arg(long, env = "HERDR_MIN_REPLICAS", default_value_t = 1)]
    pub min_replicas: i32,

    #[arg(long, env = "HERDR_MAX_REPLICAS", default_value_t = 8)]
    pub max_replicas: i32,

    /// Seconds an owner's pod may sit with no live sessions before it is
    /// drained and its StatefulSet scaled to 0.
    #[arg(long, env = "HERDR_OWNER_IDLE_SECS", default_value_t = 900)]
    pub owner_idle_secs: u64,

    /// Cluster-wide memory ratio under which idle pods are scaled away.
    #[arg(long, default_value_t = 0.35)]
    pub scale_down_mem: f64,
}

#[derive(Debug, Clone)]
pub struct ClusterConfig {
    pub agent_listen: String,
    pub client_listen: Option<String>,
    pub client_sock: Option<PathBuf>,
    pub client_auth: crate::identity::ClientAuthMode,
    /// Tailnet listener (PROXY protocol) for `--client-auth tailscale`.
    pub ts_listen: Option<String>,
    pub ts_socket: PathBuf,
    pub ts_capability: String,
    /// Live + queued sessions per non-admin owner.
    pub max_sessions_per_user: usize,
    /// Audit lines to stdout; otherwise kept in memory (tests).
    pub audit_stdout: bool,
    pub token: String,
    pub auth: crate::auth::AuthMode,
    /// Full username of the workers' ServiceAccount.
    pub worker_service_account: String,
    /// Reported herdr-core version; `None` follows the workers.
    pub core_version: Option<String>,
    /// Where the worker pods live: their namespace and StatefulSet.
    pub namespace: String,
    pub statefulset: String,
    pub db: PathBuf,
    pub name: String,
    pub core_id: Option<String>,
    pub sched: crate::scheduler::SchedConfig,
    pub wal_sessions_per_pod: usize,
    /// How long finished and orphaned sessions stay in the WAL.
    pub wal_exited_ttl: Duration,
    pub wal_orphaned_ttl: Duration,
    pub admission_timeout: Duration,
    /// No heartbeat for this long marks a pod lost and its sessions orphaned.
    pub orphan_after: Duration,
    pub ls_timeout: Duration,
    pub scale: Option<crate::k8s::ScaleConfig>,
}

impl ClusterConfig {
    pub fn from_args(a: ServeArgs) -> anyhow::Result<Self> {
        use crate::auth::AuthMode;
        use crate::identity::ClientAuthMode;
        let client_auth = a.client_auth.unwrap_or(if a.no_k8s {
            ClientAuthMode::None
        } else {
            ClientAuthMode::Tailscale
        });
        match client_auth {
            ClientAuthMode::None if !a.no_k8s && !a.insecure_clients => anyhow::bail!(
                "--client-auth none lets anyone who reaches the cluster in as an operator: \
                 use it with --no-k8s, or set HERDR_INSECURE_CLIENTS=1"
            ),
            ClientAuthMode::Tailscale if a.client_listen.is_some() => anyhow::bail!(
                "HERDR_CLIENT_LISTEN is an unauthenticated listener, only for --client-auth none; \
                 tailnet clients come through HERDR_CLIENT_PROXY_LISTEN"
            ),
            ClientAuthMode::Tailscale if a.ts_capability.trim().is_empty() => anyhow::bail!(
                "--client-auth tailscale needs HERDR_TS_CAPABILITY (the tailnet grant capability)"
            ),
            _ => {}
        }
        Ok(ClusterConfig {
            client_auth,
            ts_listen: (client_auth == ClientAuthMode::Tailscale).then(|| a.ts_listen.clone()),
            ts_socket: a.ts_socket.clone(),
            ts_capability: a.ts_capability.trim().to_string(),
            max_sessions_per_user: a.max_sessions_per_user,
            audit_stdout: true,
            auth: a.auth.unwrap_or(if a.no_k8s {
                AuthMode::Shared
            } else {
                AuthMode::K8s
            }),
            worker_service_account: crate::auth::service_account_username(
                &a.worker_service_account,
                &a.namespace,
            ),
            core_version: a.core_version.filter(|v| !v.is_empty()),
            namespace: a.namespace.clone(),
            statefulset: a.statefulset.clone(),
            agent_listen: a.agent_listen,
            client_listen: a.client_listen,
            client_sock: if a.no_client_sock {
                None
            } else {
                Some(a.client_sock)
            },
            token: a.token,
            db: a.db,
            name: a.name,
            core_id: a.core_id.filter(|s| !s.is_empty()),
            sched: crate::scheduler::SchedConfig {
                mem_ceiling: a.mem_ceiling,
                psi_max: a.psi_max,
                max_sessions: a.max_sessions_per_pod,
                heartbeat_stale: Duration::from_secs(5),
            },
            wal_sessions_per_pod: a.wal_sessions_per_pod.max(1),
            wal_exited_ttl: Duration::from_secs(24 * 3600),
            wal_orphaned_ttl: Duration::from_secs(7 * 24 * 3600),
            admission_timeout: Duration::from_secs(a.admission_timeout_secs),
            orphan_after: Duration::from_secs(6),
            ls_timeout: Duration::from_secs(2),
            scale: if a.no_k8s {
                None
            } else {
                Some(crate::k8s::ScaleConfig {
                    namespace: a.namespace,
                    statefulset: a.statefulset,
                    min_replicas: a.min_replicas,
                    max_replicas: a.max_replicas,
                    cooldown: Duration::from_secs(30),
                    scale_down_every: Duration::from_secs(60),
                    scale_down_mem: a.scale_down_mem,
                    drain_grace: Duration::from_secs(3),
                    owner_idle: Duration::from_secs(a.owner_idle_secs),
                })
            },
        })
    }

    /// Defaults for tests: ephemeral ports, no k8s, short timeouts.
    pub fn for_tests(db: PathBuf) -> Self {
        ClusterConfig {
            agent_listen: "127.0.0.1:0".into(),
            client_listen: Some("127.0.0.1:0".into()),
            client_sock: None,
            client_auth: crate::identity::ClientAuthMode::None,
            ts_listen: None,
            ts_socket: PathBuf::from("/nonexistent/tailscaled.sock"),
            ts_capability: String::new(),
            max_sessions_per_user: 3,
            audit_stdout: false,
            token: "test-token".into(),
            auth: crate::auth::AuthMode::Shared,
            worker_service_account: "system:serviceaccount:herdr:herdr-worker".into(),
            core_version: None,
            namespace: "herdr".into(),
            statefulset: "herdr-worker".into(),
            db,
            name: "herdr-cluster".into(),
            core_id: None,
            sched: crate::scheduler::SchedConfig::default(),
            wal_sessions_per_pod: 512,
            wal_exited_ttl: Duration::from_secs(24 * 3600),
            wal_orphaned_ttl: Duration::from_secs(7 * 24 * 3600),
            admission_timeout: Duration::from_secs(5),
            orphan_after: Duration::from_secs(6),
            ls_timeout: Duration::from_secs(2),
            scale: None,
        }
    }
}
