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
        /// A workload's projected ServiceAccount token (re-read per
        /// connection), presented with `cluster.authenticate` first.
        #[arg(long, env = "HERDR_WORKLOAD_TOKEN_FILE")]
        token_file: Option<PathBuf>,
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
    /// to (each connection starts with a PROXY header). Whoever reaches it
    /// picks the identity, so it must be a loopback address other than
    /// 127.0.0.1: userspace tailscaled forwards tailnet connections `serve`
    /// does not handle to 127.0.0.1 and ::1. Default `127.0.0.2:9479`.
    #[arg(
        long = "ts-listen",
        env = "HERDR_TS_LISTEN",
        alias = "client-proxy-listen"
    )]
    pub ts_listen: Option<String>,

    /// The older name of `HERDR_TS_LISTEN`.
    #[arg(
        long = "client-proxy-listen-env",
        env = "HERDR_CLIENT_PROXY_LISTEN",
        hide = true
    )]
    pub ts_listen_old: Option<String>,

    /// tailscaled's LocalAPI socket (the sidecar's, on a shared volume).
    /// Default `/run/tailscale/tailscaled.sock`.
    #[arg(
        long = "ts-socket",
        env = "HERDR_TS_SOCKET",
        alias = "ts-localapi-sock"
    )]
    pub ts_socket: Option<PathBuf>,

    /// The older name of `HERDR_TS_SOCKET`.
    #[arg(
        long = "ts-localapi-sock-env",
        env = "HERDR_TS_LOCALAPI_SOCK",
        hide = true
    )]
    pub ts_socket_old: Option<PathBuf>,

    /// The tailnet grant capability that lets a person in, valued
    /// `[{"role": "user"|"admin"}]` (e.g. `example.com/cap/herdr`).
    #[arg(long, env = "HERDR_TS_CAPABILITY", default_value = "")]
    pub ts_capability: String,

    /// A second tailnet's listener (a second tailscaled sidecar, e.g. a
    /// person's own tailnet), as `HERDR_TS_LISTEN` is the first's. Off unset.
    #[arg(long = "ts2-listen", env = "HERDR_TS2_LISTEN")]
    pub ts2_listen: Option<String>,

    /// The second tailscaled's LocalAPI socket.
    #[arg(long = "ts2-socket", env = "HERDR_TS2_SOCKET")]
    pub ts2_socket: Option<PathBuf>,

    /// The second tailnet's grant capability (default: HERDR_TS_CAPABILITY).
    #[arg(
        long = "ts2-capability",
        env = "HERDR_TS2_CAPABILITY",
        default_value = ""
    )]
    pub ts2_capability: String,

    /// The only logins the second tailnet lets in, comma-separated (required:
    /// another tailnet's logins are not vetted by this one's admins).
    #[arg(
        long = "ts2-logins",
        env = "HERDR_TS2_LOGINS",
        default_value = "",
        value_delimiter = ','
    )]
    pub ts2_logins: Vec<String>,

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

    /// The ServiceAccounts worker pods run as, comma-separated: a name in
    /// `--namespace`, `ns/name`, or a full `system:serviceaccount:<ns>:<name>`.
    /// Lane 2 pools' workers have their own (e.g. `herdr-worker,pool-a-worker`).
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

    /// A JSON file (mount it from a Secret) mapping logins to webhook URLs:
    /// the cluster POSTs there when one of that owner's sessions turns
    /// `done` or `blocked`. Unset: no notifications.
    #[arg(long, env = "HERDR_NOTIFY_WEBHOOKS_FILE")]
    pub notify_webhooks_file: Option<PathBuf>,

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

    /// Seconds an owner's pod (or a lane 2 pool's) may sit with no live
    /// sessions before it is drained and its StatefulSet scaled down.
    #[arg(long, env = "HERDR_OWNER_IDLE_SECS", default_value_t = 900)]
    pub owner_idle_secs: u64,

    /// Lane 2: the in-cluster listener for workloads (services such as a job
    /// runner). Each connection's first request is `cluster.authenticate
    /// {token}` with a projected ServiceAccount token, checked with a
    /// TokenReview. Off unless set (e.g. `0.0.0.0:9480`); never the tailnet.
    #[arg(long, env = "HERDR_WORKLOAD_LISTEN")]
    pub workload_listen: Option<String>,

    /// The audience workload tokens must carry (never `herdr-cluster`, the
    /// agents').
    #[arg(long, env = "HERDR_WORKLOAD_AUDIENCE", default_value = crate::workload::DEFAULT_AUDIENCE)]
    pub workload_audience: String,

    /// Which workload may use which pools: `ns/sa=pool-a,pool-b; ns/sb=pool-c`.
    /// A pool is a worker StatefulSet labelled `herdr.dev/pool=<name>`, and
    /// belongs to one workload.
    #[arg(long, env = "HERDR_WORKLOAD_POOLS", default_value = "")]
    pub workload_pools: String,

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
    /// A second tailnet (HERDR_TS2_*), its people limited to `logins`.
    pub ts2: Option<SecondTailnet>,
    /// Live + queued sessions per non-admin owner.
    pub max_sessions_per_user: usize,
    /// Audit lines to stdout; otherwise kept in memory (tests).
    pub audit_stdout: bool,
    pub token: String,
    pub auth: crate::auth::AuthMode,
    /// The workers' ServiceAccounts, comma-separated (names in `namespace`,
    /// `ns/name`, or full usernames).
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
    /// Owners' done/blocked webhooks (see `notify`).
    pub notify_webhooks_file: Option<PathBuf>,
    /// How long finished and orphaned sessions stay in the WAL.
    pub wal_exited_ttl: Duration,
    pub wal_orphaned_ttl: Duration,
    pub admission_timeout: Duration,
    /// No heartbeat for this long marks a pod lost and its sessions orphaned.
    pub orphan_after: Duration,
    pub ls_timeout: Duration,
    /// A StatefulSet watch will report the worker sets: until it has, no run
    /// is placed (whose pod is whose is not known yet).
    pub follow_worker_sets: bool,
    pub scale: Option<crate::k8s::ScaleConfig>,
    /// Lane 2 (see `ServeArgs::workload_listen`).
    pub workload_listen: Option<String>,
    pub workload_audience: String,
    pub workload_pools: crate::workload::WorkloadMap,
}

pub const DEFAULT_TS_LISTEN: &str = "127.0.0.2:9479";
pub const DEFAULT_TS_SOCKET: &str = "/run/tailscale/tailscaled.sock";

/// A setting with a current and an older env name: either, or both when
/// they agree.
fn either_name<T: PartialEq + std::fmt::Debug>(
    name: &str,
    v: Option<T>,
    old_name: &str,
    old: Option<T>,
) -> anyhow::Result<Option<T>> {
    match (v, old) {
        (Some(a), Some(b)) if a != b => {
            anyhow::bail!("{name}={a:?} and {old_name}={b:?} disagree: set one ({name})")
        }
        (a, b) => Ok(a.or(b)),
    }
}

/// The PROXY listener must be reachable only by the tailscale sidecar: a
/// loopback IPv4 address other than 127.0.0.1. Userspace tailscaled hands
/// tailnet connections that `serve` does not take to 127.0.0.1 and ::1, and
/// any other address is reachable from outside the pod; whoever reaches
/// the listener writes the PROXY header and so picks who they are.
pub fn check_ts_listen(addr: &str) -> anyhow::Result<()> {
    let sa: std::net::SocketAddr = addr
        .parse()
        .map_err(|e| anyhow::anyhow!("HERDR_TS_LISTEN {addr:?}: not ip:port ({e})"))?;
    match sa.ip() {
        std::net::IpAddr::V4(ip) if ip.is_loopback() && ip != std::net::Ipv4Addr::LOCALHOST => {
            Ok(())
        }
        ip => anyhow::bail!(
            "HERDR_TS_LISTEN {addr}: {ip} can be reached by more than the tailscale sidecar \
             (tailscaled forwards unserved tailnet ports to 127.0.0.1 and ::1); use another \
             127.x address, e.g. {DEFAULT_TS_LISTEN}"
        ),
    }
}

/// A second tailnet the cluster listens on (its own tailscaled sidecar).
#[derive(Debug, Clone)]
pub struct SecondTailnet {
    pub listen: String,
    pub socket: PathBuf,
    pub capability: String,
    /// The only logins it lets in.
    pub logins: Vec<String>,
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
                 tailnet clients come through HERDR_TS_LISTEN"
            ),
            ClientAuthMode::Tailscale if a.ts_capability.trim().is_empty() => anyhow::bail!(
                "--client-auth tailscale needs HERDR_TS_CAPABILITY (the tailnet grant capability)"
            ),
            _ => {}
        }
        let ts_listen = either_name(
            "HERDR_TS_LISTEN",
            a.ts_listen.clone(),
            "HERDR_CLIENT_PROXY_LISTEN",
            a.ts_listen_old.clone(),
        )?
        .unwrap_or_else(|| DEFAULT_TS_LISTEN.to_string());
        let ts_socket = either_name(
            "HERDR_TS_SOCKET",
            a.ts_socket.clone(),
            "HERDR_TS_LOCALAPI_SOCK",
            a.ts_socket_old.clone(),
        )?
        .unwrap_or_else(|| PathBuf::from(DEFAULT_TS_SOCKET));
        if client_auth == ClientAuthMode::Tailscale {
            check_ts_listen(&ts_listen)?;
        }
        let workload_pools = crate::workload::WorkloadMap::parse(&a.workload_pools)?;
        let workload_audience = a.workload_audience.trim().to_string();
        let workload_listen = a.workload_listen.filter(|l| !l.trim().is_empty());
        if workload_listen.is_some() {
            anyhow::ensure!(
                !workload_audience.is_empty() && workload_audience != crate::auth::AUDIENCE,
                "HERDR_WORKLOAD_AUDIENCE must be set and differ from the agents' audience \
                 ({}): a worker pod's token must not open the workload listener",
                crate::auth::AUDIENCE
            );
            anyhow::ensure!(
                !workload_pools.is_empty(),
                "HERDR_WORKLOAD_LISTEN needs HERDR_WORKLOAD_POOLS (ns/sa=pool,...): without it \
                 every workload is refused"
            );
            if let (Some(w), Some(t)) = (&workload_listen, &a.ts_listen) {
                anyhow::ensure!(
                    w != t,
                    "HERDR_WORKLOAD_LISTEN and HERDR_TS_LISTEN must differ"
                );
            }
        }
        let ts2 = match a
            .ts2_listen
            .as_deref()
            .map(str::trim)
            .filter(|l| !l.is_empty())
        {
            None => None,
            Some(listen) => {
                anyhow::ensure!(
                    client_auth == ClientAuthMode::Tailscale,
                    "HERDR_TS2_LISTEN is a second tailnet: it needs --client-auth tailscale"
                );
                check_ts_listen(listen)?;
                anyhow::ensure!(
                    listen != ts_listen && Some(listen) != workload_listen.as_deref(),
                    "HERDR_TS2_LISTEN must differ from HERDR_TS_LISTEN and HERDR_WORKLOAD_LISTEN"
                );
                let logins: Vec<String> = a
                    .ts2_logins
                    .iter()
                    .map(|l| l.trim().to_string())
                    .filter(|l| !l.is_empty())
                    .collect();
                anyhow::ensure!(
                    !logins.is_empty(),
                    "HERDR_TS2_LISTEN needs HERDR_TS2_LOGINS: the logins that tailnet may let in"
                );
                let capability = Some(a.ts2_capability.trim())
                    .filter(|c| !c.is_empty())
                    .unwrap_or(a.ts_capability.trim())
                    .to_string();
                Some(SecondTailnet {
                    listen: listen.to_string(),
                    socket: a.ts2_socket.clone().ok_or_else(|| {
                        anyhow::anyhow!("HERDR_TS2_LISTEN needs HERDR_TS2_SOCKET (its tailscaled)")
                    })?,
                    capability,
                    logins,
                })
            }
        };
        Ok(ClusterConfig {
            ts2,
            workload_listen,
            workload_audience,
            workload_pools,
            client_auth,
            ts_listen: (client_auth == ClientAuthMode::Tailscale).then_some(ts_listen),
            ts_socket,
            ts_capability: a.ts_capability.trim().to_string(),
            max_sessions_per_user: a.max_sessions_per_user,
            audit_stdout: true,
            auth: a.auth.unwrap_or(if a.no_k8s {
                AuthMode::Shared
            } else {
                AuthMode::K8s
            }),
            worker_service_account: a.worker_service_account.clone(),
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
            notify_webhooks_file: a
                .notify_webhooks_file
                .clone()
                .filter(|p| !p.as_os_str().is_empty()),
            wal_exited_ttl: Duration::from_secs(24 * 3600),
            wal_orphaned_ttl: Duration::from_secs(7 * 24 * 3600),
            admission_timeout: Duration::from_secs(a.admission_timeout_secs),
            orphan_after: Duration::from_secs(6),
            ls_timeout: Duration::from_secs(2),
            follow_worker_sets: !a.no_k8s && cfg!(feature = "k8s"),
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
            ts2: None,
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
            notify_webhooks_file: None,
            wal_exited_ttl: Duration::from_secs(24 * 3600),
            wal_orphaned_ttl: Duration::from_secs(7 * 24 * 3600),
            admission_timeout: Duration::from_secs(5),
            orphan_after: Duration::from_secs(6),
            ls_timeout: Duration::from_secs(2),
            follow_worker_sets: false,
            scale: None,
            workload_listen: None,
            workload_audience: crate::workload::DEFAULT_AUDIENCE.into(),
            workload_pools: Default::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn serve(args: &[&str]) -> ServeArgs {
        let mut argv = vec!["herdr-cluster", "--ts-capability", "example.com/cap/herdr"];
        argv.extend_from_slice(args);
        Cli::try_parse_from(argv).unwrap().serve
    }

    #[test]
    fn the_proxy_listener_is_never_one_tailscaled_forwards_to() {
        for bad in [
            "127.0.0.1:9479",
            "0.0.0.0:9479",
            "[::1]:9479",
            "[::]:9479",
            "10.42.0.7:9479",
            "localhost:9479",
        ] {
            let e = ClusterConfig::from_args(serve(&["--ts-listen", bad]));
            assert!(e.is_err(), "{bad} accepted");
        }
        let c = ClusterConfig::from_args(serve(&["--ts-listen", "127.0.0.3:9000"])).unwrap();
        assert_eq!(c.ts_listen.as_deref(), Some("127.0.0.3:9000"));
        // The default is safe.
        let c = ClusterConfig::from_args(serve(&[])).unwrap();
        assert_eq!(c.ts_listen.as_deref(), Some(DEFAULT_TS_LISTEN));
        assert_eq!(c.ts_socket, PathBuf::from(DEFAULT_TS_SOCKET));
        // `none` (dev) has no PROXY listener to check.
        let c = ClusterConfig::from_args(serve(&[
            "--no-k8s",
            "--client-auth",
            "none",
            "--ts-listen",
            "127.0.0.1:9479",
        ]))
        .unwrap();
        assert_eq!(c.ts_listen, None);
    }

    #[test]
    fn the_workload_listener_needs_its_own_audience_and_a_pool_map() {
        let w = |extra: &[&str]| {
            let mut a = vec!["--workload-listen", "0.0.0.0:9480"];
            a.extend_from_slice(extra);
            ClusterConfig::from_args(serve(&a))
        };
        assert!(w(&[]).is_err(), "no pool map");
        assert!(w(&[
            "--workload-pools",
            "a/b=p",
            "--workload-audience",
            "herdr-cluster"
        ])
        .is_err());
        assert!(
            w(&["--workload-pools", "a/b=p;c/d=p"]).is_err(),
            "a pool given twice"
        );
        let c = w(&["--workload-pools", "a/b=p"]).unwrap();
        assert_eq!(c.workload_listen.as_deref(), Some("0.0.0.0:9480"));
        assert_eq!(c.workload_audience, crate::workload::DEFAULT_AUDIENCE);
        // Off by default.
        assert_eq!(
            ClusterConfig::from_args(serve(&[]))
                .unwrap()
                .workload_listen,
            None
        );
    }

    #[test]
    fn both_env_names_are_read_and_must_agree() {
        assert_eq!(
            either_name("A", None, "B", Some(1)).unwrap(),
            Some(1),
            "the older name alone"
        );
        assert_eq!(either_name("A", Some(2), "B", None).unwrap(), Some(2));
        assert_eq!(either_name("A", Some(3), "B", Some(3)).unwrap(), Some(3));
        assert!(either_name("A", Some(3), "B", Some(4)).is_err());
        assert_eq!(either_name::<u8>("A", None, "B", None).unwrap(), None);
        let c = ClusterConfig::from_args(serve(&[
            "--client-proxy-listen-env",
            "127.0.0.2:1",
            "--ts-localapi-sock-env",
            "/x.sock",
        ]))
        .unwrap();
        assert_eq!(c.ts_listen.as_deref(), Some("127.0.0.2:1"));
        assert_eq!(c.ts_socket, PathBuf::from("/x.sock"));
    }
}
