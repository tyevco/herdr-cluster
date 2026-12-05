use std::sync::Arc;

use clap::Parser;
use herdr_cluster::config::{Cli, ClusterConfig, Command};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // kube (and anything else on rustls) panics on its first TLS connection
    // when more than one crypto backend is compiled in, as here: pick one.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let cli = Cli::parse();
    let args = match cli.cmd {
        Some(Command::Bridge { addr, .. }) => return bridge(&addr).await,
        Some(Command::Serve(a)) => *a,
        None => cli.serve,
    };

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,yamux=warn,kube=warn".into()),
        )
        .init();

    let cfg = ClusterConfig::from_args(args);
    if cfg.token.is_empty() {
        anyhow::bail!("HERDR_CLUSTER_TOKEN is required: agents are refused without it");
    }
    let scaler = make_scaler(&cfg).await;
    let accounts = cfg.scale.clone();
    let mut running = herdr_cluster::start(cfg, scaler).await?;
    #[cfg(feature = "k8s")]
    if let Some(sc) = accounts {
        tokio::spawn(herdr_cluster::k8s::watch_accounts(
            running.shared.clone(),
            sc.namespace,
            sc.statefulset,
        ));
    }
    #[cfg(not(feature = "k8s"))]
    let _ = accounts;
    tokio::select! {
        _ = running.wait() => anyhow::bail!("a listener stopped"),
        _ = tokio::signal::ctrl_c() => Ok(()),
    }
}

async fn make_scaler(cfg: &ClusterConfig) -> Option<Arc<dyn herdr_cluster::k8s::Scaler>> {
    let sc = cfg.scale.as_ref()?;
    #[cfg(feature = "k8s")]
    {
        match herdr_cluster::k8s::KubeScaler::new(sc).await {
            Ok(s) => {
                tracing::info!(ns = %sc.namespace, sts = %sc.statefulset, "StatefulSet autoscaler enabled");
                Some(Arc::new(s))
            }
            Err(e) => {
                tracing::warn!("no Kubernetes client ({e:#}); autoscaling disabled");
                None
            }
        }
    }
    #[cfg(not(feature = "k8s"))]
    {
        let _ = sc;
        tracing::warn!("built without the k8s feature; autoscaling disabled");
        None
    }
}

/// stdin/stdout <-> the cluster's client listener, so hc can dial the cluster
/// like any machine: `hc machine add --via "herdr-cluster bridge --addr h:9478" --name k3s`.
async fn bridge(addr: &str) -> anyhow::Result<()> {
    let mut stdio = tokio::io::join(tokio::io::stdin(), tokio::io::stdout());
    #[cfg(unix)]
    if addr.starts_with('/') {
        let mut s = tokio::net::UnixStream::connect(addr).await?;
        let _ = tokio::io::copy_bidirectional(&mut stdio, &mut s).await;
        return Ok(());
    }
    let mut s = tokio::net::TcpStream::connect(addr).await?;
    s.set_nodelay(true)?;
    let _ = tokio::io::copy_bidirectional(&mut stdio, &mut s).await;
    Ok(())
}
