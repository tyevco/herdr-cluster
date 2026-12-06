use std::sync::Arc;

use clap::Parser;
use herdr_cluster::auth::AuthMode;
use herdr_cluster::config::{Cli, ClusterConfig, Command};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // kube (and anything else on rustls) panics on its first TLS connection
    // when more than one crypto backend is compiled in, as here: pick one.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let cli = Cli::parse();
    let args = match cli.cmd {
        Some(Command::Bridge {
            addr, token_file, ..
        }) => {
            // Exit rather than return: dropping the runtime would wait for
            // the blocking stdin read, which cannot be cancelled.
            let code = match bridge(&addr, token_file.as_deref()).await {
                Ok(()) => 0,
                Err(e) => {
                    eprintln!("herdr-cluster bridge: {e:#}");
                    1
                }
            };
            std::process::exit(code);
        }
        Some(Command::Serve(a)) => *a,
        None => cli.serve,
    };

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,yamux=warn,kube=warn".into()),
        )
        .init();

    let cfg = ClusterConfig::from_args(args)?;
    let k8s_auth = cfg.auth == AuthMode::K8s;
    if !k8s_auth && cfg.token.is_empty() {
        anyhow::bail!("--auth shared needs HERDR_CLUSTER_TOKEN: agents are refused without it");
    }
    // One TokenReview client serves agents (`--auth k8s`) and workloads
    // (`HERDR_WORKLOAD_LISTEN`), whichever are on.
    let workloads_on = cfg.workload_listen.is_some();
    let review: Option<Arc<dyn herdr_cluster::auth::TokenReviewer>> = if k8s_auth || workloads_on {
        Some(Arc::from(token_reviewer().await?))
    } else {
        None
    };
    let boxed = |r: &Arc<dyn herdr_cluster::auth::TokenReviewer>| -> Box<dyn herdr_cluster::auth::TokenReviewer> {
        Box::new(r.clone())
    };
    let reviewer = review.as_ref().filter(|_| k8s_auth).map(boxed);
    let workload_reviewer = review.as_ref().filter(|_| workloads_on).map(boxed);
    let scaler = make_scaler(&cfg).await;
    let watch =
        (cfg.scale.is_some() || k8s_auth).then(|| (cfg.namespace.clone(), cfg.statefulset.clone()));
    tracing::info!(auth = ?cfg.auth, "agent authentication");
    let mut running = herdr_cluster::start_full(cfg, scaler, reviewer, workload_reviewer).await?;
    #[cfg(feature = "k8s")]
    if let Some((namespace, statefulset)) = watch {
        tokio::spawn(herdr_cluster::k8s::watch_worker_sets(
            running.shared.clone(),
            namespace.clone(),
        ));
        tokio::spawn(herdr_cluster::k8s::watch_pods(
            running.shared.clone(),
            namespace,
            statefulset,
        ));
    }
    #[cfg(not(feature = "k8s"))]
    let _ = watch;
    tokio::select! {
        _ = running.wait() => anyhow::bail!("a listener stopped"),
        _ = tokio::signal::ctrl_c() => Ok(()),
    }
}

async fn token_reviewer() -> anyhow::Result<Box<dyn herdr_cluster::auth::TokenReviewer>> {
    #[cfg(feature = "k8s")]
    {
        let r = herdr_cluster::auth::KubeTokenReviewer::new()
            .await
            .map_err(|e| anyhow::anyhow!("--auth k8s needs a Kubernetes client: {e:#}"))?;
        Ok(Box::new(r))
    }
    #[cfg(not(feature = "k8s"))]
    anyhow::bail!("built without the k8s feature: use --auth shared")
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
/// like any machine. The same code as the portable `herdr-bridge` binary that
/// teammates install (crates/herdr-bridge).
async fn bridge(addr: &str, token_file: Option<&std::path::Path>) -> anyhow::Result<()> {
    herdr_bridge::run_with(addr, token_file)
        .await
        .map_err(|e| anyhow::anyhow!("{addr}: {e}"))
}
