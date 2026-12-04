use clap::Parser;
use herdr_agent::config::{AgentConfig, Cli};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,yamux=warn".into()),
        )
        .init();
    let cfg = AgentConfig::from_cli(Cli::parse())?;
    tracing::info!(pod = %cfg.pod_name, cluster = %cfg.cluster_addr, core = ?cfg.core, "herdr-agent starting");
    tokio::select! {
        r = herdr_agent::run(cfg) => r,
        _ = tokio::signal::ctrl_c() => Ok(()),
    }
}
