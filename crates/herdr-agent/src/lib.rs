//! herdr-agent: the sidecar that runs beside herdr-core in every worker pod.
//!
//! It dials herdr-cluster, keeps a yamux control stream open (heartbeats with
//! cgroup v2 telemetry, workspace snapshots, session sync) and splices data
//! streams opened by the cluster into the local herdr-core socket. It also
//! serves the pod's cluster-wide `hc` socket ([`hc_socket`]).

pub mod cgroup;
pub mod client;
pub mod config;
pub mod hc_socket;
pub mod proxy;
pub mod workspace;

pub use client::run;
pub use config::AgentConfig;
