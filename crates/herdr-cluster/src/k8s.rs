//! StatefulSet autoscaling: scale up when runs queue, scale down idle pods
//! (highest ordinal first, after a drain handshake).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use herdr_proto::ClusterToAgent;
use serde_json::json;

use crate::registry::DrainState;
use crate::Shared;

#[derive(Debug, Clone)]
pub struct ScaleConfig {
    pub namespace: String,
    pub statefulset: String,
    pub min_replicas: i32,
    pub max_replicas: i32,
    /// Minimum time between scale-ups.
    pub cooldown: Duration,
    pub scale_down_every: Duration,
    /// Aggregate memory ratio under which idle pods are removed.
    pub scale_down_mem: f64,
    /// Wait after the drain is acknowledged before removing the pod.
    pub drain_grace: Duration,
}

pub type BoxFut<'a, T> = Pin<Box<dyn Future<Output = anyhow::Result<T>> + Send + 'a>>;

/// Reads and sets the worker StatefulSet's replica count.
pub trait Scaler: Send + Sync {
    fn replicas(&self) -> BoxFut<'_, i32>;
    fn set_replicas(&self, n: i32) -> BoxFut<'_, ()>;
}

#[cfg(feature = "k8s")]
pub struct KubeScaler {
    api: kube::Api<k8s_openapi::api::apps::v1::StatefulSet>,
    name: String,
}

#[cfg(feature = "k8s")]
impl KubeScaler {
    pub async fn new(cfg: &ScaleConfig) -> anyhow::Result<Self> {
        let client = kube::Client::try_default().await?;
        Ok(KubeScaler { api: kube::Api::namespaced(client, &cfg.namespace), name: cfg.statefulset.clone() })
    }
}

#[cfg(feature = "k8s")]
impl Scaler for KubeScaler {
    fn replicas(&self) -> BoxFut<'_, i32> {
        Box::pin(async move {
            let scale = self.api.get_scale(&self.name).await?;
            Ok(scale.spec.and_then(|s| s.replicas).unwrap_or(0))
        })
    }

    fn set_replicas(&self, n: i32) -> BoxFut<'_, ()> {
        Box::pin(async move {
            let patch = kube::api::Patch::Merge(json!({"spec": {"replicas": n}}));
            self.api.patch_scale(&self.name, &kube::api::PatchParams::default(), &patch).await?;
            Ok(())
        })
    }
}

/// In-memory scaler for tests.
#[derive(Default)]
pub struct MemScaler(pub std::sync::Mutex<i32>);

impl Scaler for MemScaler {
    fn replicas(&self) -> BoxFut<'_, i32> {
        let n = *self.0.lock().expect("lock");
        Box::pin(async move { Ok(n) })
    }
    fn set_replicas(&self, n: i32) -> BoxFut<'_, ()> {
        *self.0.lock().expect("lock") = n;
        Box::pin(async { Ok(()) })
    }
}

/// `herdr-worker-3` -> 3.
pub fn ordinal(statefulset: &str, pod: &str) -> Option<i32> {
    pod.strip_prefix(statefulset)?.strip_prefix('-')?.parse().ok()
}

pub async fn run_autoscaler(shared: Arc<Shared>, scaler: Arc<dyn Scaler>, cfg: ScaleConfig) {
    let mut last_up: Option<Instant> = None;
    let mut tick = tokio::time::interval(cfg.scale_down_every);
    tick.tick().await;
    loop {
        tokio::select! {
            _ = shared.admission.pressure.notified() => {
                if let Err(e) = scale_up(&shared, scaler.as_ref(), &cfg, &mut last_up).await {
                    tracing::warn!("scale up: {e:#}");
                    shared.set_scaler_status(json!({"enabled": true, "error": format!("{e:#}")}));
                }
            }
            _ = tick.tick() => {
                if let Err(e) = scale_down(&shared, scaler.as_ref(), &cfg).await {
                    tracing::warn!("scale down: {e:#}");
                    shared.set_scaler_status(json!({"enabled": true, "error": format!("{e:#}")}));
                }
            }
        }
    }
}

pub async fn scale_up(
    shared: &Shared,
    scaler: &dyn Scaler,
    cfg: &ScaleConfig,
    last_up: &mut Option<Instant>,
) -> anyhow::Result<bool> {
    if last_up.map(|t| t.elapsed() < cfg.cooldown).unwrap_or(false) {
        return Ok(false);
    }
    let r = scaler.replicas().await?;
    if r >= cfg.max_replicas {
        tracing::warn!(replicas = r, max = cfg.max_replicas, "runs are queued but the worker StatefulSet is at max replicas");
        shared.set_scaler_status(json!({"enabled": true, "replicas": r, "last": "at max replicas"}));
        return Ok(false);
    }
    scaler.set_replicas(r + 1).await?;
    *last_up = Some(Instant::now());
    tracing::info!(from = r, to = r + 1, "scaled worker StatefulSet up");
    shared.set_scaler_status(json!({"enabled": true, "replicas": r + 1, "last": format!("up {r} -> {}", r + 1)}));
    Ok(true)
}

/// One scale-down check. Returns true if a pod was removed.
pub async fn scale_down(shared: &Shared, scaler: &dyn Scaler, cfg: &ScaleConfig) -> anyhow::Result<bool> {
    let r = scaler.replicas().await?;
    if r <= cfg.min_replicas || shared.admission.queued() > 0 {
        return Ok(false);
    }
    let views = shared.registry.views();
    let (used, limit) = views
        .iter()
        .filter_map(|v| v.health.as_ref())
        .fold((0u128, 0u128), |(u, l), h| (u + h.mem_used_bytes as u128, l + h.mem_limit_bytes as u128));
    if limit == 0 || (used as f64 / limit as f64) >= cfg.scale_down_mem {
        return Ok(false);
    }
    // The StatefulSet controller removes the highest ordinal: that must be the idle one.
    let victim = format!("{}-{}", cfg.statefulset, r - 1);
    let Some(v) = views.iter().find(|v| v.pod == victim) else {
        return Ok(false);
    };
    let idle = |v: &crate::scheduler::PodView| v.health.as_ref().map(|h| h.active_sessions == 0).unwrap_or(false) && v.pending == 0;
    if !idle(v) {
        return Ok(false);
    }

    tracing::info!(pod = %victim, "draining idle worker before scale-down");
    shared.registry.set_drain(&victim, DrainState::Requested(Instant::now()));
    shared.registry.send(&victim, ClusterToAgent::SetDrain(true));
    let acked = wait_for(Duration::from_secs(10), || {
        shared.registry.with_pod(&victim, |p| matches!(p.drain, DrainState::Acked(_))).unwrap_or(false)
    })
    .await;
    if !acked {
        tracing::warn!(pod = %victim, "drain not acknowledged; keeping the pod");
        undrain(shared, &victim);
        return Ok(false);
    }
    tokio::time::sleep(cfg.drain_grace).await;
    // Re-check after the grace period: nothing may have landed meanwhile.
    let still_idle = shared.registry.views().iter().find(|v| v.pod == victim).map(idle).unwrap_or(true);
    if !still_idle {
        tracing::info!(pod = %victim, "worker picked up work during drain; keeping it");
        undrain(shared, &victim);
        return Ok(false);
    }
    scaler.set_replicas(r - 1).await?;
    tracing::info!(pod = %victim, from = r, to = r - 1, "scaled worker StatefulSet down");
    shared.set_scaler_status(json!({"enabled": true, "replicas": r - 1, "last": format!("down {r} -> {} ({victim})", r - 1)}));
    Ok(true)
}

fn undrain(shared: &Shared, pod: &str) {
    shared.registry.send(pod, ClusterToAgent::SetDrain(false));
    shared.registry.set_drain(pod, DrainState::Active);
}

async fn wait_for(limit: Duration, mut f: impl FnMut() -> bool) -> bool {
    let end = Instant::now() + limit;
    while Instant::now() < end {
        if f() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    f()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordinals() {
        assert_eq!(ordinal("herdr-worker", "herdr-worker-3"), Some(3));
        assert_eq!(ordinal("herdr-worker", "herdr-worker-x"), None);
        assert_eq!(ordinal("herdr-worker", "other-1"), None);
    }
}
