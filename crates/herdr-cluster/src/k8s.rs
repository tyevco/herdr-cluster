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
        Ok(KubeScaler {
            api: kube::Api::namespaced(client, &cfg.namespace),
            name: cfg.statefulset.clone(),
        })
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
            self.api
                .patch_scale(&self.name, &kube::api::PatchParams::default(), &patch)
                .await?;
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

/// cluster-swap's pod annotations (see its `cluster-swap-proto` keys).
pub const ACCOUNT_HEALTHY: &str = "cluster-swap.dev/account-healthy";
pub const ACTIVE_ACCOUNT: &str = "cluster-swap.dev/active-account";

/// A pod's account state from its annotations; `None` when cluster-swap does
/// not manage it. Only an explicit `"false"` is unhealthy.
pub fn account_state(
    annotations: &std::collections::BTreeMap<String, String>,
) -> Option<crate::registry::AccountState> {
    let healthy = annotations.get(ACCOUNT_HEALTHY)?;
    Some(crate::registry::AccountState {
        healthy: healthy.trim() != "false",
        account: annotations.get(ACTIVE_ACCOUNT).cloned(),
    })
}

/// Turns pod watch events into account-state updates for the registry.
/// Kept free of I/O so the relist handling can be tested without an API server.
#[cfg(feature = "k8s")]
pub struct AccountTracker {
    statefulset: String,
    /// Worker pods with state in the registry.
    seen: std::collections::BTreeSet<String>,
    /// Pods listed so far in a relist (`Init` .. `InitDone`).
    relist: std::collections::BTreeSet<String>,
}

#[cfg(feature = "k8s")]
impl AccountTracker {
    pub fn new(statefulset: impl Into<String>) -> Self {
        AccountTracker {
            statefulset: statefulset.into(),
            seen: Default::default(),
            relist: Default::default(),
        }
    }

    /// The registry updates one event calls for: `(pod, state)`, where `None`
    /// forgets the pod.
    pub fn handle(
        &mut self,
        ev: kube::runtime::watcher::Event<k8s_openapi::api::core::v1::Pod>,
    ) -> Vec<(String, Option<crate::registry::AccountState>)> {
        use kube::runtime::watcher::Event;
        match ev {
            Event::Apply(pod) => self.apply(&pod, false).into_iter().collect(),
            Event::InitApply(pod) => self.apply(&pod, true).into_iter().collect(),
            Event::Delete(pod) => match pod.metadata.name {
                Some(name) if self.seen.remove(&name) => vec![(name, None)],
                _ => vec![],
            },
            Event::Init => {
                self.relist.clear();
                vec![]
            }
            Event::InitDone => {
                // Pods that vanished while the watch was down.
                let gone: Vec<_> = self.seen.difference(&self.relist).cloned().collect();
                self.seen = std::mem::take(&mut self.relist);
                gone.into_iter().map(|p| (p, None)).collect()
            }
        }
    }

    /// The worker pods that exist now, as far as the watch has seen.
    pub fn members(&self) -> std::collections::BTreeSet<String> {
        self.seen.union(&self.relist).cloned().collect()
    }

    fn apply(
        &mut self,
        pod: &k8s_openapi::api::core::v1::Pod,
        relisting: bool,
    ) -> Option<(String, Option<crate::registry::AccountState>)> {
        let name = pod.metadata.name.clone()?;
        ordinal(&self.statefulset, &name)?;
        let state = pod.metadata.annotations.as_ref().and_then(account_state);
        if relisting {
            self.relist.insert(name.clone());
        } else {
            self.seen.insert(name.clone());
        }
        Some((name, state))
    }
}

/// Follows the worker pods into the registry: which pods the StatefulSet has
/// (only they may connect as agents), and their cluster-swap annotations, so
/// the scheduler skips a pod waiting for a Claude account. Runs until the
/// task is dropped; the watcher retries on its own after API errors.
#[cfg(feature = "k8s")]
pub async fn watch_pods(shared: Arc<Shared>, namespace: String, statefulset: String) {
    use futures::StreamExt;
    use k8s_openapi::api::core::v1::Pod;
    use kube::runtime::watcher;

    let client = match kube::Client::try_default().await {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!("no Kubernetes client ({e:#}); worker pods are not followed");
            return;
        }
    };
    let api: kube::Api<Pod> = kube::Api::namespaced(client, &namespace);
    let mut tracker = AccountTracker::new(statefulset.clone());
    let mut events = watcher(api, watcher::Config::default()).boxed();
    tracing::info!(%namespace, %statefulset, "following worker pods and their account annotations");
    while let Some(ev) = events.next().await {
        match ev {
            Ok(ev) => {
                for (pod, state) in tracker.handle(ev) {
                    if state.as_ref().is_some_and(|s| !s.healthy) {
                        tracing::info!(%pod, "pod is waiting for a Claude account; not placing runs on it");
                    }
                    shared.registry.set_account(&pod, state);
                }
                shared.registry.set_members(Some(tracker.members()));
            }
            Err(e) => tracing::warn!("pod watch: {e}"),
        }
    }
}

/// `herdr-worker-3` -> 3.
pub fn ordinal(statefulset: &str, pod: &str) -> Option<i32> {
    pod.strip_prefix(statefulset)?
        .strip_prefix('-')?
        .parse()
        .ok()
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
    // A pod already waiting for a Claude account means cluster-swap's pool is
    // spent: a new pod would wait too, and that one gets the next free account.
    let waiting = shared.registry.waiting_for_account();
    if !waiting.is_empty() {
        let status =
            json!({"enabled": true, "last": "held: pods waiting for accounts", "waiting": waiting});
        // Pressure arrives about every second while runs queue: say it once
        // per change, not every time.
        if shared.scaler_status() != status {
            tracing::info!(
                ?waiting,
                "runs are queued but pods are waiting for Claude accounts; not scaling up"
            );
            shared.set_scaler_status(status);
        }
        return Ok(false);
    }
    let r = scaler.replicas().await?;
    if r >= cfg.max_replicas {
        tracing::warn!(
            replicas = r,
            max = cfg.max_replicas,
            "runs are queued but the worker StatefulSet is at max replicas"
        );
        shared
            .set_scaler_status(json!({"enabled": true, "replicas": r, "last": "at max replicas"}));
        return Ok(false);
    }
    scaler.set_replicas(r + 1).await?;
    *last_up = Some(Instant::now());
    tracing::info!(from = r, to = r + 1, "scaled worker StatefulSet up");
    shared.set_scaler_status(
        json!({"enabled": true, "replicas": r + 1, "last": format!("up {r} -> {}", r + 1)}),
    );
    Ok(true)
}

/// One scale-down check. Returns true if a pod was removed.
pub async fn scale_down(
    shared: &Shared,
    scaler: &dyn Scaler,
    cfg: &ScaleConfig,
) -> anyhow::Result<bool> {
    let r = scaler.replicas().await?;
    if r <= cfg.min_replicas || shared.admission.queued() > 0 {
        return Ok(false);
    }
    let views = shared.registry.views();
    let (used, limit) = views
        .iter()
        .filter_map(|v| v.health.as_ref())
        .fold((0u128, 0u128), |(u, l), h| {
            (u + h.mem_used_bytes as u128, l + h.mem_limit_bytes as u128)
        });
    if limit == 0 || (used as f64 / limit as f64) >= cfg.scale_down_mem {
        return Ok(false);
    }
    // The StatefulSet controller removes the highest ordinal: that must be the idle one.
    let victim = format!("{}-{}", cfg.statefulset, r - 1);
    let Some(v) = views.iter().find(|v| v.pod == victim) else {
        return Ok(false);
    };
    let idle = |v: &crate::scheduler::PodView| {
        v.health
            .as_ref()
            .map(|h| h.active_sessions == 0)
            .unwrap_or(false)
            && v.pending == 0
    };
    if !idle(v) {
        return Ok(false);
    }
    // The agent's telemetry says idle; ask the pod's core itself too.
    if let Some(n) = live_terminals(shared, &victim).await {
        tracing::info!(pod = %victim, live = n, "agent reported idle, but its core has live terminals; keeping it");
        return Ok(false);
    }

    tracing::info!(pod = %victim, "draining idle worker before scale-down");
    shared
        .registry
        .set_drain(&victim, DrainState::Requested(Instant::now()));
    shared
        .registry
        .send(&victim, ClusterToAgent::SetDrain(true));
    let acked = wait_for(Duration::from_secs(10), || {
        shared
            .registry
            .with_pod(&victim, |p| matches!(p.drain, DrainState::Acked(_)))
            .unwrap_or(false)
    })
    .await;
    if !acked {
        tracing::warn!(pod = %victim, "drain not acknowledged; keeping the pod");
        undrain(shared, &victim);
        return Ok(false);
    }
    tokio::time::sleep(cfg.drain_grace).await;
    // Re-check after the grace period: nothing may have landed meanwhile.
    let still_idle = shared
        .registry
        .views()
        .iter()
        .find(|v| v.pod == victim)
        .map(idle)
        .unwrap_or(true);
    if !still_idle || live_terminals(shared, &victim).await.is_some() {
        tracing::info!(pod = %victim, "worker picked up work during drain; keeping it");
        undrain(shared, &victim);
        return Ok(false);
    }
    scaler.set_replicas(r - 1).await?;
    tracing::info!(pod = %victim, from = r, to = r - 1, "scaled worker StatefulSet down");
    shared.set_scaler_status(json!({"enabled": true, "replicas": r - 1, "last": format!("down {r} -> {} ({victim})", r - 1)}));
    Ok(true)
}

/// `Some(n)` unless `pod`'s core answers `terminal.list` with no live
/// terminals; a core that cannot be asked counts as busy (`Some(0)`).
async fn live_terminals(shared: &Shared, pod: &str) -> Option<usize> {
    let r = tokio::time::timeout(
        Duration::from_secs(5),
        crate::upstream::call(shared, pod, "terminal.list", json!({"all": false})),
    )
    .await;
    match r {
        Ok(Ok(v)) => {
            let live = v
                .get("terminals")
                .and_then(serde_json::Value::as_array)
                .map(|ts| {
                    ts.iter()
                        .filter(|t| {
                            t.get("state").and_then(serde_json::Value::as_str) != Some("finished")
                        })
                        .count()
                })?;
            (live > 0).then_some(live)
        }
        Ok(Err(e)) => {
            tracing::warn!(%pod, "terminal.list before scale-down: {e}");
            Some(0)
        }
        Err(_) => {
            tracing::warn!(%pod, "terminal.list before scale-down timed out");
            Some(0)
        }
    }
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

#[cfg(all(test, feature = "k8s"))]
mod account_tests {
    use super::*;
    use crate::registry::AccountState;
    use k8s_openapi::api::core::v1::Pod;
    use kube::runtime::watcher::Event;

    fn pod(name: &str, healthy: Option<&str>) -> Pod {
        let mut p = Pod::default();
        p.metadata.name = Some(name.into());
        if let Some(h) = healthy {
            p.metadata.annotations = Some([(ACCOUNT_HEALTHY.to_string(), h.to_string())].into());
        }
        p
    }

    fn state(healthy: bool) -> Option<AccountState> {
        Some(AccountState {
            healthy,
            account: None,
        })
    }

    #[test]
    fn follows_worker_pods_only() {
        let mut t = AccountTracker::new("herdr-worker");
        assert_eq!(
            t.handle(Event::Apply(pod("herdr-worker-0", Some("false")))),
            [("herdr-worker-0".into(), state(false))]
        );
        assert_eq!(
            t.handle(Event::Apply(pod("herdr-worker-0", Some("true")))),
            [("herdr-worker-0".into(), state(true))]
        );
        // Not a worker: the controller, or another StatefulSet.
        assert!(t
            .handle(Event::Apply(pod(
                "cluster-swap-controller-7d9",
                Some("false")
            )))
            .is_empty());
        assert!(t
            .handle(Event::Apply(pod("herdr-cluster-0", Some("false"))))
            .is_empty());
        // Annotation removed (cluster-swap uninstalled): forget the state.
        assert_eq!(
            t.handle(Event::Apply(pod("herdr-worker-0", None))),
            [("herdr-worker-0".into(), None)]
        );
        assert_eq!(
            t.handle(Event::Delete(pod("herdr-worker-0", None))),
            [("herdr-worker-0".into(), None)]
        );
        assert!(t
            .handle(Event::Delete(pod("herdr-worker-0", None)))
            .is_empty());
    }

    #[test]
    fn a_relist_forgets_pods_deleted_while_the_watch_was_down() {
        let mut t = AccountTracker::new("herdr-worker");
        t.handle(Event::Apply(pod("herdr-worker-0", Some("true"))));
        t.handle(Event::Apply(pod("herdr-worker-1", Some("false"))));

        assert!(t.handle(Event::Init).is_empty());
        assert_eq!(
            t.handle(Event::InitApply(pod("herdr-worker-0", Some("false")))),
            [("herdr-worker-0".into(), state(false))]
        );
        assert_eq!(t.handle(Event::InitDone), [("herdr-worker-1".into(), None)]);
        // After the relist, worker-1 is no longer tracked.
        assert!(t
            .handle(Event::Delete(pod("herdr-worker-1", None)))
            .is_empty());
        assert_eq!(
            t.handle(Event::Delete(pod("herdr-worker-0", None))),
            [("herdr-worker-0".into(), None)]
        );
    }
}
