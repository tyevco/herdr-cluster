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
    /// An owner's pod with no live sessions this long is drained and its
    /// StatefulSet scaled to 0.
    pub owner_idle: Duration,
}

pub type BoxFut<'a, T> = Pin<Box<dyn Future<Output = anyhow::Result<T>> + Send + 'a>>;

/// Extended resource every worker pod requests one of. A node's capacity of
/// it is the most worker pods it runs (its `herdr.dev/max-workers` label, put
/// there by herdr-deploy's scripts/set-node-workers.sh).
pub const WORKER_SLOT: &str = "herdr.dev/worker-slot";

/// Reads and sets a worker StatefulSet's replica count.
pub trait Scaler: Send + Sync {
    fn replicas<'a>(&'a self, set: &'a str) -> BoxFut<'a, i32>;
    fn set_replicas<'a>(&'a self, set: &'a str, n: i32) -> BoxFut<'a, ()>;
    /// Worker slots free on Ready, schedulable nodes: their
    /// [`WORKER_SLOT`] capacity less what the namespace's pods (placed or
    /// still pending) request. `None` when no node offers slots: then only
    /// the replica limits apply.
    fn free_worker_slots(&self) -> BoxFut<'_, Option<i64>> {
        Box::pin(async { Ok(None) })
    }
}

/// [`Scaler::free_worker_slots`] from the nodes and the namespace's pods.
#[cfg(feature = "k8s")]
pub fn free_slots(
    nodes: &[k8s_openapi::api::core::v1::Node],
    pods: &[k8s_openapi::api::core::v1::Pod],
) -> Option<i64> {
    let qty = |q: Option<&k8s_openapi::apimachinery::pkg::api::resource::Quantity>| {
        q.and_then(|q| q.0.parse::<i64>().ok()).unwrap_or(0)
    };
    let mut offered = false;
    let mut capacity = 0;
    let mut usable = std::collections::HashSet::new();
    for n in nodes {
        let status = n.status.as_ref();
        let slots = status
            .and_then(|s| s.allocatable.as_ref())
            .and_then(|a| a.get(WORKER_SLOT));
        offered |= slots.is_some();
        let ready = status
            .and_then(|s| s.conditions.as_ref())
            .is_some_and(|c| c.iter().any(|c| c.type_ == "Ready" && c.status == "True"));
        let cordoned = n
            .spec
            .as_ref()
            .and_then(|s| s.unschedulable)
            .unwrap_or(false);
        if ready && !cordoned {
            capacity += qty(slots);
            usable.insert(n.metadata.name.clone().unwrap_or_default());
        }
    }
    if !offered {
        return None;
    }
    let used: i64 = pods
        .iter()
        .filter(|p| {
            let phase = p.status.as_ref().and_then(|s| s.phase.as_deref());
            !matches!(phase, Some("Succeeded" | "Failed"))
        })
        .filter(
            |p| match p.spec.as_ref().and_then(|s| s.node_name.as_deref()) {
                Some(node) => usable.contains(node),
                None => true, // pending: it takes a slot when it lands
            },
        )
        .flat_map(|p| p.spec.iter().flat_map(|s| s.containers.iter()))
        .map(|c| {
            qty(c
                .resources
                .as_ref()
                .and_then(|r| r.requests.as_ref().or(r.limits.as_ref()))
                .and_then(|r| r.get(WORKER_SLOT)))
        })
        .sum();
    Some(capacity - used)
}

#[cfg(feature = "k8s")]
pub struct KubeScaler {
    api: kube::Api<k8s_openapi::api::apps::v1::StatefulSet>,
    nodes: kube::Api<k8s_openapi::api::core::v1::Node>,
    pods: kube::Api<k8s_openapi::api::core::v1::Pod>,
}

#[cfg(feature = "k8s")]
impl KubeScaler {
    pub async fn new(cfg: &ScaleConfig) -> anyhow::Result<Self> {
        let client = kube::Client::try_default().await?;
        Ok(KubeScaler {
            api: kube::Api::namespaced(client.clone(), &cfg.namespace),
            nodes: kube::Api::all(client.clone()),
            pods: kube::Api::namespaced(client, &cfg.namespace),
        })
    }
}

#[cfg(feature = "k8s")]
impl Scaler for KubeScaler {
    fn replicas<'a>(&'a self, set: &'a str) -> BoxFut<'a, i32> {
        Box::pin(async move {
            let scale = self.api.get_scale(set).await?;
            Ok(scale.spec.and_then(|s| s.replicas).unwrap_or(0))
        })
    }

    fn set_replicas<'a>(&'a self, set: &'a str, n: i32) -> BoxFut<'a, ()> {
        Box::pin(async move {
            let patch = kube::api::Patch::Merge(json!({"spec": {"replicas": n}}));
            self.api
                .patch_scale(set, &kube::api::PatchParams::default(), &patch)
                .await?;
            Ok(())
        })
    }

    fn free_worker_slots(&self) -> BoxFut<'_, Option<i64>> {
        Box::pin(async move {
            let lp = kube::api::ListParams::default();
            let nodes = self.nodes.list(&lp).await?.items;
            let pods = self.pods.list(&lp).await?.items;
            Ok(free_slots(&nodes, &pods))
        })
    }
}

/// In-memory scaler for tests: replicas per StatefulSet, and optionally a
/// number of free worker slots.
#[derive(Default)]
pub struct MemScaler(
    pub std::sync::Mutex<std::collections::BTreeMap<String, i32>>,
    pub std::sync::Mutex<Option<i64>>,
);

impl MemScaler {
    /// `herdr-worker` at `n` replicas.
    pub fn new(n: i32) -> Self {
        MemScaler(
            std::sync::Mutex::new([("herdr-worker".to_string(), n)].into()),
            std::sync::Mutex::new(None),
        )
    }

    /// Free worker slots from now on (`None`: no node offers any).
    pub fn set_free_slots(&self, n: Option<i64>) {
        *self.1.lock().expect("lock") = n;
    }

    pub fn get(&self, set: &str) -> i32 {
        *self.0.lock().expect("lock").get(set).unwrap_or(&0)
    }

    pub fn put(&self, set: &str, n: i32) {
        self.0.lock().expect("lock").insert(set.to_string(), n);
    }
}

impl Scaler for MemScaler {
    fn replicas<'a>(&'a self, set: &'a str) -> BoxFut<'a, i32> {
        let n = self.0.lock().expect("lock").get(set).copied();
        Box::pin(async move { n.ok_or_else(|| anyhow::anyhow!("no StatefulSet {set}")) })
    }
    fn set_replicas<'a>(&'a self, set: &'a str, n: i32) -> BoxFut<'a, ()> {
        self.put(set, n);
        Box::pin(async { Ok(()) })
    }
    fn free_worker_slots(&self) -> BoxFut<'_, Option<i64>> {
        let n = *self.1.lock().expect("lock");
        Box::pin(async move { Ok(n) })
    }
}

/// Labels and annotation of worker StatefulSets (and their pods).
pub const WORKER_APP: &str = "herdr-worker";
pub const OWNER_SLUG_LABEL: &str = "herdr.dev/owner-slug";
pub const OWNER_ANNOTATION: &str = "herdr.dev/owner";
/// A person's toolchain variant (`rust`, `go`, ...); absent or `default`:
/// their default set. Also the `terminal.run` label that picks one.
pub const VARIANT_LABEL: &str = "herdr.dev/variant";
/// Lane 2: the pool a worker StatefulSet serves (label), and that it is
/// brokered (label, `"true"`; pools are brokered only).
pub const POOL_LABEL: &str = "herdr.dev/pool";
pub const BROKERED_LABEL: &str = "herdr.dev/brokered";
/// Lane 2 pool sizing (annotations on the pool's StatefulSet).
pub const MAX_REPLICAS_ANNOTATION: &str = "herdr.dev/max-replicas";
pub const SESSIONS_PER_POD_ANNOTATION: &str = "herdr.dev/sessions-per-pod";
/// A worker StatefulSet's node (a node set: its pods have a nodeSelector for it).
pub const SET_NODE_LABEL: &str = "herdr.dev/node";

/// A StatefulSet as the cluster sees it; `None` unless it is a worker set
/// (label `app=herdr-worker`).
#[cfg(feature = "k8s")]
pub fn worker_set(
    sts: &k8s_openapi::api::apps::v1::StatefulSet,
) -> Option<crate::registry::WorkerSet> {
    let m = &sts.metadata;
    let labels = m.labels.as_ref()?;
    if labels.get("app").map(String::as_str) != Some(WORKER_APP) {
        return None;
    }
    let ann = |k: &str| {
        m.annotations
            .as_ref()
            .and_then(|a| a.get(k))
            .map(|o| o.trim().to_string())
            .filter(|o| !o.is_empty())
    };
    let name = m.name.clone()?;
    let pool = labels
        .get(POOL_LABEL)
        .map(|p| p.trim().to_string())
        .filter(|p| !p.is_empty());
    let brokered = labels
        .get(BROKERED_LABEL)
        .is_none_or(|b| b.trim() != "false");
    if let Some(p) = &pool {
        if !brokered {
            tracing::warn!(set = %name, pool = %p, "pool marked {BROKERED_LABEL}=false: pools are brokered only, so nobody's runs go to it");
        }
        if ann(OWNER_ANNOTATION).is_some() {
            tracing::warn!(set = %name, pool = %p, "a pool's {OWNER_ANNOTATION} is ignored: a pool is never a person's");
        }
    }
    Some(crate::registry::WorkerSet {
        owner: if pool.is_some() {
            None
        } else {
            ann(OWNER_ANNOTATION)
        },
        slug: labels.get(OWNER_SLUG_LABEL).cloned(),
        variant: crate::registry::variant_name(labels.get(VARIANT_LABEL).map(String::as_str)),
        replicas: sts.spec.as_ref().and_then(|s| s.replicas),
        max_replicas: ann(MAX_REPLICAS_ANNOTATION)
            .and_then(|v| v.parse().ok())
            .filter(|n: &i32| *n >= 0),
        sessions_per_pod: ann(SESSIONS_PER_POD_ANNOTATION)
            .and_then(|v| v.parse().ok())
            .filter(|n: &u32| *n >= 1),
        node: labels
            .get(SET_NODE_LABEL)
            .map(|n| n.trim().to_string())
            .filter(|n| !n.is_empty() && pool.is_none()),
        pool,
        brokered,
        name,
    })
}

/// Follows every worker StatefulSet (`app=herdr-worker`) into the registry:
/// which exist and whose they are. Runs until the task is dropped.
#[cfg(feature = "k8s")]
pub async fn watch_worker_sets(shared: Arc<Shared>, namespace: String) {
    use futures::StreamExt;
    use k8s_openapi::api::apps::v1::StatefulSet;
    use kube::runtime::watcher::{self, Event};

    let client = match kube::Client::try_default().await {
        Ok(c) => c,
        Err(e) => {
            // The fleet stays unknown, so no run is placed: better than
            // taking every owner's pod for nobody's.
            tracing::error!(
                "no Kubernetes client ({e:#}); worker StatefulSets are not followed and no run \
                 will be placed"
            );
            return;
        }
    };
    let api: kube::Api<StatefulSet> = kube::Api::namespaced(client, &namespace);
    let cfg = watcher::Config::default().labels(&format!("app={WORKER_APP}"));
    let mut events = watcher::watcher(api, cfg).boxed();
    let mut sets: std::collections::BTreeMap<String, crate::registry::WorkerSet> =
        Default::default();
    let mut relist: Option<std::collections::BTreeMap<String, crate::registry::WorkerSet>> = None;
    tracing::info!(%namespace, "following worker StatefulSets (app={WORKER_APP})");
    while let Some(ev) = events.next().await {
        match ev {
            Ok(Event::Init) => relist = Some(Default::default()),
            Ok(Event::InitApply(s)) => {
                if let (Some(r), Some(w)) = (relist.as_mut(), worker_set(&s)) {
                    r.insert(w.name.clone(), w);
                }
            }
            Ok(Event::InitDone) => {
                sets = relist.take().unwrap_or_default();
                shared
                    .registry
                    .set_worker_sets(sets.values().cloned().collect());
            }
            Ok(Event::Apply(s)) => {
                if let Some(name) = s.metadata.name.clone() {
                    match worker_set(&s) {
                        Some(w) => {
                            if sets.get(&name) != Some(&w) {
                                tracing::info!(set = %name, owner = ?w.owner, replicas = ?w.replicas, "worker StatefulSet");
                            }
                            sets.insert(name, w);
                        }
                        None => {
                            sets.remove(&name);
                        }
                    }
                    shared
                        .registry
                        .set_worker_sets(sets.values().cloned().collect());
                }
            }
            Ok(Event::Delete(s)) => {
                if let Some(name) = s.metadata.name {
                    sets.remove(&name);
                    shared
                        .registry
                        .set_worker_sets(sets.values().cloned().collect());
                }
            }
            Err(e) => tracing::warn!("StatefulSet watch: {e}"),
        }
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
        // A worker: labelled `app=herdr-worker` (any worker StatefulSet's
        // pod), or a pod of the legacy set.
        let labelled = pod
            .metadata
            .labels
            .as_ref()
            .and_then(|l| l.get("app"))
            .is_some_and(|a| a == WORKER_APP);
        if !labelled {
            ordinal(&self.statefulset, &name)?;
        }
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

/// Whether `pool` is served by the legacy StatefulSet's autoscaling: any
/// pool but an owner's own sets, and an owner's that include the legacy set
/// (the admin who owns it).
fn legacy_pool(pool: &crate::scheduler::Pool, legacy: &str) -> bool {
    match pool {
        crate::scheduler::Pool::Sets(sets) => sets.iter().any(|s| s == legacy),
        _ => true,
    }
}

/// Pods the legacy autoscaler manages: the legacy set's, and pods of no
/// known set.
fn legacy_pod(shared: &Shared, pod: &str) -> bool {
    match shared.registry.set_of(pod) {
        Some(s) => s.name == shared.registry.legacy_set(),
        None => true,
    }
}

/// Runs waiting for the legacy pool.
fn legacy_queued(shared: &Shared) -> bool {
    let legacy = shared.registry.legacy_set();
    shared
        .admission
        .queued_where(|q| legacy_pool(&q.pool, &legacy))
        > 0
}

/// Runs waiting for owner set `set`.
fn set_wanted(shared: &Shared, set: &str) -> bool {
    shared
        .admission
        .waiting_pools()
        .iter()
        .any(|p| matches!(p, crate::scheduler::Pool::Sets(s) if s.iter().any(|x| x == set)))
}

pub async fn run_autoscaler(shared: Arc<Shared>, scaler: Arc<dyn Scaler>, cfg: ScaleConfig) {
    let mut last_up: Option<Instant> = None;
    let mut idle_since = std::collections::HashMap::new();
    let mut tick = tokio::time::interval(cfg.scale_down_every);
    tick.tick().await;
    loop {
        tokio::select! {
            _ = shared.admission.pressure.notified() => {
                if let Err(e) = scale_up_owners(&shared, scaler.as_ref()).await {
                    tracing::warn!("owner scale up: {e:#}");
                }
                let legacy = shared.registry.legacy_set();
                if shared.admission.queued_where(|r| legacy_pool(&r.pool, &legacy)) == 0 {
                    continue;
                }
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
                if let Err(e) = scale_down_owners(&shared, scaler.as_ref(), &cfg, &mut idle_since).await {
                    tracing::warn!("owner scale down: {e:#}");
                }
            }
        }
    }
}

/// An owner's StatefulSet at 0 with runs waiting for it goes to 1 (runs
/// wait in the admission queue until its pod connects with an account).
/// A lane 2 pool with runs waiting grows one pod at a time, up to its
/// `herdr.dev/max-replicas` (default 1), once every pod it already has has
/// connected. Returns the sets scaled up.
pub async fn scale_up_owners(shared: &Shared, scaler: &dyn Scaler) -> anyhow::Result<Vec<String>> {
    let legacy = shared.registry.legacy_set();
    let sets = shared.registry.worker_sets();
    let is_pool = |name: &str| sets.iter().any(|s| s.name == name && s.is_pool());
    let mut wanted: Vec<String> = Vec::new();
    let mut pools: Vec<Vec<String>> = Vec::new();
    for pool in shared.admission.waiting_pools() {
        if let crate::scheduler::Pool::Sets(names) = pool {
            let mut names: Vec<String> = names.into_iter().filter(|s| *s != legacy).collect();
            if names.iter().any(|n| is_pool(n)) {
                names.retain(|n| is_pool(n));
                names.sort();
                pools.push(names);
            } else {
                wanted.extend(names);
            }
        }
    }
    wanted.sort();
    wanted.dedup();
    let mut up = Vec::new();
    let mut slots = Slots::default();
    for set in wanted {
        if scaler.replicas(&set).await? > 0 {
            continue;
        }
        if !slots.take(scaler).await? {
            tracing::debug!(%set, "a run is waiting but no node has a free worker slot");
            continue;
        }
        scaler.set_replicas(&set, 1).await?;
        tracing::info!(%set, "a run is waiting: scaled owner StatefulSet 0 -> 1");
        up.push(set);
    }
    pools.sort();
    pools.dedup();
    'pools: for names in pools {
        let mut room: Option<(String, i32)> = None;
        for name in &names {
            let max = sets
                .iter()
                .find(|s| &s.name == name)
                .and_then(|s| s.max_replicas)
                .unwrap_or(1);
            let r = scaler.replicas(name).await?;
            // A pod is still starting: the waiting runs get it first.
            if (0..r).any(|i| !shared.registry.contains(&format!("{name}-{i}"))) {
                continue 'pools;
            }
            if r < max && room.is_none() {
                room = Some((name.clone(), r));
            }
        }
        match room {
            Some((set, _)) if !slots.take(scaler).await? => {
                tracing::debug!(%set, "runs are waiting but no node has a free worker slot");
            }
            Some((set, r)) => {
                scaler.set_replicas(&set, r + 1).await?;
                tracing::info!(%set, from = r, to = r + 1, "runs are waiting: scaled pool StatefulSet up");
                up.push(set);
            }
            None => {
                tracing::debug!(sets = ?names, "runs are waiting but the pool is at its max replicas")
            }
        }
    }
    Ok(up)
}

/// One pass over owners' StatefulSets: a pod with no live sessions (and no
/// run waiting for it) for `owner_idle` is drained and its set scaled to 0.
/// `idle_since` carries the clock between passes. Returns the sets scaled
/// down.
pub async fn scale_down_owners(
    shared: &Shared,
    scaler: &dyn Scaler,
    cfg: &ScaleConfig,
    idle_since: &mut std::collections::HashMap<String, Instant>,
) -> anyhow::Result<Vec<String>> {
    let legacy = shared.registry.legacy_set();
    let views = shared.registry.views();
    let mut down = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for set in shared.registry.worker_sets() {
        if set.name == legacy || set.owner.is_none() {
            continue;
        }
        let r = scaler.replicas(&set.name).await?;
        if r <= 0 {
            continue;
        }
        let victim = format!("{}-{}", set.name, r - 1);
        seen.insert(victim.clone());
        let wanted = set_wanted(shared, &set.name);
        let idle = match views.iter().find(|v| v.pod == victim) {
            Some(v) => v.health.as_ref().is_some_and(|h| h.active_sessions == 0) && v.pending == 0,
            // Not connected (starting, or no room to start): nothing runs there.
            None => true,
        };
        if wanted || !idle {
            idle_since.remove(&victim);
            continue;
        }
        let since = *idle_since
            .entry(victim.clone())
            .or_insert_with(Instant::now);
        if since.elapsed() < cfg.owner_idle {
            continue;
        }
        if shared.registry.contains(&victim) {
            tracing::info!(pod = %victim, "owner's pod idle; draining before scaling to 0");
            if !drain_for_removal(shared, &victim, cfg.drain_grace).await {
                idle_since.remove(&victim);
                continue;
            }
            // The owner started a run while the pod drained: it queued
            // (a draining pod takes nothing) and wants this pod back.
            if set_wanted(shared, &set.name) {
                tracing::info!(pod = %victim, "a run queued during the drain; keeping the pod");
                undrain(shared, &victim);
                idle_since.remove(&victim);
                continue;
            }
        }
        scaler.set_replicas(&set.name, r - 1).await?;
        idle_since.remove(&victim);
        tracing::info!(set = %set.name, pod = %victim, from = r, to = r - 1, "owner's pod idle: scaled down");
        down.push(set.name.clone());
    }
    idle_since.retain(|p, _| seen.contains(p));
    Ok(down)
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
    // Owners' pods have their own accounts and do not count.
    let waiting: Vec<String> = shared
        .registry
        .waiting_for_account()
        .into_iter()
        .filter(|p| legacy_pod(shared, p))
        .collect();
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
    let r = scaler.replicas(&cfg.statefulset).await?;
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
    if !Slots::default().take(scaler).await? {
        let status = json!({"enabled": true, "replicas": r, "last": "no free worker slot"});
        if shared.scaler_status() != status {
            tracing::info!(
                replicas = r,
                "runs are queued but no node has a free worker slot (herdr.dev/max-workers)"
            );
            shared.set_scaler_status(status);
        }
        return Ok(false);
    }
    scaler.set_replicas(&cfg.statefulset, r + 1).await?;
    *last_up = Some(Instant::now());
    tracing::info!(from = r, to = r + 1, "scaled worker StatefulSet up");
    shared.set_scaler_status(
        json!({"enabled": true, "replicas": r + 1, "last": format!("up {r} -> {}", r + 1)}),
    );
    Ok(true)
}

/// No sessions and nothing being placed, by the agent's telemetry.
fn idle(v: &crate::scheduler::PodView) -> bool {
    v.health
        .as_ref()
        .map(|h| h.active_sessions == 0)
        .unwrap_or(false)
        && v.pending == 0
}

/// Worker slots for one round of scale-ups: asked for once, when the first
/// scale-up needs one, then counted down.
#[derive(Default)]
struct Slots(Option<Option<i64>>);

impl Slots {
    /// Takes a slot if one is free (always, when no node offers slots).
    async fn take(&mut self, scaler: &dyn Scaler) -> anyhow::Result<bool> {
        if self.0.is_none() {
            self.0 = Some(scaler.free_worker_slots().await?);
        }
        match &mut self.0 {
            Some(Some(free)) if *free <= 0 => Ok(false),
            Some(Some(free)) => {
                *free -= 1;
                Ok(true)
            }
            _ => Ok(true),
        }
    }
}

/// One scale-down check of the legacy StatefulSet. Returns true if a pod was
/// removed.
pub async fn scale_down(
    shared: &Shared,
    scaler: &dyn Scaler,
    cfg: &ScaleConfig,
) -> anyhow::Result<bool> {
    let r = scaler.replicas(&cfg.statefulset).await?;
    if r <= cfg.min_replicas || legacy_queued(shared) {
        return Ok(false);
    }
    let views: Vec<_> = shared
        .registry
        .views()
        .into_iter()
        .filter(|v| legacy_pod(shared, &v.pod))
        .collect();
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
    if !idle(v) {
        return Ok(false);
    }
    // The agent's telemetry says idle; the drain asks the pod's core too.
    tracing::info!(pod = %victim, "draining idle worker before scale-down");
    if !drain_for_removal(shared, &victim, cfg.drain_grace).await {
        return Ok(false);
    }
    // A run that queued while the pod drained (it could not go there) wants it.
    if legacy_queued(shared) {
        tracing::info!(pod = %victim, "a run queued during the drain; keeping the pod");
        undrain(shared, &victim);
        return Ok(false);
    }
    scaler.set_replicas(&cfg.statefulset, r - 1).await?;
    tracing::info!(pod = %victim, from = r, to = r - 1, "scaled worker StatefulSet down");
    shared.set_scaler_status(json!({"enabled": true, "replicas": r - 1, "last": format!("down {r} -> {} ({victim})", r - 1)}));
    Ok(true)
}

/// The drain handshake before a pod is scaled away: `SetDrain(true)`, wait
/// for the agent's ack, a grace period, then check it is still idle (by its
/// telemetry and its core). True: drained and idle, remove it now. False:
/// it was undrained and keeps running.
async fn drain_for_removal(shared: &Shared, victim: &str, grace: Duration) -> bool {
    if let Some(n) = live_terminals(shared, victim).await {
        tracing::info!(pod = %victim, live = n, "agent reported idle, but its core has live terminals; keeping it");
        return false;
    }
    shared
        .registry
        .set_drain(victim, DrainState::Requested(Instant::now()));
    shared.registry.send(victim, ClusterToAgent::SetDrain(true));
    let acked = wait_for(Duration::from_secs(10), || {
        shared
            .registry
            .with_pod(victim, |p| matches!(p.drain, DrainState::Acked(_)))
            .unwrap_or(false)
    })
    .await;
    if !acked {
        tracing::warn!(pod = %victim, "drain not acknowledged; keeping the pod");
        undrain(shared, victim);
        return false;
    }
    tokio::time::sleep(grace).await;
    // Re-check after the grace period: nothing may have landed meanwhile.
    let still_idle = shared
        .registry
        .views()
        .iter()
        .find(|v| v.pod == victim)
        .map(idle)
        .unwrap_or(true);
    if !still_idle || live_terminals(shared, victim).await.is_some() {
        tracing::info!(pod = %victim, "worker picked up work during drain; keeping it");
        undrain(shared, victim);
        return false;
    }
    true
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

    #[cfg(feature = "k8s")]
    #[test]
    fn free_slots_counts_ready_nodes_and_their_pods() {
        use k8s_openapi::api::core::v1::{Node, Pod};
        let node = |name: &str, slots: Option<&str>, ready: bool, cordoned: bool| -> Node {
            let mut alloc = serde_json::Map::new();
            if let Some(n) = slots {
                alloc.insert(WORKER_SLOT.into(), json!(n));
            }
            serde_json::from_value(json!({
                "metadata": {"name": name},
                "spec": {"unschedulable": cordoned},
                "status": {
                    "allocatable": alloc,
                    "conditions": [{"type": "Ready", "status": if ready {"True"} else {"False"}}],
                },
            }))
            .unwrap()
        };
        let pod = |node: Option<&str>, phase: &str, slot: bool| -> Pod {
            let res = if slot {
                json!({"requests": {WORKER_SLOT: "1"}, "limits": {WORKER_SLOT: "1"}})
            } else {
                json!({})
            };
            serde_json::from_value(json!({
                "metadata": {"name": "p"},
                "spec": {"nodeName": node, "containers": [{"name": "worker", "resources": res}, {"name": "sidecar"}]},
                "status": {"phase": phase},
            }))
            .unwrap()
        };

        // No node offers slots: the feature is off.
        assert_eq!(free_slots(&[node("a", None, true, false)], &[]), None);

        let nodes = [
            node("big", Some("4"), true, false),
            node("mini", Some("1"), true, false),
            node("down", Some("3"), false, false),
            node("cordoned", Some("2"), true, true),
            node("plain", None, true, false),
        ];
        let pods = [
            pod(Some("big"), "Running", true),
            pod(Some("mini"), "Running", true),
            pod(None, "Pending", true),          // will take one
            pod(Some("big"), "Succeeded", true), // finished
            pod(Some("down"), "Running", true),  // its node is not counted
            pod(Some("big"), "Running", false),  // not a worker
        ];
        // 4 + 1 offered on usable nodes, 3 taken.
        assert_eq!(free_slots(&nodes, &pods), Some(2));
    }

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
    fn worker_sets_and_their_owners() {
        use k8s_openapi::api::apps::v1::{StatefulSet, StatefulSetSpec};
        let mut sts = StatefulSet::default();
        sts.metadata.name = Some("herdr-worker-alice".into());
        sts.metadata.labels = Some(
            [
                ("app".to_string(), WORKER_APP.to_string()),
                (OWNER_SLUG_LABEL.to_string(), "alice".to_string()),
            ]
            .into(),
        );
        sts.metadata.annotations = Some(
            [(
                OWNER_ANNOTATION.to_string(),
                "alice@example.com".to_string(),
            )]
            .into(),
        );
        sts.spec = Some(StatefulSetSpec {
            replicas: Some(0),
            ..Default::default()
        });
        let w = worker_set(&sts).unwrap();
        assert_eq!(w.name, "herdr-worker-alice");
        assert_eq!(w.owner.as_deref(), Some("alice@example.com"));
        assert_eq!(w.slug.as_deref(), Some("alice"));
        assert_eq!(w.replicas, Some(0));
        assert_eq!(w.pool, None);
        assert_eq!(w.variant, None);
        // A variant set; `default` (any case) is the default set.
        let mut rust = sts.clone();
        for (v, want) in [("rust", Some("rust")), (" Default ", None), ("", None)] {
            rust.metadata
                .labels
                .as_mut()
                .unwrap()
                .insert(VARIANT_LABEL.to_string(), v.to_string());
            assert_eq!(worker_set(&rust).unwrap().variant.as_deref(), want, "{v:?}");
        }

        // A pool: its owner comes from the workload map, never the annotation.
        let mut pool = sts.clone();
        pool.metadata.name = Some("herdr-worker-pool-a".into());
        pool.metadata.labels.as_mut().unwrap().extend([
            (POOL_LABEL.to_string(), "pool-a".to_string()),
            (BROKERED_LABEL.to_string(), "true".to_string()),
        ]);
        pool.metadata.annotations.as_mut().unwrap().extend([
            (MAX_REPLICAS_ANNOTATION.to_string(), "3".to_string()),
            (SESSIONS_PER_POD_ANNOTATION.to_string(), "2".to_string()),
        ]);
        let p = worker_set(&pool).unwrap();
        assert_eq!(p.pool.as_deref(), Some("pool-a"));
        assert!(p.brokered);
        assert_eq!(p.owner, None);
        assert_eq!((p.max_replicas, p.sessions_per_pod), (Some(3), Some(2)));
        pool.metadata
            .labels
            .as_mut()
            .unwrap()
            .insert(BROKERED_LABEL.to_string(), "false".to_string());
        assert!(!worker_set(&pool).unwrap().brokered);

        // Not a worker set without the label.
        sts.metadata.labels = None;
        assert!(worker_set(&sts).is_none());

        // An owner set's pods are followed by their label.
        let mut t = AccountTracker::new("herdr-worker");
        let mut p = pod("herdr-worker-alice-0", Some("true"));
        p.metadata.labels = Some([("app".to_string(), WORKER_APP.to_string())].into());
        assert_eq!(
            t.handle(Event::Apply(p)),
            [("herdr-worker-alice-0".into(), state(true))]
        );
        assert!(t.members().contains("herdr-worker-alice-0"));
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
