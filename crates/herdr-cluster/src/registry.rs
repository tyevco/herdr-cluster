//! Live worker pool: connections, telemetry, workspace index, drain state.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use herdr_proto::{ClusterToAgent, MuxOpener, NodeHealth, RemoteSession, RepoInfo};
use tokio::sync::{mpsc, watch};

use crate::scheduler::{select_pod, PodView, RunRequest, SchedConfig};

/// A pod's terminal list (`terminal.list {all: true}` on its core) as its
/// agent's heartbeats report it.
#[derive(Debug, Clone)]
pub struct TerminalCache {
    pub hash: u64,
    pub list: Arc<Vec<serde_json::Value>>,
    /// When the poll behind the newest heartbeat vouching for it started.
    pub polled_at: Instant,
}

/// How old a cached terminal list may be before `terminal.list` asks the
/// pod itself.
pub const TERMINAL_CACHE_MAX_AGE: Duration = Duration::from_secs(5);
/// Margin between a call that changed a pod's list and a poll trusted to
/// have seen it.
const DIRTY_MARGIN: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainState {
    Active,
    /// `SetDrain(true)` sent at this instant, not yet acknowledged.
    Requested(Instant),
    /// The agent acknowledged the drain at this instant.
    Acked(Instant),
}

pub struct PodEntry {
    pub pod: String,
    pub node: String,
    pub agent_version: String,
    pub conn_id: u64,
    pub opener: MuxOpener,
    pub control: mpsc::Sender<ClusterToAgent>,
    pub connected_at: Instant,
    pub health: Option<NodeHealth>,
    pub last_heartbeat: Option<Instant>,
    pub repos: Vec<RepoInfo>,
    pub sessions: Vec<RemoteSession>,
    /// The core's terminal list as the agent last reported it.
    pub terminals: Option<TerminalCache>,
    /// When a call that may change the list last finished on this pod: a
    /// cached list polled before then is not trusted.
    pub list_dirty: Option<Instant>,
    pub drain: DrainState,
    /// What this pod's core said in `hello`.
    pub core_version: Option<String>,
    pub core_features: Option<Vec<String>>,
    /// Expiry instants of pending placements.
    pending: Vec<Instant>,
    /// Lane 2 holder sessions on this pod, by workload (ServiceAccount
    /// username): at most one each. They take no slot.
    holders: BTreeMap<String, Holder>,
    /// Aborts the connection task.
    pub abort: Option<tokio::task::AbortHandle>,
}

impl PodEntry {
    pub fn new(
        pod: String,
        node: String,
        agent_version: String,
        conn_id: u64,
        opener: MuxOpener,
        control: mpsc::Sender<ClusterToAgent>,
    ) -> Self {
        PodEntry {
            pod,
            node,
            agent_version,
            conn_id,
            opener,
            control,
            connected_at: Instant::now(),
            health: None,
            last_heartbeat: None,
            repos: Vec::new(),
            sessions: Vec::new(),
            terminals: None,
            list_dirty: None,
            drain: DrainState::Active,
            core_version: None,
            core_features: None,
            pending: Vec::new(),
            holders: BTreeMap::new(),
            abort: None,
        }
    }

    /// Holders the pod's heartbeat counts by now: those started before its
    /// last heartbeat (an earlier one cannot have seen them yet).
    fn counted_holders(&self) -> u32 {
        let Some(beat) = self.last_heartbeat else {
            return 0;
        };
        self.holders
            .values()
            .filter(|h| h.address.is_some() && h.since < beat)
            .count() as u32
    }

    fn view(
        &self,
        now: Instant,
        accounts: &BTreeMap<String, AccountState>,
        fleet: &Fleet,
    ) -> PodView {
        let set = fleet.set_of(&self.pod);
        // A person's own pod waits for cluster-swap to lease it one of their
        // accounts (the annotation); others (pools too: their credential is
        // not a person's seat) count as healthy until told not.
        let owner_pod =
            set.is_some_and(|s| s.owner.is_some() && s.name != fleet.legacy && !s.is_pool());
        PodView {
            owner: set.and_then(|s| s.owner.clone()),
            set: set.map(|s| s.name.clone()),
            pool: set.and_then(|s| s.pool.clone()),
            slots: set
                .filter(|s| s.is_pool())
                .map(|s| s.sessions_per_pod.unwrap_or(1)),
            account_healthy: match accounts.get(&self.pod) {
                Some(a) => a.healthy,
                None => !owner_pod,
            },
            pod: self.pod.clone(),
            health: self.health.clone(),
            heartbeat_age: self.last_heartbeat.map(|t| now.duration_since(t)),
            repos: self.repos.clone(),
            draining: self.drain != DrainState::Active,
            pending: self.pending.iter().filter(|e| **e > now).count() as u32,
            holders: self.counted_holders(),
        }
    }
}

/// A workload's holder session on a pod (label `herdr.dev/holder=true` at
/// `terminal.run`): keeps the pod for the workload without taking a slot or
/// quota, until its next pinned run there starts.
#[derive(Debug, Clone)]
struct Holder {
    /// Its local address (`t3`); `None` while it is being started.
    address: Option<String>,
    since: Instant,
}

/// A lane 2 pool as its connected pods stand (`cluster.status` `pools`).
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct PoolSummary {
    pub name: String,
    /// The oldest core version its connected pods announced; `None` until
    /// one has been heard from.
    pub core_version: Option<String>,
    /// Connected pods.
    pub pods: u32,
    /// Slots taken across them (sessions, plus placements not counted yet).
    pub slots_used: u32,
    /// Slots across them (`herdr.dev/sessions-per-pod` each).
    pub slots_total: u32,
}

/// A pending placement; dropping it leaves the slot counted for a short grace
/// period so the pod's next heartbeat can pick the new session up.
pub struct Reservation {
    pub pod: String,
    registry: Arc<Registry>,
    slot: Instant,
}

impl Reservation {
    /// Give the slot back at once, with no grace: for a holder, which takes
    /// no slot once it runs.
    pub fn release(self) {
        let mut pods = self.registry.pods.write().expect("registry lock");
        if let Some(p) = pods.get_mut(&self.pod) {
            p.pending.retain(|e| *e != self.slot);
        }
        drop(pods);
        self.registry.bump();
        // Drop finds no entry left to extend.
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let grace = Instant::now() + Duration::from_secs(3);
        let mut pods = self.registry.pods.write().expect("registry lock");
        if let Some(p) = pods.get_mut(&self.pod) {
            if let Some(e) = p.pending.iter_mut().find(|e| **e == self.slot) {
                *e = grace;
            }
        }
    }
}

/// What cluster-swap's pod annotations say about a pod's Claude account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountState {
    /// `cluster-swap.dev/account-healthy`.
    pub healthy: bool,
    /// `cluster-swap.dev/active-account`, the leased slot.
    pub account: Option<String>,
}

/// A worker StatefulSet (label `app=herdr-worker`): the legacy pool, one
/// person's own (`herdr-worker-<slug>`), or a workload's pool (lane 2).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkerSet {
    pub name: String,
    /// `herdr.dev/owner` (the tailnet login); `None`: nobody's. For a pool,
    /// the workload `HERDR_WORKLOAD_POOLS` gives it to (its ServiceAccount
    /// username), set by the registry; a person's annotation never counts.
    pub owner: Option<String>,
    /// `herdr.dev/owner-slug`.
    pub slug: Option<String>,
    /// `herdr.dev/variant`: the toolchain variant (`rust`, `go`, ...);
    /// `None` for the default (label absent, empty or `default`). The
    /// legacy set is always a default set.
    pub variant: Option<String>,
    /// `spec.replicas` as last seen.
    pub replicas: Option<i32>,
    /// `herdr.dev/pool`: a lane 2 pool. Never placed for people (users or
    /// admins), never given to another workload, no in-pod `hc`.
    pub pool: Option<String>,
    /// `herdr.dev/brokered` is not `"false"`. Pools are brokered only: one
    /// that says otherwise is used by nobody.
    pub brokered: bool,
    /// `herdr.dev/max-replicas`: how far a pool scales on demand (default 1).
    pub max_replicas: Option<i32>,
    /// `herdr.dev/sessions-per-pod`: live sessions a pool pod holds (default 1).
    pub sessions_per_pod: Option<u32>,
    /// `herdr.dev/node`: a node set, its pods pinned to that k8s node. Only
    /// runs asking for the node (label `herdr-cluster/node`) are placed on
    /// it, and only they scale it up; others never wake it.
    pub node: Option<String>,
}

/// The variant a label value names: `None` for the default (absent, empty
/// or `default`), else the trimmed, lowercased name.
pub fn variant_name(label: Option<&str>) -> Option<String> {
    label
        .map(|v| v.trim().to_ascii_lowercase())
        .filter(|v| !v.is_empty() && v != DEFAULT_VARIANT)
}

/// What the default variant is called in answers and labels.
pub const DEFAULT_VARIANT: &str = "default";

impl WorkerSet {
    /// Its variant's name (`default` for the default set).
    pub fn variant_or_default(&self) -> &str {
        self.variant.as_deref().unwrap_or(DEFAULT_VARIANT)
    }

    /// A lane 2 pool's set.
    pub fn is_pool(&self) -> bool {
        self.pool.is_some()
    }
}

/// The worker StatefulSets the cluster knows.
#[derive(Debug, Default)]
pub struct Fleet {
    /// `--statefulset`: the admin's own pool, always known.
    legacy: String,
    sets: BTreeMap<String, WorkerSet>,
    /// Pool -> the workload (ServiceAccount username) it belongs to
    /// (`HERDR_WORKLOAD_POOLS`).
    pool_owners: BTreeMap<String, String>,
}

impl Fleet {
    /// The set `pod` belongs to (`<set>-<ordinal>`).
    pub fn set_of(&self, pod: &str) -> Option<&WorkerSet> {
        self.sets
            .values()
            .find(|s| crate::k8s::ordinal(&s.name, pod).is_some())
    }
}

pub struct Registry {
    pods: RwLock<BTreeMap<String, PodEntry>>,
    /// Lock order: `pods`, `accounts`, then `fleet`.
    fleet: RwLock<Fleet>,
    /// Kept apart from `pods`: a pod is annotated before its agent connects
    /// and after it reconnects. Lock order: `pods`, then `accounts`.
    accounts: RwLock<BTreeMap<String, AccountState>>,
    /// The worker StatefulSet's current pods, when the pod watch follows
    /// them; `None` admits any pod name (no Kubernetes).
    members: RwLock<Option<std::collections::BTreeSet<String>>>,
    /// The worker StatefulSets have been listed (or nothing lists them):
    /// until then whose pod is whose is not known, and nothing is placed.
    fleet_loaded: AtomicBool,
    next_conn: AtomicU64,
    changes: watch::Sender<u64>,
    me: std::sync::Weak<Registry>,
}

impl Registry {
    pub fn new() -> Arc<Self> {
        Arc::new_cyclic(|me| Registry {
            pods: RwLock::new(BTreeMap::new()),
            fleet: RwLock::new(Fleet::default()),
            accounts: RwLock::new(BTreeMap::new()),
            members: RwLock::new(None),
            fleet_loaded: AtomicBool::new(false),
            next_conn: AtomicU64::new(1),
            changes: watch::channel(0).0,
            me: me.clone(),
        })
    }

    pub fn next_conn_id(&self) -> u64 {
        self.next_conn.fetch_add(1, Ordering::SeqCst)
    }

    /// A receiver that ticks on every registry change.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }

    fn bump(&self) {
        self.changes.send_modify(|g| *g += 1);
    }

    /// Name the legacy StatefulSet (always known, owned or not).
    pub fn set_legacy(&self, name: &str) {
        let mut f = self.fleet.write().expect("fleet lock");
        f.legacy = name.to_string();
        f.sets.entry(name.to_string()).or_insert_with(|| WorkerSet {
            name: name.to_string(),
            ..Default::default()
        });
        drop(f);
        self.bump();
    }

    /// Which workload each pool belongs to (`HERDR_WORKLOAD_POOLS`).
    pub fn set_pool_owners(&self, owners: BTreeMap<String, String>) {
        let mut f = self.fleet.write().expect("fleet lock");
        f.pool_owners = owners;
        let sets: Vec<WorkerSet> = f.sets.values().cloned().collect();
        drop(f);
        if self.fleet_loaded() {
            self.set_worker_sets(sets);
        }
    }

    /// Replace the known worker StatefulSets (the legacy one stays). A
    /// pool's owner is the workload it is given to, whatever else the set
    /// says; a person's owner never names a workload.
    pub fn set_worker_sets(&self, sets: Vec<WorkerSet>) {
        let mut f = self.fleet.write().expect("fleet lock");
        let mut new: BTreeMap<String, WorkerSet> = BTreeMap::new();
        for mut s in sets {
            s.owner = match &s.pool {
                Some(pool) if s.brokered && s.name != f.legacy => f.pool_owners.get(pool).cloned(),
                Some(_) => None,
                None => s.owner.filter(|o| !crate::workload::is_workload_owner(o)),
            };
            if s.name == f.legacy && s.variant.is_some() {
                tracing::warn!(set = %s.name, "the legacy worker StatefulSet is always the default variant; its {} label is ignored", crate::k8s::VARIANT_LABEL);
                s.variant = None;
            }
            if s.name == f.legacy && s.pool.is_some() {
                tracing::warn!(set = %s.name, "the legacy worker StatefulSet cannot be a pool; nobody's runs go to it as one");
            }
            new.insert(s.name.clone(), s);
        }
        if !f.legacy.is_empty() {
            let legacy = f.legacy.clone();
            new.entry(legacy.clone()).or_insert_with(|| WorkerSet {
                name: legacy,
                ..Default::default()
            });
        }
        let changed = new != f.sets || !self.fleet_loaded.load(Ordering::SeqCst);
        f.sets = new;
        drop(f);
        self.fleet_loaded.store(true, Ordering::SeqCst);
        if changed {
            self.bump();
        }
    }

    /// Nothing will list the worker StatefulSets (no Kubernetes): the
    /// legacy set is all there is.
    pub fn mark_fleet_loaded(&self) {
        self.fleet_loaded.store(true, Ordering::SeqCst);
        self.bump();
    }

    /// Whether the worker StatefulSets are known (see `fleet_loaded`).
    pub fn fleet_loaded(&self) -> bool {
        self.fleet_loaded.load(Ordering::SeqCst)
    }

    pub fn worker_sets(&self) -> Vec<WorkerSet> {
        self.fleet
            .read()
            .expect("fleet lock")
            .sets
            .values()
            .cloned()
            .collect()
    }

    pub fn legacy_set(&self) -> String {
        self.fleet.read().expect("fleet lock").legacy.clone()
    }

    /// The set `pod` belongs to.
    pub fn set_of(&self, pod: &str) -> Option<WorkerSet> {
        self.fleet.read().expect("fleet lock").set_of(pod).cloned()
    }

    /// Whose pod it is.
    pub fn owner_of_pod(&self, pod: &str) -> Option<String> {
        self.set_of(pod).and_then(|s| s.owner)
    }

    /// The pool `pod` belongs to (lane 2), if any.
    pub fn pool_of_pod(&self, pod: &str) -> Option<String> {
        self.set_of(pod).and_then(|s| s.pool)
    }

    /// `login`'s own StatefulSets.
    pub fn sets_of_owner(&self, login: &str) -> Vec<WorkerSet> {
        self.fleet
            .read()
            .expect("fleet lock")
            .sets
            .values()
            .filter(|s| s.owner.as_deref() == Some(login))
            .cloned()
            .collect()
    }

    /// Connected pods of `login`'s StatefulSets.
    pub fn pods_of_owner(&self, login: &str) -> Vec<String> {
        let pods = self.pods.read().expect("registry lock");
        let fleet = self.fleet.read().expect("fleet lock");
        pods.keys()
            .filter(|p| fleet.set_of(p).and_then(|s| s.owner.as_deref()) == Some(login))
            .cloned()
            .collect()
    }

    /// Record a pod's account annotations; `None` forgets the pod (deleted,
    /// or never annotated). Waiting runs re-check when it changes.
    pub fn set_account(&self, pod: &str, state: Option<AccountState>) {
        let mut accounts = self.accounts.write().expect("accounts lock");
        let changed = match state {
            Some(s) => accounts.insert(pod.to_string(), s.clone()) != Some(s),
            None => accounts.remove(pod).is_some(),
        };
        drop(accounts);
        if changed {
            self.bump();
        }
    }

    /// The worker StatefulSet's pods; `None` stops checking.
    pub fn set_members(&self, pods: Option<std::collections::BTreeSet<String>>) {
        *self.members.write().expect("members lock") = pods;
    }

    /// Whether `pod` is a current pod of the worker StatefulSet (always,
    /// when membership is not followed).
    pub fn is_member(&self, pod: &str) -> bool {
        self.members
            .read()
            .expect("members lock")
            .as_ref()
            .is_none_or(|m| m.contains(pod))
    }

    /// Record what `pod`'s core announced in `hello`.
    pub fn note_core(&self, pod: &str, version: Option<String>, features: Option<Vec<String>>) {
        let mut pods = self.pods.write().expect("registry lock");
        if let Some(p) = pods.get_mut(pod) {
            if version.is_some() {
                p.core_version = version;
            }
            if features.is_some() {
                p.core_features = features;
            }
        }
    }

    /// The core versions the connected pods announced.
    pub fn core_versions(&self) -> Vec<String> {
        let pods = self.pods.read().expect("registry lock");
        pods.values()
            .filter_map(|p| p.core_version.clone())
            .collect()
    }

    /// The core versions the connected pods of `pools` (lane 2) announced.
    pub fn core_versions_of_pools(&self, pools: &[String]) -> Vec<String> {
        let pods = self.pods.read().expect("registry lock");
        let fleet = self.fleet.read().expect("fleet lock");
        pods.values()
            .filter(|p| {
                fleet
                    .set_of(&p.pod)
                    .and_then(|s| s.pool.as_ref())
                    .is_some_and(|pl| pools.contains(pl))
            })
            .filter_map(|p| p.core_version.clone())
            .collect()
    }

    /// Each of `pools` as its connected pods stand: the oldest core version
    /// they announced, how many are connected, and their slots.
    pub fn pool_summaries(&self, pools: &[String]) -> Vec<PoolSummary> {
        let now = Instant::now();
        let pods = self.pods.read().expect("registry lock");
        let accounts = self.accounts.read().expect("accounts lock");
        let fleet = self.fleet.read().expect("fleet lock");
        pools
            .iter()
            .map(|name| {
                let mut sum = PoolSummary {
                    name: name.clone(),
                    ..Default::default()
                };
                let mut versions = Vec::new();
                for p in pods.values() {
                    let v = p.view(now, &accounts, &fleet);
                    if v.pool.as_ref() != Some(name) {
                        continue;
                    }
                    sum.pods += 1;
                    sum.slots_used += v.sessions();
                    sum.slots_total += v.slots.unwrap_or(1);
                    versions.extend(p.core_version.clone());
                }
                sum.core_version = crate::oldest_version(versions);
                sum
            })
            .collect()
    }

    /// The feature lists the connected pods' cores announced.
    pub fn core_features(&self) -> Vec<Vec<String>> {
        let pods = self.pods.read().expect("registry lock");
        pods.values()
            .filter_map(|p| p.core_features.clone())
            .collect()
    }

    /// Pods cluster-swap reports as waiting for an account.
    pub fn waiting_for_account(&self) -> Vec<String> {
        let accounts = self.accounts.read().expect("accounts lock");
        accounts
            .iter()
            .filter(|(_, a)| !a.healthy)
            .map(|(p, _)| p.clone())
            .collect()
    }

    /// Register a connection, replacing (and aborting) an older one for the same pod.
    pub fn insert(&self, entry: PodEntry) {
        let old = self
            .pods
            .write()
            .expect("registry lock")
            .insert(entry.pod.clone(), entry);
        if let Some(old) = old {
            if let Some(a) = old.abort {
                a.abort();
            }
        }
        self.bump();
    }

    pub fn set_abort(&self, pod: &str, conn_id: u64, abort: tokio::task::AbortHandle) {
        if let Some(p) = self.pods.write().expect("registry lock").get_mut(pod) {
            if p.conn_id == conn_id {
                p.abort = Some(abort);
            }
        }
    }

    /// Remove `pod` if `conn_id` is still its current connection. Returns true if removed.
    /// Whether `conn_id` is still `pod`'s connection.
    pub fn is_current(&self, pod: &str, conn_id: u64) -> bool {
        self.pods
            .read()
            .expect("registry lock")
            .get(pod)
            .is_some_and(|p| p.conn_id == conn_id)
    }

    pub fn remove(&self, pod: &str, conn_id: u64) -> bool {
        let mut pods = self.pods.write().expect("registry lock");
        let current = pods.get(pod).map(|p| p.conn_id == conn_id).unwrap_or(false);
        if current {
            pods.remove(pod);
            drop(pods);
            self.bump();
        }
        current
    }

    /// Mutate a pod entry if `conn_id` is current.
    pub fn update<R>(
        &self,
        pod: &str,
        conn_id: u64,
        f: impl FnOnce(&mut PodEntry) -> R,
    ) -> Option<R> {
        let r = {
            let mut pods = self.pods.write().expect("registry lock");
            let p = pods.get_mut(pod).filter(|p| p.conn_id == conn_id)?;
            f(p)
        };
        self.bump();
        Some(r)
    }

    /// Take in what a heartbeat says about the pod's terminal list. `parsed`
    /// is its list when the heartbeat carried one.
    pub fn note_terminals(
        &self,
        pod: &str,
        conn_id: u64,
        snap: Option<&herdr_proto::control::TerminalSnapshot>,
        parsed: Option<Vec<serde_json::Value>>,
    ) {
        let mut pods = self.pods.write().expect("registry lock");
        let Some(p) = pods.get_mut(pod).filter(|p| p.conn_id == conn_id) else {
            return;
        };
        let Some(snap) = snap else {
            p.terminals = None;
            return;
        };
        let polled_at = Instant::now()
            .checked_sub(Duration::from_millis(snap.age_ms.into()))
            .unwrap_or_else(Instant::now);
        p.terminals = match (parsed, p.terminals.take()) {
            (Some(list), _) => Some(TerminalCache {
                hash: snap.hash,
                list: Arc::new(list),
                polled_at,
            }),
            (None, Some(mut c)) if c.hash == snap.hash => {
                c.polled_at = polled_at;
                Some(c)
            }
            // A hash for a list we do not hold: ask the pod until the next resync.
            (None, _) => None,
        };
    }

    /// A call that may have changed `pod`'s terminal list just finished.
    pub fn mark_list_dirty(&self, pod: &str) {
        if let Some(p) = self.pods.write().expect("registry lock").get_mut(pod) {
            p.list_dirty = Some(Instant::now());
        }
    }

    /// `pod`'s cached terminal list, if fresh enough to answer from: polled
    /// within [`TERMINAL_CACHE_MAX_AGE`] and after the last call that could
    /// have changed it. Not before the cluster has heard the pod's core say
    /// `hello` (its version is learnt from the calls a cache would save).
    pub fn cached_terminals(&self, pod: &str) -> Option<Arc<Vec<serde_json::Value>>> {
        self.with_pod(pod, |p| {
            p.core_version.as_ref()?;
            let c = p.terminals.as_ref()?;
            if c.polled_at.elapsed() > TERMINAL_CACHE_MAX_AGE {
                return None;
            }
            if p.list_dirty.is_some_and(|d| c.polled_at < d + DIRTY_MARGIN) {
                return None;
            }
            Some(c.list.clone())
        })
        .flatten()
    }

    pub fn with_pod<R>(&self, pod: &str, f: impl FnOnce(&PodEntry) -> R) -> Option<R> {
        self.pods.read().expect("registry lock").get(pod).map(f)
    }

    pub fn opener(&self, pod: &str) -> Option<MuxOpener> {
        self.with_pod(pod, |p| p.opener.clone())
    }

    pub fn pod_names(&self) -> Vec<String> {
        self.pods
            .read()
            .expect("registry lock")
            .keys()
            .cloned()
            .collect()
    }

    pub fn contains(&self, pod: &str) -> bool {
        self.pods.read().expect("registry lock").contains_key(pod)
    }

    pub fn views(&self) -> Vec<PodView> {
        let now = Instant::now();
        let pods = self.pods.read().expect("registry lock");
        let accounts = self.accounts.read().expect("accounts lock");
        let fleet = self.fleet.read().expect("fleet lock");
        pods.values()
            .map(|p| p.view(now, &accounts, &fleet))
            .collect()
    }

    /// Pick a pod for `req` and hold a pending slot on it.
    pub fn reserve(&self, req: &RunRequest, cfg: &SchedConfig) -> Option<Reservation> {
        let now = Instant::now();
        let slot = now + Duration::from_secs(3600);
        let pod = {
            let mut pods = self.pods.write().expect("registry lock");
            for p in pods.values_mut() {
                p.pending.retain(|e| *e > now);
            }
            let accounts = self.accounts.read().expect("accounts lock");
            let fleet = self.fleet.read().expect("fleet lock");
            let views: Vec<PodView> = pods
                .values()
                .map(|p| p.view(now, &accounts, &fleet))
                .collect();
            drop(fleet);
            drop(accounts);
            let pod = select_pod(&views, req, cfg)?;
            pods.get_mut(&pod)?.pending.push(slot);
            pod
        };
        Some(Reservation {
            pod,
            registry: self.me.upgrade()?,
            slot,
        })
    }

    /// Hold a slot on a specific pod (for `on:` placement).
    /// Hold a slot on `pod` only if the scheduler would place work there now.
    pub fn reserve_if_eligible(&self, pod: &str, cfg: &SchedConfig) -> Option<Reservation> {
        let now = Instant::now();
        let slot = now + Duration::from_secs(3600);
        {
            let mut pods = self.pods.write().expect("registry lock");
            let p = pods.get_mut(pod)?;
            p.pending.retain(|e| *e > now);
            let view = p.view(
                now,
                &self.accounts.read().expect("accounts lock"),
                &self.fleet.read().expect("fleet lock"),
            );
            if !crate::scheduler::eligible(&view, cfg) {
                return None;
            }
            p.pending.push(slot);
        }
        Some(Reservation {
            pod: pod.to_string(),
            registry: self.me.upgrade()?,
            slot,
        })
    }

    pub fn reserve_on(&self, pod: &str) -> Option<Reservation> {
        let slot = Instant::now() + Duration::from_secs(3600);
        self.pods
            .write()
            .expect("registry lock")
            .get_mut(pod)?
            .pending
            .push(slot);
        Some(Reservation {
            pod: pod.to_string(),
            registry: self.me.upgrade()?,
            slot,
        })
    }

    /// Claim `pod`'s holder for `owner` while one is started there; false
    /// when the workload already has one on that pod (or the pod is gone).
    pub fn claim_holder(&self, pod: &str, owner: &str) -> bool {
        let mut pods = self.pods.write().expect("registry lock");
        let Some(p) = pods.get_mut(pod) else {
            return false;
        };
        if p.holders.contains_key(owner) {
            return false;
        }
        p.holders.insert(
            owner.to_string(),
            Holder {
                address: None,
                since: Instant::now(),
            },
        );
        true
    }

    /// The claimed holder started as `address` (`t3`).
    pub fn holder_started(&self, pod: &str, owner: &str, address: &str) {
        if let Some(h) = self
            .pods
            .write()
            .expect("registry lock")
            .get_mut(pod)
            .and_then(|p| p.holders.get_mut(owner))
        {
            h.address = Some(address.to_string());
            h.since = Instant::now();
        }
    }

    /// Record a holder found on record (the cluster restarted, or the pod
    /// reconnected).
    pub fn restore_holder(&self, pod: &str, owner: &str, address: &str) {
        if let Some(p) = self.pods.write().expect("registry lock").get_mut(pod) {
            p.holders
                .entry(owner.to_string())
                .or_insert_with(|| Holder {
                    address: Some(address.to_string()),
                    since: Instant::now(),
                });
        }
    }

    /// Forget `owner`'s holder on `pod`; returns its address if it had started.
    pub fn take_holder(&self, pod: &str, owner: &str) -> Option<String> {
        let h = self
            .pods
            .write()
            .expect("registry lock")
            .get_mut(pod)?
            .holders
            .remove(owner);
        self.bump();
        h?.address
    }

    /// The terminal `pod/address` ended or was removed: if it was a holder,
    /// forget it.
    pub fn holder_gone(&self, pod: &str, address: &str) {
        let removed = self
            .pods
            .write()
            .expect("registry lock")
            .get_mut(pod)
            .map(|p| {
                let n = p.holders.len();
                p.holders
                    .retain(|_, h| h.address.as_deref() != Some(address));
                n != p.holders.len()
            })
            .unwrap_or(false);
        if removed {
            self.bump();
        }
    }

    /// Keep only the holders on `pod` whose terminal is in `live`.
    pub fn retain_holders(&self, pod: &str, live: &[String]) {
        if let Some(p) = self.pods.write().expect("registry lock").get_mut(pod) {
            p.holders.retain(|_, h| match &h.address {
                Some(a) => live.contains(a),
                None => true,
            });
        }
    }

    /// Pods where `owner` has a holder.
    pub fn holder_pods(&self, owner: &str) -> Vec<String> {
        self.pods
            .read()
            .expect("registry lock")
            .values()
            .filter(|p| p.holders.contains_key(owner))
            .map(|p| p.pod.clone())
            .collect()
    }

    /// Pods silent for longer than `after` (connected but no heartbeat counts from connect time).
    pub fn stale(&self, after: Duration) -> Vec<(String, u64)> {
        let now = Instant::now();
        self.pods
            .read()
            .expect("registry lock")
            .values()
            .filter(|p| now.duration_since(p.last_heartbeat.unwrap_or(p.connected_at)) > after)
            .map(|p| (p.pod.clone(), p.conn_id))
            .collect()
    }

    /// Set the cluster-side drain state of the current connection for `pod`.
    pub fn set_drain(&self, pod: &str, state: DrainState) {
        if let Some(p) = self.pods.write().expect("registry lock").get_mut(pod) {
            p.drain = state;
        }
        self.bump();
    }

    /// Send a control message to a pod.
    pub fn send(&self, pod: &str, msg: ClusterToAgent) -> bool {
        self.with_pod(pod, |p| p.control.try_send(msg).is_ok())
            .unwrap_or(false)
    }

    /// The named pods as `cluster.whoami` shows them: account health,
    /// drain state, heartbeat age and sessions. Pods not connected are left
    /// out.
    pub fn brief(&self, names: &[String]) -> Vec<serde_json::Value> {
        let now = Instant::now();
        let pods = self.pods.read().expect("registry lock");
        let accounts = self.accounts.read().expect("accounts lock");
        let fleet = self.fleet.read().expect("fleet lock");
        names
            .iter()
            .filter_map(|n| pods.get(n))
            .map(|p| {
                let v = p.view(now, &accounts, &fleet);
                serde_json::json!({
                    "pod": p.pod,
                    "account_healthy": v.account_healthy,
                    "drain": match p.drain { DrainState::Active => "active", DrainState::Requested(_) => "requested", DrainState::Acked(_) => "acked" },
                    "heartbeat_age_ms": v.heartbeat_age.map(|a| a.as_millis() as u64),
                    "live_sessions": p.health.as_ref().map(|h| h.active_sessions),
                    "busy_sessions": p.health.as_ref().and_then(|h| h.busy_sessions),
                })
            })
            .collect()
    }

    pub fn summary(&self) -> serde_json::Value {
        let now = Instant::now();
        let pods = self.pods.read().expect("registry lock");
        let accounts = self.accounts.read().expect("accounts lock");
        let fleet = self.fleet.read().expect("fleet lock");
        serde_json::Value::Array(
            pods.values()
                .map(|p| {
                    let v = p.view(now, &accounts, &fleet);
                    let account = accounts.get(&p.pod);
                    serde_json::json!({
                        "pod": p.pod,
                        "node": p.node,
                        "agent_version": p.agent_version,
                        "connected_ms": now.duration_since(p.connected_at).as_millis() as u64,
                        "streams": p.opener.open_streams(),
                        "heartbeat_age_ms": v.heartbeat_age.map(|a| a.as_millis() as u64),
                        "drain": match p.drain { DrainState::Active => "active", DrainState::Requested(_) => "requested", DrainState::Acked(_) => "acked" },
                        "pending": v.pending,
                        "set": v.set,
                        "owner": v.owner,
                        "pool": v.pool,
                        "slots_used": v.sessions(),
                        "account": account.map(|a| serde_json::json!({"healthy": a.healthy, "slot": a.account})),
                        "health": p.health.as_ref().map(|h| serde_json::json!({
                            "mem_used_bytes": h.mem_used_bytes,
                            "mem_limit_bytes": h.mem_limit_bytes,
                            "mem_ratio": h.mem_ratio(),
                            "mem_psi_avg10": h.mem_psi_avg10,
                            "cpu_usage_ratio": h.cpu_usage_ratio,
                            "active_sessions": h.active_sessions,
                            "busy_sessions": h.busy_sessions,
                            "draining": h.draining,
                        })),
                        "repos": p.repos.iter().map(|r| serde_json::json!({
                            "name": r.name(), "path": r.path, "remote": r.remote, "branch": r.branch, "warm": r.has_warm_cache
                        })).collect::<Vec<_>>(),
                    })
                })
                .collect(),
        )
    }
}
