//! Pod selection (hard filters + affinity/headroom scoring) and the admission
//! queue that holds runs while the cluster scales up.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use herdr_proto::{NodeHealth, RepoInfo};

use crate::registry::Registry;

#[derive(Debug, Clone)]
pub struct SchedConfig {
    pub mem_ceiling: f64,
    pub psi_max: f32,
    pub max_sessions: u32,
    pub heartbeat_stale: Duration,
}

impl Default for SchedConfig {
    fn default() -> Self {
        SchedConfig {
            mem_ceiling: 0.80,
            psi_max: 15.0,
            max_sessions: 12,
            heartbeat_stale: Duration::from_secs(5),
        }
    }
}

/// What the scheduler knows about a pod at decision time.
#[derive(Debug, Clone)]
pub struct PodView {
    pub pod: String,
    pub health: Option<NodeHealth>,
    pub heartbeat_age: Option<Duration>,
    pub repos: Vec<RepoInfo>,
    /// Drain requested by the cluster (even before the agent echoes it).
    pub draining: bool,
    /// Runs placed here that the pod's heartbeat may not count yet.
    pub pending: u32,
    /// False while cluster-swap says the pod has no usable Claude account
    /// (annotation `cluster-swap.dev/account-healthy: "false"`). Pods without
    /// the annotation count as healthy, except a person's own pods: those
    /// wait for the annotation (an account of theirs leased).
    pub account_healthy: bool,
    /// The worker StatefulSet the pod belongs to, when known.
    pub set: Option<String>,
    /// Whose pod it is (its StatefulSet's `herdr.dev/owner`, or a pool's
    /// workload).
    pub owner: Option<String>,
    /// The lane 2 pool it belongs to (`herdr.dev/pool`).
    pub pool: Option<String>,
    /// A pool pod's slots (`herdr.dev/sessions-per-pod`): it holds at most
    /// this many live sessions, idle agents included (one job per slot).
    pub slots: Option<u32>,
    /// Lane 2 holder sessions the pod's heartbeat already counts: they take
    /// no slot.
    pub holders: u32,
}

impl PodView {
    /// Sessions that take a slot: busy ones (an agent idle after its turn
    /// takes none; on a pool pod every live one except holders) plus runs
    /// placed but not counted yet.
    pub fn sessions(&self) -> u32 {
        let pool = self.slots.is_some();
        self.health
            .as_ref()
            .map(|h| {
                if pool {
                    h.active_sessions.saturating_sub(self.holders)
                } else {
                    h.busy_sessions.unwrap_or(h.active_sessions)
                }
            })
            .unwrap_or(0)
            + self.pending
    }

    /// Sessions it may hold: a pool pod's slots, else the cluster's limit.
    pub fn capacity(&self, cfg: &SchedConfig) -> u32 {
        self.slots
            .map_or(cfg.max_sessions, |n| n.min(cfg.max_sessions))
    }
}

/// Where the client wants to work.
#[derive(Debug, Clone, Default)]
pub struct RunRequest {
    pub cwd: Option<String>,
    /// A repo name or remote URL (label `repo=` on `terminal.run`).
    pub repo: Option<String>,
    /// Whose run it is: queued runs are admitted round-robin across owners.
    pub owner: Option<String>,
    /// Which pods may take it.
    pub pool: Pool,
    /// Pods it must not go to (a workload's holder: pods that already hold
    /// one of its holders).
    pub avoid: Vec<String>,
}

/// The pods a run may go to.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Pool {
    /// Any pod.
    #[default]
    Any,
    /// Pods of these StatefulSets: an owner's own.
    Sets(Vec<String>),
    /// Operators' runs: the legacy StatefulSet's pods (the admin's own pool,
    /// owned or not) and pods nobody owns. Never a lane 2 pool's.
    Admin { legacy: String },
}

impl Pool {
    pub fn admits(&self, v: &PodView) -> bool {
        match self {
            Pool::Any => true,
            Pool::Sets(sets) => v.set.as_ref().is_some_and(|s| sets.contains(s)),
            Pool::Admin { legacy } => {
                v.pool.is_none() && (v.owner.is_none() || v.set.as_deref() == Some(legacy))
            }
        }
    }
}

pub fn eligible(v: &PodView, cfg: &SchedConfig) -> bool {
    let Some(h) = &v.health else { return false };
    let fresh = v
        .heartbeat_age
        .map(|a| a <= cfg.heartbeat_stale)
        .unwrap_or(false);
    fresh
        && !v.draining
        && !h.draining
        && h.mem_ratio() < cfg.mem_ceiling
        && h.mem_psi_avg10 < cfg.psi_max
        && v.sessions() < v.capacity(cfg)
        && v.account_healthy
}

/// The repo on this pod that matches the request, if any.
pub fn matching_repo<'a>(v: &'a PodView, req: &RunRequest) -> Option<&'a RepoInfo> {
    v.repos.iter().find(|r| repo_matches(r, req))
}

pub fn repo_matches(r: &RepoInfo, req: &RunRequest) -> bool {
    if let Some(cwd) = req.cwd.as_deref() {
        let cwd = cwd.trim_end_matches('/');
        let path = r.path.trim_end_matches('/');
        if cwd == path || cwd.starts_with(&format!("{path}/")) {
            return true;
        }
        // Same checkout name in a different location (e.g. `~/app` vs `/workspace/app`).
        if let Some(base) = cwd.rsplit('/').next() {
            if !base.is_empty() && base == r.name() {
                return true;
            }
        }
    }
    if let Some(want) = req.repo.as_deref() {
        let want_name = RepoInfo {
            path: want.into(),
            remote: Some(want.into()),
            branch: None,
            has_warm_cache: false,
        }
        .name();
        if r.remote.as_deref() == Some(want) || r.name() == want || r.name() == want_name {
            return true;
        }
    }
    false
}

pub fn score(v: &PodView, req: &RunRequest) -> i32 {
    let mut s = 0;
    if let Some(r) = matching_repo(v, req) {
        s += 50;
        if r.has_warm_cache {
            s += 25;
        }
    }
    if let Some(h) = &v.health {
        s += ((1.0 - h.mem_ratio().clamp(0.0, 1.0)) * 30.0) as i32;
    }
    s -= 2 * v.sessions() as i32;
    s
}

/// Best eligible pod: highest score, then fewest sessions, then name.
pub fn select_pod(views: &[PodView], req: &RunRequest, cfg: &SchedConfig) -> Option<String> {
    views
        .iter()
        .filter(|v| req.pool.admits(v) && !req.avoid.contains(&v.pod) && eligible(v, cfg))
        .max_by(|a, b| {
            score(a, req)
                .cmp(&score(b, req))
                .then_with(|| b.sessions().cmp(&a.sessions()))
                .then_with(|| b.pod.cmp(&a.pod))
        })
        .map(|v| v.pod.clone())
}

#[derive(Debug, thiserror::Error)]
pub enum AdmitError {
    #[error("no worker had room within {0:?}")]
    Timeout(Duration),
}

/// A run waiting for room.
struct Waiter {
    id: u64,
    req: RunRequest,
    tx: Option<tokio::sync::oneshot::Sender<crate::registry::Reservation>>,
}

/// Holds runs until some pod passes the hard filters, asking the scaler for
/// more replicas meanwhile. Waiting runs are admitted round-robin across
/// owners: when room appears, the owner served longest ago goes first (and
/// within one owner, the oldest run).
pub struct Admission {
    registry: Arc<Registry>,
    cfg: SchedConfig,
    timeout: Duration,
    waiters: Mutex<Vec<Waiter>>,
    /// When each owner (`""`: operators) was last admitted from the queue.
    served: Mutex<HashMap<String, u64>>,
    next_id: AtomicU64,
    /// Pinged whenever a run had to wait; the autoscaler listens.
    pub pressure: tokio::sync::Notify,
}

impl Admission {
    pub fn new(registry: Arc<Registry>, cfg: SchedConfig, timeout: Duration) -> Self {
        Admission {
            registry,
            cfg,
            timeout,
            waiters: Mutex::new(Vec::new()),
            served: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            pressure: tokio::sync::Notify::new(),
        }
    }

    /// Runs waiting for room.
    pub fn queued(&self) -> usize {
        self.waiters.lock().expect("waiters").len()
    }

    /// Runs of `owner` waiting for room.
    pub fn queued_for(&self, owner: Option<&str>) -> usize {
        self.waiters
            .lock()
            .expect("waiters")
            .iter()
            .filter(|w| w.req.owner.as_deref() == owner)
            .count()
    }

    /// Runs waiting whose pool `f` picks.
    pub fn queued_where(&self, f: impl Fn(&RunRequest) -> bool) -> usize {
        self.waiters
            .lock()
            .expect("waiters")
            .iter()
            .filter(|w| f(&w.req))
            .count()
    }

    /// The pools runs are waiting for.
    pub fn waiting_pools(&self) -> Vec<Pool> {
        let mut v: Vec<Pool> = self
            .waiters
            .lock()
            .expect("waiters")
            .iter()
            .map(|w| w.req.pool.clone())
            .collect();
        v.dedup();
        v
    }

    pub fn sched(&self) -> &SchedConfig {
        &self.cfg
    }

    /// Place what can be placed, owner by owner. One pass at a time.
    pub fn dispatch(&self) {
        let mut waiters = self.waiters.lock().expect("waiters");
        let mut served = self.served.lock().expect("served");
        loop {
            let mut order: Vec<usize> = (0..waiters.len()).collect();
            let key = |w: &Waiter| {
                (
                    served
                        .get(w.req.owner.as_deref().unwrap_or(""))
                        .copied()
                        .unwrap_or(0),
                    w.id,
                )
            };
            order.sort_by_key(|i| key(&waiters[*i]));
            let placed = order.into_iter().find_map(|i| {
                self.registry
                    .reserve(&waiters[i].req, &self.cfg)
                    .map(|r| (i, r))
            });
            let Some((i, r)) = placed else { return };
            let w = waiters.remove(i);
            let tick = self.next_id.fetch_add(1, Ordering::SeqCst);
            served.insert(w.req.owner.clone().unwrap_or_default(), tick);
            if let Some(tx) = w.tx {
                let _ = tx.send(r);
            }
        }
    }

    /// Pick a pod now, or wait (up to the admission timeout) for one.
    /// The returned guard holds a pending slot on that pod until dropped.
    pub async fn admit(
        &self,
        req: &RunRequest,
    ) -> Result<crate::registry::Reservation, AdmitError> {
        let deadline = Instant::now() + self.timeout;
        let mut changes = self.registry.subscribe();
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        self.waiters.lock().expect("waiters").push(Waiter {
            id,
            req: req.clone(),
            tx: Some(tx),
        });
        // Leaves the queue however this ends (also when the caller goes away).
        let _leave = scopeguard(|| {
            self.waiters.lock().expect("waiters").retain(|w| w.id != id);
        });
        self.dispatch();
        if let Ok(r) = rx.try_recv() {
            return Ok(r);
        }
        tracing::info!(?req, "no eligible worker; queueing run");
        loop {
            self.pressure.notify_one();
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                // Placed at the last moment?
                return rx.try_recv().map_err(|_| AdmitError::Timeout(self.timeout));
            }
            // Wake on any registry change (heartbeat, new pod), or re-check each second.
            let _ = tokio::time::timeout(left.min(Duration::from_secs(1)), changes.changed()).await;
            self.dispatch();
            if let Ok(r) = rx.try_recv() {
                return Ok(r);
            }
        }
    }
}

struct Guard<F: FnMut()>(F);
impl<F: FnMut()> Drop for Guard<F> {
    fn drop(&mut self) {
        (self.0)()
    }
}
fn scopeguard<F: FnMut()>(f: F) -> Guard<F> {
    Guard(f)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn health(used: u64, limit: u64, psi: f32, sessions: u32) -> NodeHealth {
        NodeHealth {
            pod_name: String::new(),
            node_name: String::new(),
            mem_used_bytes: used,
            mem_limit_bytes: limit,
            mem_psi_avg10: psi,
            cpu_usage_ratio: 0.0,
            active_sessions: sessions,
            busy_sessions: None,
            draining: false,
        }
    }

    fn view(pod: &str, h: NodeHealth) -> PodView {
        PodView {
            pod: pod.into(),
            health: Some(h),
            heartbeat_age: Some(Duration::from_millis(500)),
            repos: vec![],
            draining: false,
            pending: 0,
            account_healthy: true,
            set: None,
            owner: None,
            pool: None,
            slots: None,
            holders: 0,
        }
    }

    fn repo(path: &str, warm: bool) -> RepoInfo {
        RepoInfo {
            path: path.into(),
            remote: Some(format!("git@gh:o/{}.git", path.rsplit('/').next().unwrap())),
            branch: None,
            has_warm_cache: warm,
        }
    }

    #[test]
    fn a_pool_pod_holds_its_slots_idle_agents_included() {
        let cfg = SchedConfig::default();
        let mut h = health(10, 100, 0.0, 1);
        h.busy_sessions = Some(0);
        let mut v = view("p", h);
        // A person's pod: an idle agent takes no slot.
        assert!(eligible(&v, &cfg));
        // A pool pod with one slot: the idle agent still holds it.
        v.slots = Some(1);
        assert!(!eligible(&v, &cfg));
        v.slots = Some(2);
        assert!(eligible(&v, &cfg));
    }

    #[test]
    fn a_pod_waiting_for_an_account_takes_no_runs() {
        let cfg = SchedConfig::default();
        let mut v = view("a", health(10, 100, 0.0, 0));
        v.account_healthy = false;
        assert!(!eligible(&v, &cfg));
        let views = [v, view("b", health(90, 100, 0.0, 0))];
        assert_eq!(select_pod(&views[..1], &RunRequest::default(), &cfg), None);
        // Over the memory ceiling, b is out too: nothing is placed.
        assert_eq!(select_pod(&views, &RunRequest::default(), &cfg), None);
    }

    #[test]
    fn idle_agents_do_not_take_slots() {
        let cfg = SchedConfig {
            max_sessions: 3,
            ..SchedConfig::default()
        };
        let mut h = health(10, 100, 0.0, 6);
        // Six live terminals, all agents done with their turn: room.
        h.busy_sessions = Some(0);
        assert!(eligible(&view("a", h.clone()), &cfg));
        h.busy_sessions = Some(3);
        assert!(!eligible(&view("a", h.clone()), &cfg));
        // An older agent without the count: live terminals count, as before.
        h.busy_sessions = None;
        assert!(!eligible(&view("a", h), &cfg));
    }

    #[test]
    fn hard_filters() {
        let cfg = SchedConfig::default();
        let ok = view("a", health(10, 100, 0.0, 0));
        assert!(eligible(&ok, &cfg));
        assert!(
            !eligible(&view("a", health(80, 100, 0.0, 0)), &cfg),
            "80% ceiling is exclusive"
        );
        assert!(!eligible(&view("a", health(10, 100, 15.0, 0)), &cfg), "psi");
        assert!(
            !eligible(&view("a", health(10, 100, 0.0, 12)), &cfg),
            "max sessions"
        );
        let mut d = ok.clone();
        d.draining = true;
        assert!(!eligible(&d, &cfg), "cluster drain");
        let mut hd = ok.clone();
        hd.health.as_mut().unwrap().draining = true;
        assert!(!eligible(&hd, &cfg), "agent drain");
        let mut stale = ok.clone();
        stale.heartbeat_age = Some(Duration::from_secs(6));
        assert!(!eligible(&stale, &cfg), "stale heartbeat");
        let mut pend = view("a", health(10, 100, 0.0, 11));
        pend.pending = 1;
        assert!(!eligible(&pend, &cfg), "pending counts toward max");
        let mut none = ok;
        none.health = None;
        assert!(!eligible(&none, &cfg), "no heartbeat yet");
    }

    #[test]
    fn scoring() {
        let req = RunRequest {
            cwd: Some("/workspace/app/src".into()),
            ..Default::default()
        };
        let mut a = view("a", health(50, 100, 0.0, 0));
        a.repos = vec![repo("/workspace/app", true)];
        assert_eq!(score(&a, &req), 50 + 25 + 15);
        let b = view("b", health(0, 100, 0.0, 3));
        assert_eq!(score(&b, &req), 30 - 6);
    }

    #[test]
    fn affinity_beats_headroom() {
        let cfg = SchedConfig::default();
        let req = RunRequest {
            cwd: Some("/workspace/app".into()),
            ..Default::default()
        };
        let mut busy_with_repo = view("w1", health(70, 100, 0.0, 4));
        busy_with_repo.repos = vec![repo("/workspace/app", false)];
        let idle = view("w0", health(0, 100, 0.0, 0));
        assert_eq!(
            select_pod(&[idle.clone(), busy_with_repo.clone()], &req, &cfg).as_deref(),
            Some("w1")
        );
        // Without affinity the idle pod wins.
        assert_eq!(
            select_pod(&[idle, busy_with_repo], &RunRequest::default(), &cfg).as_deref(),
            Some("w0")
        );
    }

    #[test]
    fn repo_label_matching() {
        let r = repo("/workspace/app", false);
        assert!(repo_matches(
            &r,
            &RunRequest {
                cwd: None,
                owner: None,
                pool: Pool::Any,
                avoid: vec![],
                repo: Some("app".into())
            }
        ));
        assert!(repo_matches(
            &r,
            &RunRequest {
                cwd: None,
                owner: None,
                pool: Pool::Any,
                avoid: vec![],
                repo: Some("git@gh:o/app.git".into())
            }
        ));
        assert!(repo_matches(
            &r,
            &RunRequest {
                cwd: None,
                owner: None,
                pool: Pool::Any,
                avoid: vec![],
                repo: Some("https://github.com/o/app".into())
            }
        ));
        assert!(repo_matches(
            &r,
            &RunRequest {
                cwd: Some("/home/u/app".into()),
                ..Default::default()
            }
        ));
        assert!(!repo_matches(
            &r,
            &RunRequest {
                cwd: Some("/workspace/application".into()),
                ..Default::default()
            }
        ));
    }

    #[test]
    fn ties_spread_load() {
        let cfg = SchedConfig::default();
        let a = view("a", health(10, 100, 0.0, 1));
        let b = view("b", health(10, 100, 0.0, 0));
        assert_eq!(
            select_pod(&[a, b], &RunRequest::default(), &cfg).as_deref(),
            Some("b")
        );
    }

    #[test]
    fn nothing_eligible() {
        let cfg = SchedConfig::default();
        assert_eq!(
            select_pod(
                &[view("a", health(99, 100, 0.0, 0))],
                &RunRequest::default(),
                &cfg
            ),
            None
        );
    }
}
