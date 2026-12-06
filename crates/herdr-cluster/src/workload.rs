//! Lane 2: workloads, services (not people) that use the cluster as a session
//! host, such as a job runner.
//!
//! A workload connects to its own listener (`HERDR_WORKLOAD_LISTEN`, off by
//! default, in-cluster only). Its first message presents a projected
//! ServiceAccount token for the workload audience
//! (`HERDR_WORKLOAD_AUDIENCE`, default `herdr-cluster-workload`):
//!
//! ```json
//! {"jsonrpc": "2.0", "id": 0, "method": "cluster.authenticate", "params": {"token": "<jwt>"}}
//! ```
//!
//! The cluster checks it with a `TokenReview`; the ServiceAccount must be one
//! `HERDR_WORKLOAD_POOLS` names (`ns/sa=pool-a,pool-b; ns/other=pool-c`), and
//! it may then use those pools only. An unknown ServiceAccount, the wrong
//! audience, or a review that fails: refused. A workload is never an admin and
//! never a person.

use std::collections::BTreeMap;

use crate::auth::{Review, TokenReviewer, VerdictCache};

/// The audience workload tokens carry unless configured otherwise. Never the
/// agents' (`herdr-cluster`): a worker's token must not open a workload's door.
pub const DEFAULT_AUDIENCE: &str = "herdr-cluster-workload";

/// The first request on a workload connection.
pub const AUTH_METHOD: &str = "cluster.authenticate";

/// A workload the cluster has verified.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkloadIdentity {
    /// `system:serviceaccount:<ns>:<name>`: the owner of its sessions.
    pub service_account: String,
    /// The pools (`herdr.dev/pool`) it may use.
    pub pools: Vec<String>,
    /// The pod its token is bound to, if any (for the logs).
    pub pod: Option<String>,
}

impl WorkloadIdentity {
    /// `ns/name`.
    pub fn short_name(&self) -> String {
        short_name(&self.service_account)
    }

    /// The `started-by` its runs carry: `ns/name <system:serviceaccount:ns:name>`.
    /// Never an email, so the workers' git hook adds no `Co-authored-by`.
    pub fn started_by(&self) -> String {
        format!("{} <{}>", self.short_name(), self.service_account)
    }
}

/// `system:serviceaccount:ns:name` -> `ns/name`.
pub fn short_name(username: &str) -> String {
    match username
        .strip_prefix("system:serviceaccount:")
        .and_then(|r| r.split_once(':'))
    {
        Some((ns, name)) => format!("{ns}/{name}"),
        None => username.to_string(),
    }
}

/// Whether an owner string is a workload's (a ServiceAccount username), not a
/// person's tailnet login.
pub fn is_workload_owner(owner: &str) -> bool {
    owner.starts_with("system:serviceaccount:")
}

/// Which workload may use which pools (`HERDR_WORKLOAD_POOLS`). A pool
/// belongs to at most one workload.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkloadMap {
    /// ServiceAccount username -> its pools.
    by_account: BTreeMap<String, Vec<String>>,
}

impl WorkloadMap {
    /// Parse `ns/sa=pool-a,pool-b; ns/other=pool-c` (entries separated by
    /// `;` or whitespace). A ServiceAccount may also be a full
    /// `system:serviceaccount:ns:name`.
    pub fn parse(spec: &str) -> anyhow::Result<Self> {
        let mut by_account: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut owner_of: BTreeMap<String, String> = BTreeMap::new();
        for entry in spec
            .split(|c: char| c == ';' || c.is_whitespace())
            .filter(|e| !e.is_empty())
        {
            let (sa, pools) = entry.split_once('=').ok_or_else(|| {
                anyhow::anyhow!("HERDR_WORKLOAD_POOLS entry {entry:?}: expected ns/sa=pool[,pool]")
            })?;
            let username = account_username(sa)?;
            let mut list = Vec::new();
            for pool in pools.split(',').map(str::trim).filter(|p| !p.is_empty()) {
                anyhow::ensure!(
                    valid_pool_name(pool),
                    "HERDR_WORKLOAD_POOLS: pool {pool:?} is not a DNS label"
                );
                if let Some(other) = owner_of.insert(pool.to_string(), username.clone()) {
                    anyhow::ensure!(
                        other == username,
                        "HERDR_WORKLOAD_POOLS: pool {pool} is given to both {} and {}; a pool \
                         belongs to one workload",
                        short_name(&other),
                        short_name(&username)
                    );
                }
                if !list.iter().any(|p| p == pool) {
                    list.push(pool.to_string());
                }
            }
            anyhow::ensure!(
                !list.is_empty(),
                "HERDR_WORKLOAD_POOLS entry {entry:?} names no pool"
            );
            let slot = by_account.entry(username).or_default();
            for p in list {
                if !slot.contains(&p) {
                    slot.push(p);
                }
            }
        }
        Ok(WorkloadMap { by_account })
    }

    pub fn is_empty(&self) -> bool {
        self.by_account.is_empty()
    }

    /// The pools `username` may use.
    pub fn pools_of(&self, username: &str) -> Option<&[String]> {
        self.by_account.get(username).map(Vec::as_slice)
    }

    /// The workload `pool` belongs to.
    pub fn owner_of_pool(&self, pool: &str) -> Option<&str> {
        self.by_account
            .iter()
            .find(|(_, ps)| ps.iter().any(|p| p == pool))
            .map(|(u, _)| u.as_str())
    }

    /// Every pool -> its workload.
    pub fn pool_owners(&self) -> BTreeMap<String, String> {
        self.by_account
            .iter()
            .flat_map(|(u, ps)| ps.iter().map(move |p| (p.clone(), u.clone())))
            .collect()
    }
}

fn account_username(sa: &str) -> anyhow::Result<String> {
    let sa = sa.trim();
    let (ns, name) = if let Some(rest) = sa.strip_prefix("system:serviceaccount:") {
        rest.split_once(':')
    } else {
        sa.split_once('/')
    }
    .ok_or_else(|| anyhow::anyhow!("HERDR_WORKLOAD_POOLS: {sa:?} is not ns/serviceaccount"))?;
    anyhow::ensure!(
        valid_pool_name(ns) && crate::auth::valid_pod_name(name),
        "HERDR_WORKLOAD_POOLS: {sa:?} is not ns/serviceaccount"
    );
    Ok(format!("system:serviceaccount:{ns}:{name}"))
}

/// A DNS-1123 label: what a pool name (and a namespace) may be.
pub fn valid_pool_name(p: &str) -> bool {
    !p.is_empty()
        && p.len() <= 63
        && p.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !p.starts_with('-')
        && !p.ends_with('-')
}

/// Verifies workload tokens: TokenReview, the workload audience, and a
/// ServiceAccount the pool map knows. Verdicts are cached like the agents'.
pub struct WorkloadAuth {
    reviewer: Box<dyn TokenReviewer>,
    audience: String,
    map: WorkloadMap,
    cache: VerdictCache<WorkloadIdentity>,
}

impl WorkloadAuth {
    pub fn new(reviewer: Box<dyn TokenReviewer>, audience: &str, map: WorkloadMap) -> Self {
        WorkloadAuth {
            reviewer,
            audience: audience.to_string(),
            map,
            cache: VerdictCache::new(),
        }
    }

    /// Who the token belongs to, or why it is refused.
    pub async fn identify(&self, token: &str) -> Result<WorkloadIdentity, String> {
        self.cache
            .verdict(self.reviewer.as_ref(), token, &self.audience, |r| {
                self.judge(r)
            })
            .await
    }

    fn judge(&self, r: &Review) -> Result<WorkloadIdentity, String> {
        if !r.authenticated {
            return Err(format!(
                "token not authenticated{}",
                r.error
                    .as_deref()
                    .map(|e| format!(": {e}"))
                    .unwrap_or_default()
            ));
        }
        if !r.audiences.iter().any(|a| a == &self.audience) {
            return Err(format!("token is not for audience {}", self.audience));
        }
        let Some(pools) = self.map.pools_of(&r.username) else {
            return Err(format!(
                "{} is not a workload this cluster knows (HERDR_WORKLOAD_POOLS)",
                r.username
            ));
        };
        Ok(WorkloadIdentity {
            service_account: r.username.clone(),
            pools: pools.to_vec(),
            pod: r
                .pod_name
                .clone()
                .filter(|p| crate::auth::valid_pod_name(p)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::StaticReviewer;
    use std::sync::Arc;

    #[test]
    fn pool_map() {
        let m =
            WorkloadMap::parse("agents/runner-a=pool-a,pool-b; agents/runner-b=pool-c").unwrap();
        assert_eq!(
            m.pools_of("system:serviceaccount:agents:runner-a").unwrap(),
            ["pool-a", "pool-b"]
        );
        assert_eq!(
            m.owner_of_pool("pool-c"),
            Some("system:serviceaccount:agents:runner-b")
        );
        assert_eq!(m.owner_of_pool("pool-x"), None);
        let full = WorkloadMap::parse("system:serviceaccount:a:b=p\nc/d=q").unwrap();
        assert!(full.pools_of("system:serviceaccount:a:b").is_some());
        assert!(WorkloadMap::parse("").unwrap().is_empty());
        for bad in [
            "runner=pool-a",
            "a/b",
            "a/b=",
            "a/b=Pool",
            "a/b=p;c/d=p",
            "a/b=p/q",
            "A/b=p",
        ] {
            assert!(WorkloadMap::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn names() {
        let id = WorkloadIdentity {
            service_account: "system:serviceaccount:agents:runner-a".into(),
            pools: vec![],
            pod: None,
        };
        assert_eq!(id.short_name(), "agents/runner-a");
        assert_eq!(
            id.started_by(),
            "agents/runner-a <system:serviceaccount:agents:runner-a>"
        );
        assert!(is_workload_owner(&id.service_account));
        assert!(!is_workload_owner("alice@example.com"));
    }

    fn review(sa: &str, aud: &str) -> Review {
        Review {
            authenticated: true,
            username: format!("system:serviceaccount:agents:{sa}"),
            audiences: vec![aud.into()],
            pod_name: Some("runner-a-7d9f".into()),
            error: None,
        }
    }

    #[tokio::test]
    async fn fails_closed() {
        let r = Arc::new(StaticReviewer::default());
        {
            let mut t = r.tokens.lock().unwrap();
            t.insert("good".into(), review("runner-a", DEFAULT_AUDIENCE));
            t.insert(
                "agent-aud".into(),
                review("runner-a", crate::auth::AUDIENCE),
            );
            t.insert("stranger".into(), review("someone", DEFAULT_AUDIENCE));
            let mut unauth = review("runner-a", DEFAULT_AUDIENCE);
            unauth.authenticated = false;
            t.insert("unauth".into(), unauth);
        }
        let map = WorkloadMap::parse("agents/runner-a=pool-a").unwrap();
        let a = WorkloadAuth::new(Box::new(r.clone()), DEFAULT_AUDIENCE, map);
        let id = a.identify("good").await.unwrap();
        assert_eq!(id.pools, ["pool-a"]);
        assert_eq!(id.pod.as_deref(), Some("runner-a-7d9f"));
        for t in ["agent-aud", "stranger", "unauth", "nobody", ""] {
            assert!(a.identify(t).await.is_err(), "{t}");
        }
        // The API server down: refused, and not remembered.
        r.fail.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(a
            .identify("fresh")
            .await
            .unwrap_err()
            .contains("review failed"));
        r.fail.store(false, std::sync::atomic::Ordering::SeqCst);
    }
}
