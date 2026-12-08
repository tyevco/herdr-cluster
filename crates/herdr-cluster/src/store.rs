//! redb persistence: the session WAL used for `ls` of orphans and for resume,
//! plus the cluster's own `doc.*` documents.

use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use redb::{Database, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};

const SESSIONS: TableDefinition<&str, &[u8]> = TableDefinition::new("sessions");
const DOCS: TableDefinition<&str, &[u8]> = TableDefinition::new("docs");

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SessionState {
    Running,
    /// Exit code; `-1` when a signal ended it.
    Exited(i32),
    /// The pod went away while the session was running.
    Orphaned,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PersistedSession {
    /// Cluster address, `pod/t7`.
    pub session_id: String,
    pub name: Option<String>,
    pub pod_name: String,
    pub cwd: String,
    pub command: Vec<String>,
    pub repo_remote: Option<String>,
    pub state: SessionState,
    pub created_at: u64,
    pub updated_at: u64,
    /// The terminal that started this one through the cluster (`pod/tN`),
    /// recorded at `terminal.run` from an in-pod `hc`. An in-pod client
    /// reaches only its own terminal and what descends from it.
    #[serde(default)]
    pub parent: Option<String>,
    /// Who the task is for (`Name <email>`), as the cluster set it at run
    /// time; sub-agents inherit it from here, not from labels a pod reports.
    #[serde(default)]
    pub started_by: Option<String>,
    /// `created_ms` as the pod's core reported it (0: unknown). A different
    /// value under the same address is a new terminal (the core restarted),
    /// which inherits nothing from the old row.
    #[serde(default)]
    pub core_created_ms: u64,
    /// Whose session this is: the tailnet login that started it, or that
    /// started the root of its run tree. `None`: an operator's.
    #[serde(default)]
    pub owner: Option<String>,
    /// The owner had the admin role when the tree was started (no quota, not
    /// stopped by a closed admission).
    #[serde(default)]
    pub owner_admin: bool,
    /// A lane 2 holder session (`herdr.dev/holder=true` from its workload):
    /// it takes no quota.
    #[serde(default)]
    pub holder: bool,
}

/// Whose a new session is.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Owner {
    pub login: String,
    pub admin: bool,
}

/// Longest parent chain followed; deeper trees are cut off.
pub const MAX_TREE_DEPTH: usize = 64;

#[derive(Debug, Serialize, Deserialize)]
struct StoredDoc {
    version: u64,
    /// JSON text; `None` once deleted (the version is kept).
    value: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("database: {0}")]
    Db(String),
    #[error("encode: {0}")]
    Encode(#[from] rmp_serde::encode::Error),
    #[error("decode: {0}")]
    Decode(#[from] rmp_serde::decode::Error),
    #[error("version mismatch: stored {stored}")]
    VersionMismatch { stored: u64 },
    #[error("quota: {0}")]
    Quota(String),
}

/// Documents the cluster keeps at most, and their total size.
pub const MAX_DOCS: usize = 1024;
pub const MAX_DOC_BYTES: usize = 64 * 1024 * 1024;

macro_rules! db_err {
    ($($t:ty),*) => { $(impl From<$t> for StoreError { fn from(e: $t) -> Self { StoreError::Db(e.to_string()) } })* };
}
db_err!(
    redb::Error,
    redb::DatabaseError,
    redb::TransactionError,
    redb::TableError,
    redb::StorageError,
    redb::CommitError
);

pub type Result<T> = std::result::Result<T, StoreError>;

/// Point every child of `old` at `new`.
fn reparent(
    t: &mut redb::Table<'_, &'static str, &'static [u8]>,
    old: &str,
    new: Option<&str>,
) -> Result<()> {
    let mut moved = Vec::new();
    for row in t.iter()? {
        let (k, v) = row?;
        let s: PersistedSession = rmp_serde::from_slice(v.value())?;
        if s.parent.as_deref() == Some(old) {
            moved.push((k.value().to_string(), s));
        }
    }
    for (k, mut s) in moved {
        s.parent = new.filter(|n| *n != k).map(String::from);
        t.insert(k.as_str(), rmp_serde::to_vec_named(&s)?.as_slice())?;
    }
    Ok(())
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub struct Store {
    db: Database,
}

/// Session rows inside one write transaction ([`Store::batch`]).
pub struct Batch<'a, 'txn> {
    t: &'a mut redb::Table<'txn, &'static str, &'static [u8]>,
}

impl Batch<'_, '_> {
    pub fn get(&self, id: &str) -> Result<Option<PersistedSession>> {
        match self.t.get(id)? {
            Some(v) => Ok(Some(rmp_serde::from_slice(v.value())?)),
            None => Ok(None),
        }
    }

    pub fn put(&mut self, s: &PersistedSession) -> Result<()> {
        let bytes = rmp_serde::to_vec_named(s)?;
        self.t.insert(s.session_id.as_str(), bytes.as_slice())?;
        Ok(())
    }

    /// Remove a row; its children move up to its parent.
    pub fn remove(&mut self, id: &str) -> Result<bool> {
        let removed: Option<PersistedSession> = match self.t.remove(id)? {
            Some(v) => Some(rmp_serde::from_slice(v.value())?),
            None => None,
        };
        match removed {
            Some(r) => {
                reparent(self.t, id, r.parent.as_deref())?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Every row of `pod`.
    pub fn pod_rows(&self, pod: &str) -> Result<Vec<PersistedSession>> {
        let mut out = Vec::new();
        for row in self.t.iter()? {
            let (_, v) = row?;
            let s: PersistedSession = rmp_serde::from_slice(v.value())?;
            if s.pod_name == pod {
                out.push(s);
            }
        }
        Ok(out)
    }
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(dir) = path.parent() {
            let _ = std::fs::create_dir_all(dir);
        }
        let db = Database::create(path)?;
        let tx = db.begin_write()?;
        tx.open_table(SESSIONS)?;
        tx.open_table(DOCS)?;
        tx.commit()?;
        Ok(Store { db })
    }

    /// Run `f` over the session rows in one write transaction; nothing is
    /// written if it fails.
    pub fn batch<R>(&self, f: impl FnOnce(&mut Batch<'_, '_>) -> Result<R>) -> Result<R> {
        let tx = self.db.begin_write()?;
        let r = {
            let mut t = tx.open_table(SESSIONS)?;
            f(&mut Batch { t: &mut t })?
        };
        tx.commit()?;
        Ok(r)
    }

    /// Drop rows of sessions that exited before `exited_before`, or were
    /// orphaned before `orphaned_before` (ms since the epoch).
    pub fn prune(&self, exited_before: u64, orphaned_before: u64) -> Result<usize> {
        let old: Vec<String> = self
            .list()?
            .into_iter()
            .filter(|s| match s.state {
                SessionState::Exited(_) => s.updated_at < exited_before,
                SessionState::Orphaned => s.updated_at < orphaned_before,
                SessionState::Running => false,
            })
            .map(|s| s.session_id)
            .collect();
        if old.is_empty() {
            return Ok(0);
        }
        self.batch(|b| {
            let mut n = 0;
            for id in &old {
                n += b.remove(id)? as usize;
            }
            Ok(n)
        })
    }

    pub fn upsert(&self, s: &PersistedSession) -> Result<()> {
        let bytes = rmp_serde::to_vec_named(s)?;
        let tx = self.db.begin_write()?;
        tx.open_table(SESSIONS)?
            .insert(s.session_id.as_str(), bytes.as_slice())?;
        tx.commit()?;
        Ok(())
    }

    pub fn get(&self, id: &str) -> Result<Option<PersistedSession>> {
        let tx = self.db.begin_read()?;
        let t = tx.open_table(SESSIONS)?;
        match t.get(id)? {
            Some(v) => Ok(Some(rmp_serde::from_slice(v.value())?)),
            None => Ok(None),
        }
    }

    /// Remove a session. Its children move up to its parent, so a run tree
    /// stays connected when a terminal in the middle of it goes away.
    pub fn remove(&self, id: &str) -> Result<bool> {
        self.batch(|b| b.remove(id))
    }

    /// Children of `old` become children of `new` (a resumed session takes
    /// its predecessor's place in the tree).
    pub fn adopt_children(&self, old: &str, new: &str) -> Result<()> {
        let tx = self.db.begin_write()?;
        reparent(&mut tx.open_table(SESSIONS)?, old, Some(new))?;
        tx.commit()?;
        Ok(())
    }

    /// Record who started `id`, for whom, and whose it is.
    pub fn set_lineage(
        &self,
        id: &str,
        parent: Option<String>,
        started_by: Option<String>,
        owner: Option<Owner>,
    ) -> Result<()> {
        let tx = self.db.begin_write()?;
        {
            let mut t = tx.open_table(SESSIONS)?;
            let cur: Option<PersistedSession> = match t.get(id)? {
                Some(v) => Some(rmp_serde::from_slice(v.value())?),
                None => None,
            };
            if let Some(mut s) = cur {
                // A terminal is never its own ancestor.
                s.parent = parent.filter(|p| p != id);
                s.started_by = started_by;
                s.owner_admin = owner.as_ref().is_some_and(|o| o.admin);
                s.owner = owner.map(|o| o.login);
                t.insert(id, rmp_serde::to_vec_named(&s)?.as_slice())?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Whether `target` is `root` or descends from it.
    pub fn in_tree(&self, root: &str, target: &str) -> Result<bool> {
        let tx = self.db.begin_read()?;
        let t = tx.open_table(SESSIONS)?;
        let mut cur = target.to_string();
        for _ in 0..MAX_TREE_DEPTH {
            if cur == root {
                return Ok(true);
            }
            let next = match t.get(cur.as_str())? {
                Some(v) => rmp_serde::from_slice::<PersistedSession>(v.value())?.parent,
                None => None,
            };
            match next {
                Some(p) => cur = p,
                None => return Ok(false),
            }
        }
        Ok(false)
    }

    pub fn list(&self) -> Result<Vec<PersistedSession>> {
        let tx = self.db.begin_read()?;
        let t = tx.open_table(SESSIONS)?;
        let mut out = Vec::new();
        for row in t.iter()? {
            let (_, v) = row?;
            out.push(rmp_serde::from_slice(v.value())?);
        }
        Ok(out)
    }

    /// Running sessions owned by `login`, holders not counted.
    pub fn live_owned(&self, login: &str) -> Result<usize> {
        Ok(self
            .list()?
            .into_iter()
            .filter(|s| {
                s.state == SessionState::Running && !s.holder && s.owner.as_deref() == Some(login)
            })
            .count())
    }

    /// Mark `id` as a holder session.
    pub fn set_holder(&self, id: &str) -> Result<()> {
        let tx = self.db.begin_write()?;
        {
            let mut t = tx.open_table(SESSIONS)?;
            let cur: Option<PersistedSession> = match t.get(id)? {
                Some(v) => Some(rmp_serde::from_slice(v.value())?),
                None => None,
            };
            if let Some(mut s) = cur {
                s.holder = true;
                t.insert(id, rmp_serde::to_vec_named(&s)?.as_slice())?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn list_pod(&self, pod: &str) -> Result<Vec<PersistedSession>> {
        Ok(self
            .list()?
            .into_iter()
            .filter(|s| s.pod_name == pod)
            .collect())
    }

    /// Every session named `name`.
    pub fn find_all_by_name(&self, name: &str) -> Result<Vec<PersistedSession>> {
        Ok(self
            .list()?
            .into_iter()
            .filter(|s| s.name.as_deref() == Some(name))
            .collect())
    }

    pub fn find_by_name(&self, name: &str) -> Result<Option<PersistedSession>> {
        Ok(self
            .list()?
            .into_iter()
            .find(|s| s.name.as_deref() == Some(name)))
    }

    /// Apply `f` to every session of `pod` in one transaction; `f` returns
    /// `Some(new_state)` to change it.
    pub fn update_pod<F>(&self, pod: &str, mut f: F) -> Result<usize>
    where
        F: FnMut(&PersistedSession) -> Option<SessionState>,
    {
        let tx = self.db.begin_write()?;
        let mut changed = 0;
        {
            let mut t = tx.open_table(SESSIONS)?;
            let mut updates = Vec::new();
            for row in t.iter()? {
                let (k, v) = row?;
                let s: PersistedSession = rmp_serde::from_slice(v.value())?;
                if s.pod_name != pod {
                    continue;
                }
                if let Some(state) = f(&s) {
                    if state != s.state {
                        updates.push((
                            k.value().to_string(),
                            PersistedSession {
                                state,
                                updated_at: now_ms(),
                                ..s
                            },
                        ));
                    }
                }
            }
            for (k, s) in updates {
                t.insert(k.as_str(), rmp_serde::to_vec_named(&s)?.as_slice())?;
                changed += 1;
            }
        }
        tx.commit()?;
        Ok(changed)
    }

    /// Every `Running` session on `pod` becomes `Orphaned`.
    pub fn mark_orphaned(&self, pod: &str) -> Result<usize> {
        self.update_pod(pod, |s| {
            (s.state == SessionState::Running).then_some(SessionState::Orphaned)
        })
    }

    pub fn set_state(&self, id: &str, state: SessionState) -> Result<bool> {
        match self.get(id)? {
            Some(s) if s.state != state => {
                self.upsert(&PersistedSession {
                    state,
                    updated_at: now_ms(),
                    ..s
                })?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    pub fn doc_get(&self, name: &str) -> Result<(serde_json::Value, u64)> {
        let tx = self.db.begin_read()?;
        let t = tx.open_table(DOCS)?;
        match t.get(name)? {
            Some(v) => {
                let d: StoredDoc = rmp_serde::from_slice(v.value())?;
                let value = d
                    .value
                    .and_then(|s| serde_json::from_str(&s).ok())
                    .unwrap_or(serde_json::Value::Null);
                Ok((value, d.version))
            }
            None => Ok((serde_json::Value::Null, 0)),
        }
    }

    /// Documents whose name starts with `prefix` and that hold a value:
    /// `(name, version, bytes)`, by name.
    pub fn doc_list(&self, prefix: &str) -> Result<Vec<(String, u64, usize)>> {
        let tx = self.db.begin_read()?;
        let t = tx.open_table(DOCS)?;
        let mut out = Vec::new();
        for row in t.range(prefix..)? {
            let (k, v) = row?;
            let name = k.value();
            if !name.starts_with(prefix) {
                break;
            }
            let d: StoredDoc = rmp_serde::from_slice(v.value())?;
            if let Some(value) = d.value {
                out.push((name.to_string(), d.version, value.len()));
            }
        }
        Ok(out)
    }

    /// Compare-and-set. `expected` = `None` writes unconditionally.
    pub fn doc_set(
        &self,
        name: &str,
        value: &serde_json::Value,
        expected: Option<u64>,
    ) -> Result<u64> {
        let tx = self.db.begin_write()?;
        let version;
        {
            let mut t = tx.open_table(DOCS)?;
            let stored = match t.get(name)? {
                Some(v) => rmp_serde::from_slice::<StoredDoc>(v.value())?.version,
                None => 0,
            };
            if let Some(e) = expected {
                if e != stored {
                    return Err(StoreError::VersionMismatch { stored });
                }
            }
            if !value.is_null() {
                let new_len = value.to_string().len();
                let (mut count, mut total, mut mine) = (0usize, 0usize, None);
                for row in t.iter()? {
                    let (k, v) = row?;
                    count += 1;
                    total += v.value().len();
                    if k.value() == name {
                        mine = Some(v.value().len());
                    }
                }
                if mine.is_none() && count >= MAX_DOCS {
                    return Err(StoreError::Quota(format!("at most {MAX_DOCS} documents")));
                }
                if total - mine.unwrap_or(0) + new_len > MAX_DOC_BYTES {
                    return Err(StoreError::Quota(format!(
                        "documents take at most {MAX_DOC_BYTES} bytes together"
                    )));
                }
            }
            version = stored + 1;
            let doc = StoredDoc {
                version,
                value: if value.is_null() {
                    None
                } else {
                    Some(value.to_string())
                },
            };
            t.insert(name, rmp_serde::to_vec_named(&doc)?.as_slice())?;
        }
        tx.commit()?;
        Ok(version)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sess(id: &str, pod: &str, state: SessionState) -> PersistedSession {
        PersistedSession {
            session_id: id.into(),
            name: Some(format!("n-{id}")),
            pod_name: pod.into(),
            cwd: "/workspace/app".into(),
            command: vec!["claude".into()],
            repo_remote: Some("git@x:o/app.git".into()),
            state,
            created_at: 1,
            updated_at: 1,
            parent: None,
            started_by: None,
            core_created_ms: 0,
            owner: None,
            owner_admin: false,
            holder: false,
        }
    }

    #[test]
    fn crud_and_orphaning() {
        let d = tempfile::tempdir().unwrap();
        let s = Store::open(&d.path().join("s.redb")).unwrap();
        s.upsert(&sess("w0/t1", "w0", SessionState::Running))
            .unwrap();
        s.upsert(&sess("w0/t2", "w0", SessionState::Exited(0)))
            .unwrap();
        s.upsert(&sess("w1/t1", "w1", SessionState::Running))
            .unwrap();
        assert_eq!(s.list().unwrap().len(), 3);
        assert_eq!(s.get("w0/t1").unwrap().unwrap().cwd, "/workspace/app");
        assert_eq!(s.find_by_name("n-w1/t1").unwrap().unwrap().pod_name, "w1");

        assert_eq!(s.mark_orphaned("w0").unwrap(), 1);
        assert_eq!(
            s.get("w0/t1").unwrap().unwrap().state,
            SessionState::Orphaned
        );
        assert_eq!(
            s.get("w0/t2").unwrap().unwrap().state,
            SessionState::Exited(0)
        );
        assert_eq!(
            s.get("w1/t1").unwrap().unwrap().state,
            SessionState::Running
        );

        assert!(s.set_state("w0/t1", SessionState::Running).unwrap());
        assert!(!s.set_state("w0/t1", SessionState::Running).unwrap());
        assert!(s.remove("w0/t2").unwrap());
        assert_eq!(s.list_pod("w0").unwrap().len(), 1);
    }

    #[test]
    fn survives_reopen() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("s.redb");
        {
            let s = Store::open(&p).unwrap();
            s.upsert(&sess("w0/t1", "w0", SessionState::Running))
                .unwrap();
        }
        let s = Store::open(&p).unwrap();
        assert!(s.get("w0/t1").unwrap().is_some());
    }

    #[test]
    fn run_trees_survive_a_removed_middle() {
        let d = tempfile::tempdir().unwrap();
        let s = Store::open(&d.path().join("s.redb")).unwrap();
        for id in ["w0/t1", "w0/t2", "w1/t1", "w1/t2"] {
            s.upsert(&sess(id, &id[..2], SessionState::Running))
                .unwrap();
        }
        s.set_lineage("w0/t2", Some("w0/t1".into()), None, None)
            .unwrap();
        s.set_lineage("w1/t1", Some("w0/t2".into()), None, None)
            .unwrap();
        assert!(s.in_tree("w0/t1", "w0/t1").unwrap());
        assert!(s.in_tree("w0/t1", "w1/t1").unwrap());
        assert!(!s.in_tree("w0/t2", "w0/t1").unwrap());
        assert!(!s.in_tree("w0/t1", "w1/t2").unwrap());
        assert!(!s.in_tree("w0/t1", "w9/t9").unwrap());
        // The middle goes away: its child moves up to the root.
        s.remove("w0/t2").unwrap();
        assert!(s.in_tree("w0/t1", "w1/t1").unwrap());
        // A resumed session takes its predecessor's children.
        s.adopt_children("w0/t1", "w1/t2").unwrap();
        assert!(s.in_tree("w1/t2", "w1/t1").unwrap());
        assert!(!s.in_tree("w0/t1", "w1/t1").unwrap());
        // A loop does not hang the walk.
        s.set_lineage("w1/t2", Some("w1/t1".into()), None, None)
            .unwrap();
        assert!(!s.in_tree("w0/t1", "w1/t1").unwrap());
    }

    #[test]
    fn prunes_old_finished_rows_and_keeps_trees_connected() {
        let d = tempfile::tempdir().unwrap();
        let s = Store::open(&d.path().join("s.redb")).unwrap();
        let mut old = sess("w0/t2", "w0", SessionState::Exited(0));
        old.updated_at = 10;
        s.upsert(&sess("w0/t1", "w0", SessionState::Running))
            .unwrap();
        s.upsert(&old).unwrap();
        s.upsert(&sess("w0/t3", "w0", SessionState::Running))
            .unwrap();
        s.set_lineage("w0/t2", Some("w0/t1".into()), None, None)
            .unwrap();
        s.set_lineage("w0/t3", Some("w0/t2".into()), None, None)
            .unwrap();
        assert_eq!(s.prune(100, 0).unwrap(), 1);
        assert!(s.get("w0/t2").unwrap().is_none());
        assert!(s.in_tree("w0/t1", "w0/t3").unwrap());
        assert_eq!(s.prune(100, 0).unwrap(), 0);
    }

    #[test]
    fn docs_have_a_quota() {
        let d = tempfile::tempdir().unwrap();
        let s = Store::open(&d.path().join("s.redb")).unwrap();
        for i in 0..MAX_DOCS {
            s.doc_set(&format!("d{i}"), &serde_json::json!(1), None)
                .unwrap();
        }
        assert!(matches!(
            s.doc_set("one-more", &serde_json::json!(1), None),
            Err(StoreError::Quota(_))
        ));
        // Rewriting or deleting one is still fine.
        s.doc_set("d1", &serde_json::json!(2), None).unwrap();
        s.doc_set("d2", &serde_json::Value::Null, None).unwrap();
    }

    #[test]
    fn docs_cas() {
        let d = tempfile::tempdir().unwrap();
        let s = Store::open(&d.path().join("s.redb")).unwrap();
        assert_eq!(s.doc_get("ui").unwrap(), (serde_json::Value::Null, 0));
        let v1 = s
            .doc_set("ui", &serde_json::json!({"a":1}), Some(0))
            .unwrap();
        assert_eq!(v1, 1);
        assert!(matches!(
            s.doc_set("ui", &serde_json::json!({"a":2}), Some(0)),
            Err(StoreError::VersionMismatch { stored: 1 })
        ));
        assert_eq!(s.doc_set("ui", &serde_json::Value::Null, None).unwrap(), 2);
        assert_eq!(s.doc_get("ui").unwrap(), (serde_json::Value::Null, 2));
    }
}
