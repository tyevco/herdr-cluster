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
}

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
}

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

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub struct Store {
    db: Database,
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

    pub fn remove(&self, id: &str) -> Result<bool> {
        let tx = self.db.begin_write()?;
        let existed = tx.open_table(SESSIONS)?.remove(id)?.is_some();
        tx.commit()?;
        Ok(existed)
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

    pub fn list_pod(&self, pod: &str) -> Result<Vec<PersistedSession>> {
        Ok(self
            .list()?
            .into_iter()
            .filter(|s| s.pod_name == pod)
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
