//! One JSON line per client RPC: `{ts, login, role, method, target, outcome}`
//! (and `pool` for a workload's).
//! Never arguments or payloads (argv, prompts, keys, file contents).

use std::sync::Mutex;

use serde_json::{json, Value};

/// Where audit lines go.
pub enum Audit {
    /// stdout, one JSON object per line (the default).
    Stdout,
    /// Kept in memory (tests), the most recent `MEMORY_MAX`.
    Memory(Mutex<Vec<Value>>),
}

const MEMORY_MAX: usize = 10_000;

impl Audit {
    pub fn record(
        &self,
        login: &str,
        role: &str,
        method: &str,
        target: Option<&str>,
        outcome: &str,
    ) {
        self.record_pool(login, role, method, target, outcome, None)
    }

    /// [`Audit::record`], plus the lane 2 pool a workload's call reached.
    pub fn record_pool(
        &self,
        login: &str,
        role: &str,
        method: &str,
        target: Option<&str>,
        outcome: &str,
        pool: Option<&str>,
    ) {
        let mut line = json!({
            "ts": crate::store::now_ms(),
            "login": login,
            "role": role,
            "method": method,
            "target": target,
            "outcome": outcome,
        });
        if let Some(p) = pool {
            line["pool"] = json!(p);
        }
        match self {
            Audit::Stdout => {
                use std::io::Write;
                let mut out = std::io::stdout().lock();
                let _ = writeln!(out, "{line}");
            }
            Audit::Memory(m) => {
                let mut m = m.lock().expect("audit");
                if m.len() >= MEMORY_MAX {
                    m.remove(0);
                }
                m.push(line);
            }
        }
    }

    /// What was recorded (empty for stdout).
    pub fn lines(&self) -> Vec<Value> {
        match self {
            Audit::Stdout => Vec::new(),
            Audit::Memory(m) => m.lock().expect("audit").clone(),
        }
    }
}

/// What a call is about, for the audit line: a terminal, a pod, a document,
/// never a payload. Capped so a client cannot write long lines into the log.
pub fn target(method: &str, params: &Value) -> Option<String> {
    let s = |k: &str| params.get(k).and_then(Value::as_str);
    let t = match method {
        "doc.get" | "doc.set" => s("name").map(|n| match s("on") {
            Some(on) => format!("{on}:{n}"),
            None => n.to_string(),
        }),
        "terminal.run" => s("on")
            .or_else(|| {
                params
                    .pointer("/labels/herdr-cluster~1on")
                    .and_then(Value::as_str)
            })
            .map(String::from),
        "terminal.put_chunk" | "terminal.put_finish" | "terminal.put_abort" => {
            s("transfer").map(String::from)
        }
        _ => s("terminal")
            .or_else(|| s("children_of"))
            .or_else(|| s("on"))
            .map(String::from),
    }?;
    let t: String = t.chars().filter(|c| !c.is_control()).take(200).collect();
    Some(t)
}
