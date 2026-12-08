//! One JSON line per client RPC: `{ts, login, role, method, target, outcome}`
//! (and `pool` for a workload's), plus what identifies a polling source:
//! the connection (`conn`), the client's own name from `hello` (`client`),
//! and the request's shape (`shape`: parameter names, argv[0] and the cwd's
//! last component for a run, the flags of a list).
//! Never arguments or payloads (full argv, prompts, keys, label values,
//! file contents).

use std::sync::Mutex;

use serde_json::{json, Map, Value};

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
        self.record_with(login, role, method, target, outcome, pool, Map::new())
    }

    /// [`Audit::record_pool`] with more fields (`conn`, `client`, `shape`).
    #[allow(clippy::too_many_arguments)]
    pub fn record_with(
        &self,
        login: &str,
        role: &str,
        method: &str,
        target: Option<&str>,
        outcome: &str,
        pool: Option<&str>,
        extra: Map<String, Value>,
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
        if let Value::Object(l) = &mut line {
            for (k, v) in extra {
                l.entry(k).or_insert(v);
            }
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
        "doc.list" => s("prefix").map(String::from),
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

/// A short, printable piece of client-supplied text for the audit line.
fn clip(s: &str, max: usize) -> String {
    s.chars().filter(|c| !c.is_control()).take(max).collect()
}

/// The last path component of `p`.
fn base(p: &str) -> &str {
    p.trim_end_matches(['/', '\\'])
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(p)
}

/// Who a client says it is in `hello`: `client: {name, version}` (or a
/// plain string), else the dialing core's `core.name`. Clipped.
pub fn client_of_hello(params: &Value) -> Option<Value> {
    let name = params
        .pointer("/client/name")
        .or_else(|| params.get("client").filter(|c| c.is_string()))
        .or_else(|| params.pointer("/core/name"))
        .and_then(Value::as_str)?;
    let mut c = json!({"name": clip(name, 64)});
    if let Some(v) = params.pointer("/client/version").and_then(Value::as_str) {
        c["version"] = json!(clip(v, 32));
    }
    Some(c)
}

/// What a request looks like without what it says: its parameter names,
/// and for a run argv[0]'s last component and the cwd's; for a list its
/// `all` flag and the label names it filters on. `None` without params.
pub fn shape(method: &str, params: &Value) -> Option<Value> {
    let p = params.as_object().filter(|p| !p.is_empty())?;
    let mut keys: Vec<String> = p.keys().take(16).map(|k| clip(k, 32)).collect();
    keys.sort();
    let mut out = json!({"keys": keys});
    match method {
        "terminal.run" => {
            if let Some(a0) = p.get("argv").and_then(|a| a.get(0)).and_then(Value::as_str) {
                out["argv0"] = json!(clip(base(a0), 64));
            }
            if let Some(t) = p.get("template").and_then(Value::as_str) {
                out["template"] = json!(clip(t, 64));
            }
            if let Some(cwd) = p.get("cwd").and_then(Value::as_str) {
                out["cwd"] = json!(clip(base(cwd), 64));
            }
        }
        "terminal.list" | "events.subscribe" => {
            if let Some(all) = p.get("all").and_then(Value::as_bool) {
                out["all"] = json!(all);
            }
            if let Some(l) = p.get("labels").and_then(Value::as_object) {
                let mut names: Vec<String> = l.keys().take(16).map(|k| clip(k, 32)).collect();
                names.sort();
                out["labels"] = json!(names);
            }
        }
        _ => {}
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shapes_never_carry_values() {
        let s = shape(
            "terminal.run",
            &json!({"argv": ["/usr/bin/claude", "--secret-prompt", "x"], "cwd": "/home/u/proj/app",
                    "env": {"TOKEN": "s3cret"}, "labels": {"k": "hidden"}}),
        )
        .unwrap();
        assert_eq!(
            s,
            json!({"keys": ["argv", "cwd", "env", "labels"], "argv0": "claude", "cwd": "app"})
        );
        let text = s.to_string();
        assert!(
            !text.contains("s3cret") && !text.contains("secret-prompt") && !text.contains("hidden")
        );
        let s = shape(
            "terminal.list",
            &json!({"all": false, "labels": {"where": "x"}}),
        )
        .unwrap();
        assert_eq!(
            s,
            json!({"keys": ["all", "labels"], "all": false, "labels": ["where"]})
        );
        assert_eq!(shape("terminal.list", &json!({})), None);
    }

    #[test]
    fn clients_name_themselves() {
        assert_eq!(
            client_of_hello(&json!({"client": {"name": "herdr-bridge", "version": "0.1.0"}})),
            Some(json!({"name": "herdr-bridge", "version": "0.1.0"}))
        );
        assert_eq!(
            client_of_hello(&json!({"core": {"id": "x", "name": "laptop"}, "calls_you": "k3s"})),
            Some(json!({"name": "laptop"}))
        );
        assert_eq!(client_of_hello(&json!({"generation": 1})), None);
        let long = "a\u{7}".repeat(100);
        let c = client_of_hello(&json!({"client": long})).unwrap();
        assert_eq!(c["name"].as_str().unwrap().len(), 64);
    }
}
