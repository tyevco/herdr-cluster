//! `herdr-bridge doctor`: one-shot check of the path to the cluster. Connects,
//! says `hello`, asks `cluster.whoami` (who the cluster takes you for, your
//! pods' account health, drain state and heartbeat age), times a few calls
//! the cluster answers itself, and asks the local `tailscale` whether the
//! tailnet path to the cluster is direct or relayed (DERP). It runs nothing:
//! it takes no session slot.

use std::io;
use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};

/// How long each step may take.
const STEP: Duration = Duration::from_secs(10);
/// Calls timed for the latency figure.
const PINGS: usize = 5;

/// One checked step: `ok` (fine), `warn` (works, but look at it), `fail`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Check {
    pub name: &'static str,
    pub level: Level,
    pub detail: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Level {
    Ok,
    Warn,
    Fail,
}

impl Level {
    pub fn as_str(self) -> &'static str {
        match self {
            Level::Ok => "ok",
            Level::Warn => "warn",
            Level::Fail => "FAIL",
        }
    }
}

/// What the doctor found.
#[derive(Debug, Clone, Default)]
pub struct Report {
    pub checks: Vec<Check>,
    /// `cluster.whoami`'s answer (or `cluster.status`'s, from an older
    /// cluster).
    pub whoami: Option<Value>,
}

impl Report {
    fn push(&mut self, name: &'static str, level: Level, detail: impl Into<String>) {
        self.checks.push(Check {
            name,
            level,
            detail: detail.into(),
        });
    }

    /// Whether anything failed outright.
    pub fn failed(&self) -> bool {
        self.checks.iter().any(|c| c.level == Level::Fail)
    }

    /// The report as text, one line per check.
    pub fn render(&self, addr: &str) -> String {
        let mut out = format!("herdr-bridge doctor: {addr}\n");
        for c in &self.checks {
            out.push_str(&format!(
                "  {:<4}  {:<12}  {}\n",
                c.level.as_str(),
                c.name,
                c.detail
            ));
        }
        out.push_str("  (this check runs nothing: no session slot used)\n");
        out
    }
}

fn ms(d: Duration) -> String {
    format!("{:.1} ms", d.as_secs_f64() * 1000.0)
}

/// A line-mode JSON-RPC client over whatever the bridge connected.
struct Rpc<S> {
    io: BufReader<S>,
    next: u64,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Rpc<S> {
    async fn call(&mut self, method: &str, params: Value) -> io::Result<Value> {
        self.next += 1;
        let id = self.next;
        let req = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        let mut line = serde_json::to_vec(&req).map_err(io::Error::other)?;
        line.push(b'\n');
        self.io.get_mut().write_all(&line).await?;
        self.io.get_mut().flush().await?;
        let read = async {
            loop {
                let mut buf = String::new();
                if self.io.read_line(&mut buf).await? == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "the cluster closed the connection",
                    ));
                }
                let v: Value = serde_json::from_str(buf.trim())
                    .map_err(|e| io::Error::other(format!("bad answer: {e}")))?;
                if v.get("id").and_then(Value::as_u64) == Some(id) {
                    return Ok(v);
                }
            }
        };
        tokio::time::timeout(STEP, read)
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, format!("{method}: no answer")))?
    }
}

/// One call on the cluster, as `herdr-bridge call` makes it: connect (tcp,
/// or a unix socket path), authenticate with `token_file` if given, say
/// hello, then `method` with `params`. The answer's `result`, or its error
/// as an `Err` naming the kind.
pub async fn call(
    addr: &str,
    token_file: Option<&Path>,
    method: &str,
    params: Value,
) -> io::Result<Value> {
    #[cfg(unix)]
    if addr.starts_with('/') {
        let s = tokio::time::timeout(STEP, tokio::net::UnixStream::connect(addr))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connect timed out"))??;
        return call_on(s, token_file, method, params).await;
    }
    let s = tokio::time::timeout(STEP, tokio::net::TcpStream::connect(addr))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connect timed out"))??;
    let _ = s.set_nodelay(true);
    call_on(s, token_file, method, params).await
}

async fn call_on<S>(
    mut s: S,
    token_file: Option<&Path>,
    method: &str,
    params: Value,
) -> io::Result<Value>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if let Some(f) = token_file {
        crate::authenticate(&mut s, f).await?;
    }
    let mut c = Rpc {
        io: BufReader::new(s),
        next: 0,
    };
    let hello = json!({"generation": 1,
        "client": {"name": "herdr-bridge", "version": env!("CARGO_PKG_VERSION")}});
    let h = c.call("hello", hello).await?;
    if let Some(e) = error_text(&h) {
        return Err(io::Error::other(format!("hello: {e}")));
    }
    let v = c.call(method, params).await?;
    match error_text(&v) {
        Some(e) => Err(io::Error::other(e)),
        None => Ok(v.get("result").cloned().unwrap_or(Value::Null)),
    }
}

fn error_text(v: &Value) -> Option<String> {
    let e = v.get("error")?;
    let kind = e
        .pointer("/data/kind")
        .and_then(Value::as_str)
        .unwrap_or("error");
    let msg = e.get("message").and_then(Value::as_str).unwrap_or("");
    Some(format!("{kind}: {msg}"))
}

/// Check `addr` (as [`crate::run_with`] takes it). `tailscale`: also ask the
/// local tailscale CLI about the path (skipped for unix sockets).
pub async fn doctor(addr: &str, token_file: Option<&Path>, tailscale: bool) -> Report {
    let mut r = Report::default();
    #[cfg(unix)]
    if addr.starts_with('/') {
        let t = Instant::now();
        match tokio::time::timeout(STEP, tokio::net::UnixStream::connect(addr)).await {
            Ok(Ok(s)) => {
                r.push(
                    "connect",
                    Level::Ok,
                    format!("{} (unix socket)", ms(t.elapsed())),
                );
                talk(&mut r, s, token_file).await;
            }
            Ok(Err(e)) => r.push("connect", Level::Fail, e.to_string()),
            Err(_) => r.push("connect", Level::Fail, "timed out"),
        }
        return r;
    }
    let t = Instant::now();
    match tokio::time::timeout(STEP, tokio::net::TcpStream::connect(addr)).await {
        Ok(Ok(s)) => {
            let _ = s.set_nodelay(true);
            let peer = s.peer_addr().map(|a| a.to_string()).unwrap_or_default();
            r.push(
                "connect",
                Level::Ok,
                format!("{} (tcp {peer})", ms(t.elapsed())),
            );
            talk(&mut r, s, token_file).await;
        }
        Ok(Err(e)) => r.push("connect", Level::Fail, e.to_string()),
        Err(_) => r.push("connect", Level::Fail, "timed out"),
    }
    if tailscale {
        let host = host_of(addr);
        let (level, detail) = tailnet_path(&host).await;
        r.push("tailnet path", level, detail);
    }
    r
}

async fn talk<S>(r: &mut Report, mut s: S, token_file: Option<&Path>)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if let Some(f) = token_file {
        let t = Instant::now();
        match crate::authenticate(&mut s, f).await {
            Ok(_) => r.push("authenticate", Level::Ok, ms(t.elapsed())),
            Err(e) => {
                r.push("authenticate", Level::Fail, e.to_string());
                return;
            }
        }
    }
    let mut c = Rpc {
        io: BufReader::new(s),
        next: 0,
    };
    let t = Instant::now();
    let hello = json!({"generation": 1,
        "client": {"name": "herdr-bridge", "version": env!("CARGO_PKG_VERSION")}});
    match c.call("hello", hello).await {
        Ok(v) if v.get("error").is_none() => {
            let res = &v["result"];
            r.push(
                "hello",
                Level::Ok,
                format!(
                    "{}  cluster {}, core {}",
                    ms(t.elapsed()),
                    res.pointer("/core/name")
                        .and_then(Value::as_str)
                        .unwrap_or("?"),
                    res.get("version").and_then(Value::as_str).unwrap_or("?"),
                ),
            );
        }
        Ok(v) => {
            r.push("hello", Level::Fail, error_text(&v).unwrap_or_default());
            return;
        }
        Err(e) => {
            r.push("hello", Level::Fail, e.to_string());
            return;
        }
    }
    identity(r, &mut c).await;
    let mut times = Vec::new();
    for _ in 0..PINGS {
        let t = Instant::now();
        match c.call("server.status", json!({})).await {
            Ok(v) if v.get("error").is_none() => times.push(t.elapsed()),
            Ok(v) => {
                r.push("latency", Level::Warn, error_text(&v).unwrap_or_default());
                return;
            }
            Err(e) => {
                r.push("latency", Level::Warn, e.to_string());
                return;
            }
        }
    }
    times.sort();
    r.push(
        "latency",
        Level::Ok,
        format!(
            "p50 {} (min {}, {PINGS} calls answered by the cluster itself)",
            ms(times[times.len() / 2]),
            ms(times[0])
        ),
    );
}

async fn identity<S: AsyncRead + AsyncWrite + Unpin>(r: &mut Report, c: &mut Rpc<S>) {
    let v = match c.call("cluster.whoami", json!({})).await {
        Ok(v) => v,
        Err(e) => {
            r.push("identity", Level::Fail, e.to_string());
            return;
        }
    };
    if v.pointer("/error/data/kind").and_then(Value::as_str) == Some("unknown_method") {
        // An older cluster: its status has the person's own view.
        match c.call("cluster.status", json!({})).await {
            Ok(s) if s.get("error").is_none() => {
                let you = &s["result"]["you"];
                r.push(
                    "identity",
                    Level::Warn,
                    format!(
                        "{} ({}) - this cluster predates cluster.whoami: no pod details",
                        you.get("login")
                            .and_then(Value::as_str)
                            .unwrap_or("operator"),
                        you.get("role").and_then(Value::as_str).unwrap_or("admin"),
                    ),
                );
                r.whoami = Some(s["result"].clone());
            }
            Ok(s) => r.push("identity", Level::Fail, error_text(&s).unwrap_or_default()),
            Err(e) => r.push("identity", Level::Fail, e.to_string()),
        }
        return;
    }
    if let Some(e) = error_text(&v) {
        r.push("identity", Level::Fail, e);
        return;
    }
    let w = v["result"].clone();
    let you = &w["you"];
    let s = |k: &str| you.get(k).and_then(Value::as_str);
    let who = match s("kind") {
        Some("person") => format!(
            "{} ({}, {}) from node {}",
            s("login").unwrap_or("?"),
            s("display_name").unwrap_or(""),
            s("role").unwrap_or("?"),
            s("node").unwrap_or("?"),
        ),
        Some("workload") => format!("workload {}", s("login").unwrap_or("?")),
        Some("pod") => format!("in-pod client on {}", s("pod").unwrap_or("?")),
        _ => "operator (admin)".to_string(),
    };
    r.push("identity", Level::Ok, who);
    let pods = w["pods"].as_array().cloned().unwrap_or_default();
    if pods.is_empty() {
        let note = if s("kind") == Some("person") {
            "none connected (your worker starts with your first run)"
        } else {
            "none connected"
        };
        r.push("pods", Level::Ok, note);
    }
    for p in pods {
        let healthy = p["account_healthy"].as_bool().unwrap_or(true);
        let drain = p["drain"].as_str().unwrap_or("active");
        let age = p["heartbeat_age_ms"].as_u64();
        let stale = age.map_or(true, |a| a > 5_000);
        let level = if healthy && drain == "active" && !stale {
            Level::Ok
        } else {
            Level::Warn
        };
        r.push(
            "pod",
            level,
            format!(
                "{}: account {}, {}, heartbeat {}, {} live",
                p["pod"].as_str().unwrap_or("?"),
                if healthy {
                    "healthy"
                } else {
                    "WAITING (no healthy Claude account)"
                },
                if drain == "active" {
                    "active".to_string()
                } else {
                    format!("draining ({drain})")
                },
                age.map_or("never".to_string(), |a| format!(
                    "{:.1} s ago",
                    a as f64 / 1000.0
                )),
                p["live_sessions"].as_u64().unwrap_or(0),
            ),
        );
    }
    // Toolchain variants (`hc run --label herdr.dev/variant=<name>`).
    if let Some(vs) = w["variants"].as_array().filter(|v| !v.is_empty()) {
        let list: Vec<String> = vs
            .iter()
            .map(|v| {
                format!(
                    "{} ({})",
                    v["variant"].as_str().unwrap_or("?"),
                    v["state"].as_str().unwrap_or("?")
                )
            })
            .collect();
        r.push("variants", Level::Ok, list.join(", "));
    }
    if let (Some(run), Some(max)) = (
        w.pointer("/sessions/running").and_then(Value::as_u64),
        w["max_sessions"].as_u64(),
    ) {
        r.push(
            "sessions",
            Level::Ok,
            format!("{run} running of {max} allowed"),
        );
    }
    if w.pointer("/admission/open").and_then(Value::as_bool) == Some(false) {
        r.push(
            "admission",
            Level::Warn,
            "closed by an admin: new runs are refused",
        );
    }
    r.whoami = Some(w);
}

/// The host part of `host:port` (`[v6]:port` too).
pub fn host_of(addr: &str) -> String {
    if let Some(rest) = addr.strip_prefix('[') {
        return rest.split(']').next().unwrap_or(rest).to_string();
    }
    match addr.rsplit_once(':') {
        Some((h, _)) => h.to_string(),
        None => addr.to_string(),
    }
}

/// What `tailscale ping` says about the path to `host`.
pub async fn tailnet_path(host: &str) -> (Level, String) {
    let host = host.to_string();
    let out = tokio::task::spawn_blocking(move || {
        std::process::Command::new("tailscale")
            .args(["ping", "-c", "1", "--timeout", "3s", &host])
            .output()
    })
    .await;
    match out {
        Ok(Ok(o)) => {
            let text = format!(
                "{}{}",
                String::from_utf8_lossy(&o.stdout),
                String::from_utf8_lossy(&o.stderr)
            );
            parse_ping(&text)
        }
        Ok(Err(e)) if e.kind() == io::ErrorKind::NotFound => {
            (Level::Ok, "tailscale CLI not found: not checked".into())
        }
        Ok(Err(e)) => (Level::Warn, format!("tailscale ping: {e}")),
        Err(e) => (Level::Warn, format!("tailscale ping: {e}")),
    }
}

/// `pong from host (100.x) via 192.168.1.5:41641 in 3ms` is direct;
/// `via DERP(sfo) in 40ms` is relayed.
pub fn parse_ping(text: &str) -> (Level, String) {
    let Some(line) = text.lines().rev().find(|l| l.contains(" via ")) else {
        let last = text.lines().last().unwrap_or("").trim();
        return (Level::Warn, format!("not checked: {last}"));
    };
    let via = line.split(" via ").nth(1).unwrap_or("").trim();
    let (path, time) = match via.split_once(" in ") {
        Some((p, t)) => (p.trim(), t.trim()),
        None => (via, ""),
    };
    if path.starts_with("DERP") {
        (
            Level::Warn,
            format!("relayed via {path} ({time}): slower than a direct path; check UDP/NAT"),
        )
    } else {
        (Level::Ok, format!("direct ({path}), {time}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ping_paths() {
        let (l, d) = parse_ping("pong from k3s (100.64.0.3) via 192.168.1.5:41641 in 3ms\n");
        assert_eq!(l, Level::Ok);
        assert!(d.starts_with("direct (192.168.1.5:41641)"), "{d}");
        let (l, d) = parse_ping("pong from k3s (100.64.0.3) via DERP(sfo) in 41ms\n");
        assert_eq!(l, Level::Warn);
        assert!(d.contains("DERP(sfo)"), "{d}");
        let (l, _) = parse_ping("no matching peer\n");
        assert_eq!(l, Level::Warn);
    }

    #[test]
    fn hosts() {
        assert_eq!(host_of("k3s.example.ts.net:9478"), "k3s.example.ts.net");
        assert_eq!(host_of("[fd7a::1]:9478"), "fd7a::1");
        assert_eq!(host_of("k3s"), "k3s");
    }
}
