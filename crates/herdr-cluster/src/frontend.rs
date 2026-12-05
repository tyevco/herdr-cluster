//! Client-facing herdr-core endpoint.
//!
//! Speaks herdr-core's protocol (line mode, then framed after `hello`) and
//! routes every method to the right worker:
//!
//! * `terminal.list`: fans out to every pod, prefixes addresses with `pod/`,
//!   and adds orphaned sessions from the WAL.
//! * `terminal.run`: placement via `on:` or the scheduler and admission queue.
//! * Address methods: `pod/t7` is split, forwarded as `t7`, and the answer is re-qualified.
//! * `terminal.attach`: a framed upstream per attach; channel ids are rewritten
//!   both ways and payloads are copied untouched.
//! * `events.subscribe`: per-pod subscriptions merged with one sequence counter.
//! * Extensions: `cluster.status`, `cluster.resume`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use herdr_proto::coreclient::{into_result, LineClient, RpcError};
use herdr_proto::hcwire::{
    self, classify, error_response, localize_params, notification, qualify_addresses,
    qualify_for_machine, response, split_address, Frame, FrameCodec, LineCodec, Rpc, KIND_CLOSE,
    KIND_DATA, RPC_CHANNEL,
};
use herdr_proto::{MuxStream, RemoteSession};
use serde_json::{json, Map, Value};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc;
use tokio_util::codec::{Framed, FramedParts};

use crate::scheduler::RunRequest;
use crate::store::{PersistedSession, SessionState};
use crate::{agents, upstream, Shared};

/// hc methods plus the cluster's extensions, advertised in `hello`.
pub const METHODS: &[&str] = &[
    "hello",
    "server.status",
    "server.stop",
    "server.restart",
    "terminal.run",
    "templates.list",
    "terminal.list",
    "terminal.get",
    "terminal.kill",
    "terminal.rm",
    "terminal.keep",
    "terminal.label",
    "terminal.read",
    "terminal.attach",
    "terminal.send",
    "terminal.wait",
    "terminal.keys",
    "terminal.interrupt",
    "terminal.put",
    "terminal.put_begin",
    "terminal.put_chunk",
    "terminal.put_finish",
    "terminal.put_abort",
    "machine.exec",
    "file.read",
    "file.write",
    "file.edit",
    "doc.get",
    "doc.set",
    "events.subscribe",
    "machine.add",
    "machine.list",
    "machine.connect",
    "machine.rename",
    "machine.rm",
    "rpc.discover",
    "cluster.status",
    "cluster.resume",
];

/// What hc 0.1.23 announces. Used until a worker's own `hello` has been seen
/// (then its list is passed through, see `Shared::core_features`): a client
/// treats a missing feature as an older core. Without `shell` it refuses to
/// start a terminal with the machine's own shell ("k3s's hc is older").
pub const FEATURES: &[&str] = &[
    "framed",
    "attach",
    "events",
    "status",
    "shell",
    "resize_notifications",
    "automatic_input",
    "restart_environment",
    "put_chunks",
];

/// Methods whose `terminal` param names the target.
const ADDRESS_METHODS: &[&str] = &[
    "terminal.get",
    "terminal.kill",
    "terminal.rm",
    "terminal.keep",
    "terminal.label",
    "terminal.read",
    "terminal.send",
    "terminal.wait",
    "terminal.keys",
    "terminal.interrupt",
    "terminal.put",
];

enum Out {
    /// A JSON-RPC message (line, or a DATA frame on channel 0).
    Rpc(Value),
    /// A raw frame (framed mode only).
    Frame(Frame),
    /// A subscription notification: inline in line mode, JSON line on `channel` when framed.
    Event { channel: Option<u32>, msg: Value },
}

/// Aborts its tasks when dropped.
struct Tasks(Vec<tokio::task::JoinHandle<()>>);
impl Drop for Tasks {
    fn drop(&mut self) {
        for t in &self.0 {
            t.abort();
        }
    }
}

enum Route {
    Attach(mpsc::Sender<Frame>),
    Events(#[allow(dead_code)] Tasks),
}

struct Conn {
    shared: Arc<Shared>,
    out: mpsc::Sender<Out>,
    framed: AtomicBool,
    next_channel: AtomicU32,
    routes: Mutex<HashMap<u32, Route>>,
    line_subs: Mutex<Vec<Tasks>>,
    /// `transfer` id -> pod, for chunked puts.
    transfers: Mutex<HashMap<String, String>>,
    /// One persistent upstream per pod for connection-bound state (chunked puts).
    sticky: tokio::sync::Mutex<HashMap<String, LineClient<MuxStream>>>,
    /// What a dialing core calls us (`hello.calls_you`, e.g. `k3s`). hc does not
    /// re-prefix addresses that already hold a `/`, so we add `k3s/` ourselves
    /// and strip it from what comes in.
    calls_you: Mutex<Option<String>>,
    /// Requests being handled; a client that half-closes still gets its answers.
    inflight: AtomicU32,
    /// The worker an in-pod `hc` client runs on (a `ClientRpc` stream). Its bare
    /// references mean that pod's terminals, and its runs stay there while it
    /// has room.
    origin: Option<Origin>,
}

/// Where an in-pod `hc` client runs.
#[derive(Debug, Clone)]
pub struct Origin {
    pub pod: String,
    /// The pod-local terminal it runs in (`t3`), when the agent found it.
    pub caller_terminal: Option<String>,
}

impl Conn {
    fn alloc_channel(&self) -> u32 {
        self.next_channel.fetch_add(1, Ordering::SeqCst)
    }
    fn calls_you(&self) -> Option<String> {
        self.calls_you.lock().expect("calls_you").clone()
    }
    fn note_hello(&self, params: &Value) {
        if let Some(name) = params.get("calls_you").and_then(Value::as_str) {
            if !name.is_empty() && !name.contains('/') {
                *self.calls_you.lock().expect("calls_you") = Some(name.to_string());
            }
        }
    }
    /// Addresses as the client should see them.
    fn outward(&self, v: &mut Value) {
        if let Some(cy) = self.calls_you() {
            qualify_for_machine(v, &cy);
        }
    }
    fn clear(&self) {
        self.routes.lock().expect("routes").clear();
        self.line_subs.lock().expect("subs").clear();
    }
}

enum Reply {
    Ok(Value),
    /// A full response object from upstream (its `id` is replaced).
    Raw(Value),
    /// An error object `{code, message, data}`.
    Err(Value),
    /// The handler already queued its response.
    Sent,
}

fn err(kind: &str, msg: impl Into<String>) -> Reply {
    Reply::Err(json!({"code": -32000, "message": msg.into(), "data": {"kind": kind}}))
}

fn rpc_err(e: RpcError) -> Reply {
    match e {
        RpcError::Remote { error, .. } if !error.is_null() => Reply::Err(error),
        e => err(e.kind(), e.to_string()),
    }
}

// ---------------------------------------------------------------------------
// Connection loop

pub async fn serve_conn<S>(io: S, shared: Arc<Shared>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    serve_conn_from(io, shared, None).await
}

/// Serve one client; `origin` names the worker it runs on, if any.
pub async fn serve_conn_from<S>(io: S, shared: Arc<Shared>, origin: Option<Origin>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (out_tx, mut out_rx) = mpsc::channel::<Out>(256);
    let conn = Arc::new(Conn {
        shared,
        out: out_tx,
        framed: AtomicBool::new(false),
        next_channel: AtomicU32::new(1),
        routes: Mutex::new(HashMap::new()),
        line_subs: Mutex::new(Vec::new()),
        transfers: Mutex::new(HashMap::new()),
        sticky: tokio::sync::Mutex::new(HashMap::new()),
        calls_you: Mutex::new(None),
        inflight: AtomicU32::new(0),
        origin,
    });

    let mut line = Framed::new(io, LineCodec::default());
    let framed = loop {
        tokio::select! {
            msg = line.next() => {
                let Some(Ok(bytes)) = msg else {
                    // EOF: deliver answers still being computed, then close.
                    while conn.inflight.load(Ordering::SeqCst) > 0 || !out_rx.is_empty() {
                        match tokio::time::timeout(Duration::from_secs(120), out_rx.recv()).await {
                            Ok(Some(Out::Rpc(v))) => { if line.send(v).await.is_err() { break } }
                            Ok(Some(_)) => {}
                            _ => break,
                        }
                    }
                    conn.clear();
                    return;
                };
                let Ok(v) = serde_json::from_slice::<Value>(&bytes) else {
                    let _ = line.send(error_response(Value::Null, "parse", "invalid JSON")).await;
                    continue;
                };
                match classify(v) {
                    Some(Rpc::Request { id, method, params }) if method == "hello" => {
                        conn.note_hello(&params);
                        let to_framed = params.get("framed").and_then(Value::as_bool).unwrap_or(false);
                        let r = hello_result(&conn.shared, to_framed);
                        if line.send(response(id, r)).await.is_err() { conn.clear(); return }
                        if to_framed {
                            let parts = line.into_parts();
                            let mut fp = FramedParts::new::<Frame>(parts.io, FrameCodec);
                            fp.read_buf = parts.read_buf;
                            fp.write_buf = parts.write_buf;
                            break Framed::from_parts(fp);
                        }
                    }
                    Some(Rpc::Request { id, method, params }) => spawn_dispatch(&conn, id, method, params),
                    _ => {}
                }
            }
            Some(out) = out_rx.recv() => {
                let v = match out { Out::Rpc(v) | Out::Event { msg: v, .. } => v, Out::Frame(_) => continue };
                if line.send(v).await.is_err() { conn.clear(); return }
            }
        }
    };

    conn.framed.store(true, Ordering::SeqCst);
    framed_loop(framed, conn.clone(), out_rx).await;
    conn.clear();
}

async fn framed_loop<S>(
    mut io: Framed<S, FrameCodec>,
    conn: Arc<Conn>,
    mut out_rx: mpsc::Receiver<Out>,
) where
    S: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        tokio::select! {
            f = io.next() => {
                let Some(Ok(f)) = f else { return };
                if f.channel == RPC_CHANNEL {
                    if f.kind != KIND_DATA { continue }
                    let Ok(v) = serde_json::from_slice::<Value>(&f.payload) else { continue };
                    match classify(v) {
                        Some(Rpc::Request { id, method, params }) if method == "hello" => {
                            conn.note_hello(&params);
                            let r = hello_result(&conn.shared, true);
                            if io.send(Frame::rpc(&response(id, r))).await.is_err() { return }
                        }
                        Some(Rpc::Request { id, method, params }) => spawn_dispatch(&conn, id, method, params),
                        _ => {}
                    }
                    continue;
                }
                // A stream channel: attach input, or control of a subscription.
                enum Target { Attach(mpsc::Sender<Frame>), Events, Unknown }
                let target = match conn.routes.lock().expect("routes").get(&f.channel) {
                    Some(Route::Attach(tx)) => Target::Attach(tx.clone()),
                    Some(Route::Events(_)) => Target::Events,
                    None => Target::Unknown,
                };
                match target {
                    Target::Attach(tx) => { let _ = tx.send(f).await; }
                    Target::Events | Target::Unknown if f.kind == KIND_CLOSE => {
                        let removed = conn.routes.lock().expect("routes").remove(&f.channel);
                        drop(removed);
                        if io.send(Frame::close(f.channel)).await.is_err() { return }
                    }
                    // CREDIT for event channels: we do not throttle on it.
                    _ => {}
                }
            }
            Some(out) = out_rx.recv() => {
                let frame = match out {
                    Out::Rpc(v) => Frame::rpc(&v),
                    Out::Frame(f) => f,
                    Out::Event { channel: Some(ch), msg } => {
                        let mut b = serde_json::to_vec(&msg).expect("json");
                        b.push(b'\n');
                        Frame::data(ch, b)
                    }
                    Out::Event { channel: None, msg } => Frame::rpc(&msg),
                };
                if io.send(frame).await.is_err() { return }
            }
        }
    }
}

fn spawn_dispatch(conn: &Arc<Conn>, id: Value, method: String, mut params: Value) {
    let conn = conn.clone();
    conn.inflight.fetch_add(1, Ordering::SeqCst);
    tokio::spawn(async move {
        struct Done<'a>(&'a AtomicU32);
        impl Drop for Done<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        // Decrements when the task ends, after the answer is queued.
        let _done = Done(&conn.inflight);
        if let Some(cy) = conn.calls_you() {
            localize_params(&mut params, &cy);
            let prefix = format!("{cy}/");
            if let Some(Value::String(on)) = params.get_mut("on") {
                if let Some(rest) = on.strip_prefix(&prefix) {
                    *on = rest.to_string();
                }
            }
        }
        if let Some(origin) = &conn.origin {
            from_pod(&conn.shared, origin, &mut params).await;
        }
        let reply = dispatch(&conn, &id, &method, params).await;
        let msg = match reply {
            Reply::Ok(mut r) => {
                conn.outward(&mut r);
                response(id, r)
            }
            Reply::Raw(mut raw) => {
                if let Some(r) = raw.get_mut("result") {
                    conn.outward(r);
                }
                raw["id"] = id;
                raw
            }
            Reply::Err(e) => json!({"jsonrpc": "2.0", "id": id, "error": e}),
            Reply::Sent => return,
        };
        let _ = conn.out.send(Out::Rpc(msg)).await;
    });
}

pub fn hello_result(shared: &Shared, framed: bool) -> Value {
    json!({
        "core": {"id": shared.core_id, "name": shared.cfg.name},
        "features": shared.core_features(),
        "framed": framed,
        "generation": 1,
        "keeps_running_after_logout": null,
        "logout_linger_user": null,
        "methods": METHODS,
        "version": shared.core_version(),
    })
}

async fn dispatch(conn: &Arc<Conn>, id: &Value, method: &str, params: Value) -> Reply {
    let shared = &conn.shared;
    match method {
        "server.status" => Reply::Ok(server_status(shared)),
        "server.stop" | "server.restart" | "machine.add" | "machine.connect" | "machine.rename"
        | "machine.rm" => err(
            "refused",
            format!("{method} is managed by herdr-cluster, not through the API"),
        ),
        "machine.list" => Reply::Ok(machine_list(shared)),
        "templates.list" | "rpc.discover" => any_pod(shared, method, params).await,
        "terminal.list" => terminal_list(shared, params).await,
        "terminal.run" => {
            terminal_run(shared, params, conn.origin.as_ref().map(|o| o.pod.as_str())).await
        }
        "terminal.attach" => attach(conn, id, params).await,
        "events.subscribe" => subscribe(conn, id, params).await,
        "terminal.put_begin" => put_begin(conn, params).await,
        "terminal.put_chunk" | "terminal.put_finish" | "terminal.put_abort" => {
            put_piece(conn, method, params).await
        }
        "machine.exec" | "file.read" | "file.write" | "file.edit" => {
            on_pod(shared, method, params, false).await
        }
        "doc.get" | "doc.set" => on_pod(shared, method, params, true).await,
        "cluster.status" => Reply::Ok(cluster_status(shared)),
        "cluster.resume" => resume(shared, params).await,
        m if ADDRESS_METHODS.contains(&m) => address_call(shared, m, params).await,
        _ => Reply::Err(
            json!({"code": -32601, "message": format!("unknown method {method}"), "data": {"kind": "unknown_method"}}),
        ),
    }
}

// ---------------------------------------------------------------------------
// Routing helpers

/// Forward to `pod` and qualify the answer.
async fn forward(shared: &Shared, pod: &str, method: &str, mut params: Value) -> Reply {
    localize_params(&mut params, pod);
    drop_foreign_caller(shared, &mut params, pod);
    match upstream::call_raw(shared, pod, method, params).await {
        Ok(mut raw) => {
            if let Some(r) = raw.get_mut("result") {
                qualify_addresses(r, pod);
            }
            Reply::Raw(raw)
        }
        Err(e) => rpc_err(e),
    }
}

/// Rewrites what an in-pod `hc` sends so the cluster's routing can read it.
///
/// hc names its caller by process id (`caller: "ppid:N"`), which the origin
/// core would not honour on a forwarded connection; it becomes the terminal
/// the agent found for the client. Callers, parents and `children_of` are
/// qualified with the origin pod, so they reach its core and
/// [`drop_foreign_caller`] leaves them out anywhere else. A bare terminal
/// reference (`t3`, or a name) means the origin pod's terminal when that pod
/// has one; otherwise it is left for the usual cluster-wide lookup.
async fn from_pod(shared: &Shared, origin: &Origin, params: &mut Value) {
    let Some(obj) = params.as_object_mut() else {
        return;
    };
    if let Some(Value::String(c)) = obj.get_mut("caller") {
        if c.starts_with("ppid:") {
            match &origin.caller_terminal {
                Some(t) => *c = t.clone(),
                None => {
                    obj.remove("caller");
                }
            }
        }
    }
    let origin = origin.pod.as_str();
    for key in ["caller", "parent", "children_of"] {
        if let Some(Value::String(v)) = obj.get_mut(key) {
            if !v.is_empty() && !v.contains('/') {
                *v = hcwire::qualify(origin, v);
            }
        }
    }
    let bare = match obj.get("terminal") {
        Some(Value::String(t)) if !t.is_empty() && !t.contains('/') => t.clone(),
        _ => return,
    };
    let found = tokio::time::timeout(
        shared.cfg.ls_timeout,
        upstream::call(shared, origin, "terminal.get", json!({"terminal": bare})),
    )
    .await;
    if matches!(found, Ok(Ok(_))) {
        obj.insert(
            "terminal".into(),
            Value::String(hcwire::qualify(origin, &bare)),
        );
    }
}

/// A caller (or named parent) in another pod cannot be a parent here; leave
/// it out. A run that spilled off its pod starts without a parent, so it does
/// not end with the caller's program.
fn drop_foreign_caller(shared: &Shared, params: &mut Value, pod: &str) {
    for key in ["caller", "parent"] {
        if let Some(Value::String(c)) = params.get(key) {
            if let Some((p, _)) = split_address(c) {
                if p != pod && shared.registry.contains(p) {
                    params.as_object_mut().expect("object").remove(key);
                }
            }
        }
    }
}

/// Resolve a terminal reference to `(pod, local address)`.
async fn resolve(shared: &Shared, addr: &str) -> Result<(String, String), Reply> {
    if let Some((pod, local)) = split_address(addr) {
        if shared.registry.contains(pod) {
            return Ok((pod.to_string(), local.to_string()));
        }
        if shared.store.get(addr).ok().flatten().is_some()
            || !shared.store.list_pod(pod).unwrap_or_default().is_empty()
        {
            return Err(err(
                "unavailable",
                format!("worker {pod} is offline; its sessions are orphaned (cluster.resume recovers them)"),
            ));
        }
        return Err(err("machine_unknown", format!("no worker named {pod}")));
    }
    if let Ok(Some(s)) = shared.store.find_by_name(addr) {
        if shared.registry.contains(&s.pod_name) {
            let local = s
                .session_id
                .split_once('/')
                .map(|x| x.1.to_string())
                .unwrap_or(s.session_id.clone());
            return Ok((s.pod_name, local));
        }
    }
    // Ask every pod.
    let pods = shared.registry.pod_names();
    let lookups = pods.iter().map(|p| async move {
        let r = tokio::time::timeout(
            shared.cfg.ls_timeout,
            upstream::call(shared, p, "terminal.get", json!({"terminal": addr})),
        )
        .await;
        match r {
            Ok(Ok(t)) => t
                .get("address")
                .and_then(Value::as_str)
                .map(|a| (p.clone(), a.to_string())),
            _ => None,
        }
    });
    match futures::future::join_all(lookups)
        .await
        .into_iter()
        .flatten()
        .next()
    {
        Some(found) => Ok(found),
        None => Err(err(
            "not_found",
            format!("no terminal {addr} on any worker"),
        )),
    }
}

async fn address_call(shared: &Shared, method: &str, mut params: Value) -> Reply {
    let target = params
        .get("terminal")
        .and_then(Value::as_str)
        .map(String::from)
        .or_else(|| {
            // `terminal.wait` without a terminal means the caller's own children.
            params
                .get("caller")
                .and_then(Value::as_str)
                .map(String::from)
        });
    let Some(target) = target else {
        return err("usage", "name a terminal as pod/tN");
    };
    let (pod, local) = match resolve(shared, &target).await {
        Ok(x) => x,
        Err(r) => return r,
    };
    if params.get("terminal").is_some() {
        params["terminal"] = Value::String(local.clone());
    }
    let reply = forward(shared, &pod, method, params).await;
    if method == "terminal.rm" {
        if let Reply::Raw(raw) = &reply {
            if raw.get("error").is_none() {
                let _ = shared.store.remove(&hcwire::qualify(&pod, &local));
            }
        }
    }
    reply
}

async fn any_pod(shared: &Shared, method: &str, params: Value) -> Reply {
    for pod in shared.registry.pod_names() {
        match upstream::call_raw(shared, &pod, method, params.clone()).await {
            Ok(raw) => {
                let mut raw = raw;
                if method == "rpc.discover" {
                    raw = add_cluster_methods(raw);
                }
                return Reply::Raw(raw);
            }
            Err(e) => tracing::debug!(%pod, "{method}: {e}"),
        }
    }
    err("unavailable", "no worker is connected")
}

fn add_cluster_methods(mut raw: Value) -> Value {
    if let Some(Value::Array(ms)) = raw.pointer_mut("/result/methods") {
        ms.push(json!({"name": "cluster.status", "summary": "herdr-cluster: workers, health, queue and repo affinity.", "params": [], "result": {"name": "result", "schema": {"type": "object"}}}));
        ms.push(json!({"name": "cluster.resume", "summary": "herdr-cluster: bring back a session from the WAL, on its pod or (allow_relocate) elsewhere.",
            "params": [{"name": "terminal", "required": true, "schema": {"type": "string"}}, {"name": "allow_relocate", "required": false, "schema": {"type": "boolean"}}],
            "result": {"name": "result", "schema": {"type": "object"}}}));
    }
    raw
}

/// Methods taking `on`: `pod` or `pod/machine` routes to that worker. Without
/// `on`, docs live in the cluster's own store; other methods need a pod.
async fn on_pod(shared: &Shared, method: &str, mut params: Value, local_docs: bool) -> Reply {
    let on = params.get("on").and_then(Value::as_str).map(String::from);
    match on {
        Some(on) => {
            let (pod, rest) = match split_address(&on) {
                Some((p, r)) => (p.to_string(), Some(r.to_string())),
                None => (on.clone(), None),
            };
            if !shared.registry.contains(&pod) {
                return err("machine_unknown", format!("no worker named {pod}"));
            }
            let obj = params.as_object_mut().expect("object");
            match rest {
                Some(r) => obj.insert("on".into(), Value::String(r)),
                None => obj.remove("on"),
            };
            forward(shared, &pod, method, params).await
        }
        None if local_docs => local_doc(shared, method, &params),
        None => err(
            "usage",
            format!(
                "{method} needs on: <pod> (workers: {})",
                shared.registry.pod_names().join(", ")
            ),
        ),
    }
}

fn local_doc(shared: &Shared, method: &str, params: &Value) -> Reply {
    let Some(name) = params.get("name").and_then(Value::as_str) else {
        return err("usage", "name is required");
    };
    if method == "doc.get" {
        return match shared.store.doc_get(name) {
            Ok((value, version)) => Reply::Ok(json!({"value": value, "version": version})),
            Err(e) => err("internal", e.to_string()),
        };
    }
    let value = params.get("value").cloned().unwrap_or(Value::Null);
    if value.to_string().len() > 1024 * 1024 {
        return err("usage", "documents are at most 1 MiB");
    }
    let expected = params.get("version").and_then(Value::as_u64);
    match shared.store.doc_set(name, &value, expected) {
        Ok(version) => Reply::Ok(json!({"version": version})),
        Err(crate::store::StoreError::VersionMismatch { stored }) => Reply::Err(json!({
            "code": -32000, "message": format!("version mismatch: now {stored}"),
            "data": {"kind": "version_mismatch", "version": stored}
        })),
        Err(e) => err("internal", e.to_string()),
    }
}

// ---------------------------------------------------------------------------
// Status

fn server_status(shared: &Shared) -> Value {
    let (mut live, mut finished) = (0u64, 0u64);
    for pod in shared.registry.pod_names() {
        shared.registry.with_pod(&pod, |p| {
            for s in &p.sessions {
                if s.state == "live" {
                    live += 1
                } else {
                    finished += 1
                }
            }
        });
    }
    json!({
        "core": {"id": shared.core_id, "name": shared.cfg.name},
        "finished": finished,
        "holder": null,
        "holders": [],
        "installed_by": null,
        "keeps_running_after_logout": null,
        "logout_linger_user": null,
        "live": live,
        "pid": std::process::id(),
        "uptime_ms": shared.started.elapsed().as_millis() as u64,
        "version": shared.core_version(),
    })
}

fn machine_list(shared: &Shared) -> Value {
    let machines: Vec<Value> = shared
        .registry
        .pod_names()
        .into_iter()
        .filter_map(|pod| {
            shared.registry.with_pod(&pod, |p| {
                json!({
                    "name": p.pod, "host": if p.node.is_empty() { p.pod.clone() } else { p.node.clone() },
                    "id": p.pod, "target": p.pod, "version": p.agent_version, "session": null,
                    "temporary": false, "via": false, "state": "connected",
                    "keeps_running_after_logout": null, "logout_linger_user": null,
                })
            })
        })
        .collect();
    json!({"machines": machines})
}

fn cluster_status(shared: &Shared) -> Value {
    let sessions = shared.store.list().unwrap_or_default();
    let count = |f: fn(&SessionState) -> bool| sessions.iter().filter(|s| f(&s.state)).count();
    let mut affinity: Map<String, Value> = Map::new();
    for pod in shared.registry.pod_names() {
        shared.registry.with_pod(&pod, |p| {
            for r in &p.repos {
                let e = affinity.entry(r.name()).or_insert_with(|| json!([]));
                e.as_array_mut()
                    .expect("array")
                    .push(json!({"pod": p.pod, "warm": r.has_warm_cache, "branch": r.branch}));
            }
        });
    }
    json!({
        "name": shared.cfg.name,
        "uptime_ms": shared.started.elapsed().as_millis() as u64,
        "pods": shared.registry.summary(),
        "queued": shared.admission.queued(),
        "sessions": {
            "running": count(|s| *s == SessionState::Running),
            "orphaned": count(|s| *s == SessionState::Orphaned),
            "exited": count(|s| matches!(s, SessionState::Exited(_))),
        },
        "repo_affinity": affinity,
        "scaler": shared.scaler_status(),
    })
}

// ---------------------------------------------------------------------------
// terminal.list

async fn terminal_list(shared: &Shared, params: Value) -> Reply {
    let pods = shared.registry.pod_names();
    let calls = pods.iter().map(|pod| {
        let params = params.clone();
        async move {
            let r = tokio::time::timeout(
                shared.cfg.ls_timeout,
                upstream::call(shared, pod, "terminal.list", params),
            )
            .await;
            (pod.clone(), r)
        }
    });
    let mut terminals = Vec::new();
    let mut machines = Vec::new();
    let mut hidden = 0u64;
    for (pod, r) in futures::future::join_all(calls).await {
        match r {
            Ok(Ok(mut v)) => {
                qualify_addresses(&mut v, &pod);
                hidden += v
                    .get("hidden_finished")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                if let Some(Value::Array(ts)) = v.get_mut("terminals").map(Value::take) {
                    terminals.extend(ts);
                }
                machines.push(json!({"name": pod, "state": "connected"}));
            }
            Ok(Err(e)) => {
                tracing::warn!(%pod, "terminal.list: {e}");
                machines.push(json!({"name": pod, "state": "unreachable", "why": e.to_string()}));
            }
            Err(_) => {
                tracing::warn!(%pod, "terminal.list timed out");
                machines.push(json!({"name": pod, "state": "unreachable", "why": "timed out"}));
            }
        }
    }
    let label_filter = params
        .get("labels")
        .and_then(Value::as_object)
        .map(|m| !m.is_empty())
        .unwrap_or(false);
    if !label_filter {
        let present: std::collections::HashSet<String> = terminals
            .iter()
            .filter_map(|t| t.get("address").and_then(Value::as_str).map(String::from))
            .collect();
        for s in shared.store.list().unwrap_or_default() {
            if s.state == SessionState::Orphaned && !present.contains(&s.session_id) {
                terminals.push(orphan_terminal(&s));
            }
        }
    }
    Reply::Ok(json!({"terminals": terminals, "hidden_finished": hidden, "machines": machines}))
}

/// A WAL entry dressed as a herdr-core `Terminal`.
pub fn orphan_terminal(s: &PersistedSession) -> Value {
    json!({
        "address": s.session_id,
        "name": s.name,
        "argv": s.command,
        "cwd": s.cwd,
        "state": "finished",
        "reason": "orphaned",
        "exit_code": null,
        "signal": null,
        "pid": null,
        "created_ms": s.created_at,
        "finished_ms": s.updated_at,
        "screen": "inexact",
        "cols": 80,
        "rows": 24,
        "keep": false,
        "labels": {"herdr-cluster/orphaned": "true", "herdr-cluster/pod": s.pod_name},
        "status": null,
        "title": "",
        "turn": 0,
    })
}

// ---------------------------------------------------------------------------
// terminal.run

fn run_request(params: &Value) -> RunRequest {
    RunRequest {
        cwd: params.get("cwd").and_then(Value::as_str).map(String::from),
        repo: params
            .pointer("/labels/repo")
            .and_then(Value::as_str)
            .map(String::from),
    }
}

/// The label naming who a task is for (`Name <email>`); sessions get it as
/// `HERDR_STARTED_BY`, which the workers' git hook turns into a
/// `Co-authored-by` trailer.
pub const STARTED_BY_LABEL: &str = "started-by";

/// A run without `started-by` inherits its caller's, so sub-agents an agent
/// starts credit the same person. Then the label, if any, goes into the
/// session's environment.
async fn started_by(shared: &Shared, params: &mut Value) {
    let obj = params.as_object_mut().expect("object");
    let own = obj
        .get("labels")
        .and_then(|l| l.get(STARTED_BY_LABEL))
        .and_then(Value::as_str)
        .map(String::from);
    let who = match own {
        Some(w) => Some(w),
        None => match obj
            .get("caller")
            .and_then(Value::as_str)
            .and_then(split_address)
        {
            // Only a caller on a worker (pod/tN) can be looked up.
            Some((pod, local)) if shared.registry.contains(pod) && !local.starts_with("ppid:") => {
                let t =
                    upstream::call(shared, pod, "terminal.get", json!({"terminal": local})).await;
                let w = t
                    .ok()
                    .and_then(|t| t["labels"][STARTED_BY_LABEL].as_str().map(String::from));
                if let Some(w) = &w {
                    let labels = obj.entry("labels").or_insert_with(|| json!({}));
                    if let Some(l) = labels.as_object_mut() {
                        l.insert(STARTED_BY_LABEL.into(), Value::String(w.clone()));
                    }
                }
                w
            }
            _ => None,
        },
    };
    if let Some(w) = who.filter(|w| !w.trim().is_empty()) {
        let env = obj.entry("env").or_insert_with(|| json!({}));
        if let Some(e) = env.as_object_mut() {
            e.insert("HERDR_STARTED_BY".into(), Value::String(w));
        }
    }
}

async fn terminal_run(shared: &Shared, mut params: Value, origin: Option<&str>) -> Reply {
    if !params.is_object() {
        params = json!({});
    }
    started_by(shared, &mut params).await;
    // `on` pins a pod. hc's CLI cannot pass a nested `--on k3s/herdr-worker-1`
    // through a front core, so `--label herdr-cluster/on=herdr-worker-1` does the same.
    let on = params
        .get("on")
        .and_then(Value::as_str)
        .map(String::from)
        .or_else(|| {
            params
                .pointer("/labels/herdr-cluster~1on")
                .and_then(Value::as_str)
                .map(String::from)
        });
    let reservation = match on {
        Some(on) => {
            let (pod, rest) = match split_address(&on) {
                Some((p, r)) => (p.to_string(), Some(r.to_string())),
                None => (on.clone(), None),
            };
            let Some(r) = shared.registry.reserve_on(&pod) else {
                return err("machine_unknown", format!("no worker named {pod}"));
            };
            let obj = params.as_object_mut().expect("object");
            match rest {
                Some(rest) => obj.insert("on".into(), Value::String(rest)),
                None => obj.remove("on"),
            };
            r
        }
        None => {
            // An in-pod run stays on its pod (same volume, same uncommitted
            // work) while that pod has room; otherwise it is scheduled.
            let local = origin.and_then(|o| {
                shared
                    .registry
                    .reserve_if_eligible(o, shared.admission.sched())
            });
            match local {
                Some(r) => r,
                None => match shared.admission.admit(&run_request(&params)).await {
                    Ok(r) => r,
                    Err(e) => return err("unavailable", format!("cluster at capacity: {e}")),
                },
            }
        }
    };
    let pod = reservation.pod.clone();
    tracing::info!(%pod, argv = ?params.get("argv"), "placing terminal.run");
    run_on(shared, &pod, params).await
}

/// `terminal.run` on a chosen pod; records the session in the WAL.
async fn run_on(shared: &Shared, pod: &str, mut params: Value) -> Reply {
    localize_params(&mut params, pod);
    drop_foreign_caller(shared, &mut params, pod);
    let raw = match upstream::call_raw(shared, pod, "terminal.run", params).await {
        Ok(raw) => raw,
        Err(e) => return rpc_err(e),
    };
    if let Some(t) = raw.get("result") {
        if let Some(rs) = remote_session(t) {
            let repos = shared
                .registry
                .with_pod(pod, |p| p.repos.clone())
                .unwrap_or_default();
            if let Err(e) = agents::record(shared, pod, &rs, &repos) {
                tracing::error!("store: {e}");
            }
        }
    }
    let mut raw = raw;
    if let Some(r) = raw.get_mut("result") {
        qualify_addresses(r, pod);
    }
    Reply::Raw(raw)
}

fn remote_session(t: &Value) -> Option<RemoteSession> {
    Some(RemoteSession {
        address: t.get("address")?.as_str()?.to_string(),
        name: t.get("name").and_then(Value::as_str).map(String::from),
        argv: t
            .get("argv")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default(),
        cwd: t
            .get("cwd")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        state: t
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or("live")
            .to_string(),
        status: None,
        exit_code: t.get("exit_code").and_then(Value::as_i64).map(|c| c as i32),
        created_ms: t.get("created_ms").and_then(Value::as_u64).unwrap_or(0),
    })
}

// ---------------------------------------------------------------------------
// terminal.attach

async fn attach(conn: &Arc<Conn>, id: &Value, mut params: Value) -> Reply {
    if !conn.framed.load(Ordering::SeqCst) {
        return err(
            "needs_framed",
            "attach needs a framed connection: send hello with framed: true first",
        );
    }
    let shared = &conn.shared;
    let Some(target) = params
        .get("terminal")
        .and_then(Value::as_str)
        .map(String::from)
    else {
        return err("usage", "terminal is required");
    };
    let (pod, local) = match resolve(shared, &target).await {
        Ok(x) => x,
        Err(r) => return r,
    };
    params["terminal"] = Value::String(local);
    localize_params(&mut params, &pod);
    drop_foreign_caller(shared, &mut params, &pod);

    let (mut up, raw) = match upstream::framed_call(shared, &pod, "terminal.attach", params).await {
        Ok(x) => x,
        Err(e) => return rpc_err(e),
    };
    let mut result = match into_result(raw) {
        Ok(r) => r,
        Err(e) => return rpc_err(e),
    };
    let Some(up_ch) = result
        .get("channel")
        .and_then(Value::as_u64)
        .map(|c| c as u32)
    else {
        return err("internal", "worker attach result had no channel");
    };
    let ch = conn.alloc_channel();
    result["channel"] = json!(ch);
    qualify_addresses(&mut result, &pod);
    conn.outward(&mut result);

    let (tx, mut rx) = mpsc::channel::<Frame>(256);
    conn.routes
        .lock()
        .expect("routes")
        .insert(ch, Route::Attach(tx));
    if conn
        .out
        .send(Out::Rpc(response(id.clone(), result)))
        .await
        .is_err()
    {
        return Reply::Sent;
    }

    let conn2 = conn.clone();
    tokio::spawn(async move {
        let mut closed_by_client = false;
        loop {
            tokio::select! {
                f = up.next() => match f {
                    Some(Ok(mut f)) if f.channel == up_ch => {
                        let close = f.kind == KIND_CLOSE;
                        f.channel = ch;
                        if conn2.out.send(Out::Frame(f)).await.is_err() { break }
                        if close { break }
                    }
                    Some(Ok(_)) => {} // other channels on the private upstream: none expected
                    _ => {
                        let _ = conn2.out.send(Out::Frame(Frame::close(ch))).await;
                        break;
                    }
                },
                f = rx.recv(), if !closed_by_client => match f {
                    Some(mut f) => {
                        closed_by_client = f.kind == KIND_CLOSE;
                        f.channel = up_ch;
                        if up.send(f).await.is_err() {
                            let _ = conn2.out.send(Out::Frame(Frame::close(ch))).await;
                            break;
                        }
                    }
                    None => break, // client connection gone
                },
            }
        }
        conn2.routes.lock().expect("routes").remove(&ch);
    });
    Reply::Sent
}

// ---------------------------------------------------------------------------
// events.subscribe

async fn subscribe(conn: &Arc<Conn>, id: &Value, params: Value) -> Reply {
    let shared = conn.shared.clone();
    let framed = conn.framed.load(Ordering::SeqCst);
    let channel = framed.then(|| conn.alloc_channel());

    let only_terminal = params
        .get("terminal")
        .and_then(Value::as_str)
        .map(String::from);
    let pods: Vec<String> = match &only_terminal {
        Some(t) => match resolve(&shared, t).await {
            Ok((pod, _)) => vec![pod],
            Err(r) => return r,
        },
        None => shared.registry.pod_names(),
    };

    let seq = Arc::new(AtomicU64::new(0));
    let mut terminals = Vec::new();
    let mut clients = Vec::new();
    for pod in &pods {
        match open_subscription(&shared, pod, &params).await {
            Ok((snapshot, client)) => {
                terminals.extend(snapshot);
                clients.push((pod.clone(), client));
            }
            Err(e) => tracing::warn!(%pod, "events.subscribe: {e}"),
        }
    }
    let mut result = json!({"channel": channel, "seq": 0, "terminals": terminals});
    conn.outward(&mut result);
    if conn
        .out
        .send(Out::Rpc(response(id.clone(), result)))
        .await
        .is_err()
    {
        return Reply::Sent;
    }

    let (ev_tx, mut ev_rx) = mpsc::channel::<(String, Value)>(256);
    let mut tasks = Vec::new();
    let subscribed = Arc::new(Mutex::new(
        pods.iter()
            .cloned()
            .collect::<std::collections::HashSet<_>>(),
    ));
    for (pod, client) in clients {
        tasks.push(tokio::spawn(pump_events(pod, client, ev_tx.clone())));
    }

    // Pods that connect later join the stream (their terminals arrive as `created`).
    if only_terminal.is_none() {
        let shared2 = shared.clone();
        let params2 = params.clone();
        let ev_tx2 = ev_tx.clone();
        let subscribed2 = subscribed.clone();
        tasks.push(tokio::spawn(async move {
            let mut changes = shared2.registry.subscribe();
            let mut joined = Tasks(Vec::new());
            while changes.changed().await.is_ok() {
                let live = shared2.registry.pod_names();
                // A pod that dropped out may come back under the same name: subscribe again then.
                subscribed2
                    .lock()
                    .expect("subs")
                    .retain(|p| live.contains(p));
                for pod in live {
                    if !subscribed2.lock().expect("subs").insert(pod.clone()) {
                        continue;
                    }
                    match open_subscription(&shared2, &pod, &params2).await {
                        Ok((snapshot, client)) => {
                            for t in snapshot {
                                let addr = t.get("address").cloned().unwrap_or(Value::Null);
                                let ev = notification(
                                    "event",
                                    json!({"type": "created", "terminal": addr, "data": t}),
                                );
                                if ev_tx2.send((String::new(), ev)).await.is_err() {
                                    return;
                                }
                            }
                            joined
                                .0
                                .push(tokio::spawn(pump_events(pod, client, ev_tx2.clone())));
                        }
                        Err(e) => {
                            subscribed2.lock().expect("subs").remove(&pod);
                            tracing::debug!(%pod, "late subscribe: {e}");
                        }
                    }
                }
            }
        }));
    }
    drop(ev_tx);

    // Single emitter: renumber events and add our own heartbeat.
    let out = conn.out.clone();
    let calls_you = conn.calls_you();
    tasks.push(tokio::spawn(async move {
        let mut hb = tokio::time::interval(Duration::from_secs(15));
        hb.tick().await;
        loop {
            let msg = tokio::select! {
                ev = ev_rx.recv() => match ev {
                    Some((_, mut msg)) => {
                        let n = seq.fetch_add(1, Ordering::SeqCst) + 1;
                        if let Some(p) = msg.get_mut("params") {
                            if let Some(cy) = &calls_you {
                                qualify_for_machine(p, cy);
                            }
                            if let Some(p) = p.as_object_mut() {
                                p.insert("seq".into(), json!(n));
                            }
                        }
                        msg
                    }
                    None => break,
                },
                _ = hb.tick() => notification("heartbeat", json!({"seq": seq.load(Ordering::SeqCst)})),
            };
            if out.send(Out::Event { channel, msg }).await.is_err() {
                break;
            }
        }
    }));

    let t = Tasks(tasks);
    match channel {
        Some(ch) => {
            conn.routes
                .lock()
                .expect("routes")
                .insert(ch, Route::Events(t));
        }
        None => conn.line_subs.lock().expect("subs").push(t),
    }
    Reply::Sent
}

async fn open_subscription(
    shared: &Shared,
    pod: &str,
    params: &Value,
) -> Result<(Vec<Value>, LineClient<MuxStream>), RpcError> {
    let mut p = params.clone();
    localize_params(&mut p, pod);
    let mut client = upstream::line_client(shared, pod).await?;
    let mut res = into_result(client.call_raw("events.subscribe", p).await?)?;
    qualify_addresses(&mut res, pod);
    let terms = match res.get_mut("terminals").map(Value::take) {
        Some(Value::Array(a)) => a,
        _ => Vec::new(),
    };
    Ok((terms, client))
}

async fn pump_events(
    pod: String,
    mut client: LineClient<MuxStream>,
    tx: mpsc::Sender<(String, Value)>,
) {
    loop {
        let msg = match client.next_message().await {
            Ok(m) => m,
            Err(e) => {
                tracing::debug!(%pod, "event stream ended: {e}");
                return;
            }
        };
        let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
        if method == "heartbeat" || method.is_empty() {
            continue;
        }
        let mut msg = msg;
        if let Some(p) = msg.get_mut("params") {
            qualify_addresses(p, &pod);
        }
        if tx.send((pod.clone(), msg)).await.is_err() {
            return;
        }
    }
}

// ---------------------------------------------------------------------------
// Chunked puts: connection-bound on the worker, so they share one upstream.

async fn put_begin(conn: &Arc<Conn>, mut params: Value) -> Reply {
    let shared = &conn.shared;
    let (Some(target), Some(transfer)) = (
        params
            .get("terminal")
            .and_then(Value::as_str)
            .map(String::from),
        params
            .get("transfer")
            .and_then(Value::as_str)
            .map(String::from),
    ) else {
        return err("usage", "terminal and transfer are required");
    };
    let (pod, local) = match resolve(shared, &target).await {
        Ok(x) => x,
        Err(r) => return r,
    };
    params["terminal"] = Value::String(local);
    conn.transfers
        .lock()
        .expect("transfers")
        .insert(transfer, pod.clone());
    sticky_call(conn, &pod, "terminal.put_begin", params).await
}

async fn put_piece(conn: &Arc<Conn>, method: &str, params: Value) -> Reply {
    let Some(transfer) = params.get("transfer").and_then(Value::as_str) else {
        return err("usage", "transfer is required");
    };
    let pod = conn
        .transfers
        .lock()
        .expect("transfers")
        .get(transfer)
        .cloned();
    let Some(pod) = pod else {
        return err(
            "not_found",
            format!("no transfer {transfer} on this connection"),
        );
    };
    if method != "terminal.put_chunk" {
        conn.transfers.lock().expect("transfers").remove(transfer);
    }
    sticky_call(conn, &pod, method, params).await
}

async fn sticky_call(conn: &Arc<Conn>, pod: &str, method: &str, params: Value) -> Reply {
    let mut sticky = conn.sticky.lock().await;
    if !sticky.contains_key(pod) {
        match upstream::line_client(&conn.shared, pod).await {
            Ok(c) => {
                sticky.insert(pod.to_string(), c);
            }
            Err(e) => return rpc_err(e),
        }
    }
    let c = sticky.get_mut(pod).expect("sticky client");
    match c.call_raw(method, params).await {
        Ok(mut raw) => {
            if let Some(r) = raw.get_mut("result") {
                qualify_addresses(r, pod);
            }
            Reply::Raw(raw)
        }
        Err(e) => {
            sticky.remove(pod);
            rpc_err(e)
        }
    }
}

// ---------------------------------------------------------------------------
// cluster.resume

fn shell_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

async fn resume(shared: &Shared, params: Value) -> Reply {
    let Some(target) = params.get("terminal").and_then(Value::as_str) else {
        return err("usage", "terminal is required");
    };
    let allow_relocate = params
        .get("allow_relocate")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let found = shared
        .store
        .get(target)
        .ok()
        .flatten()
        .or_else(|| shared.store.find_by_name(target).ok().flatten());
    let Some(s) = found else {
        return err(
            "not_found",
            format!("no session {target} in the cluster's records"),
        );
    };
    let local = s
        .session_id
        .split_once('/')
        .map(|x| x.1.to_string())
        .unwrap_or_default();

    let pod = if shared.registry.contains(&s.pod_name) {
        // Still there? Then there is nothing to recover.
        if let Ok(t) = upstream::call(
            shared,
            &s.pod_name,
            "terminal.get",
            json!({"terminal": local}),
        )
        .await
        {
            if t.get("state").and_then(Value::as_str) == Some("live") {
                let _ = shared.store.set_state(&s.session_id, SessionState::Running);
                let mut t = t;
                qualify_addresses(&mut t, &s.pod_name);
                return Reply::Ok(json!({"resumed": "live", "pod": s.pod_name, "terminal": t}));
            }
        }
        // Same pod, same volume: the working tree is intact; run the command again.
        s.pod_name.clone()
    } else if allow_relocate {
        let req = RunRequest {
            cwd: Some(s.cwd.clone()),
            repo: s.repo_remote.clone(),
        };
        match shared.admission.admit(&req).await {
            Ok(r) => r.pod.clone(),
            Err(e) => return err("unavailable", format!("no worker to relocate to: {e}")),
        }
    } else {
        return err(
            "unavailable",
            format!(
                "worker {} is offline; wait for it to return, or pass allow_relocate: true",
                s.pod_name
            ),
        );
    };

    let relocated = pod != s.pod_name;
    if relocated {
        if let Some(remote) = &s.repo_remote {
            let line = format!(
                "test -d {cwd} || {{ mkdir -p \"$(dirname {cwd})\" && git clone {remote} {cwd}; }}",
                cwd = shell_quote(&s.cwd),
                remote = shell_quote(remote)
            );
            match upstream::call(
                shared,
                &pod,
                "machine.exec",
                json!({"line": line, "timeout": 600}),
            )
            .await
            {
                Ok(r) if r.get("code").and_then(Value::as_i64) == Some(0) => {}
                Ok(r) => return err("internal", format!("cloning {remote} on {pod} failed: {r}")),
                Err(e) => return rpc_err(e),
            }
        }
    }

    let mut run = json!({"argv": s.command, "cwd": s.cwd});
    if let Some(n) = &s.name {
        run["name"] = json!(n);
    }
    let mut reply = run_on(shared, &pod, run.clone()).await;
    if let Reply::Raw(raw) = &reply {
        if raw.pointer("/error/data/kind").and_then(Value::as_str) == Some("name_taken") {
            run.as_object_mut().expect("object").remove("name");
            reply = run_on(shared, &pod, run).await;
        }
    }
    match reply {
        Reply::Raw(raw) if raw.get("error").is_none() => {
            let _ = shared.store.remove(&s.session_id);
            let t = raw.get("result").cloned().unwrap_or(Value::Null);
            Reply::Ok(json!({
                "resumed": if relocated { "relocated" } else { "restarted" },
                "pod": pod,
                "previous": s.session_id,
                "terminal": t,
            }))
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quoting() {
        assert_eq!(shell_quote("/w/a b"), "'/w/a b'");
        assert_eq!(shell_quote("it's"), "'it'\\''s'");
    }

    #[test]
    fn orphan_has_required_terminal_fields() {
        let s = PersistedSession {
            session_id: "w0/t1".into(),
            name: None,
            pod_name: "w0".into(),
            cwd: "/w".into(),
            command: vec!["bash".into()],
            repo_remote: None,
            state: SessionState::Orphaned,
            created_at: 1,
            updated_at: 2,
        };
        let t = orphan_terminal(&s);
        for k in [
            "address",
            "labels",
            "argv",
            "cwd",
            "state",
            "created_ms",
            "screen",
            "cols",
            "rows",
        ] {
            assert!(t.get(k).is_some(), "{k}");
        }
    }
}
