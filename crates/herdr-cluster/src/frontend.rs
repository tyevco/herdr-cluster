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

use crate::identity::{ClientIdentity, Role};
use crate::registry::DEFAULT_VARIANT;
use crate::scheduler::{Pool, RunRequest};
use crate::store::{Owner, PersistedSession, SessionState};
use crate::workload::WorkloadIdentity;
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
    "doc.list",
    "events.subscribe",
    "machine.add",
    "machine.list",
    "machine.connect",
    "machine.rename",
    "machine.rm",
    "rpc.discover",
    "cluster.status",
    "cluster.resume",
    "cluster.admission",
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
    /// Chunked puts in progress, by `transfer` id.
    transfers: Mutex<HashMap<String, Transfer>>,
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
    /// Who a tailnet client is; `None` on the operator's unix socket (and
    /// with `--client-auth none`) and for in-pod clients.
    ident: Option<ClientIdentity>,
    /// A workload on the workload listener (lane 2).
    workload: Option<WorkloadIdentity>,
    /// This connection's number in the audit log.
    id: u64,
    /// What the client called itself in `hello`, for the audit log.
    client: Mutex<Option<Value>>,
}

/// Numbers client connections for the audit log.
static NEXT_CONN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// Where an in-pod `hc` client runs.
#[derive(Debug, Clone)]
pub struct Origin {
    pub pod: String,
    /// The pod-local terminal it runs in (`t3`), when the agent found it.
    pub caller_terminal: Option<String>,
}

impl Origin {
    /// The caller's own terminal, `pod/tN`: the root of what it may reach.
    pub fn root(&self) -> Option<String> {
        self.caller_terminal
            .as_deref()
            .map(|t| hcwire::qualify(&self.pod, t))
    }
}

/// Who is calling, for authorization.
#[derive(Clone, Copy)]
enum Caller<'a> {
    /// The unix socket, or any client with `--client-auth none`.
    Operator,
    /// A person on the tailnet.
    Person(&'a ClientIdentity),
    /// `hc` inside a worker pod.
    Pod(&'a Origin),
    /// A service using its pools (lane 2): never an admin, never a person.
    Workload(&'a WorkloadIdentity),
}

impl Caller<'_> {
    /// A tailnet user without the admin role: reaches only their own sessions.
    fn user(&self) -> Option<&ClientIdentity> {
        match self {
            Caller::Person(id) if id.role == Role::User => Some(id),
            _ => None,
        }
    }

    /// The owner whose sessions alone this caller sees and reaches: a
    /// tailnet user's login, or a workload's ServiceAccount. `None`:
    /// everything (operators, admins) or a run tree (in-pod clients).
    fn scope(&self) -> Option<&str> {
        match self {
            Caller::Person(id) if id.role == Role::User => Some(&id.login),
            Caller::Workload(w) => Some(&w.service_account),
            _ => None,
        }
    }

    /// A person who came in through the second tailnet.
    fn second(&self) -> bool {
        matches!(self, Caller::Person(id) if id.second)
    }

    /// Operators and tailnet admins.
    fn admin(&self) -> bool {
        match self {
            Caller::Operator => true,
            Caller::Person(id) => id.role == Role::Admin,
            Caller::Pod(_) | Caller::Workload(_) => false,
        }
    }
}

impl Conn {
    fn caller(&self) -> Caller<'_> {
        match (&self.origin, &self.ident, &self.workload) {
            (Some(o), _, _) => Caller::Pod(o),
            (None, _, Some(w)) => Caller::Workload(w),
            (None, Some(id), None) => Caller::Person(id),
            (None, None, None) => Caller::Operator,
        }
    }

    /// `hello`'s result for this connection. A workload is told the oldest
    /// core its own pools run, not the cluster's: lanes do not hold each
    /// other back.
    fn hello(&self, framed: bool) -> Value {
        match self.caller() {
            Caller::Workload(w) => hello_with_version(
                &self.shared,
                framed,
                self.shared.core_version_of_pools(&w.pools),
                false,
            ),
            c => hello_with_version(&self.shared, framed, self.shared.core_version(), c.second()),
        }
    }

    /// `(login, role)` for the audit line.
    fn audit_who(&self) -> (String, &'static str) {
        match self.caller() {
            Caller::Operator => ("operator".into(), "admin"),
            Caller::Person(id) => (id.login.clone(), id.role.as_str()),
            Caller::Workload(w) => (w.service_account.clone(), "workload"),
            Caller::Pod(o) => {
                let owner = o
                    .root()
                    .and_then(|r| self.shared.store.get(&r).ok().flatten())
                    .and_then(|s| s.owner);
                let t = o.root().unwrap_or_else(|| o.pod.clone());
                (
                    owner.map_or_else(|| format!("pod:{t}"), |l| format!("{l} (pod:{t})")),
                    "pod",
                )
            }
        }
    }

    fn audit(&self, method: &str, target: Option<&str>, outcome: &str) {
        self.audit_pod(method, target, None, outcome, None)
    }

    /// The audit line; a workload's also names the pool the call reached
    /// (from the target, or `placed`, the pod a run went to).
    fn audit_pod(
        &self,
        method: &str,
        target: Option<&str>,
        placed: Option<&str>,
        outcome: &str,
        shape: Option<Value>,
    ) {
        let (login, role) = self.audit_who();
        let pool = match self.caller() {
            Caller::Workload(w) => {
                let pod = placed
                    .or(target)
                    .map(|t| split_address(t).map_or(t, |(p, _)| p));
                Some(
                    pod.and_then(|p| self.shared.registry.pool_of_pod(p))
                        .unwrap_or_else(|| w.pools.join(",")),
                )
            }
            _ => None,
        };
        let mut extra = serde_json::Map::new();
        extra.insert("conn".into(), json!(self.id));
        if let Some(c) = self.client.lock().expect("client").clone() {
            extra.insert("client".into(), c);
        }
        if let Some(s) = shape {
            extra.insert("shape".into(), s);
        }
        self.shared.audit.record_with(
            &login,
            role,
            method,
            target,
            outcome,
            pool.as_deref(),
            extra,
        );
    }

    fn alloc_channel(&self) -> u32 {
        self.next_channel.fetch_add(1, Ordering::SeqCst)
    }
    fn calls_you(&self) -> Option<String> {
        self.calls_you.lock().expect("calls_you").clone()
    }
    fn note_hello(&self, params: &Value) {
        if let Some(c) = crate::audit::client_of_hello(params) {
            *self.client.lock().expect("client") = Some(c);
        }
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

/// No worker had room within the admission timeout: `unavailable` (as
/// before) with `data.reason: "capacity"`, so a client can tell it from a
/// worker or the fleet being unknown and requeue.
fn at_capacity(msg: String) -> Reply {
    Reply::Err(
        json!({"code": -32000, "message": msg, "data": {"kind": "unavailable", "reason": "capacity"}}),
    )
}

/// A named pod is gone or not connected: `unavailable` with
/// `data.reason: "offline"`, so a client can tell it from a full cluster
/// (`"capacity"`) and take the work over elsewhere.
fn offline(msg: impl Into<String>) -> Reply {
    Reply::Err(
        json!({"code": -32000, "message": msg.into(), "data": {"kind": "unavailable", "reason": "offline"}}),
    )
}

/// `on` named a pod that is not connected: offline when it is one the
/// cluster knows (a pod of a known worker StatefulSet, or one with sessions
/// on record), else `machine_unknown`.
fn not_connected(shared: &Shared, pod: &str) -> Reply {
    let known = shared.registry.set_of(pod).is_some()
        || !shared.store.list_pod(pod).unwrap_or_default().is_empty();
    if known {
        offline(format!("worker {pod} is offline"))
    } else {
        err("machine_unknown", format!("no worker named {pod}"))
    }
}

/// An in-pod client asked for something outside its run tree.
fn forbidden(msg: impl Into<String>) -> Reply {
    err("forbidden", msg)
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
    serve_as(io, shared, origin, None).await
}

/// A connection on the workload listener (lane 2): its first request must be
/// `cluster.authenticate {token}` with a projected ServiceAccount token for
/// the workload audience. The cluster checks it with a TokenReview and maps
/// the ServiceAccount to its pools. Anything else, or any doubt: refused with
/// `data.kind: "unauthenticated"`, and the connection closes.
pub async fn serve_workload<S>(io: S, shared: Arc<Shared>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut line = Framed::new(io, LineCodec::with_max(hcwire::MAX_RPC));
    let first = match tokio::time::timeout(Duration::from_secs(5), line.next()).await {
        Ok(Some(Ok(b))) => b,
        Ok(_) => return,
        Err(_) => {
            tracing::warn!("workload refused: no cluster.authenticate within 5 s");
            return;
        }
    };
    let req = serde_json::from_slice::<Value>(&first).ok();
    let id = req
        .as_ref()
        .and_then(|v| v.get("id").cloned())
        .unwrap_or(Value::Null);
    let refuse = |why: String| {
        json!({"jsonrpc": "2.0", "id": id.clone(), "error": {
            "code": -32000,
            "message": format!("herdr-cluster refused this workload: {why}"),
            "data": {"kind": "unauthenticated"},
        }})
    };
    let token = req.as_ref().and_then(|v| {
        (v.get("method").and_then(Value::as_str) == Some(crate::workload::AUTH_METHOD))
            .then(|| v.pointer("/params/token").and_then(Value::as_str))
            .flatten()
            .map(String::from)
    });
    let Some(token) = token else {
        let why = format!(
            "the first request must be {} {{token}}",
            crate::workload::AUTH_METHOD
        );
        tracing::warn!("workload refused: {why}");
        shared.audit.record(
            "unknown",
            "workload",
            crate::workload::AUTH_METHOD,
            None,
            "unauthenticated",
        );
        let _ = line.send(refuse(why)).await;
        return;
    };
    let verdict = match &shared.workloads {
        Some(w) => w.identify(&token).await,
        None => Err("no workload listener is configured".into()),
    };
    drop(token);
    let who = match verdict {
        Ok(w) => w,
        Err(why) => {
            tracing::warn!("workload refused: {why}");
            shared.audit.record(
                "unknown",
                "workload",
                crate::workload::AUTH_METHOD,
                None,
                "unauthenticated",
            );
            let _ = line.send(refuse(why)).await;
            return;
        }
    };
    tracing::info!(workload = %who.short_name(), pools = ?who.pools, pod = ?who.pod, "workload connected");
    shared.audit.record(
        &who.service_account,
        "workload",
        crate::workload::AUTH_METHOD,
        who.pod.as_deref(),
        "ok",
    );
    let ok = json!({"jsonrpc": "2.0", "id": id, "result": {
        "service_account": who.service_account,
        "pools": who.pools,
    }});
    if line.send(ok).await.is_err() {
        return;
    }
    serve_line(line, shared, None, None, Some(who)).await
}

/// A connection on the tailnet listener: a PROXY header names the peer,
/// tailscaled says who it is, and the grant capability says what they may do.
/// Anything short of that is refused.
pub async fn serve_tailnet<S>(mut io: S, shared: Arc<Shared>, second: bool)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let peer = match tokio::time::timeout(
        Duration::from_secs(5),
        crate::identity::read_proxy_header(&mut io),
    )
    .await
    {
        Ok(Ok(p)) => p,
        Ok(Err(e)) => {
            tracing::warn!("tailnet client refused: {e}");
            return;
        }
        Err(_) => {
            tracing::warn!("tailnet client refused: no PROXY header within 5 s");
            return;
        }
    };
    let auth = if second {
        &shared.clients2
    } else {
        &shared.clients
    };
    let Some(auth) = auth else {
        return;
    };
    match auth.identify(peer).await {
        Ok(mut id) => {
            id.second = second;
            tracing::info!(%peer, login = %id.login, role = id.role.as_str(), node = %id.node, "tailnet client");
            serve_as(io, shared, None, Some(id)).await
        }
        Err(why) => {
            tracing::warn!(%peer, "tailnet client refused: {why}");
            refuse_conn(io, &why).await
        }
    }
}

/// Answer the client's first request with why it is refused, then close.
async fn refuse_conn<S>(io: S, why: &str)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    refuse_with(io, why, "unauthenticated").await
}

/// `hc` inside a pod of a lane 2 pool: pools are brokered, so a session
/// there never reaches the cluster. Answer its first request with
/// `forbidden`, then close.
pub async fn refuse_in_pod<S>(io: S, pod: &str)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    refuse_with(io, &brokered_why(pod), "forbidden").await
}

fn brokered_why(pod: &str) -> String {
    format!(
        "{pod} belongs to a brokered pool: hc inside its sessions does not reach herdr-cluster \
         (only the pool's workload does)"
    )
}

async fn refuse_with<S>(io: S, why: &str, kind: &str)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut line = Framed::new(io, LineCodec::with_max(hcwire::MAX_RPC));
    let first = tokio::time::timeout(Duration::from_secs(5), line.next()).await;
    let id = match first {
        Ok(Some(Ok(b))) => serde_json::from_slice::<Value>(&b)
            .ok()
            .and_then(|v| v.get("id").cloned())
            .unwrap_or(Value::Null),
        _ => return,
    };
    let msg = json!({"jsonrpc": "2.0", "id": id, "error": {
        "code": -32000,
        "message": format!("herdr-cluster refused this connection: {why}"),
        "data": {"kind": kind},
    }});
    let _ = line.send(msg).await;
}

async fn serve_as<S>(
    io: S,
    shared: Arc<Shared>,
    origin: Option<Origin>,
    ident: Option<ClientIdentity>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let line = Framed::new(io, LineCodec::with_max(hcwire::MAX_RPC));
    serve_line(line, shared, origin, ident, None).await
}

async fn serve_line<S>(
    mut line: Framed<S, LineCodec>,
    shared: Arc<Shared>,
    origin: Option<Origin>,
    ident: Option<ClientIdentity>,
    workload: Option<WorkloadIdentity>,
) where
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
        calls_you: Mutex::new(None),
        inflight: AtomicU32::new(0),
        origin,
        ident,
        workload,
        id: NEXT_CONN.fetch_add(1, Ordering::Relaxed),
        client: Mutex::new(None),
    });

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
                        conn.audit("hello", None, "ok");
                        let to_framed = params.get("framed").and_then(Value::as_bool).unwrap_or(false);
                        let r = conn.hello(to_framed);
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
                            conn.audit("hello", None, "ok");
                            let r = conn.hello(true);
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

/// Requests one connection may have in progress at once; more are refused.
pub const MAX_INFLIGHT: u32 = 64;

/// Chunked puts one connection may have open at once.
const MAX_TRANSFERS: usize = 8;

fn spawn_dispatch(conn: &Arc<Conn>, id: Value, method: String, mut params: Value) {
    let conn = conn.clone();
    if conn.inflight.fetch_add(1, Ordering::SeqCst) >= MAX_INFLIGHT {
        conn.inflight.fetch_sub(1, Ordering::SeqCst);
        let msg = json!({"jsonrpc": "2.0", "id": id, "error": {
            "code": -32000,
            "message": format!("too many requests in progress on this connection (at most {MAX_INFLIGHT})"),
            "data": {"kind": "busy"},
        }});
        // Never wait here: this runs on the connection's read loop.
        let _ = conn.out.try_send(Out::Rpc(msg));
        return;
    }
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
        let target = crate::audit::target(&method, &params);
        let shape = crate::audit::shape(&method, &params);
        let reply = match conn.caller() {
            Caller::Workload(w) => match gate_workload(&conn.shared, w, &method, &mut params).await
            {
                Ok(()) => dispatch(&conn, &id, &method, params).await,
                Err(r) => r,
            },
            Caller::Pod(origin) => {
                from_pod(&conn.shared, origin, &mut params).await;
                match gate(&conn.shared, origin, &method, &mut params).await {
                    Ok(()) => dispatch(&conn, &id, &method, params).await,
                    Err(r) => r,
                }
            }
            c => match c.user() {
                Some(user) => match gate_user(&conn.shared, user, &method, &mut params).await {
                    Ok(()) => dispatch(&conn, &id, &method, params).await,
                    Err(r) => r,
                },
                None => dispatch(&conn, &id, &method, params).await,
            },
        };
        let outcome = match &reply {
            Reply::Ok(_) | Reply::Sent => "ok".to_string(),
            Reply::Raw(raw) if raw.get("error").is_none() => "ok".to_string(),
            Reply::Raw(raw) => error_kind(&raw["error"]),
            Reply::Err(e) => error_kind(e),
        };
        let placed = match &reply {
            Reply::Raw(raw) => raw.pointer("/result/address").and_then(Value::as_str),
            Reply::Ok(r) => r.pointer("/terminal/address").and_then(Value::as_str),
            _ => None,
        };
        conn.audit_pod(&method, target.as_deref(), placed, &outcome, shape);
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

/// An error's `data.kind`, for the audit line.
fn error_kind(e: &Value) -> String {
    e.pointer("/data/kind")
        .and_then(Value::as_str)
        .unwrap_or("error")
        .chars()
        .take(64)
        .collect()
}

pub fn hello_result(shared: &Shared, framed: bool) -> Value {
    hello_with_version(shared, framed, shared.core_version(), false)
}

/// The core id the cluster answers with: the second tailnet sees another core
/// (a client keeps one machine per core id, so it can add both), its id the
/// first's reversed, so it never changes.
fn core_id_for(shared: &Shared, second: bool) -> String {
    if second {
        shared.core_id.chars().rev().collect()
    } else {
        shared.core_id.clone()
    }
}

/// `hello`'s result, claiming core `version`.
fn hello_with_version(shared: &Shared, framed: bool, version: String, second: bool) -> Value {
    json!({
        "core": {"id": core_id_for(shared, second), "name": shared.cfg.name},
        "features": shared.core_features(),
        "framed": framed,
        "generation": 1,
        "keeps_running_after_logout": null,
        "logout_linger_user": null,
        "methods": METHODS,
        "version": version,
    })
}

async fn dispatch(conn: &Arc<Conn>, id: &Value, method: &str, params: Value) -> Reply {
    let shared = &conn.shared;
    match method {
        "server.status" => Reply::Ok(server_status(
            shared,
            conn.caller().scope(),
            conn.caller().second(),
        )),
        "server.stop" | "server.restart" | "machine.add" | "machine.connect" | "machine.rename"
        | "machine.rm" => err(
            "refused",
            format!("{method} is managed by herdr-cluster, not through the API"),
        ),
        "machine.list" => Reply::Ok(machine_list(shared, conn.caller().scope())),
        crate::workload::AUTH_METHOD => err(
            "refused",
            "cluster.authenticate is only for the workload listener, as its first request",
        ),
        "templates.list" | "rpc.discover" => any_pod(shared, method, params).await,
        "terminal.list" => {
            let pods = conn
                .caller()
                .scope()
                .map(|login| shared.registry.pods_of_owner(login));
            terminal_list(shared, params, visible_to(shared, conn.caller()), pods).await
        }
        "terminal.run" => terminal_run(shared, params, conn.caller()).await,
        "terminal.attach" => attach(conn, id, params).await,
        "events.subscribe" => subscribe(conn, id, params).await,
        "terminal.put_begin" => put_begin(conn, params).await,
        "terminal.put_chunk" | "terminal.put_finish" | "terminal.put_abort" => {
            put_piece(conn, method, params).await
        }
        "machine.exec" | "file.read" | "file.write" | "file.edit" => {
            let mut params = params;
            if !params.is_object() {
                params = json!({});
            }
            let named = params
                .get("on")
                .and_then(Value::as_str)
                .is_some_and(|on| !on.is_empty());
            if !named {
                match default_on(shared, conn.caller(), method, &params) {
                    Ok(pod) => {
                        params["on"] = Value::String(pod);
                    }
                    Err(r) => return r,
                }
            }
            on_pod(shared, method, params, false).await
        }
        "doc.get" | "doc.set" if params.get("on").and_then(Value::as_str).is_some() => {
            on_pod(shared, method, params, true).await
        }
        "doc.get" | "doc.set" | "doc.list" => local_doc(shared, conn.caller(), method, &params),
        "cluster.status" => Reply::Ok(match conn.caller() {
            Caller::Workload(w) => workload_status(shared, w),
            c => match c.user() {
                Some(user) => user_status(shared, user),
                None => cluster_status(shared),
            },
        }),
        "cluster.whoami" => Reply::Ok(whoami(conn)),
        "cluster.resume" => resume(shared, params).await,
        "cluster.admission" => cluster_admission(shared, conn.caller(), &params),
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
                if matches!(method, "terminal.get" | "terminal.run") {
                    stamp_placement(r, pod, &placement_of(shared, pod));
                }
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
/// the agent found for the client, whatever the client sent. Callers, parents and `children_of` are
/// qualified with the origin pod, so they reach its core and
/// [`drop_foreign_caller`] leaves them out anywhere else. A bare terminal
/// reference (`t3`, or a name) means the origin pod's terminal when that pod
/// has one; otherwise it is left for the usual cluster-wide lookup.
async fn from_pod(shared: &Shared, origin: &Origin, params: &mut Value) {
    let Some(obj) = params.as_object_mut() else {
        return;
    };
    // The caller is whoever the agent found the client running in, never
    // what the client says: it decides what the client may reach.
    match &origin.caller_terminal {
        Some(t) => {
            obj.insert("caller".into(), Value::String(t.clone()));
        }
        None => {
            obj.remove("caller");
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

/// What an in-pod `hc` may do: a session reaches its own terminal and the
/// terminals descended from it (runs it, or they, started through the
/// cluster), on any pod. It may start runs (they become its children), list
/// (it sees its tree), and use `machine.exec`/`file.*`/`doc.*` on its own pod
/// only (it has a shell there anyway). Everything else is refused.
///
/// On success, a terminal the call targets is rewritten to its `pod/tN`, so
/// the handler routes exactly what was checked.
async fn gate(
    shared: &Shared,
    origin: &Origin,
    method: &str,
    params: &mut Value,
) -> Result<(), Reply> {
    if !params.is_object() {
        *params = json!({});
    }
    // A pool's pods are brokered (checked when the stream opened, again here
    // in case the set was relabelled since). Until the worker sets are
    // listed, nobody knows whether this pod is a pool's: refuse.
    fleet_known(shared)?;
    if shared.registry.pool_of_pod(&origin.pod).is_some() {
        return Err(forbidden(brokered_why(&origin.pod)));
    }
    let root = origin.root();
    let in_tree = |addr: &str| -> bool {
        root.as_deref()
            .is_some_and(|r| shared.store.in_tree(r, addr).unwrap_or(false))
    };
    // Resolve a reference and check it is in the tree; its `pod/tN` on success.
    let check = |addr: String| async move {
        let a = canonical(shared, &addr).await?;
        if in_tree(&a) {
            Ok(a)
        } else {
            Err(forbidden(format!(
                "{addr} is outside this session's run tree: hc in a worker pod reaches only \
                 its own terminal and the ones it started"
            )))
        }
    };
    match method {
        "hello" | "server.status" | "machine.list" | "templates.list" | "rpc.discover"
        | "terminal.list" | "cluster.whoami" => Ok(()),
        // Bound to a transfer this connection began (checked at put_begin).
        "terminal.put_chunk" | "terminal.put_finish" | "terminal.put_abort" => Ok(()),
        "terminal.run" => {
            if root.is_none() {
                return Err(forbidden(
                    "terminal.run from a worker pod needs a caller terminal; none was found \
                     for this client",
                ));
            }
            if let Some(p) = params.get("parent").and_then(Value::as_str) {
                if !p.is_empty() {
                    let p = check(p.to_string()).await?;
                    params["parent"] = Value::String(p);
                }
            }
            Ok(())
        }
        "events.subscribe" => {
            for key in ["terminal", "children_of"] {
                if let Some(t) = params.get(key).and_then(Value::as_str) {
                    if !t.is_empty() {
                        let t = check(t.to_string()).await?;
                        params[key] = Value::String(t);
                    }
                }
            }
            Ok(())
        }
        "doc.list" => Err(forbidden(
            "doc.list from a worker pod: its pod's core keeps no list",
        )),
        "machine.exec" | "file.read" | "file.write" | "file.edit" | "doc.get" | "doc.set" => {
            match params.get("on").and_then(Value::as_str) {
                Some(on) if on == origin.pod => Ok(()),
                // Docs without `on` live in the cluster's own store.
                None if method.starts_with("doc.") => Err(forbidden(format!(
                    "{method} from a worker pod reaches only its own pod's documents: pass \
                     on: {}",
                    origin.pod
                ))),
                None => {
                    params["on"] = Value::String(origin.pod.clone());
                    Ok(())
                }
                Some(on) => Err(forbidden(format!(
                    "{method} from a worker pod runs only on that pod ({}), not {on}",
                    origin.pod
                ))),
            }
        }
        // Resume works from the records: the session's pod may be gone.
        "cluster.resume" => {
            let t = params
                .get("terminal")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let mut found: Vec<String> = match shared.store.get(&t).ok().flatten() {
                Some(s) => vec![s.session_id],
                None => shared
                    .store
                    .find_all_by_name(&t)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|s| s.session_id)
                    .collect(),
            };
            found.retain(|id| in_tree(id));
            match found.as_slice() {
                [id] => {
                    params["terminal"] = Value::String(id.clone());
                    Ok(())
                }
                [] => Err(forbidden(format!(
                    "no session {t} in this session's run tree"
                ))),
                _ => Err(err("ambiguous", format!("{t} is ambiguous: use pod/tN"))),
            }
        }
        m if m == "terminal.attach"
            || m == "terminal.put_begin"
            || ADDRESS_METHODS.contains(&m) =>
        {
            // `terminal.wait` without a terminal waits on the caller's children.
            let target = params
                .get("terminal")
                .and_then(Value::as_str)
                .filter(|t| !t.is_empty())
                .map(String::from);
            match target {
                Some(t) => {
                    let t = check(t).await?;
                    params["terminal"] = Value::String(t);
                    Ok(())
                }
                None if root.is_some() => Ok(()),
                None => Err(forbidden(
                    "name a terminal: no caller terminal was found for this client",
                )),
            }
        }
        _ => Err(forbidden(format!(
            "{method} is not available to hc in a worker pod"
        ))),
    }
}

/// Whose terminal `addr` (`pod/tN`) is: the owner its WAL row records, or
/// for a terminal the WAL has not seen yet, its pod's owner.
pub fn terminal_owner(shared: &Shared, addr: &str) -> Option<String> {
    match shared.store.get(addr).ok().flatten() {
        Some(s) => s.owner,
        None => split_address(addr).and_then(|(pod, _)| shared.registry.owner_of_pod(pod)),
    }
}

fn owned_by(shared: &Shared, addr: &str, login: &str) -> bool {
    terminal_owner(shared, addr).as_deref() == Some(login)
}

/// A user's terminal reference as `pod/tN`. `pod/tN` and `pod/name` must be
/// theirs; a bare name or `tN` means one of their own sessions (a running
/// one wins over finished ones), never someone else's.
async fn resolve_owned(shared: &Shared, login: &str, addr: &str) -> Result<String, Reply> {
    let a = if addr.contains('/') {
        canonical(shared, addr).await?
    } else {
        let mine: Vec<PersistedSession> = shared
            .store
            .list()
            .unwrap_or_default()
            .into_iter()
            .filter(|s| s.owner.as_deref() == Some(login))
            .filter(|s| {
                s.name.as_deref() == Some(addr)
                    || s.session_id.split_once('/').is_some_and(|(_, l)| l == addr)
            })
            .collect();
        let running = mine.iter().any(|s| s.state == SessionState::Running);
        let mut ids: Vec<String> = mine
            .into_iter()
            .filter(|s| !running || s.state == SessionState::Running)
            .map(|s| s.session_id)
            .collect();
        ids.sort();
        ids.dedup();
        match ids.len() {
            0 => return Err(err("not_found", format!("you have no terminal {addr}"))),
            1 => ids.remove(0),
            _ => {
                let pairs: Vec<(String, String)> = ids
                    .iter()
                    .filter_map(|i| i.split_once('/'))
                    .map(|(p, l)| (p.to_string(), l.to_string()))
                    .collect();
                return Err(ambiguous(addr, &pairs));
            }
        }
    };
    if owned_by(shared, &a, login) {
        Ok(a)
    } else {
        Err(forbidden(format!("{addr} is not one of your sessions")))
    }
}

/// What a tailnet user (role `user`) may do: their own sessions, nothing of
/// anyone else's, and nothing that reaches past sessions (`machine.exec`,
/// `file.*`, `doc.*`, moving a session, the admission switch).
///
/// On success, a terminal the call targets is rewritten to its `pod/tN`, so
/// the handler routes exactly what was checked.
async fn gate_user(
    shared: &Shared,
    user: &ClientIdentity,
    method: &str,
    params: &mut Value,
) -> Result<(), Reply> {
    if !params.is_object() {
        *params = json!({});
    }
    // hc outside the cluster names its caller by process id, which means
    // nothing here; it must not stand for a terminal either.
    params.as_object_mut().expect("object").remove("caller");
    let nonempty = |p: &Value, k: &str| {
        p.get(k)
            .and_then(Value::as_str)
            .filter(|t| !t.is_empty())
            .map(String::from)
    };
    match method {
        "hello" | "server.status" | "machine.list" | "templates.list" | "rpc.discover"
        | "cluster.status" | "cluster.whoami" => Ok(()),
        // Their own documents only: ~/... (user/<their login>/...), never on a pod.
        "doc.get" | "doc.set" | "doc.list" => {
            let key = if method == "doc.list" {
                "prefix"
            } else {
                "name"
            };
            let name = nonempty(params, key).unwrap_or_default();
            let own = format!("{USER_DOC_PREFIX}{}/", user.login);
            if params.get("on").is_some() || !(name.starts_with("~/") || name.starts_with(&own)) {
                return Err(forbidden(format!(
                    "{method} is for your own documents: name them ~/..."
                )));
            }
            Ok(())
        }
        // Bound to a transfer this connection began (checked at put_begin).
        "terminal.put_chunk" | "terminal.put_finish" | "terminal.put_abort" => Ok(()),
        "terminal.list" | "events.subscribe" | "terminal.run" => {
            for key in ["terminal", "children_of", "parent"] {
                if method == "terminal.run" && key != "parent" {
                    continue;
                }
                if let Some(t) = nonempty(params, key) {
                    params[key] = Value::String(resolve_owned(shared, &user.login, &t).await?);
                }
            }
            Ok(())
        }
        "cluster.resume" => {
            if params.get("allow_relocate").and_then(Value::as_bool) == Some(true) {
                return Err(forbidden(
                    "moving a session to another worker (allow_relocate) is for admins",
                ));
            }
            let t = nonempty(params, "terminal").unwrap_or_default();
            let mut found: Vec<String> = match shared.store.get(&t).ok().flatten() {
                Some(s) => vec![s.session_id],
                None => shared
                    .store
                    .find_all_by_name(&t)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|s| s.session_id)
                    .collect(),
            };
            found.retain(|id| owned_by(shared, id, &user.login));
            match found.as_slice() {
                [id] => {
                    params["terminal"] = Value::String(id.clone());
                    Ok(())
                }
                [] => Err(forbidden(format!("you have no session {t}"))),
                _ => Err(err("ambiguous", format!("{t} is ambiguous: use pod/tN"))),
            }
        }
        m if m == "terminal.attach"
            || m == "terminal.put_begin"
            || ADDRESS_METHODS.contains(&m) =>
        {
            match nonempty(params, "terminal") {
                Some(t) => {
                    params["terminal"] =
                        Value::String(resolve_owned(shared, &user.login, &t).await?);
                    Ok(())
                }
                None => Err(forbidden("name a terminal")),
            }
        }
        _ => Err(forbidden(format!("{method} is for admins"))),
    }
}

/// What a workload (lane 2) may do: run, watch and drive sessions in its own
/// pools (`terminal.run/get/read/send/keys/wait/interrupt/kill/rm/label`,
/// `terminal.list`, `events.subscribe`, `cluster.resume` without
/// relocation), and `machine.exec`/`file.*` on its pools' pods. Never
/// `terminal.attach` (no human steering), `doc.*`, `cluster.admission`,
/// scaling, relocation, puts, or anything of anyone else's.
///
/// On success, a terminal the call targets is rewritten to its `pod/tN`, so
/// the handler routes exactly what was checked.
async fn gate_workload(
    shared: &Shared,
    w: &WorkloadIdentity,
    method: &str,
    params: &mut Value,
) -> Result<(), Reply> {
    if !params.is_object() {
        *params = json!({});
    }
    // A workload is not a terminal; it names no caller.
    params.as_object_mut().expect("object").remove("caller");
    let me = w.service_account.as_str();
    let nonempty = |p: &Value, k: &str| {
        p.get(k)
            .and_then(Value::as_str)
            .filter(|t| !t.is_empty())
            .map(String::from)
    };
    match method {
        "hello" | "server.status" | "machine.list" | "templates.list" | "rpc.discover"
        | "cluster.status" | "cluster.whoami" => Ok(()),
        "terminal.list" | "events.subscribe" | "terminal.run" => {
            for key in ["terminal", "children_of", "parent"] {
                if method == "terminal.run" && key != "parent" {
                    continue;
                }
                if let Some(t) = nonempty(params, key) {
                    params[key] = Value::String(resolve_owned(shared, me, &t).await?);
                }
            }
            Ok(())
        }
        "cluster.resume" => {
            if params.get("allow_relocate").and_then(Value::as_bool) == Some(true) {
                return Err(forbidden(
                    "workloads do not move sessions to another worker (allow_relocate)",
                ));
            }
            let t = nonempty(params, "terminal").unwrap_or_default();
            let mut found: Vec<String> = match shared.store.get(&t).ok().flatten() {
                Some(s) => vec![s.session_id],
                None => shared
                    .store
                    .find_all_by_name(&t)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|s| s.session_id)
                    .collect(),
            };
            found.retain(|id| owned_by(shared, id, me));
            match found.as_slice() {
                [id] => {
                    params["terminal"] = Value::String(id.clone());
                    Ok(())
                }
                [] => Err(forbidden(format!("you have no session {t}"))),
                _ => Err(err("ambiguous", format!("{t} is ambiguous: use pod/tN"))),
            }
        }
        "terminal.get" | "terminal.read" | "terminal.send" | "terminal.keys" | "terminal.wait"
        | "terminal.interrupt" | "terminal.kill" | "terminal.rm" | "terminal.label" => {
            match nonempty(params, "terminal") {
                Some(t) => {
                    params["terminal"] = Value::String(resolve_owned(shared, me, &t).await?);
                    Ok(())
                }
                None => Err(forbidden("name a terminal")),
            }
        }
        "machine.exec" | "file.read" | "file.write" | "file.edit" => {
            let on = nonempty(params, "on").ok_or_else(|| {
                forbidden(format!("{method} needs on: <pod>, one of your pools' pods"))
            })?;
            let pod = split_address(&on).map(|(p, _)| p).unwrap_or(&on);
            if shared.registry.owner_of_pod(pod).as_deref() == Some(me) {
                Ok(())
            } else {
                Err(forbidden(format!("{pod} is not one of your pools' pods")))
            }
        }
        "terminal.attach" => Err(forbidden(
            "terminal.attach is for people: workloads drive sessions through the API only",
        )),
        _ => Err(forbidden(format!("{method} is not available to workloads"))),
    }
}

/// Which terminals a caller may see: an in-pod client its run tree, a user
/// their own sessions; `None` for operators and admins (everything).
fn visible_to(shared: &Arc<Shared>, caller: Caller<'_>) -> Option<Visible> {
    match caller {
        Caller::Pod(o) => {
            let root = o.root();
            let shared = shared.clone();
            Some(Arc::new(move |t: &Value| {
                let addr = t.as_str().unwrap_or("");
                root.as_deref()
                    .is_some_and(|r| shared.store.in_tree(r, addr).unwrap_or(false))
            }) as Visible)
        }
        c => c.scope().map(|login| {
            let login = login.to_string();
            let shared = shared.clone();
            Arc::new(move |t: &Value| owned_by(&shared, t.as_str().unwrap_or(""), &login))
                as Visible
        }),
    }
}

/// A terminal reference as `pod/tN`, the key the cluster's records use.
async fn canonical(shared: &Shared, addr: &str) -> Result<String, Reply> {
    let (pod, local) = resolve(shared, addr).await?;
    if is_local_address(&local) {
        return Ok(hcwire::qualify(&pod, &local));
    }
    // `pod/name`: ask that pod which terminal the name is.
    let t = tokio::time::timeout(
        shared.cfg.ls_timeout,
        upstream::call(shared, &pod, "terminal.get", json!({"terminal": local})),
    )
    .await;
    match t {
        Ok(Ok(t)) => match t.get("address").and_then(Value::as_str) {
            Some(a) if is_local_address(a) => Ok(hcwire::qualify(&pod, a)),
            _ => Err(err("not_found", format!("no terminal {addr}"))),
        },
        Ok(Err(e)) => Err(rpc_err(e)),
        Err(_) => Err(err("unavailable", format!("{pod} did not answer in time"))),
    }
}

/// `t7`: a core's own address for a terminal (anything else is a name).
fn is_local_address(a: &str) -> bool {
    a.strip_prefix('t')
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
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
            return Err(offline(format!(
                "worker {pod} is offline; its sessions are orphaned (cluster.resume recovers them)"
            )));
        }
        return Err(err("machine_unknown", format!("no worker named {pod}")));
    }
    // A name the cluster has on record, on a pod that is up. A running
    // terminal wins over finished ones of the same name: a name reused after
    // its first holder ended is not ambiguous.
    let on_record: Vec<_> = shared
        .store
        .find_all_by_name(addr)
        .unwrap_or_default()
        .into_iter()
        .filter(|s| shared.registry.contains(&s.pod_name))
        .collect();
    let running = on_record
        .iter()
        .any(|s| s.state == crate::store::SessionState::Running);
    let mut known: Vec<(String, String)> = on_record
        .into_iter()
        .filter(|s| !running || s.state == crate::store::SessionState::Running)
        .map(|s| {
            let local = s
                .session_id
                .split_once('/')
                .map(|x| x.1.to_string())
                .unwrap_or(s.session_id.clone());
            (s.pod_name, local)
        })
        .collect();
    known.sort();
    known.dedup();
    if known.len() == 1 {
        return Ok(known.remove(0));
    }
    if known.len() > 1 {
        return Err(ambiguous(addr, &known));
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
    let mut found: Vec<(String, String)> = futures::future::join_all(lookups)
        .await
        .into_iter()
        .flatten()
        .collect();
    match found.len() {
        0 => Err(err(
            "not_found",
            format!("no terminal {addr} on any worker"),
        )),
        1 => Ok(found.remove(0)),
        // Two pods answer to the same name: picking one would let a pod
        // capture calls meant for another by taking a name first.
        _ => Err(ambiguous(addr, &found)),
    }
}

fn ambiguous(addr: &str, found: &[(String, String)]) -> Reply {
    let options: Vec<String> = found.iter().map(|(p, l)| hcwire::qualify(p, l)).collect();
    Reply::Err(json!({
        "code": -32000,
        "message": format!("{addr} is ambiguous: use pod/tN ({})", options.join(", ")),
        "data": {"kind": "ambiguous", "candidates": options},
    }))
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
    if method == "terminal.rm" || method == "terminal.kill" {
        if let Reply::Raw(raw) = &reply {
            if raw.get("error").is_none() {
                shared.registry.holder_gone(&pod, &local);
                if method == "terminal.rm" {
                    let _ = shared.store.remove(&hcwire::qualify(&pod, &local));
                }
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
        ms.push(json!({"name": "cluster.resume", "summary": "herdr-cluster: bring back a session from the WAL, on its pod or (allow_relocate) elsewhere, under its original name (or name).",
            "params": [{"name": "terminal", "required": true, "schema": {"type": "string"}}, {"name": "allow_relocate", "required": false, "schema": {"type": "boolean"}}, {"name": "name", "required": false, "schema": {"type": "string"}}],
            "result": {"name": "result", "schema": {"type": "object"}}}));
        ms.push(json!({"name": "cluster.whoami", "summary": "herdr-cluster: who the cluster takes you for, and your pods' account health, drain state and heartbeat age.", "params": [], "result": {"name": "result", "schema": {"type": "object"}}}));
    }
    raw
}

/// The pod a `machine.exec`/`file.*` without `on` means. Clients that open a
/// workspace view on the cluster (the herdr app) send only a `cwd` (and
/// `file.*` a `path`), never a terminal, so:
///
/// 1. the pod of the caller's running terminal whose `cwd` holds the call's
///    absolute `cwd` (`file.*` without one: its absolute `path`), longest
///    match winning; matches on more than one pod are `ambiguous`, and a
///    match on a pod the caller cannot pin to is refused (never routed
///    elsewhere);
/// 2. else the caller's only connected pod, when their pool has exactly one;
/// 3. else, for a call that names no folder at all (no `cwd`, no absolute
///    `path`), their home pod: the lowest connected pod of their default
///    pool (default variant, no node set; an admin's legacy pool), so
///    machine-wide tools (the app's per-machine records) keep one place;
/// 4. else `usage`, listing the workers.
///
/// Only terminals the caller sees count ([`visible_to`]), and the pod chosen
/// is always one the caller could pin a run to ([`may_pin`]: an admin's own
/// pool and unowned pods, an operator's every pod), so a default never
/// reaches further than an explicit `on` would. Tailnet users and
/// workloads never get here: their gates refuse or require `on` first.
fn default_on(
    shared: &Arc<Shared>,
    caller: Caller<'_>,
    method: &str,
    params: &Value,
) -> Result<String, Reply> {
    let pool = pool_for(shared, run_owner(shared, caller).as_ref()).ok();
    let targetable = |pod: &str| {
        shared.registry.contains(pod)
            && pool
                .as_ref()
                .is_some_and(|p| may_pin(shared, caller, p, pod))
    };
    let absolute = |k: &str| {
        params
            .get(k)
            .and_then(Value::as_str)
            .filter(|v| v.starts_with('/'))
    };
    let cwd = match params.get("cwd").and_then(Value::as_str) {
        Some(c) if !c.is_empty() => absolute("cwd"),
        _ if method.starts_with("file.") => absolute("path"),
        _ => None,
    };
    if let Some(cwd) = cwd {
        let visible = visible_to(shared, caller);
        let mut best = 0;
        let mut pods: Vec<String> = Vec::new();
        for s in shared.store.list().unwrap_or_default() {
            if s.state != SessionState::Running || !shared.registry.contains(&s.pod_name) {
                continue;
            }
            if let Some(v) = &visible {
                if !v(&Value::String(s.session_id.clone())) {
                    continue;
                }
            }
            let Some(len) = cwd_holds(&s.cwd, cwd) else {
                continue;
            };
            if len > best {
                best = len;
                pods.clear();
            }
            if len == best && !pods.contains(&s.pod_name) {
                pods.push(s.pod_name);
            }
        }
        pods.sort();
        match pods.len() {
            0 => {}
            // The terminal it is about is on a pod the caller could not pin
            // to: say so rather than run it on a pod of their own.
            1 if !targetable(&pods[0]) => {
                return Err(err(
                    "usage",
                    format!(
                        "{method} needs on: <pod>: {cwd} is in a terminal on {}, which is not \
                         one of your workers; name the pod with on: to reach it",
                        pods[0]
                    ),
                ))
            }
            1 => return Ok(pods.remove(0)),
            _ => {
                return Err(Reply::Err(json!({
                    "code": -32000,
                    "message": format!(
                        "{method} needs on: <pod>: {cwd} is in terminals on more than one worker ({})",
                        pods.join(", ")
                    ),
                    "data": {"kind": "ambiguous", "candidates": pods},
                })))
            }
        }
    }
    let mine: Vec<String> = shared
        .registry
        .pod_names()
        .into_iter()
        .filter(|p| pool.as_ref().is_some_and(|pl| pool_has(shared, pl, p)))
        .collect();
    if let [only] = mine.as_slice() {
        return Ok(only.clone());
    }
    if cwd.is_none() {
        let owner = run_owner(shared, caller);
        let home = pool_for_variant(shared, owner.as_ref(), None, None).ok();
        let mut homes: Vec<&String> = mine
            .iter()
            .filter(|p| home.as_ref().is_some_and(|h| pool_has(shared, h, p)))
            .collect();
        // By ordinal: herdr-worker-2 before herdr-worker-10.
        homes.sort_by_key(|p| (p.len(), p.as_str()));
        if let Some(first) = homes.first() {
            return Ok((*first).clone());
        }
    }
    let why = match cwd {
        Some(c) => format!("no terminal of yours is in {c} or a folder above it"),
        None => "no absolute cwd to match a terminal".to_string(),
    };
    Err(err(
        "usage",
        format!(
            "{method} needs on: <pod> ({why}, and you have {} workers; workers: {})",
            mine.len(),
            shared.registry.pod_names().join(", ")
        ),
    ))
}

/// How long `dir` is when it holds `path` (is it or one of its parents).
fn cwd_holds(dir: &str, path: &str) -> Option<usize> {
    if !dir.starts_with('/') {
        return None;
    }
    let dir = dir.trim_end_matches('/');
    let path = path.trim_end_matches('/');
    let under = dir.is_empty() || path == dir || path.strip_prefix(dir)?.starts_with('/');
    under.then_some(dir.len())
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
                return not_connected(shared, &pod);
            }
            let obj = params.as_object_mut().expect("object");
            match rest {
                Some(r) => obj.insert("on".into(), Value::String(r)),
                None => obj.remove("on"),
            };
            forward(shared, &pod, method, params).await
        }
        None if local_docs => err(
            "usage",
            format!("{method} without on: is the cluster's own"),
        ),
        None => err(
            "usage",
            format!(
                "{method} needs on: <pod> (workers: {})",
                shared.registry.pod_names().join(", ")
            ),
        ),
    }
}

/// Documents the cluster keeps for itself (its core id); clients may read
/// them but not write them.
pub const RESERVED_DOC_PREFIX: &str = "__herdr_cluster/";

/// A person's own documents: `~/<name>` is `user/<login>/<name>` (the
/// operator's: `user/operator/`). Nobody else reads or writes them, admins
/// included.
pub const USER_DOC_PREFIX: &str = "user/";

/// Where `~/` points for `caller`, or `None` (pods and workloads have none).
fn home_docs(caller: Caller<'_>) -> Option<String> {
    match caller {
        Caller::Operator => Some(format!("{USER_DOC_PREFIX}operator/")),
        Caller::Person(id) => Some(format!("{USER_DOC_PREFIX}{}/", id.login)),
        Caller::Pod(_) | Caller::Workload(_) => None,
    }
}

/// The stored name for `name` as `caller` gave it: `~/` expanded; another
/// person's `user/<login>/` refused.
fn doc_name(caller: Caller<'_>, name: &str) -> Result<String, Reply> {
    let home = home_docs(caller);
    if let Some(rest) = name.strip_prefix("~/") {
        return match home {
            Some(h) => Ok(format!("{h}{rest}")),
            None => Err(forbidden("~/ documents are a person's own")),
        };
    }
    if name.starts_with(USER_DOC_PREFIX) && !matches!(caller, Caller::Operator) {
        let mine = home.as_deref().is_some_and(|h| name.starts_with(h));
        if !mine {
            return Err(forbidden(
                "another person's documents (user/...) are theirs alone",
            ));
        }
    }
    Ok(name.to_string())
}

/// The second tailnet's own copy of the shared documents (the app's layout,
/// `herdr-app`, among them): it is another core to its people.
pub const TAILNET2_DOC_PREFIX: &str = "tailnet2/";

/// A shared document name as `caller` sees it: the second tailnet's are under
/// [`TAILNET2_DOC_PREFIX`]; people's own (`user/`) and the cluster's are not.
fn shared_doc(caller: Caller<'_>, name: String) -> String {
    if caller.second()
        && !name.starts_with(USER_DOC_PREFIX)
        && !name.starts_with(RESERVED_DOC_PREFIX)
    {
        format!("{TAILNET2_DOC_PREFIX}{name}")
    } else {
        name
    }
}

/// The herdr app's layout document (one per core it shows: the first tailnet's
/// and the second's).
fn is_app_layout(stored: &str) -> bool {
    stored == "herdr-app" || stored == format!("{TAILNET2_DOC_PREFIX}herdr-app")
}

/// Works around the herdr app saving a cluster pane's terminal with its own
/// machine prefix (`k3s/pod/t4` for `pod/t4`): read back, that becomes
/// `k3s/k3s/pod/t4`, matches no terminal, and the app adopts the session again
/// in a new pane, every time. A cluster terminal is always `pod/tN`, so a
/// longer one keeps its last two parts; then a terminal shown by an earlier
/// pane is dropped from later ones. Returns whether anything changed.
pub fn fix_app_layout(doc: &mut Value) -> bool {
    fn walk(node: &mut Value, seen: &mut std::collections::HashSet<String>, changed: &mut bool) {
        if let Some(t) = node.pointer_mut("/content/terminal") {
            if let Some(s) = t.as_str() {
                let parts: Vec<&str> = s.split('/').collect();
                if parts.len() > 2 {
                    *t = Value::String(parts[parts.len() - 2..].join("/"));
                    *changed = true;
                }
            }
        }
        if let Some(children) = node.get_mut("children").and_then(Value::as_array_mut) {
            let before = children.len();
            children.retain_mut(|c| {
                walk(c, seen, changed);
                match c.pointer("/content/terminal").and_then(Value::as_str) {
                    Some(t) => seen.insert(t.to_string()),
                    None => true,
                }
            });
            *changed |= children.len() != before;
        }
    }
    let mut changed = false;
    let mut seen = std::collections::HashSet::new();
    if let Some(spaces) = doc.get_mut("spaces").and_then(Value::as_array_mut) {
        for space in spaces {
            if let Some(tabs) = space.get_mut("tabs").and_then(Value::as_array_mut) {
                for tab in tabs {
                    if let Some(root) = tab.get_mut("root") {
                        walk(root, &mut seen, &mut changed);
                    }
                }
            }
        }
    }
    changed
}

fn local_doc(shared: &Shared, caller: Caller<'_>, method: &str, params: &Value) -> Reply {
    if method == "doc.list" {
        let given = params.get("prefix").and_then(Value::as_str).unwrap_or("");
        let prefix = match doc_name(caller, given) {
            Ok(p) => shared_doc(caller, p),
            Err(r) => return r,
        };
        let home = home_docs(caller);
        return match shared.store.doc_list(&prefix) {
            Ok(docs) => {
                let docs: Vec<Value> = docs
                    .into_iter()
                    // Listing from the top skips other people's user/ documents.
                    .filter(|(n, ..)| {
                        !n.starts_with(USER_DOC_PREFIX)
                            || matches!(caller, Caller::Operator)
                            || home.as_deref().is_some_and(|h| n.starts_with(h))
                    })
                    .map(|(n, version, bytes)| {
                        // Named back the way they were asked for.
                        let n = match caller.second() {
                            true => n
                                .strip_prefix(TAILNET2_DOC_PREFIX)
                                .map_or(n.clone(), String::from),
                            false => n,
                        };
                        let name = match (&home, given.starts_with("~/")) {
                            (Some(h), true) => n
                                .strip_prefix(h.as_str())
                                .map_or(n.clone(), |r| format!("~/{r}")),
                            _ => n,
                        };
                        json!({"name": name, "version": version, "bytes": bytes})
                    })
                    .collect();
                Reply::Ok(json!({"docs": docs}))
            }
            Err(e) => err("internal", e.to_string()),
        };
    }
    let Some(name) = params.get("name").and_then(Value::as_str) else {
        return err("usage", "name is required");
    };
    let name = match doc_name(caller, name) {
        Ok(n) => shared_doc(caller, n),
        Err(r) => return r,
    };
    let name = name.as_str();
    if method == "doc.get" {
        return match shared.store.doc_get(name) {
            Ok((mut value, version)) => {
                if is_app_layout(name) {
                    fix_app_layout(&mut value);
                }
                Reply::Ok(json!({"value": value, "version": version}))
            }
            Err(e) => err("internal", e.to_string()),
        };
    }
    if name.starts_with(RESERVED_DOC_PREFIX) {
        return err(
            "refused",
            format!("documents under {RESERVED_DOC_PREFIX} belong to herdr-cluster"),
        );
    }
    let mut value = params.get("value").cloned().unwrap_or(Value::Null);
    if is_app_layout(name) && fix_app_layout(&mut value) {
        tracing::debug!(doc = name, "app layout: cluster pane addresses fixed");
    }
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
        Err(crate::store::StoreError::Quota(q)) => err("quota", q),
        Err(e) => err("internal", e.to_string()),
    }
}

// ---------------------------------------------------------------------------
// Status

fn server_status(shared: &Shared, user: Option<&str>, second: bool) -> Value {
    let (mut live, mut finished) = (0u64, 0u64);
    if let Some(login) = user {
        for s in shared.store.list().unwrap_or_default() {
            if s.owner.as_deref() == Some(login) {
                match s.state {
                    SessionState::Running => live += 1,
                    _ => finished += 1,
                }
            }
        }
    }
    let pods = if user.is_none() {
        shared.registry.pod_names()
    } else {
        Vec::new()
    };
    for pod in pods {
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
        "core": {"id": core_id_for(shared, second), "name": shared.cfg.name},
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

fn machine_list(shared: &Shared, user: Option<&str>) -> Value {
    let pods = match user {
        Some(login) => shared.registry.pods_of_owner(login),
        None => shared.registry.pod_names(),
    };
    let machines: Vec<Value> = pods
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
        "admission": {"open": shared.admission_open.load(Ordering::SeqCst)},
    })
}

/// `cluster.whoami`: who the cluster takes this connection for, and the
/// state of the pods that are its own (all pods for an operator). Cheap:
/// answered from memory, it takes no session slot and asks no pod.
fn whoami(conn: &Conn) -> Value {
    let shared = &conn.shared;
    let (you, pods) = match conn.caller() {
        Caller::Operator => (
            json!({"kind": "operator", "login": null, "role": "admin"}),
            shared.registry.pod_names(),
        ),
        Caller::Person(id) => (
            json!({"kind": "person", "login": id.login, "display_name": id.display_name,
                   "node": id.node, "role": id.role.as_str()}),
            shared.registry.pods_of_owner(&id.login),
        ),
        Caller::Workload(w) => (
            json!({"kind": "workload", "login": w.service_account, "role": "workload",
                   "pools": w.pools}),
            shared.registry.pods_of_owner(&w.service_account),
        ),
        Caller::Pod(o) => (
            json!({"kind": "pod", "login": null, "role": "pod", "pod": o.pod,
                   "terminal": o.root()}),
            vec![o.pod.clone()],
        ),
    };
    // A person's (or a pod tree owner's) variants and their state.
    let owner = match conn.caller() {
        Caller::Workload(_) => None,
        c => run_owner(shared, c),
    };
    let variants = match (conn.caller(), &owner) {
        (Caller::Workload(_), _) | (Caller::Pod(_), None) => None,
        _ => Some(variant_states(shared, owner.as_ref())),
    };
    let nodes = variants.as_ref().map(|_| node_sets(shared, owner.as_ref()));
    let scope = conn.caller().scope().map(String::from);
    let running = shared
        .store
        .list()
        .unwrap_or_default()
        .into_iter()
        .filter(|s| s.state == SessionState::Running)
        .filter(|s| scope.is_none() || s.owner == scope)
        .count();
    json!({
        "cluster": shared.cfg.name,
        "version": shared.core_version(),
        "you": you,
        "connection": conn.id,
        "pods": shared.registry.brief(&pods),
        "variants": variants,
        "nodes": nodes,
        "sessions": {"running": running},
        "max_sessions": scope.as_deref().map(|l| quota_for(shared, l)),
        "admission": {"open": shared.admission_open.load(Ordering::SeqCst)},
    })
}

/// `owner`'s node sets (`herdr.dev/node`), each with its node, variant and
/// state as in [`variant_states`]: a run labelled `herdr-cluster/node`
/// (and `herdr.dev/variant`) goes there.
fn node_sets(shared: &Shared, owner: Option<&Owner>) -> Value {
    let mut sets: Vec<crate::registry::WorkerSet> = owner
        .map(|o| shared.registry.sets_of_owner(&o.login))
        .unwrap_or_default()
        .into_iter()
        .filter(|s| !s.is_pool() && s.node.is_some())
        .collect();
    sets.sort_by(|a, b| (&a.node, &a.variant).cmp(&(&b.node, &b.variant)));
    let out: Vec<Value> = sets
        .iter()
        .map(|s| {
            let pods: Vec<String> = shared
                .registry
                .pod_names()
                .into_iter()
                .filter(|p| shared.registry.set_of(p).is_some_and(|x| x.name == s.name))
                .collect();
            let state = if !pods.is_empty() {
                "up"
            } else if s.replicas.unwrap_or(0) > 0 {
                "starting"
            } else {
                "off"
            };
            json!({"node": s.node, "variant": s.variant_or_default(), "set": s.name,
                "state": state, "replicas": s.replicas, "connected": pods})
        })
        .collect();
    json!(out)
}

/// Each variant `owner` may run (`herdr.dev/variant`), with its sets and a
/// `state`: `up` (a pod connected), `starting` (scaled up, no pod yet) or
/// `off` (scaled to 0; a run scales it to 1).
fn variant_states(shared: &Shared, owner: Option<&Owner>) -> Value {
    let sets = shared.registry.worker_sets();
    let out: Vec<Value> = variants_of(shared, owner)
        .into_iter()
        .map(|v| {
            let names = match pool_for_variant(
                shared,
                owner,
                Some(v.as_str()).filter(|v| *v != DEFAULT_VARIANT),
                None,
            ) {
                Ok(Pool::Sets(n)) => n,
                Ok(Pool::Admin { legacy }) => vec![legacy],
                _ => Vec::new(),
            };
            let mut state = "off";
            let sets: Vec<Value> = names
                .iter()
                .map(|n| {
                    let replicas = sets.iter().find(|s| &s.name == n).and_then(|s| s.replicas);
                    let pods: Vec<String> = shared
                        .registry
                        .pod_names()
                        .into_iter()
                        .filter(|p| shared.registry.set_of(p).is_some_and(|s| &s.name == n))
                        .collect();
                    if !pods.is_empty() {
                        state = "up";
                    } else if replicas.unwrap_or(0) > 0 && state == "off" {
                        state = "starting";
                    }
                    json!({"set": n, "replicas": replicas, "connected": pods})
                })
                .collect();
            json!({"variant": v, "state": state, "sets": sets})
        })
        .collect();
    json!(out)
}

/// `cluster.status` for a tailnet user: their own sessions and queue.
fn user_status(shared: &Shared, user: &ClientIdentity) -> Value {
    let mine: Vec<PersistedSession> = shared
        .store
        .list()
        .unwrap_or_default()
        .into_iter()
        .filter(|s| s.owner.as_deref() == Some(user.login.as_str()))
        .collect();
    let count = |f: fn(&SessionState) -> bool| mine.iter().filter(|s| f(&s.state)).count();
    json!({
        "name": shared.cfg.name,
        "you": {"login": user.login, "role": user.role.as_str(), "node": user.node},
        "sessions": {
            "running": count(|s| *s == SessionState::Running),
            "orphaned": count(|s| *s == SessionState::Orphaned),
            "exited": count(|s| matches!(s, SessionState::Exited(_))),
        },
        "queued": shared.admission.queued_for(Some(&user.login)),
        "workers": shared.registry.sets_of_owner(&user.login).into_iter().map(|s| json!({
            "set": s.name,
            "variant": s.variant_or_default(),
            "replicas": s.replicas,
        })).collect::<Vec<_>>(),
        "connected": shared.registry.pods_of_owner(&user.login),
        "max_sessions": shared.cfg.max_sessions_per_user,
        "admission": {"open": shared.admission_open.load(Ordering::SeqCst)},
    })
}

/// `cluster.status` for a workload: its pools, sessions, queue and quota.
fn workload_status(shared: &Shared, w: &WorkloadIdentity) -> Value {
    let me = w.service_account.as_str();
    let mine: Vec<PersistedSession> = shared
        .store
        .list()
        .unwrap_or_default()
        .into_iter()
        .filter(|s| s.owner.as_deref() == Some(me))
        .collect();
    let count = |f: fn(&SessionState) -> bool| mine.iter().filter(|s| f(&s.state)).count();
    json!({
        "name": shared.cfg.name,
        "you": {"service_account": me, "role": "workload", "pools": w.pools},
        "sessions": {
            "running": count(|s| *s == SessionState::Running),
            "orphaned": count(|s| *s == SessionState::Orphaned),
            "exited": count(|s| matches!(s, SessionState::Exited(_))),
        },
        "queued": shared.admission.queued_for(Some(me)),
        "workers": shared.registry.sets_of_owner(me).into_iter().map(|s| json!({
            "set": s.name,
            "pool": s.pool,
            "replicas": s.replicas,
            "max_replicas": s.max_replicas.unwrap_or(1),
            "sessions_per_pod": s.sessions_per_pod.unwrap_or(1),
        })).collect::<Vec<_>>(),
        "connected": shared.registry.pods_of_owner(me),
        "pools": shared.registry.pool_summaries(&w.pools),
        "max_sessions": quota_for(shared, me),
        "admission": {"open": shared.admission_open.load(Ordering::SeqCst)},
    })
}

/// `cluster.admission {open?}`: admins open or close admission for users'
/// runs (a kill switch); the state survives restarts.
fn cluster_admission(shared: &Shared, caller: Caller<'_>, params: &Value) -> Reply {
    if !caller.admin() {
        return forbidden("cluster.admission is for admins");
    }
    if let Some(open) = params.get("open").and_then(Value::as_bool) {
        if let Err(e) = shared
            .store
            .doc_set(crate::ADMISSION_DOC, &json!({"open": open}), None)
        {
            return err("internal", e.to_string());
        }
        shared.admission_open.store(open, Ordering::SeqCst);
        tracing::warn!(open, "admission for users' runs changed");
    }
    Reply::Ok(json!({"open": shared.admission_open.load(Ordering::SeqCst)}))
}

// ---------------------------------------------------------------------------
// terminal.list

/// `only`: ask just these pods (a user's own).
async fn terminal_list(
    shared: &Shared,
    params: Value,
    visible: Option<Visible>,
    only: Option<Vec<String>>,
) -> Reply {
    let pods = only.unwrap_or_else(|| shared.registry.pod_names());
    // Placement labels are the cluster's, not the cores': filter on them here.
    let (params, placement_filter) = split_placement_filter(params);
    let calls = pods.iter().map(|pod| {
        let params = params.clone();
        async move {
            if let Some(v) = list_from_cache(shared, pod, &params) {
                return (pod.clone(), Ok(Ok(v)));
            }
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
                stamp_placement(&mut v, &pod, &placement_of(shared, &pod));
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
    if let Some(v) = visible {
        // An in-pod client sees its own run tree; a user, their sessions.
        terminals.retain(|t| v(&t["address"]));
    }
    terminals.retain(|t| {
        placement_filter
            .iter()
            .all(|(k, v)| t.get("labels").and_then(|l| l.get(k)) == Some(v))
    });
    Reply::Ok(json!({"terminals": terminals, "hidden_finished": hidden, "machines": machines}))
}

/// Labels the cluster puts on every terminal it reports from a pod: where it
/// runs. Computed per answer, so they follow a session restored elsewhere.
pub const POD_LABEL: &str = "herdr-cluster/pod";
pub const NODE_LABEL: &str = "herdr-cluster/node";
/// The image a terminal's pod runs: its set's variant (`default`, `rust`, ...).
pub const VARIANT_OUT_LABEL: &str = "herdr-cluster/variant";

/// Where a pod is, for the labels: its node (as its agent reported it) and its
/// set's variant; either empty when unknown.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Placement {
    pub node: String,
    pub variant: String,
}

impl Placement {
    /// On `node`, variant unknown.
    pub fn on(node: &str) -> Self {
        Placement {
            node: node.into(),
            variant: String::new(),
        }
    }
}

fn placement_of(shared: &Shared, pod: &str) -> Placement {
    Placement {
        node: shared
            .registry
            .with_pod(pod, |p| p.node.clone())
            .unwrap_or_default(),
        variant: shared
            .registry
            .set_of(pod)
            .map(|s| s.variant_or_default().to_string())
            .unwrap_or_default(),
    }
}

/// The placement labels into `l`: pod always, node and variant when known.
fn put_placement(l: &mut serde_json::Map<String, Value>, pod: &str, at: &Placement) {
    l.insert(POD_LABEL.into(), json!(pod));
    if !at.node.is_empty() {
        l.insert(NODE_LABEL.into(), json!(at.node));
    }
    if !at.variant.is_empty() {
        l.insert(VARIANT_OUT_LABEL.into(), json!(at.variant));
    }
}

/// Add `herdr-cluster/pod` and (when known) `herdr-cluster/node` and
/// `herdr-cluster/variant` to each terminal in a core result: `terminals[]` (list), `terminal` (get,
/// run), or the result itself when it is a terminal. A label the core already
/// has under those names is overwritten: the cluster's word is the truth.
pub fn stamp_placement(v: &mut Value, pod: &str, node: &Placement) {
    fn one(t: &mut Value, pod: &str, node: &Placement) {
        let Some(obj) = t.as_object_mut() else { return };
        if !obj.contains_key("address") {
            return;
        }
        let labels = obj.entry("labels").or_insert_with(|| json!({}));
        if !labels.is_object() {
            *labels = json!({});
        }
        let l = labels.as_object_mut().expect("labels is an object");
        put_placement(l, pod, node);
    }
    if let Some(Value::Array(ts)) = v.get_mut("terminals") {
        ts.iter_mut().for_each(|t| one(t, pod, node));
    } else if let Some(t) = v.get_mut("terminal").filter(|t| t.is_object()) {
        one(t, pod, node);
    } else {
        one(v, pod, node);
    }
}

/// An event's terminal carries the placement labels too: a `labels` event's
/// new label set (`data.labels`, the whole set), and a whole terminal in
/// `data` (created, restarted). Other events' data is left alone.
pub fn stamp_event(params: &mut Value, pod: &str, node: &Placement) {
    let labels_event = params.get("type").and_then(Value::as_str) == Some("labels");
    let Some(data) = params.get_mut("data") else {
        return;
    };
    if labels_event {
        if let Some(l) = data.get_mut("labels").and_then(Value::as_object_mut) {
            put_placement(l, pod, node);
        }
    } else if data.get("address").is_some() {
        stamp_placement(data, pod, node);
    }
}

/// `terminal.list` params without the placement labels, and those labels.
fn split_placement_filter(mut params: Value) -> (Value, serde_json::Map<String, Value>) {
    let mut taken = serde_json::Map::new();
    if let Some(l) = params.get_mut("labels").and_then(Value::as_object_mut) {
        for k in [POD_LABEL, NODE_LABEL, VARIANT_OUT_LABEL] {
            if let Some(v) = l.remove(k) {
                taken.insert(k.into(), v);
            }
        }
    }
    (params, taken)
}

/// `pod`'s answer to `terminal.list` from the list its agent reported, when
/// that list is fresh and the request is one the core's own filtering can
/// be reproduced for (`all`, `labels`); else `None` and the pod is asked.
fn list_from_cache(shared: &Shared, pod: &str, params: &Value) -> Option<Value> {
    let p = match params {
        Value::Null => &serde_json::Map::new(),
        Value::Object(p) => p,
        _ => return None,
    };
    if p.keys()
        .any(|k| !matches!(k.as_str(), "all" | "labels" | "caller"))
    {
        return None;
    }
    let all = match p.get("all") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        _ => return None,
    };
    let labels = match p.get("labels") {
        None | Some(Value::Null) => serde_json::Map::new(),
        Some(Value::Object(m)) if m.values().all(Value::is_string) => m.clone(),
        _ => return None,
    };
    let cached = shared.registry.cached_terminals(pod)?;
    Some(filter_terminals(&cached, all, &labels))
}

/// What herdr-core's `terminal.list` answers from its full list: terminals
/// carrying every label asked for, finished ones only with `all` (the rest
/// counted in `hidden_finished`), in the core's order.
pub fn filter_terminals(
    list: &[Value],
    all: bool,
    labels: &serde_json::Map<String, Value>,
) -> Value {
    let mut hidden = 0u64;
    let terminals: Vec<Value> = list
        .iter()
        .filter(|t| {
            labels
                .iter()
                .all(|(k, v)| t.get("labels").and_then(|l| l.get(k)) == Some(v))
        })
        .filter(|t| {
            let finished = t.get("state").and_then(Value::as_str) == Some("finished");
            if finished && !all {
                hidden += 1;
                return false;
            }
            true
        })
        .cloned()
        .collect();
    json!({"terminals": terminals, "hidden_finished": hidden, "machines": []})
}

#[cfg(test)]
mod list_tests {
    use super::*;

    #[test]
    fn placement_labels_on_events() {
        let mut created = json!({"type": "created", "terminal": "p/t1",
            "data": {"address": "p/t1", "labels": {"herdr.space": "s"}}});
        stamp_event(&mut created, "herdr-worker-0", &Placement::on("node-03"));
        assert_eq!(
            created["data"]["labels"],
            json!({"herdr.space": "s",
            "herdr-cluster/pod": "herdr-worker-0", "herdr-cluster/node": "node-03"})
        );
        // A labels event carries the whole new set: the placement stays in it.
        let mut labels =
            json!({"type": "labels", "terminal": "p/t1", "data": {"labels": {"probe": "1"}}});
        stamp_event(&mut labels, "herdr-worker-0", &Placement::on(""));
        assert_eq!(
            labels["data"]["labels"],
            json!({"probe": "1", "herdr-cluster/pod": "herdr-worker-0"})
        );
        // Other events' data is not a terminal: untouched.
        let mut status =
            json!({"type": "status", "terminal": "p/t1", "data": {"status": "working"}});
        let before = status.clone();
        stamp_event(&mut status, "herdr-worker-0", &Placement::on("node-03"));
        assert_eq!(status, before);
    }

    #[test]
    fn placement_labels_on_list_get_and_bare_terminals() {
        let mut list = json!({"terminals": [
            {"address": "p/t1", "labels": {"k": "v", "herdr-cluster/node": "lie"}},
            {"address": "p/t2"},
            {"address": "p/t3", "labels": null},
        ]});
        stamp_placement(&mut list, "p", &Placement::on("node-03"));
        for t in list["terminals"].as_array().unwrap() {
            assert_eq!(t["labels"]["herdr-cluster/pod"], "p");
            assert_eq!(t["labels"]["herdr-cluster/node"], "node-03");
        }
        assert_eq!(list["terminals"][0]["labels"]["k"], "v", "own labels kept");

        let mut get = json!({"terminal": {"address": "p/t1"}});
        stamp_placement(&mut get, "p", &Placement::on("n"));
        assert_eq!(get["terminal"]["labels"]["herdr-cluster/node"], "n");
        let mut bare = json!({"address": "p/t1"});
        stamp_placement(&mut bare, "p", &Placement::on(""));
        assert_eq!(
            bare["labels"],
            json!({"herdr-cluster/pod": "p"}),
            "no node: no node label"
        );
        let mut other = json!({"ok": true});
        stamp_placement(&mut other, "p", &Placement::on("n"));
        assert_eq!(other, json!({"ok": true}), "not a terminal: untouched");
    }

    #[test]
    fn placement_labels_carry_the_variant() {
        let at = Placement {
            node: "node-03".into(),
            variant: "rust".into(),
        };
        let mut t = json!({"address": "p/t1"});
        stamp_placement(&mut t, "p", &at);
        assert_eq!(
            t["labels"],
            json!({"herdr-cluster/pod": "p", "herdr-cluster/node": "node-03", "herdr-cluster/variant": "rust"})
        );
        let mut ev = json!({"type": "labels", "terminal": "p/t1", "data": {"labels": {}}});
        stamp_event(&mut ev, "p", &at);
        assert_eq!(ev["data"]["labels"]["herdr-cluster/variant"], "rust");
        let (_, f) = split_placement_filter(json!({"labels": {"herdr-cluster/variant": "rust"}}));
        assert_eq!(f.len(), 1, "the variant is filtered by the cluster too");
    }

    #[test]
    fn app_layout_drops_the_machine_prefix_and_repeated_panes() {
        let pane =
            |t: &str, id: &str| json!({"type": "block", "id": id, "content": {"terminal": t}});
        let mut doc = json!({"spaces": [{"id": "s", "tabs": [{"id": "t", "root": {"type": "row", "children": [
            pane("k3s/p/t4", "a"),
            pane("k3s/p/t4", "a:1"),
            pane("p/t4", "a:2"),
            pane("my-k3s/p/t7", "b"),
            pane("p/t9", "c"),
            {"type": "block", "id": "m", "content": {"mod": "files"}},
        ]}}]}]});
        assert!(fix_app_layout(&mut doc));
        let kids = doc
            .pointer("/spaces/0/tabs/0/root/children")
            .unwrap()
            .as_array()
            .unwrap();
        let got: Vec<(&str, Option<&str>)> = kids
            .iter()
            .map(|k| {
                (
                    k["id"].as_str().unwrap(),
                    k.pointer("/content/terminal").and_then(Value::as_str),
                )
            })
            .collect();
        assert_eq!(
            got,
            [
                ("a", Some("p/t4")),
                ("b", Some("p/t7")),
                ("c", Some("p/t9")),
                ("m", None)
            ]
        );
        // Already right: untouched.
        assert!(!fix_app_layout(&mut doc));
    }

    #[test]
    fn placement_filter_is_split_off() {
        let (p, f) = split_placement_filter(
            json!({"all": true, "labels": {"a": "1", "herdr-cluster/node": "n", "herdr-cluster/pod": "p"}}),
        );
        assert_eq!(p, json!({"all": true, "labels": {"a": "1"}}));
        assert_eq!(f.len(), 2);
        let (p, f) = split_placement_filter(json!({}));
        assert_eq!(p, json!({}));
        assert!(f.is_empty());
    }

    /// The answers hc 0.1.23's core gives for the same list.
    #[test]
    fn cached_lists_filter_like_the_core() {
        let list = vec![
            json!({"address": "t1", "state": "live", "labels": {"where": "a"}}),
            json!({"address": "t2", "state": "finished", "labels": {"where": "a"}}),
            json!({"address": "t3", "state": "finished", "labels": {}}),
            json!({"address": "t4", "state": "live"}),
        ];
        let none = serde_json::Map::new();
        let a: serde_json::Map<String, Value> =
            serde_json::from_value(json!({"where": "a"})).unwrap();
        let addrs = |v: &Value| -> Vec<String> {
            v["terminals"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| t["address"].as_str().unwrap().to_string())
                .collect()
        };
        let v = filter_terminals(&list, false, &none);
        assert_eq!(addrs(&v), ["t1", "t4"]);
        assert_eq!(v["hidden_finished"], 2);
        let v = filter_terminals(&list, true, &none);
        assert_eq!(addrs(&v), ["t1", "t2", "t3", "t4"]);
        assert_eq!(v["hidden_finished"], 0);
        // Labels first: only matching finished terminals count as hidden.
        let v = filter_terminals(&list, false, &a);
        assert_eq!(addrs(&v), ["t1"]);
        assert_eq!(v["hidden_finished"], 1);
        let v = filter_terminals(&list, true, &a);
        assert_eq!(addrs(&v), ["t1", "t2"]);
    }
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
        owner: None,
        pool: Pool::Any,
        avoid: Vec::new(),
    }
}

/// Which pods are `owner`'s own pool: a person with their own worker
/// StatefulSets, only their pods (every variant: the gates for pins, exec
/// and files count them all; placement picks one variant with
/// [`pool_for_variant`]). An admin without one, and operators: the
/// legacy pool. A user without one is not onboarded.
fn pool_for(shared: &Shared, owner: Option<&Owner>) -> Result<Pool, Reply> {
    let legacy = shared.registry.legacy_set();
    let Some(o) = owner else {
        return Ok(Pool::Admin { legacy });
    };
    let sets: Vec<String> = shared
        .registry
        .sets_of_owner(&o.login)
        .into_iter()
        .map(|s| s.name)
        .collect();
    if !sets.is_empty() {
        Ok(Pool::Sets(sets))
    } else if o.admin {
        Ok(Pool::Admin { legacy })
    } else {
        Err(forbidden(format!(
            "not onboarded: {} has no worker StatefulSet yet (an admin adds one)",
            o.login
        )))
    }
}

/// The variants `owner` may ask for (`default` first): those of their own
/// sets, plus `default` for an admin or operator (the legacy pool).
fn variants_of(shared: &Shared, owner: Option<&Owner>) -> Vec<String> {
    let mut v: Vec<String> = owner
        .map(|o| shared.registry.sets_of_owner(&o.login))
        .unwrap_or_default()
        .iter()
        .filter(|s| !s.is_pool() && s.node.is_none())
        .map(|s| s.variant_or_default().to_string())
        .collect();
    if owner.is_none_or(|o| o.admin) {
        v.push(DEFAULT_VARIANT.to_string());
    }
    v.sort_by(|a, b| (a != DEFAULT_VARIANT, a).cmp(&(b != DEFAULT_VARIANT, b)));
    v.dedup();
    v
}

/// Where a run of `owner` asking for `variant` (`None`: the default) is
/// placed: their sets of that variant only. The default for an admin with
/// no default set of their own (and operators) is the legacy pool, which is
/// the admin's default variant. A workload's pools have no variants: it
/// always gets [`pool_for`]. A variant the person has no set of is
/// `forbidden`, naming the ones they have.
fn pool_for_variant(
    shared: &Shared,
    owner: Option<&Owner>,
    variant: Option<&str>,
    node: Option<&str>,
) -> Result<Pool, Reply> {
    let workload = owner.is_some_and(|o| crate::workload::is_workload_owner(&o.login));
    if let Some(node) = node.filter(|_| !workload) {
        return pool_on_node(shared, owner, variant, node);
    }
    let Some(variant) = variant.filter(|_| !workload) else {
        // The default: their default sets (the legacy one included when it
        // is theirs); an admin or operator without one, the legacy pool.
        if workload {
            return pool_for(shared, owner);
        }
        let defaults: Vec<String> = owner
            .map(|o| shared.registry.sets_of_owner(&o.login))
            .unwrap_or_default()
            .into_iter()
            .filter(|s| s.variant.is_none() && !s.is_pool() && s.node.is_none())
            .map(|s| s.name)
            .collect();
        return match owner {
            _ if !defaults.is_empty() => Ok(Pool::Sets(defaults)),
            None => pool_for(shared, None),
            Some(o) if o.admin => pool_for(shared, None),
            Some(o) if variants_of(shared, owner).is_empty() => pool_for(shared, Some(o)),
            Some(_) => Err(no_variant(shared, owner, DEFAULT_VARIANT)),
        };
    };
    let sets: Vec<String> = owner
        .map(|o| shared.registry.sets_of_owner(&o.login))
        .unwrap_or_default()
        .into_iter()
        .filter(|s| s.variant.as_deref() == Some(variant) && !s.is_pool() && s.node.is_none())
        .map(|s| s.name)
        .collect();
    if !sets.is_empty() {
        return Ok(Pool::Sets(sets));
    }
    // Not onboarded at all says so, whatever the variant.
    if let Some(o) = owner.filter(|o| !o.admin) {
        pool_for(shared, Some(o))?;
    }
    Err(no_variant(shared, owner, variant))
}

/// A run asking for `node` (label `herdr-cluster/node`): the owner's node
/// sets there of that variant (`None`: the default). None is `forbidden`,
/// naming the nodes they do have sets on.
fn pool_on_node(
    shared: &Shared,
    owner: Option<&Owner>,
    variant: Option<&str>,
    node: &str,
) -> Result<Pool, Reply> {
    let mine: Vec<crate::registry::WorkerSet> = owner
        .map(|o| shared.registry.sets_of_owner(&o.login))
        .unwrap_or_default()
        .into_iter()
        .filter(|s| !s.is_pool() && s.node.is_some())
        .collect();
    let sets: Vec<String> = mine
        .iter()
        .filter(|s| s.node.as_deref() == Some(node) && s.variant.as_deref() == variant)
        .map(|s| s.name.clone())
        .collect();
    if !sets.is_empty() {
        return Ok(Pool::Sets(sets));
    }
    let mut have: Vec<String> = mine
        .iter()
        .filter_map(|s| {
            let n = s.node.as_deref()?;
            Some(match &s.variant {
                Some(v) => format!("{n} ({v})"),
                None => n.to_string(),
            })
        })
        .collect();
    have.sort();
    have.dedup();
    let what = variant.map_or(String::new(), |v| format!("{v} "));
    let mut r = forbidden(format!(
        "no {what}worker set on node {node}; ask your admin (yours: {})",
        if have.is_empty() {
            "none".to_string()
        } else {
            have.join(", ")
        }
    ));
    if let Reply::Err(e) = &mut r {
        e["data"]["nodes"] = json!(have);
    }
    Err(r)
}

/// The node a run asks for: its `herdr-cluster/node` label.
fn node_label(params: &Value) -> Option<String> {
    params
        .get("labels")
        .and_then(|l| l.get(NODE_LABEL))
        .and_then(Value::as_str)
        .map(|n| n.trim().to_string())
        .filter(|n| !n.is_empty())
}

fn no_variant(shared: &Shared, owner: Option<&Owner>, variant: &str) -> Reply {
    let have = variants_of(shared, owner);
    let mut r = forbidden(format!(
        "no {variant} pool; ask your admin (yours: {})",
        if have.is_empty() {
            "none".to_string()
        } else {
            have.join(", ")
        }
    ));
    if let Reply::Err(e) = &mut r {
        e["data"]["variants"] = json!(have);
    }
    r
}

/// The variant a run asks for: its `herdr.dev/variant` label (`Some(None)`
/// for `default`), else `None` (not asked).
fn variant_label(params: &Value) -> Option<Option<String>> {
    params
        .get("labels")
        .and_then(|l| l.get(crate::k8s::VARIANT_LABEL))
        .map(|v| crate::registry::variant_name(v.as_str()))
}

/// The variant of `pod`'s set when that set is `owner`'s: an in-pod run
/// stays on its parent's variant unless it asks for another.
/// The node of `pod`'s set when it is `owner`'s node set.
fn node_set_of_pod(shared: &Shared, owner: Option<&Owner>, pod: &str) -> Option<String> {
    let set = shared.registry.set_of(pod)?;
    (owner.map(|o| o.login.as_str()) == set.owner.as_deref())
        .then_some(set.node)
        .flatten()
}

fn variant_of_pod(shared: &Shared, owner: Option<&Owner>, pod: &str) -> Option<String> {
    let set = shared.registry.set_of(pod)?;
    (owner.map(|o| o.login.as_str()) == set.owner.as_deref())
        .then_some(set.variant)
        .flatten()
}

/// Whether `caller` may pin a run of `pool` to `pod`: operators anywhere;
/// tailnet admins within their pool and on pods nobody owns (the legacy
/// pool), never on someone else's; everyone else within their pool.
fn may_pin(shared: &Shared, caller: Caller<'_>, pool: &Pool, pod: &str) -> bool {
    match caller {
        Caller::Operator => true,
        Caller::Person(id) if id.role == Role::Admin => {
            let legacy = shared.registry.legacy_set();
            pool_has(shared, pool, pod) || pool_has(shared, &Pool::Admin { legacy }, pod)
        }
        _ => pool_has(shared, pool, pod),
    }
}

/// Whether `pool` may use `pod`.
fn pool_has(shared: &Shared, pool: &Pool, pod: &str) -> bool {
    let set = shared.registry.set_of(pod);
    let view = crate::scheduler::PodView {
        pod: pod.to_string(),
        health: None,
        heartbeat_age: None,
        repos: Vec::new(),
        draining: false,
        pending: 0,
        account_healthy: true,
        owner: set.as_ref().and_then(|s| s.owner.clone()),
        pool: set.as_ref().and_then(|s| s.pool.clone()),
        slots: None,
        holders: 0,
        set: set.map(|s| s.name),
    };
    pool.admits(&view)
}

/// Whether a recorded `started-by` is fit to hand on: one line, `Name <id>`.
/// The id is an email for people outside the tailnet, or a tailnet login.
fn plausible_started_by(w: &str) -> bool {
    w.len() <= 256
        && !w.chars().any(char::is_control)
        && w.ends_with('>')
        && w.split_once(" <").is_some_and(|(n, id)| {
            !n.trim().is_empty() && id.len() > 1 && !id[..id.len() - 1].contains(['<', '>'])
        })
}

/// The label naming who a task is for (`Name <email>`); sessions get it as
/// `HERDR_STARTED_BY`, which the workers' git hook turns into a
/// `Co-authored-by` trailer.
pub const STARTED_BY_LABEL: &str = "started-by";

/// Whether `who` reads `Name <email>` on one line.
pub fn valid_started_by(who: &str) -> bool {
    let Some(rest) = who.strip_suffix('>') else {
        return false;
    };
    let Some((name, email)) = rest.split_once(" <") else {
        return false;
    };
    let bad = |c: char| c.is_control() || c == '<' || c == '>';
    who.len() <= 256
        && !name.trim().is_empty()
        && !name.chars().any(bad)
        && !email.chars().any(|c| bad(c) || c.is_whitespace())
        && email
            .split_once('@')
            .is_some_and(|(u, d)| !u.is_empty() && !d.is_empty() && !d.contains('@'))
}

/// Who a run is for. A client on the client listener may name someone
/// (`labels.started-by`, checked for `Name <email>`). A run without one, and
/// every run from an in-pod `hc`, inherits its caller's, as the cluster
/// recorded it when that caller was started: a pod cannot make it up. The
/// result is set as the label and as `HERDR_STARTED_BY`.
fn started_by(
    shared: &Shared,
    params: &mut Value,
    from_pod: bool,
    forced: Option<String>,
) -> Result<Option<String>, Reply> {
    let obj = params.as_object_mut().expect("object");
    let forced_some = forced.is_some();
    let own = if forced_some {
        forced
    } else if from_pod {
        None
    } else {
        obj.get("labels")
            .and_then(|l| l.get(STARTED_BY_LABEL))
            .and_then(Value::as_str)
            .filter(|w| !w.trim().is_empty())
            .map(String::from)
    };
    if let Some(w) = own.as_ref().filter(|_| !forced_some) {
        if !valid_started_by(w) {
            return Err(err(
                "usage",
                format!("{STARTED_BY_LABEL} must be one line: Name <email>, not {w:?}"),
            ));
        }
    }
    let who = own.or_else(|| {
        let caller = obj.get("caller").and_then(Value::as_str)?;
        split_address(caller)?;
        shared
            .store
            .get(caller)
            .ok()
            .flatten()
            .and_then(|s| s.started_by)
            .filter(|w| plausible_started_by(w))
    });
    // Nothing the client sent stands in for the cluster's answer.
    if let Some(l) = obj.get_mut("labels").and_then(Value::as_object_mut) {
        l.remove(STARTED_BY_LABEL);
    }
    if let Some(e) = obj.get_mut("env").and_then(Value::as_object_mut) {
        if from_pod || forced_some {
            e.remove("HERDR_STARTED_BY");
        }
    }
    if let Some(w) = &who {
        let labels = obj.entry("labels").or_insert_with(|| json!({}));
        if let Some(l) = labels.as_object_mut() {
            l.insert(STARTED_BY_LABEL.into(), Value::String(w.clone()));
        }
        let env = obj.entry("env").or_insert_with(|| json!({}));
        if let Some(e) = env.as_object_mut() {
            e.insert("HERDR_STARTED_BY".into(), Value::String(w.clone()));
        }
    }
    Ok(who)
}

/// Live, starting and queued sessions `login` may have: a person's
/// `HERDR_MAX_SESSIONS_PER_USER`; a workload's, its pools' slots (each set's
/// `herdr.dev/max-replicas` x `herdr.dev/sessions-per-pod`, default 1 x 1).
pub fn quota_for(shared: &Shared, login: &str) -> usize {
    if !crate::workload::is_workload_owner(login) {
        return shared.cfg.max_sessions_per_user;
    }
    shared
        .registry
        .sets_of_owner(login)
        .iter()
        .map(|s| {
            s.max_replicas.unwrap_or(1).max(0) as usize * s.sessions_per_pod.unwrap_or(1) as usize
        })
        .sum()
}

/// A run being placed for a non-admin owner: counts toward their quota
/// until it is in the WAL (or failed).
struct Placing<'a> {
    shared: &'a Shared,
    login: String,
}

impl<'a> Placing<'a> {
    fn claim(shared: &'a Shared, login: &str) -> Result<Self, Reply> {
        let max = quota_for(shared, login);
        let mut placing = shared.placing.lock().expect("placing");
        let live = shared.store.live_owned(login).unwrap_or(0);
        let n = placing.get(login).copied().unwrap_or(0);
        if live + n >= max {
            return Err(err(
                "quota",
                format!(
                    "{login} has {live} live and {n} starting sessions; at most {max} \
                     (finish or kill one first)"
                ),
            ));
        }
        *placing.entry(login.to_string()).or_default() += 1;
        Ok(Placing {
            shared,
            login: login.to_string(),
        })
    }
}

impl Drop for Placing<'_> {
    fn drop(&mut self) {
        let mut placing = self.shared.placing.lock().expect("placing");
        if let Some(n) = placing.get_mut(&self.login) {
            *n -= 1;
            if *n == 0 {
                placing.remove(&self.login);
            }
        }
    }
}

/// Whose a run from `caller` is: a tailnet person's own; an in-pod run, the
/// owner of the tree it is started from, else the owner of the pod it comes
/// from (a tree the WAL has no owner for yet, or no row at all, is still on
/// someone's pod); an operator's, nobody's.
fn run_owner(shared: &Shared, caller: Caller<'_>) -> Option<Owner> {
    match caller {
        Caller::Operator => None,
        Caller::Person(id) => Some(Owner {
            login: id.login.clone(),
            admin: id.role == Role::Admin,
        }),
        // A workload's runs are its ServiceAccount's; never an admin's.
        Caller::Workload(w) => Some(Owner {
            login: w.service_account.clone(),
            admin: false,
        }),
        Caller::Pod(o) => o
            .root()
            .and_then(|r| shared.store.get(&r).ok().flatten())
            .and_then(|s| {
                s.owner.map(|login| Owner {
                    login,
                    admin: s.owner_admin,
                })
            })
            .or_else(|| {
                shared.registry.owner_of_pod(&o.pod).map(|login| Owner {
                    login,
                    admin: false,
                })
            }),
    }
}

/// Runs wait for the worker StatefulSets to be known: before that every
/// owner's pod looks like nobody's.
fn fleet_known(shared: &Shared) -> Result<(), Reply> {
    if shared.registry.fleet_loaded() {
        Ok(())
    } else {
        Err(err(
            "unavailable",
            "the cluster has not listed its worker StatefulSets yet (starting, or it cannot \
             reach Kubernetes); try again shortly",
        ))
    }
}

async fn terminal_run(shared: &Shared, mut params: Value, caller: Caller<'_>) -> Reply {
    if !params.is_object() {
        params = json!({});
    }
    let from = match caller {
        Caller::Pod(o) => Some(o),
        _ => None,
    };
    if let Err(r) = fleet_known(shared) {
        return r;
    }
    let owner = run_owner(shared, caller);
    let user_run = owner.as_ref().filter(|o| !o.admin);
    if user_run.is_some() && !shared.admission_open.load(Ordering::SeqCst) {
        return err(
            "closed",
            "admission is closed: the cluster takes no new runs from users right now",
        );
    }
    // A person's runs are theirs: started-by is who they are, whatever the
    // client sends.
    let forced = match caller {
        Caller::Person(id) => Some(id.started_by()),
        // A workload's runs carry its own identity; who asked for the job is
        // the workload's business (its own audit), never a label it sends.
        Caller::Workload(w) => Some(w.started_by()),
        _ => None,
    };
    let who = match started_by(shared, &mut params, from.is_some(), forced) {
        Ok(w) => w,
        Err(r) => return r,
    };
    // The variant: its label, else an in-pod run's parent's, else default.
    let asked = variant_label(&params);
    let variant = asked
        .clone()
        .unwrap_or_else(|| from.and_then(|o| variant_of_pod(shared, owner.as_ref(), &o.pod)));
    // The node: its label, else an in-pod run's parent's node set's (a
    // helper stays beside its parent), else none.
    let node = node_label(&params).or_else(|| {
        from.and_then(|o| node_set_of_pod(shared, owner.as_ref(), &o.pod))
            .filter(|_| asked.is_none())
    });
    let pool = match pool_for_variant(shared, owner.as_ref(), variant.as_deref(), node.as_deref()) {
        Ok(p) => p,
        Err(r) => return r,
    };
    // A pin may name any of the owner's own pods, whatever their variant,
    // unless the run asked for one.
    let pin_pool = match asked.as_ref().or(node.as_ref().map(|_| &None)) {
        Some(_) => pool.clone(),
        None => pool_for(shared, owner.as_ref()).unwrap_or_else(|_| pool.clone()),
    };
    // A workload's holder session takes no slot and no quota; anyone else's
    // label is just a label.
    let holder_of = match caller {
        Caller::Workload(w) if is_holder(&params) => Some(w.service_account.as_str()),
        _ => None,
    };
    let user_run = user_run.filter(|_| holder_of.is_none());
    let _placing = match user_run {
        Some(o) => match Placing::claim(shared, &o.login) {
            Ok(p) => Some(p),
            Err(r) => return r,
        },
        None => None,
    };
    // A run from inside a pod becomes a child of the terminal it came from.
    let lineage = Lineage {
        parent: from.and_then(Origin::root),
        started_by: who,
        owner: owner.clone(),
        holder: holder_of.is_some(),
    };
    let origin = from.map(|o| o.pod.as_str());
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
    let pinned = on.is_some();
    let reservation = match on {
        Some(on) => {
            let (pod, rest) = match split_address(&on) {
                Some((p, r)) => (p.to_string(), Some(r.to_string())),
                None => (on.clone(), None),
            };
            if !may_pin(shared, caller, &pin_pool, &pod) {
                return forbidden(format!("{pod} is not one of your workers"));
            }
            let Some(r) = shared.registry.reserve_on(&pod) else {
                return not_connected(shared, &pod);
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
            let local = origin.filter(|o| pool_has(shared, &pool, o)).and_then(|o| {
                shared
                    .registry
                    .reserve_if_eligible(o, shared.admission.sched())
            });
            match local {
                Some(r) => r,
                None => match shared
                    .admission
                    .admit(&RunRequest {
                        owner: owner.as_ref().map(|o| o.login.clone()),
                        pool: pool.clone(),
                        // A second holder of the workload's goes to a pod
                        // that has none of its holders yet.
                        avoid: holder_of
                            .map(|o| shared.registry.holder_pods(o))
                            .unwrap_or_default(),
                        ..run_request(&params)
                    })
                    .await
                {
                    Ok(r) => r,
                    Err(e) => return at_capacity(format!("cluster at capacity: {e}")),
                },
            }
        }
    };
    let pod = reservation.pod.clone();
    if let Some(o) = holder_of {
        if !shared.registry.claim_holder(&pod, o) {
            return err(
                "usage",
                format!("you already have a holder on {pod}; at most one per pod"),
            );
        }
    }
    // The program, not its arguments: those can hold prompts and secrets.
    tracing::info!(%pod, program = ?params.pointer("/argv/0"), holder = holder_of.is_some(), "placing terminal.run");
    tracing::debug!(%pod, argv = ?params.get("argv"), "terminal.run argv");
    let reply = run_on(shared, &pod, params, lineage).await;
    let started = match &reply {
        Reply::Raw(raw) if raw.get("error").is_none() => raw
            .pointer("/result/address")
            .and_then(Value::as_str)
            .map(|a| split_address(a).map_or(a, |(_, l)| l).to_string()),
        _ => None,
    };
    match (holder_of, caller) {
        (Some(o), _) => {
            match &started {
                Some(local) => shared.registry.holder_started(&pod, o, local),
                None => {
                    shared.registry.take_holder(&pod, o);
                }
            }
            // A holder takes no slot once it runs.
            reservation.release();
        }
        // The workload's next run pinned to a pod it holds has started: the
        // holder's work is done.
        (None, Caller::Workload(w)) if pinned && started.is_some() => {
            if let Some(h) = shared.registry.take_holder(&pod, &w.service_account) {
                match upstream::call(shared, &pod, "terminal.kill", json!({"terminal": h})).await {
                    Ok(_) => tracing::info!(%pod, holder = %h, "pinned run started; holder killed"),
                    Err(e) => tracing::warn!(%pod, holder = %h, "killing the holder: {e}"),
                }
            }
        }
        _ => {}
    }
    reply
}

/// The label that marks a workload's holder session.
pub const HOLDER_LABEL: &str = "herdr.dev/holder";

/// Whether a `terminal.run` asks for a holder (`labels: {"herdr.dev/holder": "true"}`).
fn is_holder(params: &Value) -> bool {
    match params.get("labels").and_then(|l| l.get(HOLDER_LABEL)) {
        Some(Value::String(v)) => v == "true",
        Some(Value::Bool(b)) => *b,
        _ => false,
    }
}

/// What the cluster records about a new terminal's origin.
#[derive(Debug, Default, Clone)]
struct Lineage {
    /// The terminal that started it (`pod/tN`).
    parent: Option<String>,
    started_by: Option<String>,
    owner: Option<Owner>,
    /// A workload's holder session.
    holder: bool,
}

/// `terminal.run` on a chosen pod; records the session in the WAL.
async fn run_on(shared: &Shared, pod: &str, mut params: Value, lineage: Lineage) -> Reply {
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
            let id = hcwire::qualify(pod, &rs.address);
            let holder = lineage.holder;
            let res = agents::record(shared, pod, &rs, &repos)
                .and_then(|_| {
                    shared
                        .store
                        .set_lineage(&id, lineage.parent, lineage.started_by, lineage.owner)
                })
                .and_then(|_| {
                    if holder {
                        shared.store.set_holder(&id)
                    } else {
                        Ok(())
                    }
                });
            if let Err(e) = res {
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

/// Whether an event about this terminal address may reach the client.
type Visible = Arc<dyn Fn(&Value) -> bool + Send + Sync>;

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
        None => match conn.caller().scope() {
            Some(login) => shared.registry.pods_of_owner(login),
            None => shared.registry.pod_names(),
        },
    };

    // An in-pod client hears only about its own run tree, a user about
    // their own sessions.
    let visible = visible_to(&shared, conn.caller());
    let seq = Arc::new(AtomicU64::new(0));
    let mut terminals = Vec::new();
    let mut clients = Vec::new();
    // Every pod at once: the slowest one sets the wait, not their sum.
    let opened = futures::future::join_all(pods.iter().map(|pod| {
        let (shared, params) = (&shared, &params);
        async move { (pod, open_subscription(shared, pod, params).await) }
    }))
    .await;
    for (pod, r) in opened {
        match r {
            Ok((mut snapshot, client)) => {
                if let Some(v) = &visible {
                    snapshot.retain(|t| v(&t["address"]));
                }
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
        let node = placement_of(&shared, &pod);
        tasks.push(tokio::spawn(pump_events(pod, node, client, ev_tx.clone())));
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
                            joined.0.push(tokio::spawn(pump_events(
                                pod.clone(),
                                placement_of(&shared2, &pod),
                                client,
                                ev_tx2.clone(),
                            )));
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
                    Some((_, msg)) if visible.as_ref().is_some_and(|v| !v(&msg["params"]["terminal"])) => continue,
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
    let (client, raw) = tokio::time::timeout(
        upstream::CALL_TIMEOUT,
        upstream::line_call(shared, pod, "events.subscribe", p),
    )
    .await
    .unwrap_or_else(|_| Err(upstream::timed_out(pod, "events.subscribe")))?;
    let mut res = into_result(raw)?;
    qualify_addresses(&mut res, pod);
    stamp_placement(&mut res, pod, &placement_of(shared, pod));
    let terms = match res.get_mut("terminals").map(Value::take) {
        Some(Value::Array(a)) => a,
        _ => Vec::new(),
    };
    Ok((terms, client))
}

async fn pump_events(
    pod: String,
    node: Placement,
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
            stamp_event(p, &pod, &node);
        }
        if tx.send((pod.clone(), msg)).await.is_err() {
            return;
        }
    }
}

// ---------------------------------------------------------------------------
// Chunked puts: connection-bound on the worker, so each transfer keeps the
// upstream connection it began on.

struct Transfer {
    pod: String,
    /// `None` while a call on the transfer is in progress.
    client: Option<LineClient<MuxStream>>,
}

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
    {
        let t = conn.transfers.lock().expect("transfers");
        if t.contains_key(&transfer) {
            return err("usage", format!("transfer {transfer} is already open"));
        }
        if t.len() >= MAX_TRANSFERS {
            return err(
                "busy",
                format!("at most {MAX_TRANSFERS} transfers at once on a connection"),
            );
        }
    }
    let (pod, local) = match resolve(shared, &target).await {
        Ok(x) => x,
        Err(r) => return r,
    };
    params["terminal"] = Value::String(local);
    let mut client = match upstream::line_client(shared, &pod).await {
        Ok(c) => c,
        Err(e) => return rpc_err(e),
    };
    let reply = transfer_call(&mut client, &pod, "terminal.put_begin", params).await;
    if matches!(&reply, Reply::Raw(raw) if raw.get("error").is_none()) {
        conn.transfers.lock().expect("transfers").insert(
            transfer,
            Transfer {
                pod,
                client: Some(client),
            },
        );
    }
    reply
}

async fn put_piece(conn: &Arc<Conn>, method: &str, params: Value) -> Reply {
    let Some(transfer) = params
        .get("transfer")
        .and_then(Value::as_str)
        .map(String::from)
    else {
        return err("usage", "transfer is required");
    };
    // Take the transfer's upstream out: no lock is held across the call.
    let taken = {
        let mut t = conn.transfers.lock().expect("transfers");
        match t.get_mut(&transfer) {
            None => None,
            Some(tr) => Some((tr.pod.clone(), tr.client.take())),
        }
    };
    let (pod, mut client) = match taken {
        None => {
            return err(
                "not_found",
                format!("no transfer {transfer} on this connection"),
            )
        }
        Some((_, None)) => {
            return err(
                "busy",
                format!("transfer {transfer} has a call in progress"),
            )
        }
        Some((pod, Some(c))) => (pod, c),
    };
    let reply = transfer_call(&mut client, &pod, method, params).await;
    let failed = !matches!(&reply, Reply::Raw(raw) if raw.get("error").is_none());
    let mut t = conn.transfers.lock().expect("transfers");
    if method == "terminal.put_chunk" && !failed {
        if let Some(tr) = t.get_mut(&transfer) {
            tr.client = Some(client);
        }
    } else {
        t.remove(&transfer);
    }
    reply
}

async fn transfer_call(
    client: &mut LineClient<MuxStream>,
    pod: &str,
    method: &str,
    params: Value,
) -> Reply {
    let limit = upstream::timeout_for(method, &params);
    let res = match limit {
        Some(d) => tokio::time::timeout(d, client.call_raw(method, params))
            .await
            .unwrap_or_else(|_| Err(upstream::timed_out(pod, method))),
        None => client.call_raw(method, params).await,
    };
    match res {
        Ok(mut raw) => {
            if let Some(r) = raw.get_mut("result") {
                qualify_addresses(r, pod);
            }
            Reply::Raw(raw)
        }
        Err(e) => rpc_err(e),
    }
}

// ---------------------------------------------------------------------------
// cluster.resume

fn shell_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

/// A remote `git clone` may be given: https or ssh (`ssh://`, `user@host:path`),
/// and nothing git would read as an option or a transport helper.
pub fn safe_clone_remote(r: &str) -> bool {
    if r.starts_with('-') || r.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return false;
    }
    if let Some(rest) = r
        .strip_prefix("https://")
        .or_else(|| r.strip_prefix("ssh://"))
    {
        return !rest.is_empty() && !rest.starts_with('-');
    }
    // scp-like `git@github.com:o/app.git`: user@host before the first ':'.
    match r.split_once(':') {
        Some((userhost, path)) => {
            !path.is_empty()
                && !userhost.contains('/')
                && userhost
                    .split_once('@')
                    .is_some_and(|(u, h)| !u.is_empty() && !h.is_empty() && !h.starts_with('-'))
        }
        None => false,
    }
}

/// What a restarted session must pass, like a new `terminal.run`: the
/// worker sets are known, and for a non-admin owner admission is open and
/// the quota has room (the claim counts until the run is in the WAL).
fn new_run_gate<'a>(
    shared: &'a Shared,
    owner: Option<&Owner>,
) -> Result<Option<Placing<'a>>, Reply> {
    fleet_known(shared)?;
    let Some(o) = owner.filter(|o| !o.admin) else {
        return Ok(None);
    };
    if !shared.admission_open.load(Ordering::SeqCst) {
        return Err(err(
            "closed",
            "admission is closed: the cluster takes no new runs from users right now",
        ));
    }
    Placing::claim(shared, &o.login).map(Some)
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
    // Whose the restarted session is: the row's owner, else its pod's.
    let owner = s
        .owner
        .clone()
        .map(|login| Owner {
            login,
            admin: s.owner_admin,
        })
        .or_else(|| {
            shared
                .registry
                .owner_of_pod(&s.pod_name)
                .map(|login| Owner {
                    login,
                    admin: false,
                })
        });
    // Placing it below; held until it is in the WAL.
    let _placing;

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
        // Same pod, same volume: the working tree is intact; run the command
        // again. That is a new run: the kill switch and quota hold.
        _placing = match new_run_gate(shared, owner.as_ref()) {
            Ok(p) => p,
            Err(r) => return r,
        };
        s.pod_name.clone()
    } else if allow_relocate {
        _placing = match new_run_gate(shared, owner.as_ref()) {
            Ok(p) => p,
            Err(r) => return r,
        };
        // Relocated within the variant it ran on.
        let variant = variant_of_pod(shared, owner.as_ref(), &s.pod_name);
        // Off its node set if need be: the node it ran on may be gone.
        let pool = match pool_for_variant(shared, owner.as_ref(), variant.as_deref(), None) {
            Ok(p) => p,
            Err(r) => return r,
        };
        let req = RunRequest {
            cwd: Some(s.cwd.clone()),
            repo: s.repo_remote.clone(),
            owner: owner.as_ref().map(|o| o.login.clone()),
            pool,
            avoid: Vec::new(),
        };
        match shared.admission.admit(&req).await {
            Ok(r) => r.pod.clone(),
            Err(e) => return at_capacity(format!("no worker to relocate to: {e}")),
        }
    } else {
        return offline(format!(
            "worker {} is offline; wait for it to return, or pass allow_relocate: true",
            s.pod_name
        ));
    };

    let relocated = pod != s.pod_name;
    if relocated {
        if let Some(remote) = &s.repo_remote {
            // The remote comes from a pod's workspace scan and runs on another
            // pod: only plain https/ssh remotes, and never as an option.
            if !safe_clone_remote(remote) {
                return err(
                    "refused",
                    format!("not cloning {remote:?}: only https:// and ssh remotes are relocated"),
                );
            }
            let line = format!(
                "test -d {cwd} || {{ mkdir -p -- \"$(dirname -- {cwd})\" && git clone -- {remote} {cwd}; }}",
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

    // The name: `name` if given, else the original. On its own pod the old,
    // finished terminal still holds that name; it is being replaced (its
    // record goes below), so it is removed first.
    let asked = params
        .get("name")
        .and_then(Value::as_str)
        .filter(|n| !n.is_empty())
        .map(String::from);
    let name = asked.clone().or_else(|| s.name.clone());
    if !relocated && name.is_some() && !local.is_empty() {
        let _ = upstream::call(shared, &pod, "terminal.rm", json!({"terminal": local})).await;
    }
    let mut run = json!({"argv": s.command, "cwd": s.cwd});
    if let Some(n) = &name {
        run["name"] = json!(n);
    }
    if let Some(w) = &s.started_by {
        run["labels"] = json!({STARTED_BY_LABEL: w});
        run["env"] = json!({"HERDR_STARTED_BY": w});
    }
    // The new session takes the old one's place in its run tree.
    let lineage = Lineage {
        parent: s.parent.clone(),
        started_by: s.started_by.clone(),
        owner,
        // A resumed session is an ordinary one, holder or not before.
        holder: false,
    };
    let mut reply = run_on(shared, &pod, run.clone(), lineage.clone()).await;
    if let Reply::Raw(raw) = &reply {
        // Someone else holds the original name: keep it recognisable. A name
        // asked for explicitly is the caller's to change.
        if raw.pointer("/error/data/kind").and_then(Value::as_str) == Some("name_taken")
            && asked.is_none()
        {
            if let Some(n) = &name {
                run["name"] = json!(format!("{n}-resumed"));
                reply = run_on(shared, &pod, run.clone(), lineage.clone()).await;
                if matches!(&reply, Reply::Raw(r) if r.pointer("/error/data/kind").and_then(Value::as_str) == Some("name_taken"))
                {
                    run.as_object_mut().expect("object").remove("name");
                    reply = run_on(shared, &pod, run, lineage).await;
                }
            }
        }
    }
    match reply {
        Reply::Raw(raw) if raw.get("error").is_none() => {
            if let Some(new) = raw.pointer("/result/address").and_then(Value::as_str) {
                let _ = shared.store.adopt_children(&s.session_id, new);
            }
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
    fn started_by_format() {
        assert!(valid_started_by("Ty Coles <ty@example.com>"));
        for bad in [
            "ty@example.com",
            "Ty <ty@example.com",
            "Ty <ty example@x.com>",
            "Ty\nCo-authored-by: X <x@y.z> <ty@example.com>",
            " <ty@example.com>",
            "Ty <ty@>",
            "Ty <a@b@c>",
        ] {
            assert!(!valid_started_by(bad), "{bad:?}");
        }
    }

    #[test]
    fn clone_remotes() {
        for ok in [
            "https://github.com/o/app.git",
            "ssh://git@github.com/o/app.git",
            "git@github.com:o/app.git",
        ] {
            assert!(safe_clone_remote(ok), "{ok}");
        }
        for bad in [
            "--upload-pack=touch /tmp/x",
            "-u",
            "ext::sh -c touch% /tmp/x",
            "file:///etc",
            "/srv/repo",
            "git://host/repo",
            "http://host/repo",
            "host:path",
            "https://-oProxyCommand=x",
        ] {
            assert!(!safe_clone_remote(bad), "{bad}");
        }
    }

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
            parent: None,
            started_by: None,
            core_created_ms: 0,
            owner: None,
            owner_admin: false,
            holder: false,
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
