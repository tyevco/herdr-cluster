//! Talking to a worker's herdr-core through its agent (yamux `ProxyUds` streams).

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use futures::StreamExt;
use herdr_proto::coreclient::{hello_framed_then, LineClient, RpcError};
use herdr_proto::hcwire::{self, Frame, FrameCodec, RPC_CHANNEL};
use herdr_proto::{MuxStream, StreamHeader};
use serde_json::{json, Value};
use tokio_util::codec::{Encoder, Framed};

use crate::Shared;

/// `pod` is not connected: `unavailable`, reason `offline`.
fn unavailable(pod: &str) -> RpcError {
    let message = format!("worker {pod} is not connected");
    RpcError::Remote {
        kind: "unavailable".into(),
        error: json!({"code": -32000, "message": message, "data": {"kind": "unavailable", "reason": "offline"}}),
        message,
    }
}

pub async fn open(shared: &Shared, pod: &str) -> Result<MuxStream, RpcError> {
    let opener = shared
        .registry
        .opener(pod)
        .ok_or_else(|| unavailable(pod))?;
    opener
        .open_with(&StreamHeader::ProxyUds)
        .await
        .map_err(|e| {
            if herdr_proto::is_at_capacity(&e) {
                at_capacity(pod, &e)
            } else {
                e.into()
            }
        })
}

/// `pod`'s link carries its limit of streams: `at_capacity`. The link stays
/// up; the call can be retried once streams free up.
fn at_capacity(pod: &str, e: &std::io::Error) -> RpcError {
    let message = format!("worker {pod}: {e}");
    RpcError::Remote {
        kind: "at_capacity".into(),
        error: json!({"code": -32000, "message": message, "data": {"kind": "at_capacity"}}),
        message,
    }
}

/// How long a core may take to answer `hello`.
const HELLO_TIMEOUT: Duration = Duration::from_secs(10);

/// Remember what `pod`'s core said about itself in `hello`.
fn note_hello(shared: &Shared, pod: &str, hello: &Value) {
    let version = hello
        .get("version")
        .and_then(Value::as_str)
        .map(String::from);
    let features = hello.get("features").and_then(Value::as_array).map(|f| {
        f.iter()
            .filter_map(Value::as_str)
            .map(String::from)
            .collect()
    });
    shared.registry.note_core(pod, version, features);
}

/// A line-mode client to `pod`'s core, after `hello`.
pub async fn line_client(shared: &Shared, pod: &str) -> Result<LineClient<MuxStream>, RpcError> {
    let s = open(shared, pod).await?;
    let mut c = LineClient::new(s);
    let hello = tokio::time::timeout(HELLO_TIMEOUT, c.hello())
        .await
        .map_err(|_| {
            RpcError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "hello timed out",
            ))
        })??;
    note_hello(shared, pod, &hello);
    Ok(c)
}

/// A fresh line-mode client to `pod`'s core with `method` issued in the same
/// write as `hello`: one round trip to the worker instead of two. Returns
/// the client (still usable, e.g. to follow a subscription) and the raw
/// response.
pub async fn line_call(
    shared: &Shared,
    pod: &str,
    method: &str,
    params: Value,
) -> Result<(LineClient<MuxStream>, Value), RpcError> {
    let s = open(shared, pod).await?;
    let mut c = LineClient::new(s);
    let (hello, raw) = c.hello_then_raw(method, params, HELLO_TIMEOUT).await?;
    note_hello(shared, pod, &hello);
    Ok((c, raw))
}

/// Idle line clients kept per pod.
pub const POOL_PER_POD: usize = 4;
/// How long a pooled line client may sit idle.
pub const POOL_IDLE: Duration = Duration::from_secs(30);

struct Idle {
    conn_id: u64,
    since: Instant,
    client: LineClient<MuxStream>,
}

/// Line clients to the workers' cores, already past `hello`, kept between
/// calls so a call costs no stream setup and no `hello`. A client carries
/// no caller state: everything about a caller (`caller`, `parent`, ...) is
/// in each request's params, and nothing that leaves state on a connection
/// (subscriptions, transfers, timed-out calls) ever comes back here.
#[derive(Default)]
pub struct LinePool {
    idle: Mutex<HashMap<String, Vec<Idle>>>,
}

impl LinePool {
    /// An idle client to `pod` on its current agent link, if one is alive.
    fn take(&self, pod: &str, conn_id: u64) -> Option<LineClient<MuxStream>> {
        let mut idle = self.idle.lock().expect("line pool");
        let list = idle.get_mut(pod)?;
        while let Some(mut i) = list.pop() {
            if i.conn_id == conn_id && i.since.elapsed() < POOL_IDLE && !i.client.is_stale() {
                return Some(i.client);
            }
        }
        None
    }

    /// Keep `client` (it just finished a call cleanly) unless the pod has
    /// enough idle ones.
    fn put(&self, pod: &str, conn_id: u64, client: LineClient<MuxStream>) {
        let mut idle = self.idle.lock().expect("line pool");
        let list = idle.entry(pod.to_string()).or_default();
        list.retain(|i| i.conn_id == conn_id);
        if list.len() < POOL_PER_POD {
            list.push(Idle {
                conn_id,
                since: Instant::now(),
                client,
            });
        }
    }

    /// Drop clients idle too long, or to pods no longer connected.
    pub fn sweep(&self, current: impl Fn(&str) -> Option<u64>) {
        let mut idle = self.idle.lock().expect("line pool");
        idle.retain(|pod, list| {
            let cid = current(pod);
            list.retain(|i| Some(i.conn_id) == cid && i.since.elapsed() < POOL_IDLE);
            !list.is_empty()
        });
    }

    /// Idle clients held for `pod`.
    pub fn idle_count(&self, pod: &str) -> usize {
        self.idle
            .lock()
            .expect("line pool")
            .get(pod)
            .map_or(0, Vec::len)
    }
}

/// Methods safe to send again on a fresh connection when a pooled one broke
/// under them: they change nothing.
fn retry_safe(method: &str) -> bool {
    matches!(
        method,
        "terminal.list"
            | "terminal.get"
            | "terminal.read"
            | "server.status"
            | "machine.list"
            | "templates.list"
            | "rpc.discover"
            | "file.read"
    )
}

/// One call through a pooled client to `pod`, or a fresh one.
async fn pooled_call(
    shared: &Shared,
    pod: &str,
    method: &str,
    params: Value,
) -> Result<Value, RpcError> {
    let conn_id = shared.registry.with_pod(pod, |p| p.conn_id);
    if let Some(cid) = conn_id {
        if let Some(mut c) = shared.lines.take(pod, cid) {
            match c.call_raw(method, params.clone()).await {
                Ok(raw) => {
                    shared.lines.put(pod, cid, c);
                    return Ok(raw);
                }
                Err(e) if !retry_safe(method) => return Err(e),
                Err(e) => {
                    tracing::debug!(%pod, %method, "pooled client broke ({e}); retrying fresh")
                }
            }
        }
    }
    let (c, raw) = line_call(shared, pod, method, params).await?;
    if let Some(cid) = conn_id {
        shared.lines.put(pod, cid, c);
    }
    Ok(raw)
}

/// How long an ordinary call to a worker may take.
pub const CALL_TIMEOUT: Duration = Duration::from_secs(60);

/// Slack on top of a timeout the request carries itself.
const SLACK: Duration = Duration::from_secs(30);

/// How long `method` may take upstream: a request that waits by design
/// (`terminal.wait`, `machine.exec`, `run`/`send` with `wait`) gets the
/// timeout it carries plus slack, else an hour for waits; anything else a
/// minute. `None`: no limit.
pub fn timeout_for(method: &str, params: &Value) -> Option<Duration> {
    let own = params
        .get("timeout")
        .and_then(Value::as_f64)
        .filter(|t| t.is_finite() && *t >= 0.0)
        .map(|t| Duration::from_secs_f64(t.min(86_400.0)) + SLACK);
    let waits = method == "terminal.wait"
        || method == "machine.exec"
        || params.get("wait").and_then(Value::as_bool) == Some(true);
    Some(match (waits, own) {
        (true, Some(t)) => t,
        (true, None) if method == "machine.exec" => Duration::from_secs(600) + SLACK,
        (true, None) => Duration::from_secs(3600),
        (false, _) => CALL_TIMEOUT,
    })
}

pub fn timed_out(pod: &str, method: &str) -> RpcError {
    RpcError::Io(std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        format!("{method} on {pod} did not answer in time"),
    ))
}

/// One request on a fresh stream; returns the raw response object.
pub async fn call_raw(
    shared: &Shared,
    pod: &str,
    method: &str,
    params: Value,
) -> Result<Value, RpcError> {
    let limit = timeout_for(method, &params);
    let call = pooled_call(shared, pod, method, params);
    let r = match limit {
        Some(d) => tokio::time::timeout(d, call)
            .await
            .unwrap_or_else(|_| Err(timed_out(pod, method))),
        None => call.await,
    };
    if !retry_safe(method) {
        // It may have changed the pod's terminals: a cached list from
        // before now must not answer `terminal.list`.
        shared.registry.mark_list_dirty(pod);
    }
    r
}

/// One request; `Ok(result)` or the core's error.
pub async fn call(
    shared: &Shared,
    pod: &str,
    method: &str,
    params: Value,
) -> Result<Value, RpcError> {
    herdr_proto::coreclient::into_result(call_raw(shared, pod, method, params).await?)
}

/// A framed connection to `pod` with one request issued and answered.
/// Returns the framed connection and the raw response.
pub async fn framed_call(
    shared: &Shared,
    pod: &str,
    method: &str,
    params: Value,
) -> Result<(Framed<MuxStream, FrameCodec>, Value), RpcError> {
    let call = async {
        let mut s = open(shared, pod).await?;
        // The request rides in the same write as `hello`.
        let mut first = BytesMut::new();
        FrameCodec.encode(Frame::rpc(&hcwire::request(1, method, params)), &mut first)?;
        hello_framed_then(&mut s, json!({}), &first).await?;
        let mut f = Framed::new(s, FrameCodec);
        loop {
            let fr = f.next().await.ok_or(RpcError::Closed)??;
            if fr.channel != RPC_CHANNEL {
                continue;
            }
            let v: Value =
                serde_json::from_slice(&fr.payload).map_err(|e| RpcError::Bad(e.to_string()))?;
            if v.get("id").and_then(Value::as_u64) == Some(1) {
                return Ok((f, v));
            }
        }
    };
    tokio::time::timeout(CALL_TIMEOUT, call)
        .await
        .unwrap_or_else(|_| Err(timed_out(pod, method)))
}
