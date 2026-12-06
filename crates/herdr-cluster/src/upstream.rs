//! Talking to a worker's herdr-core through its agent (yamux `ProxyUds` streams).

use std::time::Duration;

use futures::{SinkExt, StreamExt};
use herdr_proto::coreclient::{hello_framed, LineClient, RpcError};
use herdr_proto::hcwire::{self, Frame, FrameCodec, RPC_CHANNEL};
use herdr_proto::{MuxStream, StreamHeader};
use serde_json::{json, Value};
use tokio_util::codec::Framed;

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

/// A line-mode client to `pod`'s core, after `hello`.
pub async fn line_client(shared: &Shared, pod: &str) -> Result<LineClient<MuxStream>, RpcError> {
    let s = open(shared, pod).await?;
    let mut c = LineClient::new(s);
    let hello = tokio::time::timeout(Duration::from_secs(10), c.hello())
        .await
        .map_err(|_| {
            RpcError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "hello timed out",
            ))
        })??;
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
    Ok(c)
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
    let call = async {
        let mut c = line_client(shared, pod).await?;
        c.call_raw(method, params).await
    };
    match limit {
        Some(d) => tokio::time::timeout(d, call)
            .await
            .unwrap_or_else(|_| Err(timed_out(pod, method))),
        None => call.await,
    }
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
        hello_framed(&mut s, json!({})).await?;
        let mut f = Framed::new(s, FrameCodec);
        f.send(Frame::rpc(&hcwire::request(1, method, params)))
            .await?;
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
