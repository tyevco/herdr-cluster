//! Talking to a worker's herdr-core through its agent (yamux `ProxyUds` streams).

use std::time::Duration;

use futures::{SinkExt, StreamExt};
use herdr_proto::coreclient::{hello_framed, LineClient, RpcError};
use herdr_proto::hcwire::{self, Frame, FrameCodec, RPC_CHANNEL};
use herdr_proto::{MuxStream, StreamHeader};
use serde_json::{json, Value};
use tokio_util::codec::Framed;

use crate::Shared;

fn unavailable(pod: &str) -> RpcError {
    RpcError::Remote {
        kind: "unavailable".into(),
        message: format!("worker {pod} is not connected"),
        error: Value::Null,
    }
}

pub async fn open(shared: &Shared, pod: &str) -> Result<MuxStream, RpcError> {
    let opener = shared
        .registry
        .opener(pod)
        .ok_or_else(|| unavailable(pod))?;
    Ok(opener.open_with(&StreamHeader::ProxyUds).await?)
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
    if let Some(v) = hello.get("version").and_then(Value::as_str) {
        shared.note_core_version(v);
    }
    if let Some(f) = hello.get("features").and_then(Value::as_array) {
        shared.note_core_features(
            f.iter()
                .filter_map(Value::as_str)
                .map(String::from)
                .collect(),
        );
    }
    Ok(c)
}

/// One request on a fresh stream; returns the raw response object.
pub async fn call_raw(
    shared: &Shared,
    pod: &str,
    method: &str,
    params: Value,
) -> Result<Value, RpcError> {
    let mut c = line_client(shared, pod).await?;
    c.call_raw(method, params).await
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
}
