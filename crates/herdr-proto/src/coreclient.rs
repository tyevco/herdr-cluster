//! Minimal line-mode JSON-RPC client for a herdr-core connection.

use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_util::codec::Framed;

use crate::hcwire::{self, LineCodec};

#[derive(Debug, thiserror::Error)]
pub enum RpcError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("connection closed")]
    Closed,
    #[error("bad message: {0}")]
    Bad(String),
    /// The core answered with an error object; `kind` is its stable `data.kind`.
    #[error("{kind}: {message}")]
    Remote {
        kind: String,
        message: String,
        error: Value,
    },
}

impl RpcError {
    pub fn kind(&self) -> &str {
        match self {
            RpcError::Remote { kind, .. } => kind,
            RpcError::Closed => "unavailable",
            RpcError::Io(_) => "unavailable",
            RpcError::Bad(_) => "internal",
        }
    }
}

pub struct LineClient<S> {
    io: Framed<S, LineCodec>,
    next_id: u64,
}

impl<S: AsyncRead + AsyncWrite + Unpin> LineClient<S> {
    pub fn new(io: S) -> Self {
        LineClient {
            io: Framed::new(io, LineCodec::default()),
            next_id: 1,
        }
    }

    /// Connect-time handshake in line mode. Returns the `hello` result.
    pub async fn hello(&mut self) -> Result<Value, RpcError> {
        self.call("hello", json!({"generation": 1})).await
    }

    /// `hello` and a first request written back to back, so a fresh
    /// connection costs one round trip instead of two (the core reads its
    /// line-mode requests in order). Returns the `hello` result and the
    /// request's raw response. `hello_limit` bounds the wait for `hello`'s
    /// answer alone: the request itself may wait by design.
    pub async fn hello_then_raw(
        &mut self,
        method: &str,
        params: Value,
        hello_limit: std::time::Duration,
    ) -> Result<(Value, Value), RpcError> {
        let hid = self.next_id;
        let cid = hid + 1;
        self.next_id += 2;
        self.io
            .feed(hcwire::request(hid, "hello", json!({"generation": 1})))
            .await?;
        self.io.send(hcwire::request(cid, method, params)).await?;
        let mut answer = None;
        let hello = tokio::time::timeout(hello_limit, async {
            loop {
                let v = self.next_message().await?;
                match v.get("id").and_then(Value::as_u64) {
                    Some(id) if id == hid => return into_result(v),
                    Some(id) if id == cid => answer = Some(v),
                    _ => {}
                }
            }
        })
        .await
        .map_err(|_| {
            RpcError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "hello timed out",
            ))
        })??;
        if let Some(v) = answer {
            return Ok((hello, v));
        }
        loop {
            let v = self.next_message().await?;
            if v.get("id").and_then(Value::as_u64) == Some(cid) {
                return Ok((hello, v));
            }
        }
    }

    /// Send a request and wait for its response, discarding notifications.
    pub async fn call(&mut self, method: &str, params: Value) -> Result<Value, RpcError> {
        let id = self.next_id;
        self.next_id += 1;
        self.io.send(hcwire::request(id, method, params)).await?;
        loop {
            let line = self.io.next().await.ok_or(RpcError::Closed)??;
            let v: Value =
                serde_json::from_slice(&line).map_err(|e| RpcError::Bad(e.to_string()))?;
            if v.get("id").and_then(Value::as_u64) != Some(id) {
                continue;
            }
            return into_result(v);
        }
    }

    /// Send a request and return the full raw response object (`result` or `error`).
    pub async fn call_raw(&mut self, method: &str, params: Value) -> Result<Value, RpcError> {
        let id = self.next_id;
        self.next_id += 1;
        self.io.send(hcwire::request(id, method, params)).await?;
        loop {
            let line = self.io.next().await.ok_or(RpcError::Closed)??;
            let v: Value =
                serde_json::from_slice(&line).map_err(|e| RpcError::Bad(e.to_string()))?;
            if v.get("id").and_then(Value::as_u64) == Some(id) {
                return Ok(v);
            }
        }
    }

    /// Next message of any kind (used to follow notifications after a subscribe).
    pub async fn next_message(&mut self) -> Result<Value, RpcError> {
        let line = self.io.next().await.ok_or(RpcError::Closed)??;
        serde_json::from_slice(&line).map_err(|e| RpcError::Bad(e.to_string()))
    }

    /// Whether the peer closed the connection or sent something nobody asked
    /// for: an idle client in that state must not be used again. Never waits.
    pub fn is_stale(&mut self) -> bool {
        use futures::FutureExt;
        self.io.next().now_or_never().is_some()
    }

    pub fn into_inner(self) -> S {
        self.io.into_inner()
    }
}

pub fn into_result(mut v: Value) -> Result<Value, RpcError> {
    if let Some(err) = v.get_mut("error").map(Value::take) {
        let kind = err
            .pointer("/data/kind")
            .and_then(Value::as_str)
            .unwrap_or("internal")
            .to_string();
        let message = err
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        return Err(RpcError::Remote {
            kind,
            message,
            error: err,
        });
    }
    Ok(v.get_mut("result").map(Value::take).unwrap_or(Value::Null))
}

/// Read one `\n`-terminated line without reading past it (for mode switches).
pub async fn read_line_exact<R: AsyncRead + Unpin>(r: &mut R) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(1024);
    let mut b = [0u8; 1];
    loop {
        let n = r.read(&mut b).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "eof before newline",
            ));
        }
        if b[0] == b'\n' {
            return Ok(out);
        }
        out.push(b[0]);
        if out.len() > hcwire::MAX_LINE {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "line too long",
            ));
        }
    }
}

/// Switch a fresh core connection to framed mode. Returns the hello result.
pub async fn hello_framed<S: AsyncRead + AsyncWrite + Unpin>(
    s: &mut S,
    extra: Value,
) -> Result<Value, RpcError> {
    hello_framed_then(s, extra, &[]).await
}

/// [`hello_framed`] with `then` (encoded frames) written right behind the
/// `hello` line, before its answer: one round trip for both. The core
/// switches to framed mode after the `hello` line and reads on from there.
pub async fn hello_framed_then<S: AsyncRead + AsyncWrite + Unpin>(
    s: &mut S,
    extra: Value,
    then: &[u8],
) -> Result<Value, RpcError> {
    let mut params = json!({"generation": 1, "framed": true});
    if let (Value::Object(p), Value::Object(e)) = (&mut params, extra) {
        p.extend(e);
    }
    let mut line = serde_json::to_vec(&hcwire::request(0, "hello", params)).expect("json");
    line.push(b'\n');
    line.extend_from_slice(then);
    s.write_all(&line).await?;
    s.flush().await?;
    let reply = read_line_exact(s).await?;
    let v: Value = serde_json::from_slice(&reply).map_err(|e| RpcError::Bad(e.to_string()))?;
    into_result(v)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// A core that answers nothing until it holds two lines: only a client
    /// that writes `hello` and its request together gets through.
    async fn two_line_core(io: tokio::io::DuplexStream) {
        let mut f = Framed::new(io, LineCodec::default());
        let a: Value = serde_json::from_slice(&f.next().await.unwrap().unwrap()).unwrap();
        let b: Value = serde_json::from_slice(&f.next().await.unwrap().unwrap()).unwrap();
        assert_eq!(a["method"], "hello");
        f.send(hcwire::response(a["id"].clone(), json!({"version": "x"})))
            .await
            .unwrap();
        f.send(hcwire::notification("event", json!({})))
            .await
            .unwrap();
        f.send(hcwire::response(b["id"].clone(), json!({"m": b["method"]})))
            .await
            .unwrap();
        // The connection stays usable afterwards.
        let c: Value = serde_json::from_slice(&f.next().await.unwrap().unwrap()).unwrap();
        f.send(hcwire::response(c["id"].clone(), json!({"m": c["method"]})))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn hello_and_request_share_one_round_trip() {
        let (a, b) = tokio::io::duplex(4096);
        tokio::spawn(two_line_core(b));
        let mut c = LineClient::new(a);
        let (hello, raw) = tokio::time::timeout(
            Duration::from_secs(5),
            c.hello_then_raw("terminal.list", json!({}), Duration::from_secs(5)),
        )
        .await
        .expect("pipelined, not waiting for hello first")
        .unwrap();
        assert_eq!(hello["version"], "x");
        assert_eq!(into_result(raw).unwrap()["m"], "terminal.list");
        assert_eq!(
            c.call("terminal.get", json!({})).await.unwrap()["m"],
            "terminal.get"
        );
    }

    #[tokio::test]
    async fn a_silent_core_times_out_on_hello() {
        let (a, _b) = tokio::io::duplex(4096);
        let mut c = LineClient::new(a);
        let e = c
            .hello_then_raw("x", json!({}), Duration::from_millis(50))
            .await
            .unwrap_err();
        assert!(e.to_string().contains("hello timed out"), "{e}");
    }
}
