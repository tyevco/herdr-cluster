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
    let mut params = json!({"generation": 1, "framed": true});
    if let (Value::Object(p), Value::Object(e)) = (&mut params, extra) {
        p.extend(e);
    }
    let mut line = serde_json::to_vec(&hcwire::request(0, "hello", params)).expect("json");
    line.push(b'\n');
    s.write_all(&line).await?;
    s.flush().await?;
    let reply = read_line_exact(s).await?;
    let v: Value = serde_json::from_slice(&reply).map_err(|e| RpcError::Bad(e.to_string()))?;
    into_result(v)
}
