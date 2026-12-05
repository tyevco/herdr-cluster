//! Yamux stream preamble, length-prefixed MessagePack framing, and a yamux driver.
//!
//! Frames are `u32` big-endian length + MessagePack body. The helpers read
//! exactly one frame and never buffer past it, so a stream can switch to a raw
//! byte splice right after its [`StreamHeader`].

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use serde::{de::DeserializeOwned, Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use tokio_util::compat::{Compat, FuturesAsyncReadCompatExt, TokioAsyncReadCompatExt};

/// Largest control frame accepted (workspace snapshots can be big, PTY data never goes here).
pub const MAX_FRAME: usize = 16 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("frame of {0} bytes exceeds the {MAX_FRAME} byte limit")]
    TooLarge(usize),
    #[error("encode: {0}")]
    Encode(#[from] rmp_serde::encode::Error),
    #[error("decode: {0}")]
    Decode(#[from] rmp_serde::decode::Error),
}

/// First frame on every yamux stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum StreamHeader {
    /// Persistent bidirectional control channel (opened by the agent first).
    Control {
        pod_name: String,
        node_name: String,
        agent_version: String,
    },
    /// Raw byte splice to the worker's local herdr-core socket.
    ProxyUds,
    /// Splice to herdr-core with a framed `terminal.attach` for `session_id` already issued.
    PtyAttach {
        session_id: String,
        cols: u16,
        rows: u16,
    },
    /// Opened by the agent: an `hc` client inside this pod, served by the
    /// cluster's frontend as if it had dialed the client listener. The cluster
    /// knows the pod from the connection, so bare `tN` references resolve
    /// against this pod first.
    ClientRpc {
        /// The local terminal the client runs in, found from its process tree.
        /// hc names its caller `ppid:N` when it talks to another core's socket,
        /// and a core only honours that from a connection inside the caller's
        /// process tree, which a forwarded one never is. The terminal id is
        /// what the cluster passes on instead.
        caller_terminal: Option<String>,
    },
}

pub fn encode<T: Serialize>(msg: &T) -> Result<Vec<u8>, FrameError> {
    let body = rmp_serde::to_vec_named(msg)?;
    if body.len() > MAX_FRAME {
        return Err(FrameError::TooLarge(body.len()));
    }
    let mut out = Vec::with_capacity(4 + body.len());
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(&body);
    Ok(out)
}

pub fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T, FrameError> {
    Ok(rmp_serde::from_slice(body)?)
}

pub async fn write_msg<W, T>(w: &mut W, msg: &T) -> Result<(), FrameError>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let buf = encode(msg)?;
    w.write_all(&buf).await?;
    w.flush().await?;
    Ok(())
}

/// Read one frame. `Ok(None)` on a clean EOF at a frame boundary.
pub async fn read_msg<R, T>(r: &mut R) -> Result<Option<T>, FrameError>
where
    R: AsyncRead + Unpin,
    T: DeserializeOwned,
{
    let mut len = [0u8; 4];
    match r.read_exact(&mut len).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let n = u32::from_be_bytes(len) as usize;
    if n > MAX_FRAME {
        return Err(FrameError::TooLarge(n));
    }
    let mut body = vec![0u8; n];
    r.read_exact(&mut body).await?;
    Ok(Some(decode(&body)?))
}

/// Yamux settings: streams may grow to at least 1 MiB windows so bulk output on
/// one stream never starves keystrokes on another, while what one connection
/// can make its peer buffer stays bounded (64 MiB across its streams).
pub fn yamux_config() -> yamux::Config {
    let mut cfg = yamux::Config::default();
    // Streams first: the window must cover 256 KiB for each of them.
    cfg.set_max_num_streams(256);
    cfg.set_max_connection_receive_window(Some(64 * 1024 * 1024));
    cfg
}

/// A yamux stream usable with tokio I/O traits.
pub type MuxStream = Compat<yamux::Stream>;

type OpenReq = oneshot::Sender<Result<MuxStream, yamux::ConnectionError>>;

/// Cloneable handle that opens outbound streams on a driven yamux connection.
#[derive(Clone)]
pub struct MuxOpener {
    tx: mpsc::Sender<OpenReq>,
}

impl MuxOpener {
    pub async fn open(&self) -> std::io::Result<MuxStream> {
        let (tx, rx) = oneshot::channel();
        self.tx.send(tx).await.map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::NotConnected, "yamux connection closed")
        })?;
        rx.await
            .map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::NotConnected, "yamux connection closed")
            })?
            .map_err(|e| std::io::Error::other(e.to_string()))
    }

    /// Open a stream and send its header.
    pub async fn open_with(&self, header: &StreamHeader) -> std::io::Result<MuxStream> {
        let mut s = self.open().await?;
        write_msg(&mut s, header)
            .await
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        Ok(s)
    }

    pub fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }
}

/// Start driving a yamux connection on `io`. Returns an opener for outbound
/// streams, the inbound stream receiver, and a join handle that completes when
/// the connection ends.
pub fn spawn_mux<T>(
    io: T,
    mode: yamux::Mode,
) -> (
    MuxOpener,
    mpsc::Receiver<MuxStream>,
    tokio::task::JoinHandle<()>,
)
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let conn = yamux::Connection::new(io.compat(), yamux_config(), mode);
    let (open_tx, open_rx) = mpsc::channel(64);
    let (in_tx, in_rx) = mpsc::channel(64);
    let driver = Driver {
        conn,
        open_rx,
        pending_open: None,
        in_tx,
        closing: false,
    };
    let handle = tokio::spawn(async move {
        if let Err(e) = driver.await {
            tracing::debug!("yamux connection ended: {e}");
        }
    });
    (MuxOpener { tx: open_tx }, in_rx, handle)
}

struct Driver<T> {
    conn: yamux::Connection<Compat<T>>,
    open_rx: mpsc::Receiver<OpenReq>,
    pending_open: Option<OpenReq>,
    in_tx: mpsc::Sender<MuxStream>,
    closing: bool,
}

impl<T> Future for Driver<T>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    type Output = Result<(), yamux::ConnectionError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        if this.closing {
            return this.conn.poll_close(cx);
        }
        loop {
            let mut progressed = false;

            // Outbound opens, one at a time.
            if this.pending_open.is_none() {
                match this.open_rx.poll_recv(cx) {
                    Poll::Ready(Some(req)) => {
                        this.pending_open = Some(req);
                        progressed = true;
                    }
                    Poll::Ready(None) => {} // all openers dropped; keep serving inbound
                    Poll::Pending => {}
                }
            }
            if this.pending_open.is_some() {
                match this.conn.poll_new_outbound(cx) {
                    Poll::Ready(res) => {
                        let req = this.pending_open.take().expect("pending open");
                        let failed = res.is_err();
                        let _ = req.send(res.map(|s| s.compat()));
                        if failed {
                            return Poll::Ready(Ok(()));
                        }
                        progressed = true;
                    }
                    Poll::Pending => {}
                }
            }

            // Inbound streams; this also drives all I/O on the connection.
            match this.conn.poll_next_inbound(cx) {
                Poll::Ready(Some(Ok(s))) => {
                    if this.in_tx.try_send(s.compat()).is_err() {
                        tracing::warn!("dropping inbound yamux stream: receiver full or gone");
                    }
                    progressed = true;
                }
                Poll::Ready(Some(Err(e))) => return Poll::Ready(Err(e)),
                Poll::Ready(None) => return Poll::Ready(Ok(())),
                Poll::Pending => {}
            }

            if !progressed {
                return Poll::Pending;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::*;

    #[tokio::test]
    async fn header_roundtrip_and_no_overread() {
        let (mut a, mut b) = tokio::io::duplex(1024);
        let h = StreamHeader::PtyAttach {
            session_id: "t7".into(),
            cols: 80,
            rows: 24,
        };
        write_msg(&mut a, &h).await.unwrap();
        a.write_all(b"RAW-BYTES").await.unwrap();
        drop(a);
        let got: StreamHeader = read_msg(&mut b).await.unwrap().unwrap();
        assert_eq!(got, h);
        let mut rest = Vec::new();
        b.read_to_end(&mut rest).await.unwrap();
        assert_eq!(rest, b"RAW-BYTES");
    }

    #[tokio::test]
    async fn control_messages_roundtrip() {
        let msgs = vec![
            AgentToCluster::Heartbeat(NodeHealth {
                pod_name: "herdr-worker-0".into(),
                node_name: "n1".into(),
                mem_used_bytes: 1 << 30,
                mem_limit_bytes: 4 << 30,
                mem_psi_avg10: 1.5,
                cpu_usage_ratio: 0.25,
                active_sessions: 3,
                busy_sessions: None,
                draining: false,
            }),
            AgentToCluster::WorkspaceSnapshot(vec![RepoInfo {
                path: "/workspace/app".into(),
                remote: Some("git@github.com:o/app.git".into()),
                branch: Some("main".into()),
                has_warm_cache: true,
            }]),
            AgentToCluster::SessionSync(vec![RemoteSession {
                address: "t1".into(),
                name: None,
                argv: vec!["bash".into()],
                cwd: "/".into(),
                state: "live".into(),
                status: None,
                exit_code: None,
                created_ms: 1,
            }]),
            AgentToCluster::SessionEvent(SessionEvent::Finished {
                address: "t1".into(),
                exit_code: Some(0),
            }),
            AgentToCluster::DrainAck(true),
        ];
        let (mut a, mut b) = tokio::io::duplex(1 << 16);
        for m in &msgs {
            write_msg(&mut a, m).await.unwrap();
        }
        for m in &msgs {
            let got: AgentToCluster = read_msg(&mut b).await.unwrap().unwrap();
            assert_eq!(&got, m);
        }
        for m in [
            ClusterToAgent::Ack,
            ClusterToAgent::SetDrain(true),
            ClusterToAgent::RequestSync,
        ] {
            write_msg(&mut a, &m).await.unwrap();
            let got: ClusterToAgent = read_msg(&mut b).await.unwrap().unwrap();
            assert_eq!(got, m);
        }
        drop(a);
        assert!(read_msg::<_, ClusterToAgent>(&mut b)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn rejects_oversized_frame() {
        let (mut a, mut b) = tokio::io::duplex(64);
        a.write_all(&((MAX_FRAME as u32) + 1).to_be_bytes())
            .await
            .unwrap();
        let err = read_msg::<_, ClusterToAgent>(&mut b).await.unwrap_err();
        assert!(matches!(err, FrameError::TooLarge(_)));
    }

    #[test]
    fn repo_name() {
        let r = |remote: Option<&str>, path: &str| RepoInfo {
            path: path.into(),
            remote: remote.map(Into::into),
            branch: None,
            has_warm_cache: false,
        };
        assert_eq!(r(Some("git@github.com:o/app.git"), "/w/x").name(), "app");
        assert_eq!(r(Some("https://github.com/o/app/"), "/w/x").name(), "app");
        assert_eq!(r(None, "/workspace/thing").name(), "thing");
    }

    #[tokio::test]
    async fn mux_open_and_accept() {
        let (a, b) = tokio::io::duplex(1 << 20);
        let (client, _client_in, _h1) = spawn_mux(a, yamux::Mode::Client);
        let (_server, mut server_in, _h2) = spawn_mux(b, yamux::Mode::Server);
        let mut s = client.open_with(&StreamHeader::ProxyUds).await.unwrap();
        s.write_all(b"ping").await.unwrap();
        s.flush().await.unwrap();
        let mut accepted = server_in.recv().await.unwrap();
        let h: StreamHeader = read_msg(&mut accepted).await.unwrap().unwrap();
        assert_eq!(h, StreamHeader::ProxyUds);
        let mut buf = [0u8; 4];
        accepted.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ping");
        accepted.write_all(b"pong").await.unwrap();
        accepted.flush().await.unwrap();
        s.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"pong");
    }
}
