//! Yamux stream preamble, length-prefixed MessagePack framing, and a yamux driver.
//!
//! Frames are `u32` big-endian length + MessagePack body. The helpers read
//! exactly one frame and never buffer past it, so a stream can switch to a raw
//! byte splice right after its [`StreamHeader`].

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use serde::{de::DeserializeOwned, Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};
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

/// Yamux's own stream limit. Past it yamux does not refuse a stream: an
/// inbound SYN beyond it ends the WHOLE connection (yamux 0.13
/// `connection.rs`, "maximum number of streams reached").
const YAMUX_MAX_STREAMS: usize = 256;

/// Streams one side lets live at once on a connection, counting both
/// directions. Below [`YAMUX_MAX_STREAMS`] with headroom, so a peer that frees
/// streams a little later than we do never pushes yamux over its limit: a new
/// stream past this is refused with `at_capacity` instead.
pub const MAX_STREAMS: usize = 224;

/// Yamux settings: streams may grow to at least 1 MiB windows so bulk output on
/// one stream never starves keystrokes on another, while what one connection
/// can make its peer buffer stays bounded (64 MiB across its streams).
pub fn yamux_config() -> yamux::Config {
    let mut cfg = yamux::Config::default();
    // Streams first: the window must cover 256 KiB for each of them.
    cfg.set_max_num_streams(YAMUX_MAX_STREAMS);
    cfg.set_max_connection_receive_window(Some(64 * 1024 * 1024));
    cfg
}

/// Opening a stream was refused: the connection already carries
/// [`MAX_STREAMS`]. The link itself is fine.
#[derive(Debug, thiserror::Error)]
#[error("at_capacity: {0} streams already open on this link")]
pub struct AtCapacity(pub usize);

/// Whether `e` is an [`AtCapacity`] refusal.
pub fn is_at_capacity(e: &std::io::Error) -> bool {
    e.get_ref().is_some_and(|i| i.is::<AtCapacity>())
}

fn at_capacity() -> std::io::Error {
    std::io::Error::other(AtCapacity(MAX_STREAMS))
}

/// A yamux stream usable with tokio I/O traits. Holds one of its connection's
/// stream slots until dropped.
pub struct MuxStream {
    inner: Compat<yamux::Stream>,
    _slot: OwnedSemaphorePermit,
}

impl AsyncRead for MuxStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for MuxStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

type OpenReq = oneshot::Sender<Result<yamux::Stream, yamux::ConnectionError>>;

/// Cloneable handle that opens outbound streams on a driven yamux connection.
#[derive(Clone)]
pub struct MuxOpener {
    tx: mpsc::Sender<OpenReq>,
    slots: Arc<Semaphore>,
    cap: usize,
}

impl MuxOpener {
    /// Open a stream. Refused with [`AtCapacity`] (see [`is_at_capacity`])
    /// while the connection carries its limit of streams.
    pub async fn open(&self) -> std::io::Result<MuxStream> {
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| at_capacity())?;
        let (tx, rx) = oneshot::channel();
        self.tx.send(tx).await.map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::NotConnected, "yamux connection closed")
        })?;
        let s = rx
            .await
            .map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::NotConnected, "yamux connection closed")
            })?
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        Ok(MuxStream {
            inner: s.compat(),
            _slot: slot,
        })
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

    /// Streams open on this connection now, both directions.
    pub fn open_streams(&self) -> usize {
        self.cap - self.slots.available_permits()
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
    spawn_mux_capped(io, mode, MAX_STREAMS)
}

fn spawn_mux_capped<T>(
    io: T,
    mode: yamux::Mode,
    cap: usize,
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
    let slots = Arc::new(Semaphore::new(cap));
    let driver = Driver {
        conn,
        open_rx,
        pending_open: None,
        in_tx,
        slots: slots.clone(),
        closing: false,
    };
    let handle = tokio::spawn(async move {
        if let Err(e) = driver.await {
            tracing::debug!("yamux connection ended: {e}");
        }
    });
    (
        MuxOpener {
            tx: open_tx,
            slots,
            cap,
        },
        in_rx,
        handle,
    )
}

struct Driver<T> {
    conn: yamux::Connection<Compat<T>>,
    open_rx: mpsc::Receiver<OpenReq>,
    pending_open: Option<OpenReq>,
    in_tx: mpsc::Sender<MuxStream>,
    slots: Arc<Semaphore>,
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
                        // Any failure here has already ended the connection: yamux
                        // tears it down even for TooManyStreams, which is why
                        // `MuxOpener::open` refuses at MAX_STREAMS first.
                        let failed = res.is_err();
                        let _ = req.send(res);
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
                    // Dropping a stream resets it: the peer's opener sees it end
                    // at once, and the connection lives on.
                    match this.slots.clone().try_acquire_owned() {
                        Ok(slot) => {
                            let s = MuxStream {
                                inner: s.compat(),
                                _slot: slot,
                            };
                            if this.in_tx.try_send(s).is_err() {
                                tracing::warn!(
                                    "dropping inbound yamux stream: receiver full or gone"
                                );
                            }
                        }
                        Err(_) => tracing::warn!(
                            "refusing inbound yamux stream: at_capacity ({MAX_STREAMS} open)"
                        ),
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

    /// Accept every inbound stream and keep it open; returns how many arrived.
    fn hold_inbound(
        mut inbound: mpsc::Receiver<MuxStream>,
    ) -> std::sync::Arc<std::sync::Mutex<Vec<MuxStream>>> {
        let held = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let h = held.clone();
        tokio::spawn(async move {
            while let Some(s) = inbound.recv().await {
                h.lock().unwrap().push(s);
            }
        });
        held
    }

    async fn link_works(opener: &MuxOpener, held: &std::sync::Mutex<Vec<MuxStream>>) {
        let n = held.lock().unwrap().len();
        let mut s = opener.open().await.expect("link still opens streams");
        s.write_all(b"x").await.unwrap();
        s.flush().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while held.lock().unwrap().len() == n {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("peer accepted the new stream");
    }

    /// Past MAX_STREAMS a new stream is refused with `at_capacity`; the link
    /// stays up and opens streams again once one is freed.
    #[tokio::test]
    async fn guard_refuses_stream_past_capacity_without_dropping_link() {
        let (a, b) = tokio::io::duplex(1 << 20);
        let (opener, _ain, ha) = spawn_mux(a, yamux::Mode::Client);
        let (_bo, bin, hb) = spawn_mux(b, yamux::Mode::Server);
        let held = hold_inbound(bin);
        let mut mine = Vec::new();
        for _ in 0..MAX_STREAMS {
            let mut s = opener.open().await.unwrap();
            s.write_all(b"x").await.unwrap();
            mine.push(s);
        }
        assert_eq!(opener.open_streams(), MAX_STREAMS);
        let err = opener.open().await.err().expect("stream N+1 is refused");
        assert!(is_at_capacity(&err), "{err}");
        assert!(err.to_string().contains("at_capacity"), "{err}");
        assert!(!ha.is_finished() && !hb.is_finished(), "link survived");
        mine.pop();
        link_works(&opener, &held).await;
        assert!(!ha.is_finished() && !hb.is_finished());
    }

    /// A peer that opens more streams than we allow (but fewer than yamux's
    /// own 256) gets the extra ones reset, and the connection lives on.
    #[tokio::test]
    async fn over_eager_peer_is_refused_not_disconnected() {
        let (a, b) = tokio::io::duplex(1 << 20);
        let peer_cap = MAX_STREAMS + 16;
        assert!(peer_cap < YAMUX_MAX_STREAMS);
        let (opener, _ain, ha) = spawn_mux_capped(a, yamux::Mode::Client, peer_cap);
        let (_bo, bin, hb) = spawn_mux(b, yamux::Mode::Server);
        let held = hold_inbound(bin);
        let mut mine = Vec::new();
        for _ in 0..peer_cap {
            let mut s = opener.open().await.unwrap();
            s.write_all(b"x").await.unwrap();
            s.flush().await.unwrap();
            mine.push(s);
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert_eq!(
            held.lock().unwrap().len(),
            MAX_STREAMS,
            "the rest were reset"
        );
        // A stream past our capacity was reset: it reads EOF.
        let mut buf = [0u8; 1];
        let last = mine.last_mut().unwrap();
        let n = tokio::time::timeout(std::time::Duration::from_secs(5), last.read(&mut buf))
            .await
            .expect("reset stream ends")
            .unwrap_or(0);
        assert_eq!(n, 0);
        assert!(!ha.is_finished() && !hb.is_finished(), "link survived");
        // Free some on both sides and the link carries new streams.
        mine.truncate(100);
        held.lock().unwrap().truncate(100);
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        link_works(&opener, &held).await;
        assert!(!ha.is_finished() && !hb.is_finished());
    }
}
