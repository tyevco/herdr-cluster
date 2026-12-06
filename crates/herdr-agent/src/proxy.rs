//! Connecting to the local herdr-core and splicing cluster streams into it.

use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use herdr_proto::coreclient::hello_framed;
use herdr_proto::hcwire::{self, Frame, FrameCodec};
use herdr_proto::{read_msg, MuxStream, StreamHeader};
use serde_json::json;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::sync::{mpsc, Notify};
use tokio_util::codec::Encoder;

/// Where the worker's herdr-core listens.
#[derive(Debug, Clone, PartialEq)]
pub enum CoreTarget {
    /// Unix domain socket (the core's socket, `HC_SOCKET`).
    Unix(PathBuf),
    /// TCP (tests and mock cores).
    Tcp(String),
    /// A program speaking the protocol on stdio, like `hc connect`.
    Command(Vec<String>),
}

impl CoreTarget {
    pub fn default_target() -> Self {
        CoreTarget::Command(vec!["hc".into(), "connect".into()])
    }

    pub fn parse(s: &str) -> anyhow::Result<Self> {
        if let Some(rest) = s.strip_prefix("tcp:") {
            return Ok(CoreTarget::Tcp(rest.to_string()));
        }
        if let Some(rest) = s.strip_prefix("cmd:") {
            let argv: Vec<String> = rest.split_whitespace().map(String::from).collect();
            anyhow::ensure!(!argv.is_empty(), "empty cmd: core target");
            return Ok(CoreTarget::Command(argv));
        }
        let path = s.strip_prefix("unix:").unwrap_or(s);
        anyhow::ensure!(!path.is_empty(), "empty core socket path");
        Ok(CoreTarget::Unix(PathBuf::from(path)))
    }

    pub async fn connect(&self) -> std::io::Result<CoreConn> {
        match self {
            #[cfg(unix)]
            CoreTarget::Unix(p) => Ok(CoreConn::Unix(tokio::net::UnixStream::connect(p).await?)),
            #[cfg(not(unix))]
            CoreTarget::Unix(_) => Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "unix sockets need a unix host; use tcp: or cmd:",
            )),
            CoreTarget::Tcp(a) => {
                let s = tokio::net::TcpStream::connect(a).await?;
                s.set_nodelay(true)?;
                Ok(CoreConn::Tcp(s))
            }
            CoreTarget::Command(argv) => {
                let mut cmd = tokio::process::Command::new(&argv[0]);
                cmd.args(&argv[1..])
                    .stdin(std::process::Stdio::piped())
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::null())
                    .kill_on_drop(true);
                let mut child = cmd.spawn()?;
                let stdin = child.stdin.take().expect("piped stdin");
                let stdout = child.stdout.take().expect("piped stdout");
                Ok(CoreConn::Child {
                    child: Box::new(child),
                    stdin: Some(stdin),
                    stdout,
                    half_closed: Arc::new(Notify::new()),
                })
            }
        }
    }
}

/// A byte stream to herdr-core.
pub enum CoreConn {
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
    Tcp(tokio::net::TcpStream),
    /// A child on stdio. Its stdin is dropped on shutdown: tokio's
    /// `ChildStdin::poll_shutdown` does nothing, and only closing the pipe
    /// gives the child the EOF that makes `hc connect` exit.
    Child {
        child: Box<tokio::process::Child>,
        stdin: Option<tokio::process::ChildStdin>,
        stdout: tokio::process::ChildStdout,
        /// Signalled once either direction has ended (stdin closed, stdout at EOF).
        half_closed: Arc<Notify>,
    },
}

/// How long a stdio core may keep its other half open once one half has
/// ended before the stream is torn down and the child killed.
pub const CHILD_GRACE: Duration = Duration::from_secs(2);

impl CoreConn {
    /// Release the connection. A child gets EOF on its stdin, a short grace to
    /// exit, then a kill, and is always reaped, so neither the process nor
    /// its pipes outlive the stream.
    pub async fn close(self) {
        if let CoreConn::Child {
            mut child,
            stdin,
            stdout,
            ..
        } = self
        {
            drop(stdin);
            drop(stdout);
            if tokio::time::timeout(CHILD_GRACE, child.wait())
                .await
                .is_err()
            {
                // kill() also waits, so the child is reaped either way.
                let _ = child.kill().await;
            }
        }
    }

    fn half_closed(&self) -> Option<Arc<Notify>> {
        match self {
            CoreConn::Child { half_closed, .. } => Some(half_closed.clone()),
            _ => None,
        }
    }
}

impl AsyncRead for CoreConn {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            #[cfg(unix)]
            CoreConn::Unix(s) => Pin::new(s).poll_read(cx, buf),
            CoreConn::Tcp(s) => Pin::new(s).poll_read(cx, buf),
            CoreConn::Child {
                stdout,
                half_closed,
                ..
            } => {
                let before = buf.filled().len();
                let r = Pin::new(stdout).poll_read(cx, buf);
                if matches!(r, Poll::Ready(Ok(()))) && buf.filled().len() == before {
                    half_closed.notify_one();
                }
                r
            }
        }
    }
}

impl AsyncWrite for CoreConn {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            #[cfg(unix)]
            CoreConn::Unix(s) => Pin::new(s).poll_write(cx, buf),
            CoreConn::Tcp(s) => Pin::new(s).poll_write(cx, buf),
            CoreConn::Child { stdin, .. } => match stdin {
                Some(w) => Pin::new(w).poll_write(cx, buf),
                None => Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into())),
            },
        }
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            #[cfg(unix)]
            CoreConn::Unix(s) => Pin::new(s).poll_flush(cx),
            CoreConn::Tcp(s) => Pin::new(s).poll_flush(cx),
            CoreConn::Child { stdin, .. } => match stdin {
                Some(w) => Pin::new(w).poll_flush(cx),
                None => Poll::Ready(Ok(())),
            },
        }
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            #[cfg(unix)]
            CoreConn::Unix(s) => Pin::new(s).poll_shutdown(cx),
            CoreConn::Tcp(s) => Pin::new(s).poll_shutdown(cx),
            CoreConn::Child {
                stdin, half_closed, ..
            } => {
                // Dropping closes the pipe: the child reads EOF.
                if stdin.take().is_some() {
                    half_closed.notify_one();
                }
                Poll::Ready(Ok(()))
            }
        }
    }
}

/// Serve every data stream the cluster opens on one link, each in its own task.
pub async fn serve_inbound(mut inbound: mpsc::Receiver<MuxStream>, core: CoreTarget) {
    while let Some(mut s) = inbound.recv().await {
        let core = core.clone();
        tokio::spawn(async move {
            match read_msg::<_, StreamHeader>(&mut s).await {
                Ok(Some(h)) => {
                    if let Err(e) = serve_stream(s, h, &core).await {
                        tracing::debug!("data stream ended: {e}");
                    }
                }
                Ok(None) => {}
                Err(e) => tracing::warn!("bad stream header: {e}"),
            }
        });
    }
}

/// Serve one data stream the cluster opened. The header was already read.
pub async fn serve_stream(
    mut stream: MuxStream,
    header: StreamHeader,
    core: &CoreTarget,
) -> std::io::Result<()> {
    if matches!(
        header,
        StreamHeader::Control { .. } | StreamHeader::ClientRpc { .. }
    ) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "agent-side header on a cluster-opened stream",
        ));
    }
    let mut c = core.connect().await?;
    let r = async {
        if let StreamHeader::PtyAttach {
            session_id,
            cols,
            rows,
        } = header
        {
            // Hand the cluster a connection already in framed mode with the attach
            // request issued; its reply is the first frame the cluster reads.
            hello_framed(&mut c, json!({}))
                .await
                .map_err(std::io::Error::other)?;
            let req = hcwire::request(
                1,
                "terminal.attach",
                json!({"terminal": session_id, "cols": cols, "rows": rows}),
            );
            let mut buf = bytes::BytesMut::new();
            FrameCodec.encode(Frame::rpc(&req), &mut buf)?;
            c.write_all(&buf).await?;
            c.flush().await?;
        }
        splice_core(&mut stream, &mut c).await
    }
    .await;
    c.close().await;
    r
}

/// Splice until both directions end, or, for a stdio core, until one has
/// ended and [`CHILD_GRACE`] has passed.
async fn splice_core(stream: &mut MuxStream, c: &mut CoreConn) -> std::io::Result<()> {
    let Some(half_closed) = c.half_closed() else {
        return splice(stream, c).await;
    };
    tokio::select! {
        r = splice(stream, c) => r,
        _ = async {
            half_closed.notified().await;
            tokio::time::sleep(CHILD_GRACE).await;
        } => Ok(()),
    }
}

async fn splice<A, B>(a: &mut A, b: &mut B) -> std::io::Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    match tokio::io::copy_bidirectional(a, b).await {
        Ok(_) => Ok(()),
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
            ) =>
        {
            Ok(())
        }
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_targets() {
        assert_eq!(
            CoreTarget::parse("/run/hc.sock").unwrap(),
            CoreTarget::Unix("/run/hc.sock".into())
        );
        assert_eq!(
            CoreTarget::parse("unix:/x").unwrap(),
            CoreTarget::Unix("/x".into())
        );
        assert_eq!(
            CoreTarget::parse("tcp:127.0.0.1:1").unwrap(),
            CoreTarget::Tcp("127.0.0.1:1".into())
        );
        assert_eq!(
            CoreTarget::parse("cmd:hc connect --session s").unwrap(),
            CoreTarget::Command(vec![
                "hc".into(),
                "connect".into(),
                "--session".into(),
                "s".into()
            ])
        );
        assert!(CoreTarget::parse("cmd:").is_err());
    }
}
