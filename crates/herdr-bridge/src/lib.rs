//! stdin/stdout <-> a herdr-cluster client listener.
//!
//! hc dials a machine by running a command and speaking to it over the
//! command's stdin/stdout (`hc machine add --via <command>`). This is that
//! command for the cluster: it connects to the client listener and passes
//! bytes both ways untouched. hc appends a remote shell line as the last
//! argument, as it would for ssh; there is no shell on the other end, so it is
//! ignored.
//!
//! Kept free of anything platform-specific beyond tokio so it builds for
//! macOS, Linux and Windows; `herdr-cluster bridge` calls [`run`] too.

use std::io;

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};

/// Pipe stdin/stdout to `addr`: `host:port` of the client TCP listener, or
/// (unix only) an absolute path to its unix socket.
///
/// Returns once the cluster has closed the connection. When stdin ends first
/// (`printf ... | herdr-bridge`), the write half is shut down and replies are
/// still read to the end, like `ssh` does.
pub async fn run(addr: &str) -> io::Result<()> {
    #[cfg(unix)]
    if addr.starts_with('/') {
        let s = tokio::net::UnixStream::connect(addr).await?;
        let (r, w) = s.into_split();
        return splice(r, w).await;
    }
    let s = tokio::net::TcpStream::connect(addr).await?;
    s.set_nodelay(true)?;
    let (r, w) = s.into_split();
    splice(r, w).await
}

async fn splice<R, W>(mut from_cluster: R, mut to_cluster: W) -> io::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let up = async {
        let mut stdin = tokio::io::stdin();
        let r = tokio::io::copy(&mut stdin, &mut to_cluster).await;
        let _ = to_cluster.shutdown().await;
        r
    };
    let down = async {
        let mut stdout = tokio::io::stdout();
        tokio::io::copy(&mut from_cluster, &mut stdout).await?;
        stdout.flush().await
    };
    tokio::pin!(up);
    tokio::pin!(down);
    // The cluster hanging up ends the bridge even while stdin stays open;
    // stdin ending only half-closes.
    tokio::select! {
        r = &mut down => r,
        r = &mut up => {
            if let Err(e) = r {
                // A broken pipe on stdin still lets replies drain.
                if e.kind() != io::ErrorKind::BrokenPipe {
                    return Err(e);
                }
            }
            down.await
        }
    }
}
