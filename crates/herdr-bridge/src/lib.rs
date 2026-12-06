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
//!
//! **Workloads** (lane 2) reach the cluster's workload listener instead and
//! present a projected ServiceAccount token first: [`run_with`] and
//! [`serve_unix`] take a token file, re-read on every connection (the kubelet
//! rotates it), and send `cluster.authenticate` before anything else.
//! [`serve_unix`] serves a local socket for `HC_SOCKET`, so the hc CLI (or any
//! hc client) in a workload's pod talks to the cluster as that workload.

use std::io;
use std::path::Path;

pub mod doctor;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Pipe stdin/stdout to `addr`: `host:port` of the client TCP listener, or
/// (unix only) an absolute path to its unix socket.
///
/// Returns once the cluster has closed the connection. When stdin ends first
/// (`printf ... | herdr-bridge`), the write half is shut down and replies are
/// still read to the end, like `ssh` does.
pub async fn run(addr: &str) -> io::Result<()> {
    run_with(addr, None).await
}

/// [`run`], authenticating first with the token in `token_file` (a
/// workload's projected ServiceAccount token) when given.
pub async fn run_with(addr: &str, token_file: Option<&Path>) -> io::Result<()> {
    #[cfg(unix)]
    if addr.starts_with('/') {
        let mut s = tokio::net::UnixStream::connect(addr).await?;
        if let Some(f) = token_file {
            authenticate(&mut s, f).await?;
        }
        let (r, w) = s.into_split();
        return splice(r, w).await;
    }
    let mut s = tokio::net::TcpStream::connect(addr).await?;
    s.set_nodelay(true)?;
    if let Some(f) = token_file {
        authenticate(&mut s, f).await?;
    }
    let (r, w) = s.into_split();
    splice(r, w).await
}

/// The longest `cluster.authenticate` answer read.
const MAX_AUTH_ANSWER: usize = 64 * 1024;

/// Present the token in `token_file` with `cluster.authenticate` and read
/// the answer; an error answer becomes an error here. Reads exactly one
/// line, so what follows on `io` is the cluster's hc protocol.
pub async fn authenticate<S>(io: &mut S, token_file: &Path) -> io::Result<serde_json::Value>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let token = std::fs::read_to_string(token_file)
        .map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", token_file.display())))?;
    let token = token.trim();
    if token.is_empty() {
        return Err(io::Error::other(format!(
            "{}: the token file is empty",
            token_file.display()
        )));
    }
    let req = serde_json::json!({"jsonrpc": "2.0", "id": "herdr-bridge-auth",
        "method": "cluster.authenticate", "params": {"token": token}});
    let mut line = serde_json::to_vec(&req).map_err(io::Error::other)?;
    line.push(b'\n');
    io.write_all(&line).await?;
    io.flush().await?;
    let mut answer = Vec::new();
    loop {
        let b = io.read_u8().await.map_err(|e| {
            io::Error::new(
                e.kind(),
                "the cluster closed the connection before answering",
            )
        })?;
        if b == b'\n' {
            break;
        }
        if answer.len() >= MAX_AUTH_ANSWER {
            return Err(io::Error::other("the cluster's answer is too long"));
        }
        answer.push(b);
    }
    let v: serde_json::Value = serde_json::from_slice(&answer)
        .map_err(|e| io::Error::other(format!("bad answer from the cluster: {e}")))?;
    if let Some(e) = v.get("error") {
        let msg = e
            .get("message")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("refused");
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            msg.to_string(),
        ));
    }
    Ok(v.get("result").cloned().unwrap_or_default())
}

/// Serve `listen`, a unix socket (mode 0600), for hc clients in a workload's
/// pod (`HC_SOCKET=<listen>`): each connection is a new connection to `addr`
/// (the cluster's workload listener), authenticated with a fresh read of
/// `token_file`, then passed through untouched. A refused connection is
/// closed (the reason goes to stderr). Runs until accepting fails.
#[cfg(unix)]
pub async fn serve_unix(listen: &Path, addr: &str, token_file: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    if let Some(dir) = listen.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let _ = std::fs::remove_file(listen);
    let l = tokio::net::UnixListener::bind(listen)?;
    std::fs::set_permissions(listen, std::fs::Permissions::from_mode(0o600))?;
    loop {
        let (client, _) = l.accept().await?;
        let addr = addr.to_string();
        let token_file = token_file.to_path_buf();
        tokio::spawn(async move {
            if let Err(e) = forward(client, &addr, &token_file).await {
                eprintln!("herdr-bridge: {addr}: {e}");
            }
        });
    }
}

#[cfg(unix)]
async fn forward(
    mut client: tokio::net::UnixStream,
    addr: &str,
    token_file: &Path,
) -> io::Result<()> {
    let mut up = tokio::net::TcpStream::connect(addr).await?;
    up.set_nodelay(true)?;
    authenticate(&mut up, token_file).await?;
    tokio::io::copy_bidirectional(&mut client, &mut up).await?;
    Ok(())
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
