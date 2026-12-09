//! Who a client on the tailnet listener is.
//!
//! A `tailscaled` sidecar forwards the tailnet port to herdr-cluster with
//! `tailscale serve --proxy-protocol=2 --tcp=<port> tcp://<ts-listen>` (`HERDR_TS_LISTEN`,
//! default `127.0.0.2:9479`).
//! Each connection starts with a PROXY protocol header naming the real peer
//! (`100.x.y.z:port`); the cluster asks the sidecar's LocalAPI who that is
//! (`GET /localapi/v0/whois?addr=...` on its unix socket) and reads the
//! user's role from a tailnet grant capability:
//!
//! ```json
//! "grants": [{"src": ["alice@example.com"], "dst": ["tag:herdr"],
//!             "app": {"example.com/cap/herdr": [{"role": "user"}]}}]
//! ```
//!
//! No capability, a tagged node (no user), or any failure: refused. Nothing
//! here falls back to letting a client in.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::PathBuf;
use std::time::Duration;

use serde::Deserialize;
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};

use crate::k8s::BoxFut;

/// How clients on the TCP side are identified (`--client-auth`, env
/// `HERDR_CLIENT_AUTH`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum ClientAuthMode {
    /// Tailscale WhoIs behind `tailscale serve --proxy-protocol`.
    Tailscale,
    /// No identity: every client is an operator. `--no-k8s` and tests only
    /// (or `HERDR_INSECURE_CLIENTS=1`).
    None,
}

/// What a tailnet identity may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Role {
    /// Their own sessions only.
    User,
    /// Everything (operators).
    Admin,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Role::User => "user",
            Role::Admin => "admin",
        }
    }
}

/// A client the tailnet vouched for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientIdentity {
    /// `UserProfile.LoginName`, e.g. `alice@example.com` or `alice@github`.
    pub login: String,
    pub display_name: String,
    /// The tailnet node the connection came from.
    pub node: String,
    pub role: Role,
    /// Came in through the second tailnet (`HERDR_TS2_*`): the cluster is
    /// another core to them (its own core id and shared documents).
    pub second: bool,
}

impl ClientIdentity {
    /// The `started-by` value for this person: `Display Name <login>`. The
    /// login is used as given; the workers' git hook only adds a
    /// `Co-authored-by` trailer when it is an email.
    pub fn started_by(&self) -> String {
        let clean = |s: &str| -> String {
            s.chars()
                .filter(|c| !c.is_control() && *c != '<' && *c != '>')
                .collect::<String>()
                .trim()
                .to_string()
        };
        let login = clean(&self.login).replace(char::is_whitespace, "");
        let mut name = clean(&self.display_name);
        if name.is_empty() {
            name = login.clone();
        }
        format!("{name} <{login}>")
    }
}

// ---------------------------------------------------------------------------
// PROXY protocol (v1 and v2), as `tailscale serve --proxy-protocol` sends it.

const V2_SIG: [u8; 12] = *b"\r\n\r\n\0\r\nQUIT\n";

/// Read a PROXY protocol header (v1 or v2) and return the client's address.
/// Reads exactly the header, so what follows is the client's own stream.
/// `LOCAL`/`UNKNOWN` headers carry no client and are refused.
pub async fn read_proxy_header<S: AsyncRead + Unpin>(io: &mut S) -> Result<SocketAddr, String> {
    let mut head = [0u8; 6];
    io.read_exact(&mut head)
        .await
        .map_err(|e| format!("reading PROXY header: {e}"))?;
    if &head == b"PROXY " {
        // v1: one line of at most 107 bytes, ending in CRLF.
        let mut line = head.to_vec();
        loop {
            if line.len() >= 107 {
                return Err("PROXY v1 header too long".into());
            }
            let b = io
                .read_u8()
                .await
                .map_err(|e| format!("reading PROXY header: {e}"))?;
            line.push(b);
            if line.ends_with(b"\r\n") {
                break;
            }
        }
        let text = std::str::from_utf8(&line[..line.len() - 2])
            .map_err(|_| "PROXY v1 header is not text".to_string())?;
        return parse_v1(text);
    }
    if head[..] != V2_SIG[..6] {
        return Err(
            "no PROXY protocol header (is tailscale serve run with --proxy-protocol?)".into(),
        );
    }
    let mut rest = [0u8; 10];
    io.read_exact(&mut rest)
        .await
        .map_err(|e| format!("reading PROXY header: {e}"))?;
    if rest[..6] != V2_SIG[6..] {
        return Err("bad PROXY v2 signature".into());
    }
    let (ver_cmd, fam) = (rest[6], rest[7]);
    let len = u16::from_be_bytes([rest[8], rest[9]]) as usize;
    if len > 4096 {
        return Err("PROXY v2 header too long".into());
    }
    let mut body = vec![0u8; len];
    io.read_exact(&mut body)
        .await
        .map_err(|e| format!("reading PROXY header: {e}"))?;
    parse_v2(ver_cmd, fam, &body)
}

fn parse_v1(line: &str) -> Result<SocketAddr, String> {
    let parts: Vec<&str> = line.split(' ').collect();
    match parts.as_slice() {
        ["PROXY", proto @ ("TCP4" | "TCP6"), src, _dst, sport, _dport] => {
            let ip: IpAddr = src
                .parse()
                .map_err(|_| format!("bad PROXY v1 source {src:?}"))?;
            if (*proto == "TCP4") != ip.is_ipv4() {
                return Err("PROXY v1 family and address disagree".into());
            }
            let port: u16 = sport
                .parse()
                .map_err(|_| format!("bad PROXY v1 port {sport:?}"))?;
            Ok(SocketAddr::new(ip, port))
        }
        ["PROXY", "UNKNOWN", ..] => Err("PROXY UNKNOWN names no client".into()),
        _ => Err("bad PROXY v1 header".into()),
    }
}

fn parse_v2(ver_cmd: u8, fam: u8, body: &[u8]) -> Result<SocketAddr, String> {
    if ver_cmd >> 4 != 2 {
        return Err(format!("PROXY version {} unsupported", ver_cmd >> 4));
    }
    match ver_cmd & 0x0f {
        0x1 => {}
        0x0 => return Err("PROXY LOCAL names no client".into()),
        c => return Err(format!("PROXY command {c} unsupported")),
    }
    match fam {
        // TCP over IPv4: src, dst, sport, dport.
        0x11 if body.len() >= 12 => {
            let ip = Ipv4Addr::new(body[0], body[1], body[2], body[3]);
            let port = u16::from_be_bytes([body[8], body[9]]);
            Ok(SocketAddr::new(IpAddr::V4(ip), port))
        }
        0x21 if body.len() >= 36 => {
            let mut a = [0u8; 16];
            a.copy_from_slice(&body[..16]);
            let port = u16::from_be_bytes([body[32], body[33]]);
            Ok(SocketAddr::new(IpAddr::V6(Ipv6Addr::from(a)), port))
        }
        0x11 | 0x21 => Err("PROXY v2 address block too short".into()),
        f => Err(format!("PROXY v2 family {f:#04x} unsupported (TCP only)")),
    }
}

/// A v2 header for `src` (tests and tools).
pub fn proxy_v2_header(src: SocketAddr, dst: SocketAddr) -> Vec<u8> {
    let mut h = V2_SIG.to_vec();
    h.push(0x21);
    match (src, dst) {
        (SocketAddr::V4(s), SocketAddr::V4(d)) => {
            h.push(0x11);
            h.extend_from_slice(&12u16.to_be_bytes());
            h.extend_from_slice(&s.ip().octets());
            h.extend_from_slice(&d.ip().octets());
            h.extend_from_slice(&s.port().to_be_bytes());
            h.extend_from_slice(&d.port().to_be_bytes());
        }
        (s, d) => {
            let v6 = |a: SocketAddr| match a.ip() {
                IpAddr::V4(i) => i.to_ipv6_mapped(),
                IpAddr::V6(i) => i,
            };
            h.push(0x21);
            h.extend_from_slice(&36u16.to_be_bytes());
            h.extend_from_slice(&v6(s).octets());
            h.extend_from_slice(&v6(d).octets());
            h.extend_from_slice(&s.port().to_be_bytes());
            h.extend_from_slice(&d.port().to_be_bytes());
        }
    }
    h
}

// ---------------------------------------------------------------------------
// LocalAPI WhoIs

/// `apitype.WhoIsResponse`, the parts the cluster reads.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct WhoIsResponse {
    #[serde(default)]
    pub node: Option<WhoIsNode>,
    #[serde(default)]
    pub user_profile: Option<WhoIsUser>,
    /// Peer capabilities granted to this node towards ours.
    #[serde(default)]
    pub cap_map: Option<HashMap<String, Option<Vec<Value>>>>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct WhoIsNode {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub computed_name: String,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct WhoIsUser {
    #[serde(default)]
    pub login_name: String,
    #[serde(default)]
    pub display_name: String,
}

/// Asks tailscaled who an address is; a trait so tests can stand in.
pub trait WhoIs: Send + Sync {
    fn whois<'a>(&'a self, addr: &'a str) -> BoxFut<'a, WhoIsResponse>;
}

/// The login tailscale gives tagged devices: a node, not a person.
const TAGGED_LOGIN: &str = "tagged-devices";

/// Turn a WhoIs answer into an identity, or say why it is refused.
pub fn identify(r: &WhoIsResponse, capability: &str) -> Result<ClientIdentity, String> {
    let node = r.node.clone().unwrap_or_default();
    let node_name = if node.computed_name.is_empty() {
        node.name.trim_end_matches('.').to_string()
    } else {
        node.computed_name.clone()
    };
    if node.tags.as_ref().is_some_and(|t| !t.is_empty()) {
        return Err(format!(
            "{node_name} is a tagged node; only people's devices may connect"
        ));
    }
    let user = r.user_profile.clone().unwrap_or_default();
    let login = user.login_name.trim().to_string();
    if login.is_empty() || login == TAGGED_LOGIN {
        return Err(format!("{node_name} has no user login"));
    }
    if login.chars().any(|c| c.is_control() || c.is_whitespace()) || login.len() > 256 {
        return Err("unusable login name".into());
    }
    // Workloads own their sessions under their ServiceAccount's name: a
    // tailnet login must never be taken for one.
    if crate::workload::is_workload_owner(&login) {
        return Err(format!("{login} names a ServiceAccount, not a person"));
    }
    let values = r
        .cap_map
        .as_ref()
        .and_then(|m| m.get(capability))
        .and_then(|v| v.as_ref());
    let Some(values) = values else {
        return Err(format!(
            "{login} has no {capability} grant: ask an admin to add one"
        ));
    };
    // The highest role any grant gives; unknown roles give nothing.
    let role = values
        .iter()
        .filter_map(|v| v.get("role").and_then(Value::as_str))
        .filter_map(|r| match r {
            "admin" => Some(Role::Admin),
            "user" => Some(Role::User),
            _ => None,
        })
        .max();
    let Some(role) = role else {
        return Err(format!(
            "{login}'s {capability} grant names no role (\"user\" or \"admin\")"
        ));
    };
    Ok(ClientIdentity {
        display_name: user.display_name.trim().to_string(),
        login,
        node: node_name,
        role,
        second: false,
    })
}

/// tailscaled's LocalAPI on its unix socket.
pub struct LocalApi {
    pub socket: PathBuf,
    pub timeout: Duration,
}

impl LocalApi {
    pub fn new(socket: PathBuf) -> Self {
        LocalApi {
            socket,
            timeout: Duration::from_secs(5),
        }
    }

    async fn get(&self, path: &str) -> anyhow::Result<(u16, Vec<u8>)> {
        #[cfg(unix)]
        {
            let mut s = tokio::net::UnixStream::connect(&self.socket)
                .await
                .map_err(|e| {
                    anyhow::anyhow!("tailscaled LocalAPI {}: {e}", self.socket.display())
                })?;
            // HTTP/1.0: the answer ends with the connection, no chunking.
            let req = format!(
                "GET {path} HTTP/1.0\r\nHost: local-tailscaled.sock\r\nSec-Tailscale: localapi\r\n\
                 Connection: close\r\n\r\n"
            );
            s.write_all(req.as_bytes()).await?;
            let mut buf = Vec::new();
            (&mut s).take(1 << 20).read_to_end(&mut buf).await?;
            parse_http(&buf)
        }
        #[cfg(not(unix))]
        {
            let _ = path;
            anyhow::bail!("the tailscaled LocalAPI socket needs a unix platform")
        }
    }
}

/// `(status, body)` of an HTTP/1.x answer (de-chunked when it is chunked).
fn parse_http(buf: &[u8]) -> anyhow::Result<(u16, Vec<u8>)> {
    let end = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| anyhow::anyhow!("LocalAPI answer has no header end"))?;
    let head = std::str::from_utf8(&buf[..end])?;
    let mut lines = head.split("\r\n");
    let status: u16 = lines
        .next()
        .and_then(|l| l.split(' ').nth(1))
        .and_then(|c| c.parse().ok())
        .ok_or_else(|| anyhow::anyhow!("LocalAPI answer has no status"))?;
    let chunked = lines.any(|l| {
        let l = l.to_ascii_lowercase();
        l.starts_with("transfer-encoding:") && l.contains("chunked")
    });
    let mut body = buf[end + 4..].to_vec();
    if chunked {
        let mut out = Vec::new();
        let mut rest = &body[..];
        loop {
            let nl = rest
                .windows(2)
                .position(|w| w == b"\r\n")
                .ok_or_else(|| anyhow::anyhow!("bad chunk"))?;
            let size_text = std::str::from_utf8(&rest[..nl])?;
            let size = usize::from_str_radix(size_text.split(';').next().unwrap_or("").trim(), 16)?;
            rest = &rest[nl + 2..];
            if size == 0 {
                break;
            }
            anyhow::ensure!(rest.len() >= size, "short chunk");
            out.extend_from_slice(&rest[..size]);
            rest = rest.get(size + 2..).unwrap_or(&[]);
        }
        body = out;
    }
    Ok((status, body))
}

/// `addr` as a query value.
fn query_escape(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'-' | b'_' => (b as char).to_string(),
            b => format!("%{b:02X}"),
        })
        .collect()
}

impl WhoIs for LocalApi {
    fn whois<'a>(&'a self, addr: &'a str) -> BoxFut<'a, WhoIsResponse> {
        Box::pin(async move {
            let path = format!("/localapi/v0/whois?addr={}", query_escape(addr));
            let (status, body) = tokio::time::timeout(self.timeout, self.get(&path))
                .await
                .map_err(|_| anyhow::anyhow!("tailscaled LocalAPI did not answer in time"))??;
            if status != 200 {
                let text = String::from_utf8_lossy(&body);
                anyhow::bail!("whois {addr}: HTTP {status}: {}", text.trim());
            }
            Ok(serde_json::from_slice(&body)?)
        })
    }
}

/// Identifies tailnet clients: WhoIs, then the grant capability.
pub struct ClientAuth {
    pub whois: Box<dyn WhoIs>,
    pub capability: String,
    /// When set, only these logins are let in (a second tailnet: its people
    /// are not vetted by the first's admins).
    pub logins: Option<Vec<String>>,
}

impl ClientAuth {
    /// Who `peer` is, or why it is refused. Fails closed.
    pub async fn identify(&self, peer: SocketAddr) -> Result<ClientIdentity, String> {
        if self.capability.is_empty() {
            return Err("no tailnet capability is configured (HERDR_TS_CAPABILITY)".into());
        }
        let r = self
            .whois
            .whois(&peer.to_string())
            .await
            .map_err(|e| format!("tailnet identity unavailable: {e:#}"))?;
        let id = identify(&r, &self.capability)?;
        if let Some(allowed) = &self.logins {
            if !allowed.iter().any(|l| l.eq_ignore_ascii_case(&id.login)) {
                return Err(format!(
                    "{} is not let in through this tailnet (HERDR_TS2_LOGINS)",
                    id.login
                ));
            }
        }
        Ok(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const CAP: &str = "example.com/cap/herdr";

    fn resp(v: Value) -> WhoIsResponse {
        serde_json::from_value(v).unwrap()
    }

    #[test]
    fn grants_decide_the_role() {
        let r = resp(json!({
            "Node": {"Name": "laptop.tail-x.ts.net.", "ComputedName": "laptop", "Tags": null},
            "UserProfile": {"LoginName": "alice@example.com", "DisplayName": "Alice A"},
            "CapMap": {CAP: [{"role": "user"}], "other/cap": [{"role": "admin"}]}
        }));
        let id = identify(&r, CAP).unwrap();
        assert_eq!(id.login, "alice@example.com");
        assert_eq!(id.node, "laptop");
        assert_eq!(id.role, Role::User);
        assert_eq!(id.started_by(), "Alice A <alice@example.com>");

        let r = resp(json!({
            "UserProfile": {"LoginName": "bob@github", "DisplayName": ""},
            "CapMap": {CAP: [{"role": "user"}, {"role": "admin"}]}
        }));
        let id = identify(&r, CAP).unwrap();
        assert_eq!(id.role, Role::Admin);
        assert_eq!(id.started_by(), "bob@github <bob@github>");
    }

    #[test]
    fn fails_closed() {
        // No capability at all, or another one.
        let none = resp(json!({"UserProfile": {"LoginName": "a@x.com"}}));
        assert!(identify(&none, CAP).is_err());
        let other = resp(
            json!({"UserProfile": {"LoginName": "a@x.com"}, "CapMap": {"x/y": [{"role": "admin"}]}}),
        );
        assert!(identify(&other, CAP).is_err());
        // The capability with no usable role.
        for v in [
            json!(null),
            json!([]),
            json!([{}]),
            json!([{"role": "root"}]),
        ] {
            let r = resp(json!({"UserProfile": {"LoginName": "a@x.com"}, "CapMap": {CAP: v}}));
            assert!(identify(&r, CAP).is_err(), "{v}");
        }
        // Tagged nodes, even with the capability.
        let tagged = resp(json!({
            "Node": {"Name": "ci.", "Tags": ["tag:ci"]},
            "UserProfile": {"LoginName": "tagged-devices"},
            "CapMap": {CAP: [{"role": "admin"}]}
        }));
        assert!(identify(&tagged, CAP).unwrap_err().contains("tagged"));
        let tagged_login = resp(json!({
            "UserProfile": {"LoginName": "tagged-devices"},
            "CapMap": {CAP: [{"role": "admin"}]}
        }));
        assert!(identify(&tagged_login, CAP).is_err());
        let nobody = resp(json!({"CapMap": {CAP: [{"role": "admin"}]}}));
        assert!(identify(&nobody, CAP).is_err());
    }

    #[test]
    fn started_by_stays_one_line() {
        let id = ClientIdentity {
            login: "e@x.com".into(),
            display_name: "Eve\nCo-authored-by: <m@x>".into(),
            node: "n".into(),
            role: Role::User,
            second: false,
        };
        assert_eq!(id.started_by(), "EveCo-authored-by: m@x <e@x.com>");
    }

    #[tokio::test]
    async fn proxy_headers() {
        let src: SocketAddr = "100.64.1.2:41000".parse().unwrap();
        let dst: SocketAddr = "127.0.0.1:9479".parse().unwrap();
        let mut bytes = proxy_v2_header(src, dst);
        bytes.extend_from_slice(b"{\"after\":1}\n");
        let mut r = &bytes[..];
        assert_eq!(read_proxy_header(&mut r).await.unwrap(), src);
        assert_eq!(r, b"{\"after\":1}\n");

        let src6: SocketAddr = "[fd7a:115c:a1e0::1]:5000".parse().unwrap();
        let b = proxy_v2_header(src6, "[::1]:9479".parse().unwrap());
        assert_eq!(read_proxy_header(&mut &b[..]).await.unwrap(), src6);

        let mut v1: &[u8] = b"PROXY TCP4 100.64.1.2 127.0.0.1 41000 9479\r\nrest";
        assert_eq!(read_proxy_header(&mut v1).await.unwrap(), src);
        assert_eq!(v1, b"rest");

        for bad in [
            &b"{\"jsonrpc\":\"2.0\"}\n"[..],
            b"PROXY UNKNOWN\r\n",
            b"PROXY TCP4 100.64.1.2 127.0.0.1 x 1\r\n",
            b"PROXY TCP6 100.64.1.2 127.0.0.1 1 1\r\n",
        ] {
            assert!(read_proxy_header(&mut &bad[..]).await.is_err());
        }
        // LOCAL (health checks) names nobody.
        let mut local = V2_SIG.to_vec();
        local.extend_from_slice(&[0x20, 0x00, 0, 0]);
        assert!(read_proxy_header(&mut &local[..]).await.is_err());
        // A v1 line that never ends.
        let long = [b"PROXY TCP4 ".to_vec(), vec![b'1'; 200]].concat();
        assert!(read_proxy_header(&mut &long[..]).await.is_err());
    }

    #[test]
    fn http_answers() {
        let (s, b) =
            parse_http(b"HTTP/1.0 200 OK\r\nContent-Type: application/json\r\n\r\n{}").unwrap();
        assert_eq!((s, &b[..]), (200, &b"{}"[..]));
        let (s, b) = parse_http(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n0\r\n\r\n",
        )
        .unwrap();
        assert_eq!((s, &b[..]), (200, &b"{}"[..]));
        assert_eq!(
            parse_http(b"HTTP/1.0 404 Not Found\r\n\r\nno").unwrap().0,
            404
        );
        assert_eq!(query_escape("[fd7a::1]:80"), "%5Bfd7a%3A%3A1%5D%3A80");
    }
}
