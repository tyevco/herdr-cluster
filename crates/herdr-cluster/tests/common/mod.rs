//! Test support: a mock herdr-core, agents, and a protocol client.
#![allow(dead_code)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use herdr_agent::cgroup::MockHealth;
use herdr_agent::proxy::CoreTarget;
use herdr_agent::AgentConfig;
use herdr_proto::hcwire::{self, Frame, FrameCodec, LineCodec, KIND_CLOSE, KIND_DATA};
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio_util::codec::{Framed, FramedParts};

/// A tiny herdr-core: line + framed modes, run/list/get/kill/attach/subscribe/exec.
#[derive(Clone)]
pub struct MockCore {
    pub addr: String,
    pub terminals: Arc<Mutex<Vec<Value>>>,
    /// The version it announces in `hello`.
    pub version: Arc<Mutex<String>>,
    /// Connections accepted so far.
    pub conns: Arc<std::sync::atomic::AtomicUsize>,
    /// Hang up after answering each line-mode request.
    pub hangup: Arc<std::sync::atomic::AtomicBool>,
    /// `terminal.list` requests other than the agent's poll (`all: true`).
    pub client_lists: Arc<std::sync::atomic::AtomicUsize>,
    events: broadcast::Sender<Value>,
}

impl MockCore {
    pub async fn start() -> MockCore {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let core = MockCore {
            addr: l.local_addr().unwrap().to_string(),
            terminals: Arc::new(Mutex::new(Vec::new())),
            version: Arc::new(Mutex::new("0.1.23".into())),
            conns: Default::default(),
            hangup: Default::default(),
            client_lists: Default::default(),
            events: broadcast::channel(64).0,
        };
        let c = core.clone();
        tokio::spawn(async move {
            while let Ok((s, _)) = l.accept().await {
                c.conns.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let c = c.clone();
                tokio::spawn(async move { c.serve(s).await });
            }
        });
        core
    }

    fn find(&self, t: &str) -> Option<Value> {
        self.terminals
            .lock()
            .unwrap()
            .iter()
            .find(|x| x["address"] == t || x["name"] == t)
            .cloned()
    }

    fn handle(&self, method: &str, p: &Value) -> Result<Value, (&'static str, String)> {
        match method {
            "terminal.list" => {
                let all = p["all"].as_bool().unwrap_or(false);
                if !all {
                    self.client_lists
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                let ts: Vec<Value> = self
                    .terminals
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|t| all || t["state"] == "live")
                    .cloned()
                    .collect();
                Ok(json!({"terminals": ts, "hidden_finished": 0, "machines": []}))
            }
            "terminal.run" => {
                if let Some(on) = p.get("on") {
                    return Err(("machine_unknown", format!("mock has no machine {on}")));
                }
                let mut ts = self.terminals.lock().unwrap();
                if let Some(n) = p["name"].as_str() {
                    if ts.iter().any(|t| t["name"] == n) {
                        return Err(("name_taken", n.to_string()));
                    }
                }
                let t = json!({
                    "address": format!("t{}", ts.len() + 1),
                    "argv": p["argv"].clone(),
                    "cwd": p["cwd"].as_str().unwrap_or("/home/mock"),
                    "name": p["name"].clone(),
                    "labels": p.get("labels").cloned().unwrap_or(json!({})),
                    "env": p.get("env").cloned().unwrap_or(json!({})),
                    "state": "live", "created_ms": 1, "screen": "exact", "cols": 80, "rows": 24,
                    "parent": p.get("caller").cloned().unwrap_or(Value::Null),
                    "exit_code": null,
                });
                ts.push(t.clone());
                drop(ts);
                let _ = self
                    .events
                    .send(json!({"type": "created", "terminal": t["address"], "data": t}));
                Ok(t)
            }
            "terminal.get" => self
                .find(p["terminal"].as_str().unwrap_or(""))
                .ok_or(("not_found", "no such terminal".into())),
            "terminal.kill" => {
                let addr = p["terminal"].as_str().unwrap_or("").to_string();
                let mut ts = self.terminals.lock().unwrap();
                let t = ts
                    .iter_mut()
                    .find(|t| t["address"] == addr)
                    .ok_or(("not_found", addr.clone()))?;
                t["state"] = json!("finished");
                t["exit_code"] = json!(0);
                Ok(json!({"terminal": addr, "exit_code": 0}))
            }
            "terminal.rm" => {
                let addr = p["terminal"].as_str().unwrap_or("").to_string();
                let mut ts = self.terminals.lock().unwrap();
                let i = ts
                    .iter()
                    .position(|t| t["address"] == addr || t["name"] == addr)
                    .ok_or(("not_found", addr.clone()))?;
                if ts[i]["state"] == "live" {
                    return Err(("live", format!("{addr} is still running")));
                }
                ts.remove(i);
                Ok(json!({"terminal": addr}))
            }
            "terminal.read" => {
                let t = self
                    .find(p["terminal"].as_str().unwrap_or(""))
                    .ok_or(("not_found", "x".into()))?;
                Ok(
                    json!({"text": format!("screen of {}", t["address"].as_str().unwrap()), "complete": true, "how": "screen"}),
                )
            }
            // `mock` names the core that answered, so tests can tell where a call went.
            "machine.exec" => Ok(
                json!({"code": 0, "stdout": "", "stderr": "", "truncated": false, "timed_out": false, "ms": 1, "mock": self.addr}),
            ),
            "file.read" => Ok(json!({"text": "", "lines": 0, "mock": self.addr})),
            "templates.list" => Ok(json!({"templates": [{"name": "reviewer"}]})),
            _ => Err(("unknown_method", method.to_string())),
        }
    }

    fn reply(&self, id: Value, method: &str, p: &Value) -> Value {
        match self.handle(method, p) {
            Ok(r) => hcwire::response(id, r),
            Err((kind, msg)) => hcwire::error_response(id, kind, msg),
        }
    }

    async fn serve(self, s: TcpStream) {
        let mut line = Framed::new(s, LineCodec::default());
        let mut events = self.events.subscribe();
        let mut subscribed = false;
        loop {
            tokio::select! {
                l = line.next() => {
                    let Some(Ok(l)) = l else { return };
                    let v: Value = serde_json::from_slice(&l).unwrap();
                    let id = v["id"].clone();
                    let method = v["method"].as_str().unwrap_or("").to_string();
                    let p = v.get("params").cloned().unwrap_or(json!({}));
                    match method.as_str() {
                        "hello" => {
                            let framed = p["framed"].as_bool().unwrap_or(false);
                            let version = self.version.lock().unwrap().clone();
                            let r = json!({"core": {"id": "mock", "name": "mock"}, "features": ["framed"], "framed": framed,
                                           "generation": 1, "methods": [], "version": version});
                            line.send(hcwire::response(id, r)).await.unwrap();
                            if framed {
                                let parts = line.into_parts();
                                let mut fp = FramedParts::new::<Frame>(parts.io, FrameCodec);
                                fp.read_buf = parts.read_buf;
                                return self.serve_framed(Framed::from_parts(fp)).await;
                            }
                        }
                        "events.subscribe" => {
                            subscribed = true;
                            let ts = self.terminals.lock().unwrap().clone();
                            line.send(hcwire::response(id, json!({"channel": null, "seq": 0, "terminals": ts}))).await.unwrap();
                        }
                        m => {
                            let r = self.reply(id, m, &p);
                            if line.send(r).await.is_err() { return }
                            if self.hangup.load(std::sync::atomic::Ordering::SeqCst) { return }
                        }
                    }
                }
                ev = events.recv(), if subscribed => {
                    if let Ok(ev) = ev {
                        if line.send(hcwire::notification("event", ev)).await.is_err() { return }
                    }
                }
            }
        }
    }

    async fn serve_framed(self, mut f: Framed<TcpStream, FrameCodec>) {
        const CH: u32 = 7;
        while let Some(Ok(fr)) = f.next().await {
            if fr.channel == 0 {
                let v: Value = serde_json::from_slice(&fr.payload).unwrap();
                let id = v["id"].clone();
                let method = v["method"].as_str().unwrap_or("");
                let p = v.get("params").cloned().unwrap_or(json!({}));
                if method == "terminal.attach" {
                    let Some(t) = self.find(p["terminal"].as_str().unwrap_or("")) else {
                        f.send(Frame::rpc(&hcwire::error_response(id, "not_found", "x")))
                            .await
                            .unwrap();
                        continue;
                    };
                    let r = json!({"channel": CH, "terminal": t, "resize_notifications": false, "automatic_input": true});
                    f.send(Frame::rpc(&hcwire::response(id, r))).await.unwrap();
                    let hello = format!("welcome {}", t["address"].as_str().unwrap());
                    f.send(Frame::data(CH, hello.into_bytes())).await.unwrap();
                } else {
                    f.send(Frame::rpc(&self.reply(id, method, &p)))
                        .await
                        .unwrap();
                }
            } else if fr.channel == CH && fr.kind == KIND_DATA {
                let mut echo = b"echo:".to_vec();
                echo.extend_from_slice(&fr.payload);
                f.send(Frame::data(CH, echo)).await.unwrap();
            } else if fr.channel == CH && fr.kind == KIND_CLOSE {
                f.send(Frame::close(CH)).await.unwrap();
            }
        }
    }
}

pub fn agent_config(
    cluster: &str,
    pod: &str,
    core: &MockCore,
    workspace: &std::path::Path,
    mem_ratio: f64,
) -> AgentConfig {
    AgentConfig {
        cluster_addr: cluster.to_string(),
        token: "test-token".into(),
        pod_name: pod.into(),
        node_name: "node-a".into(),
        core: CoreTarget::Tcp(core.addr.clone()),
        workspace: workspace.to_path_buf(),
        cgroup_root: workspace.join("no-cgroup"),
        heartbeat: Duration::from_millis(150),
        hc_socket: None,
        mock_health: Some(MockHealth {
            mem_used_bytes: ((8u64 << 30) as f64 * mem_ratio) as u64,
            mem_limit_bytes: 8 << 30,
            mem_psi_avg10: 0.0,
            cpu_usage_ratio: 0.1,
        }),
        backoff_min: Duration::from_millis(50),
        backoff_max: Duration::from_millis(200),
    }
}

pub fn make_repo(dir: &std::path::Path, remote: &str, warm: bool) {
    std::fs::create_dir_all(dir.join(".git")).unwrap();
    std::fs::write(dir.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
    std::fs::write(
        dir.join(".git/config"),
        format!("[remote \"origin\"]\n\turl = {remote}\n"),
    )
    .unwrap();
    if warm {
        std::fs::create_dir_all(dir.join("target")).unwrap();
    }
}

/// A client of the cluster's frontend.
pub struct Client {
    line: Option<Framed<TcpStream, LineCodec>>,
    framed: Option<Framed<TcpStream, FrameCodec>>,
    next: u64,
    /// Notifications and frames seen while waiting for responses.
    pub backlog: Vec<Value>,
    pub frames: Vec<Frame>,
}

impl Client {
    pub async fn connect(addr: std::net::SocketAddr) -> Client {
        Self::connect_with(addr, json!({"generation": 1})).await
    }

    pub async fn connect_with(addr: std::net::SocketAddr, hello: Value) -> Client {
        let s = TcpStream::connect(addr).await.unwrap();
        let mut c = Client {
            line: Some(Framed::new(s, LineCodec::default())),
            framed: None,
            next: 1,
            backlog: vec![],
            frames: vec![],
        };
        let h = c.call("hello", hello).await;
        assert!(h.get("result").is_some(), "{h}");
        c
    }

    pub async fn connect_framed(addr: std::net::SocketAddr) -> Client {
        let s = TcpStream::connect(addr).await.unwrap();
        let mut line = Framed::new(s, LineCodec::default());
        line.send(hcwire::request(0, "hello", json!({"framed": true})))
            .await
            .unwrap();
        let r = line.next().await.unwrap().unwrap();
        let v: Value = serde_json::from_slice(&r).unwrap();
        assert_eq!(v["result"]["framed"], true);
        let parts = line.into_parts();
        let mut fp = FramedParts::new::<Frame>(parts.io, FrameCodec);
        fp.read_buf = parts.read_buf;
        Client {
            line: None,
            framed: Some(Framed::from_parts(fp)),
            next: 1,
            backlog: vec![],
            frames: vec![],
        }
    }

    /// Call and return the full response object.
    pub async fn call(&mut self, method: &str, params: Value) -> Value {
        let id = self.next;
        self.next += 1;
        let req = hcwire::request(id, method, params);
        if let Some(l) = self.line.as_mut() {
            l.send(req).await.unwrap();
        } else {
            self.framed
                .as_mut()
                .unwrap()
                .send(Frame::rpc(&req))
                .await
                .unwrap();
        }
        let fut = async {
            loop {
                let v = self.next_rpc().await;
                if v["id"] == id {
                    return v;
                }
                self.backlog.push(v);
            }
        };
        tokio::time::timeout(Duration::from_secs(20), fut)
            .await
            .expect("response timed out")
    }

    /// Next JSON-RPC message (line mode or channel 0); stream frames go to `frames`.
    pub async fn next_rpc(&mut self) -> Value {
        loop {
            if let Some(l) = self.line.as_mut() {
                let b = l.next().await.unwrap().unwrap();
                return serde_json::from_slice(&b).unwrap();
            }
            let f = self.framed.as_mut().unwrap().next().await.unwrap().unwrap();
            if f.channel == 0 {
                return serde_json::from_slice(&f.payload).unwrap();
            }
            self.frames.push(f);
        }
    }

    pub async fn next_frame(&mut self) -> Frame {
        if !self.frames.is_empty() {
            return self.frames.remove(0);
        }
        let fut = async {
            loop {
                let f = self.framed.as_mut().unwrap().next().await.unwrap().unwrap();
                if f.channel != 0 {
                    return f;
                }
                self.backlog
                    .push(serde_json::from_slice(&f.payload).unwrap());
            }
        };
        tokio::time::timeout(Duration::from_secs(10), fut)
            .await
            .expect("frame timed out")
    }

    pub async fn send_frame(&mut self, f: Frame) {
        self.framed.as_mut().unwrap().send(f).await.unwrap();
    }

    /// Wait for a notification matching `pred` (line mode).
    pub async fn wait_notification(&mut self, pred: impl Fn(&Value) -> bool) -> Value {
        if let Some(i) = self.backlog.iter().position(&pred) {
            return self.backlog.remove(i);
        }
        let fut = async {
            loop {
                let v = self.next_rpc().await;
                if pred(&v) {
                    return v;
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(10), fut)
            .await
            .expect("notification timed out")
    }
}

/// Poll `f` until it returns Some, or panic after `secs`.
pub async fn eventually<T, F, Fut>(secs: u64, what: &str, mut f: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let end = tokio::time::Instant::now() + Duration::from_secs(secs);
    loop {
        if let Some(v) = f().await {
            return v;
        }
        if tokio::time::Instant::now() > end {
            panic!("timed out waiting for {what}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

impl Client {
    /// Connect to the tailnet listener as `src` (the PROXY header
    /// `tailscale serve` would send), then `hello`. Returns the hello answer
    /// too: a refused client gets an error there.
    pub async fn connect_tailnet(
        addr: std::net::SocketAddr,
        src: std::net::SocketAddr,
    ) -> (Client, Value) {
        use tokio::io::AsyncWriteExt;
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&herdr_cluster::identity::proxy_v2_header(src, addr))
            .await
            .unwrap();
        Self::hello_on(s).await
    }

    /// [`Client::connect_tailnet`], switched to framed mode (for attach).
    pub async fn connect_tailnet_framed(
        addr: std::net::SocketAddr,
        src: std::net::SocketAddr,
    ) -> Client {
        use tokio::io::AsyncWriteExt;
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&herdr_cluster::identity::proxy_v2_header(src, addr))
            .await
            .unwrap();
        let mut line = Framed::new(s, LineCodec::default());
        line.send(hcwire::request(0, "hello", json!({"framed": true})))
            .await
            .unwrap();
        let r = line.next().await.unwrap().unwrap();
        let v: Value = serde_json::from_slice(&r).unwrap();
        assert_eq!(v["result"]["framed"], true, "{v}");
        let parts = line.into_parts();
        let mut fp = FramedParts::new::<Frame>(parts.io, FrameCodec);
        fp.read_buf = parts.read_buf;
        Client {
            line: None,
            framed: Some(Framed::from_parts(fp)),
            next: 1,
            backlog: vec![],
            frames: vec![],
        }
    }

    async fn hello_on(s: TcpStream) -> (Client, Value) {
        let mut c = Client {
            line: Some(Framed::new(s, LineCodec::default())),
            framed: None,
            next: 1,
            backlog: vec![],
            frames: vec![],
        };
        let h = c.call("hello", json!({"generation": 1})).await;
        (c, h)
    }
}

/// A stand-in for tailscaled's LocalAPI: answers
/// `GET /localapi/v0/whois?addr=ip:port` on a unix socket from a table keyed
/// by IP. `down` makes it fail every request.
#[cfg(unix)]
#[derive(Clone)]
pub struct StubLocalApi {
    pub path: std::path::PathBuf,
    pub peers: Arc<Mutex<std::collections::HashMap<String, Value>>>,
    pub down: Arc<std::sync::atomic::AtomicBool>,
    pub asked: Arc<Mutex<Vec<String>>>,
}

#[cfg(unix)]
impl StubLocalApi {
    pub async fn start(dir: &std::path::Path) -> StubLocalApi {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let path = dir.join("tailscaled.sock");
        let l = tokio::net::UnixListener::bind(&path).unwrap();
        let stub = StubLocalApi {
            path,
            peers: Default::default(),
            down: Default::default(),
            asked: Default::default(),
        };
        let st = stub.clone();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = l.accept().await {
                let st = st.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut b = [0u8; 1024];
                    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        let n = s.read(&mut b).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&b[..n]);
                    }
                    if st.down.load(std::sync::atomic::Ordering::SeqCst) {
                        return; // closes without an answer
                    }
                    let req = String::from_utf8_lossy(&buf).to_string();
                    let path = req.split(' ').nth(1).unwrap_or("").to_string();
                    let addr = path
                        .strip_prefix("/localapi/v0/whois?addr=")
                        .map(|a| {
                            a.replace("%3A", ":")
                                .replace("%5B", "[")
                                .replace("%5D", "]")
                        })
                        .unwrap_or_default();
                    st.asked.lock().unwrap().push(addr.clone());
                    let ip = addr.rsplit_once(':').map(|x| x.0).unwrap_or("").to_string();
                    let found = st.peers.lock().unwrap().get(&ip).cloned();
                    let resp = match found {
                        Some(v) => {
                            format!("HTTP/1.0 200 OK\r\nContent-Type: application/json\r\n\r\n{v}")
                        }
                        None => "HTTP/1.0 404 Not Found\r\n\r\nno match for IP:port\n".into(),
                    };
                    let _ = s.write_all(resp.as_bytes()).await;
                });
            }
        });
        stub
    }

    /// `ip` belongs to `login`, with these values for `cap` (`None`: no grant).
    pub fn person(&self, ip: &str, login: &str, cap: &str, role: Option<&str>) {
        let mut v = json!({
            "Node": {"Name": format!("{}-laptop.example.ts.net.", login.split('@').next().unwrap()), "Tags": null},
            "UserProfile": {"LoginName": login, "DisplayName": format!("User {login}")},
            "CapMap": {},
        });
        if let Some(r) = role {
            v["CapMap"][cap] = json!([{"role": r}]);
        }
        self.peers.lock().unwrap().insert(ip.into(), v);
    }

    /// `ip` is a tagged node that has the grant anyway.
    pub fn tagged(&self, ip: &str, cap: &str) {
        self.peers.lock().unwrap().insert(
            ip.into(),
            json!({
                "Node": {"Name": "ci.example.ts.net.", "Tags": ["tag:ci"]},
                "UserProfile": {"LoginName": "tagged-devices", "DisplayName": "Tagged Devices"},
                "CapMap": {cap: [{"role": "admin"}]},
            }),
        );
    }
}

impl Client {
    /// Connect to the workload listener and present `token` with
    /// `cluster.authenticate`; on success, `hello` too. Returns the
    /// authenticate answer (an error when refused).
    pub async fn connect_workload(addr: std::net::SocketAddr, token: &str) -> (Client, Value) {
        let s = TcpStream::connect(addr).await.unwrap();
        let mut c = Client {
            line: Some(Framed::new(s, LineCodec::default())),
            framed: None,
            next: 1,
            backlog: vec![],
            frames: vec![],
        };
        let a = c
            .call("cluster.authenticate", json!({"token": token}))
            .await;
        if a.get("result").is_some() {
            let h = c.call("hello", json!({"generation": 1})).await;
            assert!(h.get("result").is_some(), "{h}");
        }
        (c, a)
    }

    /// Whether the cluster has closed the connection (within 5 s).
    pub async fn closed(&mut self) -> bool {
        let Some(l) = self.line.as_mut() else {
            return false;
        };
        matches!(
            tokio::time::timeout(Duration::from_secs(5), l.next()).await,
            Ok(None) | Ok(Some(Err(_)))
        )
    }
}

/// A projected ServiceAccount token review, as the API server answers it.
pub fn sa_review(ns: &str, sa: &str, audience: &str) -> herdr_cluster::auth::Review {
    herdr_cluster::auth::Review {
        authenticated: true,
        username: format!("system:serviceaccount:{ns}:{sa}"),
        audiences: vec![audience.into()],
        pod_name: Some(format!("{sa}-5f7c9")),
        error: None,
    }
}

/// A TCP relay to `target` that holds every chunk for `one_way` in each
/// direction: a cross-node link on loopback. Returns its address.
pub async fn delay_proxy(target: String, one_way: Duration) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((inbound, _)) = l.accept().await {
            let target = target.clone();
            tokio::spawn(async move {
                let Ok(outbound) = TcpStream::connect(&target).await else {
                    return;
                };
                inbound.set_nodelay(true).ok();
                outbound.set_nodelay(true).ok();
                let (ir, iw) = inbound.into_split();
                let (or, ow) = outbound.into_split();
                async fn pipe(
                    mut r: tokio::net::tcp::OwnedReadHalf,
                    mut w: tokio::net::tcp::OwnedWriteHalf,
                    one_way: Duration,
                ) {
                    let (tx, mut rx) =
                        tokio::sync::mpsc::unbounded_channel::<(tokio::time::Instant, Vec<u8>)>();
                    let writer = tokio::spawn(async move {
                        while let Some((at, buf)) = rx.recv().await {
                            tokio::time::sleep_until(at).await;
                            if w.write_all(&buf).await.is_err() {
                                break;
                            }
                        }
                    });
                    let mut buf = vec![0u8; 64 * 1024];
                    loop {
                        match r.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                let at = tokio::time::Instant::now() + one_way;
                                if tx.send((at, buf[..n].to_vec())).is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    drop(tx);
                    let _ = writer.await;
                }
                tokio::join!(pipe(ir, ow, one_way), pipe(or, iw, one_way));
            });
        }
    });
    addr
}

/// Median of `samples`.
pub fn p50(samples: &mut [Duration]) -> Duration {
    samples.sort();
    samples[samples.len() / 2]
}
