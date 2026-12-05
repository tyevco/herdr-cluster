//! herdr-core's own wire protocol (see `docs/protocol.md`).
//!
//! * Line mode: one JSON-RPC 2.0 message per `\n`-terminated line.
//! * Framed mode (after `hello {framed:true}`): `channel u32 LE | kind u8 | len u32 LE | payload`.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use serde_json::{json, Map, Value};
use tokio_util::codec::{Decoder, Encoder};

pub const KIND_DATA: u8 = 0;
pub const KIND_CREDIT: u8 = 1;
pub const KIND_CLOSE: u8 = 2;
pub const KIND_AUTOMATIC_INPUT: u8 = 6;

/// The RPC channel in framed mode.
pub const RPC_CHANNEL: u32 = 0;

pub const FRAME_HEADER: usize = 9;
pub const MAX_FRAME_PAYLOAD: usize = 64 * 1024 * 1024;
pub const MAX_LINE: usize = 64 * 1024 * 1024;
/// Largest JSON-RPC message accepted from a client: a line, or a channel-0
/// frame. hc's biggest requests carry 8 MB raw (`file.write`, `terminal.put`,
/// `machine.exec` input) as base64, about 10.7 MiB of JSON.
pub const MAX_RPC: usize = 12 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub channel: u32,
    pub kind: u8,
    pub payload: Bytes,
}

impl Frame {
    pub fn data(channel: u32, payload: impl Into<Bytes>) -> Self {
        Frame {
            channel,
            kind: KIND_DATA,
            payload: payload.into(),
        }
    }
    pub fn rpc(msg: &Value) -> Self {
        Frame::data(RPC_CHANNEL, serde_json::to_vec(msg).expect("json"))
    }
    pub fn credit(channel: u32, n: u32) -> Self {
        Frame {
            channel,
            kind: KIND_CREDIT,
            payload: Bytes::copy_from_slice(&n.to_le_bytes()),
        }
    }
    pub fn close(channel: u32) -> Self {
        Frame {
            channel,
            kind: KIND_CLOSE,
            payload: Bytes::new(),
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct FrameCodec;

impl Decoder for FrameCodec {
    type Item = Frame;
    type Error = std::io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Frame>, Self::Error> {
        if src.len() < FRAME_HEADER {
            return Ok(None);
        }
        let len = u32::from_le_bytes([src[5], src[6], src[7], src[8]]) as usize;
        // Only the header is read here: payloads of other channels stay opaque.
        let channel = u32::from_le_bytes([src[0], src[1], src[2], src[3]]);
        if channel == RPC_CHANNEL && len > MAX_RPC {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("RPC frame of {len} bytes exceeds {MAX_RPC}"),
            ));
        }
        if len > MAX_FRAME_PAYLOAD {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("frame payload {len} exceeds limit"),
            ));
        }
        if src.len() < FRAME_HEADER + len {
            src.reserve(FRAME_HEADER + len - src.len());
            return Ok(None);
        }
        let channel = src.get_u32_le();
        let kind = src.get_u8();
        let _ = src.get_u32_le();
        let payload = src.split_to(len).freeze();
        Ok(Some(Frame {
            channel,
            kind,
            payload,
        }))
    }
}

impl Encoder<Frame> for FrameCodec {
    type Error = std::io::Error;

    fn encode(&mut self, f: Frame, dst: &mut BytesMut) -> Result<(), Self::Error> {
        dst.reserve(FRAME_HEADER + f.payload.len());
        dst.put_u32_le(f.channel);
        dst.put_u8(f.kind);
        dst.put_u32_le(f.payload.len() as u32);
        dst.extend_from_slice(&f.payload);
        Ok(())
    }
}

/// Newline-delimited JSON. Decodes to raw line bytes (without `\n`), encodes a `Value`.
#[derive(Debug)]
pub struct LineCodec {
    scanned: usize,
    max: usize,
}

impl Default for LineCodec {
    fn default() -> Self {
        LineCodec::with_max(MAX_LINE)
    }
}

impl LineCodec {
    /// Refuse lines longer than `max` bytes.
    pub fn with_max(max: usize) -> Self {
        LineCodec { scanned: 0, max }
    }
}

impl Decoder for LineCodec {
    type Item = Bytes;
    type Error = std::io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Bytes>, Self::Error> {
        if let Some(i) = src[self.scanned..].iter().position(|b| *b == b'\n') {
            let end = self.scanned + i;
            self.scanned = 0;
            let mut line = src.split_to(end + 1);
            line.truncate(end);
            if line.last() == Some(&b'\r') {
                line.truncate(end - 1);
            }
            return Ok(Some(line.freeze()));
        }
        self.scanned = src.len();
        if src.len() > self.max {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "line too long",
            ));
        }
        Ok(None)
    }

    fn decode_eof(&mut self, src: &mut BytesMut) -> Result<Option<Bytes>, Self::Error> {
        match self.decode(src)? {
            Some(l) => Ok(Some(l)),
            None if src.iter().all(|b| b.is_ascii_whitespace()) => {
                src.clear();
                Ok(None)
            }
            None => {
                self.scanned = 0;
                Ok(Some(src.split().freeze()))
            }
        }
    }
}

impl Encoder<Value> for LineCodec {
    type Error = std::io::Error;
    fn encode(&mut self, v: Value, dst: &mut BytesMut) -> Result<(), Self::Error> {
        let s = serde_json::to_vec(&v)?;
        dst.reserve(s.len() + 1);
        dst.extend_from_slice(&s);
        dst.put_u8(b'\n');
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// JSON-RPC helpers

pub fn request(id: impl Into<Value>, method: &str, params: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id.into(), "method": method, "params": params})
}

pub fn response(id: Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

/// A herdr-core style error: `{code, message, data: {kind}}`.
pub fn error_response(id: Value, kind: &str, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {"code": -32000, "message": message.into(), "data": {"kind": kind}}
    })
}

pub fn notification(method: &str, params: Value) -> Value {
    json!({"jsonrpc": "2.0", "method": method, "params": params})
}

/// Classification of an incoming JSON-RPC message.
#[derive(Debug, Clone, PartialEq)]
pub enum Rpc {
    Request {
        id: Value,
        method: String,
        params: Value,
    },
    Notification {
        method: String,
        params: Value,
    },
    Response {
        id: Value,
        body: Value,
    },
}

pub fn classify(v: Value) -> Option<Rpc> {
    let Value::Object(mut m) = v else { return None };
    let method = m.remove("method");
    let id = m.remove("id");
    let params = m.remove("params").unwrap_or(Value::Object(Map::new()));
    match (method, id) {
        (Some(Value::String(method)), Some(id)) if !id.is_null() => {
            Some(Rpc::Request { id, method, params })
        }
        (Some(Value::String(method)), _) => Some(Rpc::Notification { method, params }),
        (None, Some(id)) => {
            let mut body = m;
            body.insert("id".into(), id.clone());
            body.insert("jsonrpc".into(), "2.0".into());
            Some(Rpc::Response {
                id,
                body: Value::Object(body),
            })
        }
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Address rewriting: worker-local `t7` <-> cluster-wide `pod/t7`.

/// Split `pod/t7` into `("pod", "t7")`. Returns `None` for unqualified names.
pub fn split_address(addr: &str) -> Option<(&str, &str)> {
    addr.split_once('/')
}

pub fn qualify(pod: &str, local: &str) -> String {
    format!("{pod}/{local}")
}

/// Keys whose string values are terminal addresses in core results and events.
const ADDRESS_KEYS: &[&str] = &["address", "parent", "terminal", "from", "children_of"];

/// Recursively prefix a worker's own terminal addresses (`t7`) in its response
/// or event with `pod/`. An address that already holds a `/` names a terminal
/// on another machine (a dialing core's `<core-id>/t1` as a parent, say) and
/// is left as it is. `machines` arrays (the worker's own federation) too.
pub fn qualify_addresses(v: &mut Value, pod: &str) {
    rewrite_addresses(v, &|s| (!s.contains('/')).then(|| qualify(pod, s)));
}

/// Prefix cluster addresses (`pod/t7`) with the name a dialing core gave the
/// cluster (`k3s`), as hc does not re-prefix addresses that hold a `/`. A
/// reference back to a core's own terminal (`<core-id>/t1`) is left alone:
/// that core resolves it itself.
pub fn qualify_for_machine(v: &mut Value, machine: &str) {
    let own = format!("{machine}/");
    rewrite_addresses(v, &|s| {
        (!s.starts_with(&own) && !is_core_ref(s)).then(|| qualify(machine, s))
    });
}

/// `<32 hex chars>/...`: an address on a core named by its id, not a pod.
pub fn is_core_ref(addr: &str) -> bool {
    addr.split_once('/')
        .is_some_and(|(head, _)| head.len() == 32 && head.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn rewrite_addresses(v: &mut Value, f: &dyn Fn(&str) -> Option<String>) {
    match v {
        Value::Object(m) => {
            for (k, val) in m.iter_mut() {
                if k == "machines" {
                    continue;
                }
                if ADDRESS_KEYS.contains(&k.as_str()) {
                    if let Value::String(s) = val {
                        if !s.is_empty() {
                            if let Some(n) = f(s) {
                                *s = n;
                            }
                        }
                        continue;
                    }
                }
                rewrite_addresses(val, f);
            }
        }
        Value::Array(a) => a.iter_mut().for_each(|x| rewrite_addresses(x, f)),
        _ => {}
    }
}

/// Strip a `pod/` prefix from address-valued params before forwarding to that pod.
pub fn localize_params(params: &mut Value, pod: &str) {
    if let Value::Object(m) = params {
        let prefix = format!("{pod}/");
        for k in ["terminal", "children_of", "caller", "parent"] {
            if let Some(Value::String(s)) = m.get_mut(k) {
                if let Some(rest) = s.strip_prefix(&prefix) {
                    *s = rest.to_string();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use tokio_util::codec::FramedRead;

    #[test]
    fn frame_roundtrip() {
        let mut codec = FrameCodec;
        let mut buf = BytesMut::new();
        for f in [
            Frame::rpc(&json!({"a":1})),
            Frame::credit(3, 638),
            Frame::close(2),
        ] {
            codec.encode(f.clone(), &mut buf).unwrap();
            let got = codec.decode(&mut buf).unwrap().unwrap();
            assert_eq!(got, f);
        }
        assert!(buf.is_empty());
    }

    #[test]
    fn partial_frame_waits() {
        let mut codec = FrameCodec;
        let mut whole = BytesMut::new();
        codec
            .encode(Frame::data(5, &b"hello"[..]), &mut whole)
            .unwrap();
        let mut part = BytesMut::from(&whole[..7]);
        assert!(codec.decode(&mut part).unwrap().is_none());
        part.extend_from_slice(&whole[7..]);
        assert_eq!(
            codec.decode(&mut part).unwrap().unwrap().payload,
            &b"hello"[..]
        );
    }

    #[test]
    fn credit_matches_trace() {
        // Bytes observed from a real client: channel 1, CREDIT, len 4, 638.
        let raw = hex(b"0100000001040000007e020000");
        let f = FrameCodec
            .decode(&mut BytesMut::from(&raw[..]))
            .unwrap()
            .unwrap();
        assert_eq!((f.channel, f.kind), (1, KIND_CREDIT));
        assert_eq!(u32::from_le_bytes(f.payload[..].try_into().unwrap()), 638);
    }

    fn hex(s: &[u8]) -> Vec<u8> {
        s.chunks(2)
            .map(|c| u8::from_str_radix(std::str::from_utf8(c).unwrap(), 16).unwrap())
            .collect()
    }

    async fn replay(path: &str) -> Vec<Frame> {
        let bytes = std::fs::read(path).unwrap();
        FramedRead::new(&bytes[..], FrameCodec)
            .map(|f| f.unwrap())
            .collect()
            .await
    }

    #[tokio::test]
    async fn replay_traced_core_stream() {
        let frames = replay(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/core_to_client.framed"
        ))
        .await;
        assert!(frames.len() > 10);
        let mut saw_attach_channel = None;
        for f in &frames {
            if f.channel == RPC_CHANNEL {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                if let Some(ch) = v.pointer("/result/channel").and_then(Value::as_u64) {
                    if v.pointer("/result/terminal").is_some() {
                        saw_attach_channel = Some(ch as u32);
                    }
                }
            }
        }
        let ch = saw_attach_channel.expect("attach result in trace");
        assert!(frames.iter().any(|f| f.channel == ch
            && f.kind == KIND_DATA
            && f.payload.starts_with(b"\x18\x1b[")));
        assert!(frames
            .iter()
            .any(|f| f.channel == ch && f.kind == KIND_CLOSE));
    }

    #[tokio::test]
    async fn replay_traced_client_stream() {
        let frames = replay(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/client_to_core.framed"
        ))
        .await;
        let methods: Vec<String> = frames
            .iter()
            .filter(|f| f.channel == RPC_CHANNEL && f.kind == KIND_DATA)
            .filter_map(|f| serde_json::from_slice::<Value>(&f.payload).ok())
            .filter_map(|v| v["method"].as_str().map(String::from))
            .collect();
        for m in [
            "events.subscribe",
            "terminal.run",
            "terminal.list",
            "terminal.read",
            "terminal.attach",
        ] {
            assert!(methods.iter().any(|x| x == m), "missing {m}");
        }
        assert!(frames.iter().any(|f| f.kind == KIND_CREDIT));
    }

    #[test]
    fn rpc_frames_and_lines_are_capped_but_streams_are_not() {
        let header = |ch: u32, len: usize| {
            let mut b = BytesMut::new();
            b.put_u32_le(ch);
            b.put_u8(KIND_DATA);
            b.put_u32_le(len as u32);
            b
        };
        // An oversized RPC frame is refused from its header alone.
        assert!(FrameCodec
            .decode(&mut header(RPC_CHANNEL, MAX_RPC + 1))
            .is_err());
        // The same size on a stream channel waits for its payload.
        assert!(FrameCodec
            .decode(&mut header(7, MAX_RPC + 1))
            .unwrap()
            .is_none());
        let mut c = LineCodec::with_max(8);
        assert!(c.decode(&mut BytesMut::from(&b"0123456789"[..])).is_err());
        let mut c = LineCodec::with_max(8);
        assert!(c
            .decode(&mut BytesMut::from(&b"01234\n"[..]))
            .unwrap()
            .is_some());
    }

    #[test]
    fn hello_fixture_is_line_json() {
        let raw = include_bytes!("../tests/fixtures/hello_request.json");
        let mut buf = BytesMut::from(&raw[..]);
        let line = LineCodec::default().decode(&mut buf).unwrap().unwrap();
        let v: Value = serde_json::from_slice(&line).unwrap();
        assert_eq!(v["params"]["framed"], true);
    }

    #[test]
    fn line_codec_splits() {
        let mut c = LineCodec::default();
        let mut b = BytesMut::from(&b"{\"a\":1}\n{\"b\""[..]);
        assert_eq!(&c.decode(&mut b).unwrap().unwrap()[..], b"{\"a\":1}");
        assert!(c.decode(&mut b).unwrap().is_none());
        b.extend_from_slice(b":2}\r\n");
        assert_eq!(&c.decode(&mut b).unwrap().unwrap()[..], b"{\"b\":2}");
    }

    #[test]
    fn classify_messages() {
        assert!(matches!(
            classify(request(1, "x", json!({}))),
            Some(Rpc::Request { .. })
        ));
        assert!(matches!(
            classify(notification("event", json!({}))),
            Some(Rpc::Notification { .. })
        ));
        assert!(matches!(
            classify(response(json!(1), json!({}))),
            Some(Rpc::Response { .. })
        ));
    }

    #[test]
    fn address_rewrite() {
        let mut v = json!({"terminals":[{"address":"t1","parent":"t0","name":"x"}],
                           "machines":[{"name":"m","address":"keep"}], "terminal":"t3"});
        qualify_addresses(&mut v, "w0");
        assert_eq!(v["terminals"][0]["address"], "w0/t1");
        assert_eq!(v["terminals"][0]["parent"], "w0/t0");
        assert_eq!(v["terminal"], "w0/t3");
        assert_eq!(v["machines"][0]["address"], "keep");
        qualify_addresses(&mut v, "w0");
        assert_eq!(v["terminal"], "w0/t3", "idempotent");

        // A parent on the core that dialed in keeps its address through both passes.
        let laptop = "2ba5cdd1599dde185304d497dbfb0b9d/t1fs";
        let mut r = json!({"address":"t4","parent":laptop});
        qualify_addresses(&mut r, "w0");
        assert_eq!(r, json!({"address":"w0/t4","parent":laptop}));
        qualify_for_machine(&mut r, "k3s");
        assert_eq!(r, json!({"address":"k3s/w0/t4","parent":laptop}));
        qualify_for_machine(&mut r, "k3s");
        assert_eq!(r["address"], "k3s/w0/t4", "idempotent");
        assert!(is_core_ref(laptop));
        assert!(!is_core_ref("herdr-worker-0/t1"));
        assert!(!is_core_ref("t1"));
        let mut p = json!({"terminal":"w0/t3","caller":"other/t1"});
        localize_params(&mut p, "w0");
        assert_eq!(p["terminal"], "t3");
        assert_eq!(p["caller"], "other/t1");
        assert_eq!(split_address("w0/t3"), Some(("w0", "t3")));
        assert_eq!(split_address("probe"), None);
    }
}
