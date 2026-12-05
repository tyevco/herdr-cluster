# herdr-core wire protocol (as observed, hc 0.1.23, protocol generation 1)

How we found this: `hc schema` (OpenRPC 1.3.2), plus a live trace of two isolated
cores (`HC_SESSION=cluster-trace-front` → `cluster-trace`). The two were linked by
`hc machine add --via <tee script>`, so every byte of a real core-to-core
connection was logged. The captured bytes are in `crates/herdr-proto/tests/fixtures/`.

## Finding the socket

* The CLI connects to the core at `HC_SOCKET` when it is set. Otherwise it uses
  the per-session state dir (`HC_SESSION`, default `default`). On Windows that is
  `%LOCALAPPDATA%\herdr-core\<session>\`; on Unix it is under
  `$XDG_RUNTIME_DIR`/`$XDG_STATE_HOME`.
* `hc connect [--session S]` speaks the same protocol over stdin/stdout. That is
  how `machine add --via` reaches another core (see the remote line in "Dialing
  between cores" below).
* To point unmodified clients at herdr-cluster, set
  `HC_SOCKET=/run/herdr/cluster.sock`. Or add the cluster as a machine:
  `hc machine add --via "herdr-cluster bridge --addr <host:port>" --name k3s`.

## Line mode (default)

JSON-RPC 2.0, **one JSON object per line** (`\n`). Requests use string or integer `id`s.
Notifications (`method: "event"` / `"heartbeat"` / `"missed"`) come inline,
mixed in with responses. In line mode the `events.subscribe` result has `"channel": null`.

## Framed mode

It starts after the line-mode reply to `hello` with `params.framed = true`. Both
directions then use frames:

```
+----------------+---------+----------------+-------------------+
| channel u32 LE | kind u8 | length u32 LE  | payload (length)  |
+----------------+---------+----------------+-------------------+
```

| kind | name             | payload                                                   |
|------|------------------|-----------------------------------------------------------|
| 0    | DATA             | channel 0: one JSON-RPC message (no trailing `\n` needed); |
|      |                  | events channel: JSON lines; attach channel: raw PTY bytes |
| 1    | CREDIT           | u32 LE: bytes of DATA consumed on that channel            |
| 2    | CLOSE            | empty; either side ends the channel; the peer echoes it   |
| 3–5  | RESIZE/FOCUS/FACTS | not traced; we pass them through unchanged             |
| 6    | AUTOMATIC_INPUT  | (from the schema) programmatic input on attach channels   |

* Channel 0 carries the RPC calls. The core allocates the other channels and
  names them in results: `events.subscribe → {channel, seq, terminals}`,
  `terminal.attach → {channel, terminal, resize_notifications, automatic_input}`.
* The receiver credits every DATA frame it consumes. In the trace, the client
  sent CREDIT(len) after each event and after each paint chunk.
* **herdr-cluster's rule:** never parse the payload of a frame outside channel 0.
  Rewrite the channel id only and copy everything else.

## Events

`{"jsonrpc":"2.0","method":"event","params":{"type":"created","terminal":"t1","seq":1,"data":{…Terminal…}}}`
The types are created, lost, restarted, keep, finished, removed, status, turn, title,
labels, size, doc and foreground. `heartbeat` has `{seq}` and arrives every 15 s.

## Addresses

Local terminals are `t7` (or a name). A terminal on a machine this core has added is
`machine/t7`. `terminal.list` results carry `machines: [{name, state}]`.
herdr-cluster presents every worker as a machine named after its pod, giving
addresses like `herdr-worker-2/t7`.

## Dialing between cores

The dialing core runs the via command with this remote line:
`sh -c 'p=$(command -v herdr-core) || p=$HOME/.local/bin/herdr-core; …; exec "$p" connect'`.
Its first message is
`hello {calls_you, core:{id,name}, features, framed:true, generation:1}`.
