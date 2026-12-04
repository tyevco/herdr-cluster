# herdr-cluster

Many K3s pods running unmodified **herdr-core** (`hc`) presented as **one herdr-core**.
`hc`, the Herdr apps and orchestrator agents see a single host. Terminals are
addressed `herdr-worker-2/t7`, the same way hc addresses terminals on other machines.

```
hc / apps ──► herdr-cluster ──yamux over TCP/Tailscale──► herdr-agent ──► herdr-core (pod 0)
              (frontend, scheduler,                      herdr-agent ──► herdr-core (pod 1)
               redb WAL, autoscaler)                     ...
```

| crate | role |
|---|---|
| `herdr-proto` | control messages (MessagePack, u32 BE length), yamux stream headers and driver, herdr-core line and framed codecs, line-mode JSON-RPC client |
| `herdr-agent` | per-pod sidecar: cgroup v2 telemetry, workspace and git scanner, `terminal.list` session sync, splicing data streams into the local core |
| `herdr-cluster` | agent listener, registry, scheduler and admission queue, redb store, client frontend, StatefulSet autoscaler, `bridge` subcommand |

The wire protocol was traced from a live hc 0.1.23. See [docs/protocol.md](docs/protocol.md).

## Using it

**As a machine of your local hc** (recommended; works from any OS):

```sh
hc machine add --via "herdr-cluster bridge --addr herdr-cluster:9478" --name k3s
hc ls                                    # ... k3s/herdr-worker-0/t1 ...
hc run --bg --on k3s claude              # the cluster's scheduler picks the pod
hc run --bg --on k3s --label repo=app claude                    # prefer pods holding `app`
hc run --bg --on k3s --label herdr-cluster/on=herdr-worker-1 bash   # pin a pod
hc attach k3s/herdr-worker-0/t1
```

**Directly**: `HC_SOCKET=/run/herdr/cluster.sock hc ls` on the control-plane host, or
any JSON-RPC client on the TCP listener.

**Extension methods** (no hc subcommand; send them with the bridge):

```sh
printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"cluster.status"}' | herdr-cluster bridge --addr herdr-cluster:9478
printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"cluster.resume","params":{"terminal":"herdr-worker-1/t3","allow_relocate":true}}' \
  | herdr-cluster bridge --addr herdr-cluster:9478
```

## How requests are routed

* `terminal.list`: fans out to every pod (2 s timeout each), prefixes addresses
  with `pod/`, and appends WAL sessions whose pod was lost (`reason: "orphaned"`).
* `terminal.run`: `on: <pod>` (or label `herdr-cluster/on`) pins the pod.
  Otherwise the scheduler excludes pods that are draining, at ≥80% memory,
  at PSI avg10 ≥15, full, or stale (>5 s since the last heartbeat). It then scores
  the rest: +50 for a repo match (cwd or label `repo`), +25 for a warm cache,
  0–30 for memory headroom, and −2 per session. With no eligible pod, the run waits
  in the admission queue (45 s) and the autoscaler adds a replica.
* `get/read/send/wait/keys/kill/rm/keep/label/interrupt/put`: `pod/tN` is routed to
  that pod. A bare name is looked up in the WAL, then on every pod.
* `terminal.attach` (framed): one private upstream per attach. Channel ids are
  rewritten both ways, and payloads (PTY bytes, RESIZE, CREDIT) are never parsed.
* `events.subscribe`: per-pod subscriptions merged under one `seq`. Pods that
  connect later join the stream.
* `machine.exec`, `file.*`: need `on: <pod>`. `doc.*` without `on` is stored in
  the cluster's redb.
* A core dialing in (`hello.calls_you = "k3s"`) gets `k3s/pod/tN` addresses. hc
  does not re-prefix addresses that already contain a `/`.

Sessions on a lost pod (connection drop or 6 s without a heartbeat) are marked
`Orphaned`. When the pod's agent returns, the next sync marks the sessions still
alive as `Running`. `cluster.resume` reattaches if the session is still live,
re-runs the command on the original pod (same PVC), or with `allow_relocate`
clones `repo_remote` on another pod and runs it there.

Scale-down considers only the highest ordinal (`herdr-worker-N`). That pod must be
idle with no pending placements, and cluster memory must be under 35%. The cluster
sends `SetDrain(true)`, waits for the agent's `DrainAck` plus 3 s, re-checks that the
pod is still idle, and only then lowers `replicas`.

## Build and test

Linux is the target. On this Windows machine there is no MSVC linker, so build in WSL:

```sh
cargo build --workspace
cargo test --workspace          # 43 unit + 5 end-to-end tests (mock herdr-cores, real agents)
cargo clippy --workspace --all-targets -- -D warnings
```

The agent reads cgroup v2 from `/sys/fs/cgroup`. Elsewhere (macOS, Windows, cgroup v1)
it reports mock telemetry. `HERDR_CORE_SOCK` selects the core: a socket path,
`tcp:host:port`, or `cmd:hc connect --session s`. The default is `cmd:hc connect`.

## Deploy

`deploy/k3s-manifests.yaml` contains: Namespace, a Secret (token and stable core
id), RBAC for `statefulsets/scale`, the control-plane Deployment with a redb PVC, an
agent Service, a Tailscale-only client Service, and a worker StatefulSet with a
`/workspace` PVC per pod. Images come from `deploy/Dockerfile.worker` (static musl
`herdr-agent`, hc, git, Node, Claude Code, Codex) and `deploy/Dockerfile.cluster`.

**Security:** agents must present `HERDR_CLUSTER_TOKEN`. The client listener has no
auth of its own: expose it only on the tailnet (as the manifest does), never through
a public LoadBalancer.
# herdr-cluster
