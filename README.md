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
| `herdr-bridge` | the small, portable stdin/stdout ↔ client-listener pipe teammates install (macOS, Linux, Windows); `herdr-cluster bridge` is the same code |

The wire protocol was traced from a live hc 0.1.23. See [docs/protocol.md](docs/protocol.md).

## Connect as a teammate

You need: the tailnet grant from the cluster's admin, and **hc 0.1.23**. No Rust,
no repo access. The install scripts download `herdr-bridge` from this repo's
[releases](../../releases), check its SHA-256, install it, and add the cluster to
your hc as the machine `k3s`. Run them again any time; they change nothing that
is already right.

macOS, Linux, WSL (hc inside WSL):

```sh
curl -fsSL https://github.com/tyevco/herdr-cluster/releases/latest/download/install-bridge.sh \
  | sh -s -- <tailnet-host>
```

Windows (PowerShell, hc for Windows):

```powershell
irm https://github.com/tyevco/herdr-cluster/releases/latest/download/install-bridge.ps1 -OutFile $env:TEMP\install-bridge.ps1
powershell -ExecutionPolicy Bypass -File $env:TEMP\install-bridge.ps1 <tailnet-host>
```

`<tailnet-host>` is the name your admin gives you (default `herdr`). No hc yet? The
script prints the pinned installer command and checksum, e.g.
`curl -fsSL https://releases.herdr.dev/core/install.sh | HC_VERSION=0.1.23 sh`.
Options: `--port`, `--name`, `--version vX.Y.Z`, `--sha256 <archive sum>` (to pin
a sum handed to you out-of-band), `--no-machine`, `--force` (replace an existing
machine of that name), `--with-skill` (also install the
[herdr-cluster skill](skills/herdr-cluster/SKILL.md) for Claude Code into
`~/.claude/skills/herdr-cluster/`, or under `$CLAUDE_CONFIG_DIR`: how to start,
watch and stop agents on the cluster with hc, use `doctor`, and clean up
helpers); PowerShell takes the same as `-Port`, `-Name`, …, `-WithSkill`.
Then `hc ls`, `hc run --bg --on k3s claude`. You see and touch only your own
sessions.

**Check your connection** with `herdr-bridge doctor --addr <tailnet-host>:9478`:
it connects, shows who the cluster takes you for (login, role), your pods
(Claude account healthy or waiting, drain state, heartbeat age), the latency
of calls the cluster answers itself, and whether the tailnet path is direct or
relayed through DERP (via the local `tailscale ping`; `--no-tailscale` skips
it). It runs nothing and takes no session slot. `--json` for scripts; exit
code 1 when the connection, `hello` or identity fails.

Releases are cut by pushing a `v*` tag (`.github/workflows/release.yml`).

## Using it

**As a machine of your local hc** (recommended; works from any OS):

```sh
hc machine add --via "herdr-bridge --addr <tailnet-host>:9478" --name k3s
hc ls                                    # ... k3s/herdr-worker-0/t1 ...
hc run --bg --on k3s claude              # the cluster's scheduler picks the pod
hc run --bg --on k3s --label repo=app claude                    # prefer pods holding `app`
hc run --bg --on k3s --label herdr-cluster/on=herdr-worker-1 bash   # pin a pod
hc attach k3s/herdr-worker-0/t1
```

`<tailnet-host>` is the hostname the cluster's `tailscaled` sidecar joins the tailnet
under (e.g. `herdr`, so `herdr:9478`); it serves port 9478, and only people
with the tailnet grant get in (see [Client identity](#client-identity)).

**Directly**: `HC_SOCKET=/run/herdr/cluster.sock hc ls` in the control-plane pod
(`kubectl exec`; an operator), or any JSON-RPC client through the tailnet.

**Extension methods** (no hc subcommand; send them with the bridge):

```sh
printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"cluster.status"}' | herdr-bridge --addr <tailnet-host>:9478
# who you are, your pods' account health, drain state, heartbeat age, your variants (cheap: no pod asked)
printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"cluster.whoami"}' | herdr-bridge --addr <tailnet-host>:9478
printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"cluster.resume","params":{"terminal":"herdr-worker-1/t3","allow_relocate":true}}' \
  | herdr-bridge --addr <tailnet-host>:9478
# admins: stop (or allow again) new runs from users
printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"cluster.admission","params":{"open":false}}' \
  | herdr-bridge --addr <tailnet-host>:9478
```

## How requests are routed

* `terminal.list`: answers from the terminal list each agent reports with its
  heartbeat (the agent polls its core every 1.5 s anyway; the full list rides
  along only when its hash changes, on connect and every ~30 s, else just the
  hash). A pod is asked directly (fan-out, 2 s timeout each) when its report
  is missing, older than 5 s, or polled before the last call through the
  cluster that could change it (anything but `terminal.list/get/read` and
  other reads: `terminal.run`, `kill`, `wait`, ...), when the cluster has not
  yet heard its core's `hello`, and for parameters other than `all` and
  `labels`. So a run shows in the next listing at once; a change the core
  makes on its own (an agent finishing its turn) shows within a heartbeat.
  Addresses are prefixed with `pod/`, WAL sessions whose pod was lost are
  appended (`reason: "orphaned"`), and the caller's filter (own sessions, run
  tree) applies as before. Agents and clusters of either age interoperate:
  the list is an optional heartbeat field.
* `events.subscribe` opens every pod's subscription at once: it waits for the
  slowest pod, not the sum of them.
* A call forwarded to a worker writes its core's `hello` and the request in
  one go, so it costs one round trip on the agent link, not two
  (`tests/latency.rs` measures it across a delay relay). Ordinary calls then
  reuse idle line clients (up to 4 per pod, 30 s idle): no new stream, core
  connection or `hello`. A pooled client carries no caller state (`caller`,
  `parent` are per request); subscriptions, chunked puts and calls that timed
  out never return to the pool, and a client whose core hung up is dropped
  (read-only calls retry on a fresh one).
* `terminal.run`: `on: <pod>` (or label `herdr-cluster/on`) pins the pod.
  Otherwise the scheduler excludes pods that are draining, at ≥80% memory,
  at PSI avg10 ≥15, full, stale (>5 s since the last heartbeat), or waiting for
  a Claude account (below). It then scores
  the rest: +50 for a repo match (cwd or label `repo`), +25 for a warm cache,
  0–30 for memory headroom, and −2 per session. With no eligible pod, the run waits
  in the admission queue (45 s) and the autoscaler adds a replica.
* **Claude accounts:** with [cluster-swap](https://github.com/tyevco/cluster-swap-rs)
  deployed, the cluster watches the worker pods' `cluster-swap.dev/account-healthy`
  annotation. A pod marked `"false"` (waiting for an account) takes no new runs
  unless pinned, and a queued run goes as soon as a pod gets one. While any pod
  waits for an account the autoscaler does not add replicas: the pool is spent,
  so a new pod would wait too. Pods without the annotation are unaffected.
  `cluster.status` shows each pod's `account`.
* **Where a terminal runs:** every terminal in a `terminal.list`,
  `terminal.get` or `terminal.run` answer, and in `events.subscribe` (its
  snapshot, `created`/`restarted` events' terminal and `labels` events' new
  set, so the herdr app sees them), carries labels
  `herdr-cluster/pod` (its pod), `herdr-cluster/node` (the k8s node that
  pod's agent reported) and `herdr-cluster/variant` (its set's image:
  `default`, `rust`, ...), set by the cluster on each answer (so they follow a
  session restored on another node, and overwrite a core label of the same
  name). `terminal.list` filters on them like any label:
  `hc ls --on k3s --label herdr-cluster/node=node-03`.
* **Workers per node:** when nodes offer the extended resource
  `herdr.dev/worker-slot` (their capacity of it is the most worker pods they
  run; herdr-deploy's `scripts/set-node-workers.sh` sets it from the node label
  `herdr.dev/max-workers`) and every worker pod requests one, the autoscaler
  adds a pod (to the worker set, an owner's set or a pool) only while a Ready,
  uncordoned node has a slot free: its capacity less what the namespace's pods,
  placed or pending, request. `cluster.status` then says `no free worker slot`.
  `HERDR_MAX_REPLICAS` stays the ceiling. With no node offering slots, only the
  replica limits apply. Needs `get`/`list` on nodes (a ClusterRole).
* `get/read/send/wait/keys/kill/rm/keep/label/interrupt/put`: `pod/tN` is routed to
  that pod. A bare name is looked up in the WAL, then on every pod. A name (or
  `tN`) that more than one pod answers to is refused as `ambiguous`; use `pod/tN`.
* `terminal.attach` (framed): one private upstream per attach. Channel ids are
  rewritten both ways, and payloads (PTY bytes, RESIZE, CREDIT) are never parsed.
* `events.subscribe`: per-pod subscriptions merged under one `seq`. Pods that
  connect later join the stream.
* `machine.exec`, `file.*`: `on: <pod>` routes them. Clients that open a
  workspace view on the cluster (the herdr app) send no `on` and no terminal,
  only a `cwd` (`file.*` also a `path`), so without `on` the pod is, in order:
  1. the pod of the caller's running terminal whose `cwd` is the call's
     absolute `cwd` or a folder above it (`file.*` without `cwd`: its absolute
     `path`); the longest match wins, matches on more than one pod are refused
     as `ambiguous` (with `data.candidates`), and a match on a pod the caller
     could not pin a run to is refused (`usage`, naming the pod) rather than
     run anywhere else;
  2. the caller's only connected pod, when their pool (what `terminal.run`
     places in) has exactly one;
  3. for a call naming no folder at all (no `cwd`, no absolute `path`), their
     home pod: the lowest connected pod of their default pool (default
     variant, no node set; an admin's legacy pool, `herdr-worker-0`), so
     machine-wide tools such as the herdr app's records keep one place;
  4. otherwise `usage`, listing the workers.

  Only terminals the caller sees count, and the pod is always one they could
  pin a run to (an admin: their own pool and unowned pods; an operator: any),
  so the default never reaches further than an explicit `on`. Tailnet users
  still cannot use these methods, workloads still must pass `on`, and in-pod
  `hc` still defaults to its own pod.
* `doc.*` without `on` is stored in the cluster's redb; names under
  `__herdr_cluster/` are the cluster's own and refused to `doc.set`.
  **A person's own documents:** `~/<name>` is `user/<login>/<name>` (the
  operator's `user/operator/`). Only that person reads or writes them, admins
  included; tailnet users (who get no other `doc.*`) may use theirs.
  `doc.list {prefix}` lists documents holding a value (`name`, `version`,
  `bytes`; `~/` names come back as `~/...`; other people's are never listed).
  Setting a document to `null` deletes it. They need no pod: the herdr app's
  ice records for the cluster live there (`~/herdr-ice/...`).
  `herdr-bridge call --addr <host>:9478 <method>` makes one such call from a
  script (params: JSON on stdin), e.g. `echo '{"prefix":"~/"}' | herdr-bridge
  call --addr herdr:9478 doc.list`.
* A core dialing in (`hello.calls_you = "k3s"`) gets `k3s/pod/tN` addresses. hc
  does not re-prefix addresses that already contain a `/`.
* **Why `unavailable`:** `data.reason` says, where the cluster knows:
  * `"offline"`: a pod the call names is gone or not connected. That is
    `on: <pod>` for `machine.exec`, `file.*` and a pinned `terminal.run`
    (a pod of a known worker StatefulSet, or one with sessions on record;
    any other name stays `machine_unknown`), a terminal call or
    `cluster.resume` (without `allow_relocate`) on a terminal whose pod is
    gone, and a pod that drops while a call is being routed to it.
  * `"capacity"`: no eligible pod within the admission timeout.
  * no `reason`: the worker StatefulSets are not listed yet (starting, or no
    Kubernetes), a connected pod did not answer a lookup in time, or no worker
    is connected at all (`templates.list`, `rpc.discover`).

Sessions on a lost pod (connection drop or 6 s without a heartbeat) are marked
`Orphaned`. When the pod's agent returns, the next sync marks the sessions still
alive as `Running`. `cluster.resume` reattaches if the session is still live,
re-runs the command on the original pod (same PVC), or with `allow_relocate`
clones `repo_remote` on another pod and runs it there. Only `https://` and ssh
remotes (`ssh://`, `user@host:path`) are cloned, always after `--`. The new
session keeps the original's name (`name` picks another): on the original pod
the old, finished terminal is removed first so the name is free; if a live
terminal holds it, the session is named `<name>-resumed`.

Scale-down of the legacy set considers only the highest ordinal (`herdr-worker-N`). That pod must be
idle with no pending placements, and cluster memory must be under 35%. The cluster
sends `SetDrain(true)`, waits for the agent's `DrainAck` plus 3 s, re-checks that the
pod is still idle (by its telemetry and by its core's `terminal.list`), and only
then lowers `replicas`.

## Sessions belong to people

Every session has an **owner**: the tailnet login that started it
(`PersistedSession.owner` in the WAL). A run from `hc` inside a worker pod
belongs to whoever owns the run tree it starts from, so an orchestrator's
sub-agents are its user's. Operators (the unix socket, `--client-auth none`)
start sessions that belong to nobody. An in-pod run whose tree the WAL has
no owner for (not recorded yet, or not at all) belongs to its pod's owner; a
row recorded before its pod's owner was known takes that owner on the next
sync.

A tailnet **user** (grant role `user`):

* sees only their own sessions: `terminal.list`, `events.subscribe`,
  `server.status` counts and `cluster.status` (a short view of their own
  sessions, queue and quota) leave everyone else's out;
* reaches only their own: `get/read/send/keys/wait/kill/rm/keep/label/
  interrupt/put/attach/resume` on another owner's terminal is refused with
  `data.kind: "forbidden"`; a bare name or `tN` means one of their own
  sessions, never someone else's (`not_found` otherwise);
* cannot use `machine.exec`, `file.*`, `doc.*`, `cluster.admission` or
  `cluster.resume` with `allow_relocate` (admin only);
* starts runs whose `started-by` (and `HERDR_STARTED_BY`) is always
  `Display Name <login>` from WhoIs; a label or variable they send is dropped.
  The workers' git hook adds `Co-authored-by` only when the login is an email.

A tailnet **admin** (grant role `admin`) and an operator reach everything.

**Quota:** a user may have `HERDR_MAX_SESSIONS_PER_USER` (default 3) sessions
live, starting or queued at once, sub-agents included; past that `terminal.run`
answers `data.kind: "quota"`. `cluster.resume` of a user's session that
starts it again counts the same way. Admins have no quota.

**Fair queue:** runs waiting for room are admitted round-robin across owners:
when a slot frees, the owner admitted longest ago goes first.

**Admission switch:** an admin's `cluster.admission {"open": false}` refuses
new runs from users and their sub-agents, restarts by `cluster.resume`
included (`data.kind: "closed"`), until
`{"open": true}`; admins' runs go on. It is kept in the store across restarts.

**Audit:** every client call writes one JSON line to stdout:
`{"ts": <ms>, "login", "role", "method", "target", "outcome"}`. `target` is
the terminal, pod or document named; `outcome` is `ok` or the error's kind.
To tell polling sources apart, a line also carries `conn` (the client
connection's number), `client` (what the client called itself in `hello`:
`client: {name, version}`, else a dialing core's `core.name`) and `shape`:
the request's parameter names, plus for `terminal.run` argv[0]'s last path
component, `template` and the cwd's last component, and for `terminal.list`
/ `events.subscribe` the `all` flag and the label names filtered on.
Everything client-supplied is clipped and stripped of control characters.
Arguments and payloads (the rest of argv, text, keys, env, label values,
files) are never logged. In-pod calls log `role: "pod"` and the tree's owner.

**Done/blocked notifications** (off by default): set
`HERDR_NOTIFY_WEBHOOKS_FILE` to a JSON file mapping logins to webhook URLs,
mounted from a Secret (never committed):

```json
{"alice@example.com": "https://hooks.example.com/services/..."}
```

When one of an owner's live sessions turns `done` (its agent's turn ended)
or `blocked` (it waits for an answer), the cluster POSTs
`{"event", "terminal", "name", "owner", "cluster", "ts", "text"}` there
(`text` reads as a Slack-style incoming webhook as is; never the screen).
The file is re-read per notification, so a Secret update applies without a
restart; failures are logged, not retried. Agents send a session sync as soon
as a status changes, so this (and `cluster.status`, scale-down) hears it
within one heartbeat (1.5 s) instead of at the next 30 s resync.

## One owner per pod

Each person has their **own worker StatefulSet** `herdr-worker-<slug>`
(created by an admin; herdr-deploy's `scripts/add-teammate.sh`), labelled
`app: herdr-worker` and `herdr.dev/owner-slug: <slug>`, annotated
`herdr.dev/owner: <login>` (the tailnet login), at 0 or 1 replicas. The
cluster watches every StatefulSet labelled `app=herdr-worker` in its namespace
and knows each pod's owner from the set it belongs to (`<set>-<ordinal>`).
Worker pods are followed by the same label (or by being a pod of the legacy
set).

* **Placement:** a run of owner X (a person, or a sub-agent of X's tree) goes
  only to X's pods; a pin (`on`, `herdr-cluster/on`) to any other pod is
  `forbidden`. A tailnet admin may also pin to the legacy pool and pods
  nobody owns, never to another person's pod; only operators (the unix
  socket) pin anywhere. A user with no StatefulSet is refused: `forbidden`,
  "not onboarded".
* **Until the sets are listed** (after a restart, or for good if the cluster
  cannot reach Kubernetes) no run is placed: `terminal.run` and restarts
  answer `data.kind: "unavailable"`. Every owner's pod would otherwise look
  like nobody's.
* **On demand:** if X's set is at 0 replicas, the run waits in the admission
  queue and the autoscaler scales the set to 1; the run goes once the pod's
  agent connects and cluster-swap has annotated it with a healthy account
  (an owner's pod without `cluster-swap.dev/account-healthy` takes no runs;
  other pods count as healthy until it says `"false"`). If the pod cannot start
  (Pending, no room), the run fails after the admission timeout
  (`HERDR_ADMISSION_TIMEOUT`) with "cluster at capacity" (`data.kind:
  "unavailable"`, `data.reason: "capacity"`). Raise the timeout to cover a
  pod's start.
* **Idle:** an owner's pod with no live sessions (and no run waiting for it)
  for `HERDR_OWNER_IDLE_SECS` (default 900) is drained with the usual
  handshake and its set scaled to 0; a run that queues for it during the
  drain undrains it instead. One replica per owner.
* **The legacy set** (`HERDR_WORKER_STATEFULSET`, default `herdr-worker`) is
  the admin's own pool: operators' runs (the unix socket, `--client-auth
  none`) and admins without a set of their own go there (and to pods of no
  known set), and it keeps the min/max autoscaling above, never scaled to 0
  by the idle rule. Giving it the owner label and annotation makes it that
  admin's owner set without renaming it (its PVCs stay); their queued runs
  then drive its min/max autoscaling.
* A user's `terminal.list`, `events.subscribe` and `machine.list` ask only
  their own pods. A terminal the WAL has not recorded yet belongs to its pod's
  owner.

### Toolchain variants

A person may have more than one set, one per **variant** (a worker image with
an extra toolchain: `rust`, `go`, `dotnet`; herdr-deploy's
`scripts/add-teammate.sh <login> --variant rust`): `herdr-worker-<slug>` is
their default set and `herdr-worker-<slug>-<variant>` a variant set. A set's
variant is its (and its pods') `herdr.dev/variant` label; absent, empty or
`default` means the default set. The legacy set is always a default set (a
variant label on it is ignored), so an admin's legacy pool is their default
variant.

* **Picking one:** `hc run --label herdr.dev/variant=rust ...` places the run
  on the caller's `rust` set; no label (or `default`) on their default set,
  and for an admin without a default set of their own (and operators) the
  legacy pool. A variant the caller has no set of is refused: `forbidden`,
  "no `<variant>` pool; ask your admin (yours: default, rust)", with
  `data.variants` listing theirs.
* **Still one person's pool:** all of a person's sets count as their own for
  every gate: they see and reach sessions on any of them, the quota
  (`HERDR_MAX_SESSIONS_PER_USER`) counts across all of them, and a pin (`on`)
  may name any of their pods (unless the run also asks for a variant: then
  only pods of that variant).
* **Scaling** is per set, as above: a run waiting for an idle variant set
  scales that set (only) 0 -> 1, and it goes back to 0 when idle.
* **Sub-agents:** an in-pod `hc run` without the label stays on its parent's
  pod, or another pod of the parent's set's variant when that one is full; a
  label picks another of the tree owner's variants. `cluster.resume` with
  `allow_relocate` stays within the variant the session ran on.
* `cluster.whoami` (and `herdr-bridge doctor`) lists the caller's variants,
  each with its sets and a `state`: `up` (a pod connected), `starting`
  (scaled up, no pod yet) or `off` (at 0; the next run starts it). A user's
  `cluster.status` shows each set's variant.
* Each set has its own PVCs, so `$HOME` and the workspace differ per variant.

RBAC: `get/list/watch` on `statefulsets` and `get/patch` on
`statefulsets/scale` in the namespace (no create or delete).


### Node sets

A set may be pinned to one k8s node: a **node set**, labelled
`herdr.dev/node=<node>` (its pods have a nodeSelector for it; herdr-deploy's
`scripts/add-teammate.sh <login> --node node-03 [--variant rust]` makes
`herdr-worker-<slug>[-<variant>]-<node>`).

* **Picking one:** `hc run --label herdr-cluster/node=node-03 ...` places the
  run on the caller's node-03 set of the asked variant (default without
  `herdr.dev/variant`), scaling it 0 -> 1 if need be, back to 0 when idle. A
  node they have no such set on is `forbidden`, with `data.nodes` listing
  theirs (`node-03`, `node-03 (rust)`).
* **Only when asked:** runs without the label never go to a node set nor wake
  one, and a node set's variant is not offered as a variant on its own.
* **Sub-agents** of a run on a node set stay on that node unless they ask for
  a variant. A pin (`on`) to a node-set pod works like any of their pods.
* `cluster.whoami` lists them under `nodes`: `node`, `variant`, `set`,
  `state` (as for variants), `replicas` and `connected` pods.
## `hc` inside a worker pod

A session on a pod that runs `hc` (an orchestrator starting sub-agents, say)
reaches its own **run tree** across the cluster: its terminal and the
terminals it, or they, started through the cluster, on any pod.

```
hc (in a terminal) ─► hc shim ─► herdr-agent /run/herdr/hc.sock
   ─► ClientRpc stream on the agent's authenticated link ─► cluster frontend
```

* **The shim** (`deploy/hc-shim.sh`, installed as `hc`) sets `HC_SOCKET` to the
  agent's socket only inside a terminal (`HC_TERMINAL_ID` is set). The
  entrypoint's `hc server start` and the agent's own `hc connect` still reach
  the local core. `HC_LOCAL=1` forces the local core for one call.
* **Placement:** `hc run` without `--on` stays on the caller's pod (same
  volume, same uncommitted work) while that pod passes the scheduler's
  filters, and is scheduled like any other run when it doesn't, within the
  tree owner's sets of the caller's pod's variant (`herdr.dev/variant`
  picks another; see [Toolchain variants](#toolchain-variants)).
* **Bare references:** `t3` or a name means this pod's terminal when it has
  one; otherwise the usual cluster-wide lookup. Answers use `pod/tN`.
* **Run tree:** every `terminal.run` from a pod records its caller as the new
  terminal's parent in the WAL (so it survives a cluster restart). A session
  may then `get/read/send/wait/keys/kill/rm/attach/put/resume` only terminals
  in its tree, and its `terminal.list` and `events.subscribe` show only its
  tree. It may run new terminals on its owner's pods (they become its children) and use
  `machine.exec`/`file.*`/`doc.*` on its own pod (`on` defaults to it). The
  cluster's documents, other pods' machines, `cluster.status` and anything
  else are refused with `data.kind: "forbidden"`. When a terminal in the
  middle of a tree is removed, its children move up to its parent; a resumed
  session takes its predecessor's place. A terminal started on the pod's core
  directly (`HC_LOCAL=1`) is not in anyone's tree. The trust unit is the pod:
  a session can already drive any terminal on its own pod through the local
  core, so this boundary is about other pods.
* **Caller and started-by:** the caller is always the terminal the agent found
  for the client, whatever the client sends. `started-by` (and
  `HERDR_STARTED_BY`) is inherited from the caller as the cluster recorded it
  at run time; a label or variable the pod sends is dropped. A tailnet
  person's runs always carry their own identity; an operator's label must be
  one line, `Name <email>`.
* **Parent links:** hc names its caller `ppid:N` on a foreign socket, and a core
  only honours that from inside the caller's process tree. The agent maps the
  client's pid (from the socket) up its parents to the terminal that runs it
  and passes that terminal id instead. A run that spills to another pod starts
  without a parent, so it does not end with the caller's program.

The agent serves the socket at `HERDR_HC_SOCKET` (default
`/run/herdr/hc.sock`, mode 0600; empty turns it off). While the cluster link is
down, a client waits up to 5 s and is then refused.

## Workloads (lane 2)

People (lane 1, above) use the cluster interactively. **Workloads** are
services, such as a job runner, that use it as a session host for their own
**pools** of worker pods. A workload is never a person and never an admin.

**Identity.** Workloads have their own listener, `HERDR_WORKLOAD_LISTEN`
(e.g. `0.0.0.0:9480`; off unless set), reachable in-cluster only (never through
the tailnet). The first request on each connection presents a projected
ServiceAccount token for the workload audience (`HERDR_WORKLOAD_AUDIENCE`,
default `herdr-cluster-workload`, never the agents' `herdr-cluster`):

```json
{"jsonrpc": "2.0", "id": 0, "method": "cluster.authenticate", "params": {"token": "<jwt>"}}
```

The cluster checks it with a `TokenReview` (cached a minute by the token's
SHA-256, like the agents') and answers
`{"service_account": "system:serviceaccount:agents:runner-a", "pools": ["pool-a"]}`;
then the connection speaks the hc protocol (`hello`, ...) as that workload.
`HERDR_WORKLOAD_POOLS` says which ServiceAccount may use which pools:

```sh
HERDR_WORKLOAD_POOLS="agents/runner-a=pool-a,pool-b; agents/runner-b=pool-c"
```

A pool belongs to one workload (the cluster refuses to start otherwise). Not
authenticated, the wrong audience, a ServiceAccount the map does not name, a
review that fails, or any other first request: `data.kind:
"unauthenticated"`, and the connection closes. `cluster.authenticate`
anywhere else (the tailnet, the unix socket, in-pod `hc`) is refused. A
tailnet login that looks like a ServiceAccount (`system:serviceaccount:...`)
is refused, so a person can never be taken for a workload.

**Pools.** A pool is a worker StatefulSet labelled `app: herdr-worker`,
`herdr.dev/pool: <pool>` and `herdr.dev/brokered: "true"` (its pod template
carries the same labels), e.g. `herdr-worker-<pool>`, with its own
ServiceAccount, PVCs and Secrets. Its owner is the workload
`HERDR_WORKLOAD_POOLS` gives it to; a `herdr.dev/owner` annotation on a pool is
ignored. So:

* **Brokered only.** `hc` inside a pool's pods never reaches the cluster: the
  agent's `ClientRpc` streams from them are refused (`data.kind:
  "forbidden"`), whatever the pod's agent serves. Deploy pool pods with
  `HERDR_HC_SOCKET=""` and without the hc shim anyway. A pool labelled
  `herdr.dev/brokered: "false"` is used by nobody (pools have no direct mode).
* **Never for people.** No user's or admin's run is placed on a pool's pods,
  and a pin (`on`, `herdr-cluster/on`) to one is `forbidden`; pool pods are
  not "nobody's" for the admin pool. Users do not see pool sessions (their
  owner is the workload); admins and operators do. Operators (the unix
  socket) still pin anywhere.
* **One workload each.** A pool no workload is given is used by nobody; a
  pool is given to one workload only.
* Pool pods take runs unless cluster-swap marks them
  `cluster-swap.dev/account-healthy: "false"`; they never wait for a person's
  account. The legacy set cannot be a pool.
* Until the worker sets are listed, in-pod `hc` is refused with `data.kind:
  "unavailable"` (whether the pod is a pool's is not known yet).

**What a workload may do.** Its sessions belong to its ServiceAccount
(`PersistedSession.owner = system:serviceaccount:<ns>:<sa>`), like a user's
belong to their login, and it reaches nothing else:

| | |
|---|---|
| allowed, own sessions only | `terminal.run` (placed within its pools), `terminal.get/read/send/keys/wait/interrupt/kill/rm/label`, `terminal.list`, `events.subscribe`, `cluster.resume` (same pod, no `allow_relocate`) |
| allowed, its pools' pods only | `machine.exec`, `file.read/write/edit`, with `on: <pod>` (required) |
| views of its own | `hello`, `server.status`, `machine.list`, `cluster.status` (its pools, sessions, queue, quota), `cluster.whoami`, `templates.list`, `rpc.discover` |

`cluster.status` for a workload also lists each of its pools as its connected
pods stand: `pools: [{"name", "core_version", "pods", "slots_used",
"slots_total"}]`, where `core_version` is the oldest core among the pool's
connected pods (`null` until one has been heard from), and the slots are their
`sessions-per-pod` summed (used: sessions plus placements not counted yet).
| refused (`forbidden`) | `terminal.attach` (no human steering), `terminal.keep`, `terminal.put*`, `doc.*`, `cluster.admission`, relocation, `machine.add/rm/...`, `server.stop/restart`, anything of another owner's |

* **Placement:** within its pools only; a pin (`on`, `herdr-cluster/on`) to any
  other pod (another pool, a person's, the legacy set) is `forbidden`. A pin
  inside its pools skips the scheduler's filters, as for everyone.
* **Slots:** a pool pod holds at most `herdr.dev/sessions-per-pod` (default 1)
  live sessions, an idle agent included (one job per slot), not the
  cluster-wide `HERDR_MAX_SESSIONS_PER_POD`.
* **Quota:** live + starting + queued sessions of a workload are capped at its
  pools' slots, the sum over its sets of `herdr.dev/max-replicas` x
  `herdr.dev/sessions-per-pod` (default 1 x 1); past that `data.kind:
  "quota"`. Raise `sessions-per-pod` for helpers.
* **Holders:** a workload may start a terminal with the label
  `herdr.dev/holder: "true"` at `terminal.run` to get a pool pod before its
  job is ready (for example, to prepare a checkout there). A holder takes no
  slot and no quota, and is placed like any run (so it can grow a pool from
  0). A workload has at most one live holder per pod: a second on the same
  pod (pinned there) is `usage`, and a scheduled one goes to a pod without
  one. When the same workload's next non-holder `terminal.run` pinned (`on`)
  to that pod starts, the cluster kills the holder; the runner may also kill
  it itself. The label from a person (user or admin) is only a label: their
  terminal counts as any other. Holders obey every other workload rule (own
  pools only). A live holder keeps its pod from scaling down. The cluster
  remembers holders in the WAL (`PersistedSession.holder`) across restarts.
  Until the pod's next heartbeat after a holder starts, the holder is not yet
  in the pod's count, so nothing is subtracted for it.
  A resumed holder (`cluster.resume`) comes back as an ordinary session.
* **started-by** is always the workload (`ns/sa <system:serviceaccount:ns:sa>`,
  also `HERDR_STARTED_BY`); a label or variable it sends is dropped. Who asked
  for a job is the runner's own audit.
* **Backpressure:** no room within `HERDR_ADMISSION_TIMEOUT` answers
  `data.kind: "unavailable"` with `data.reason: "capacity"` ("cluster at
  capacity"), so a runner can tell it from a worker being offline and requeue;
  `quota`, `closed` (an admin's `cluster.admission {"open": false}` stops
  workloads too) and `unavailable` are backpressure as well. A pod the call
  names that is gone answers `unavailable` with `data.reason: "offline"`
  (see "Why `unavailable`" above): take the job over elsewhere rather than
  requeue for that pod.
* **Audit:** its lines carry `login` = the ServiceAccount, `role:
  "workload"`, and `pool` (the pool of the pod reached, or its pools); refused
  connections log `cluster.authenticate` with `unauthenticated`. Never the token.

**Scaling.** A pool starts at 0 replicas if you like. When a workload's run
waits for room, the autoscaler adds one pod to its pool at a time, up to the
set's `herdr.dev/max-replicas` (default 1), and only once every pod the set
already has has connected (a pod that cannot start holds further growth; the
run then fails with "cluster at capacity" after the admission timeout). A pool
pod with no live sessions (and no run waiting for it) for
`HERDR_OWNER_IDLE_SECS` is drained with the usual handshake, highest ordinal
first, down to 0. People's sets and the legacy set scale as before.

**Connecting a runner.** `herdr-bridge` (or `herdr-cluster bridge`) does the
authentication for hc clients: with `--token-file` it reads the token (again
for every connection) and sends `cluster.authenticate` first; with `--listen`
it serves a local unix socket (mode 0600) for `HC_SOCKET`, one authenticated
connection to the cluster per client:

```sh
herdr-bridge --addr herdr-cluster.herdr:9480 \
  --token-file /var/run/secrets/herdr/herdr-cluster-workload/token \
  --listen /run/herdr/hc.sock &
HC_SOCKET=/run/herdr/hc.sock hc run --bg --json --no-parent --name j-ab12 -- claude ...
```

`HERDR_WORKLOAD_TOKEN_FILE` stands for `--token-file`. The runner's pod needs
a projected token with the workload audience (`expirationSeconds` up to 3600),
a NetworkPolicy allowing it to reach the workload port, and nothing else from
this repo. A workload's `hello.version` is the oldest core among **its own
pools'** connected pods (hc 0.1.23's while none is; `--core-version` still
wins), not the cluster-wide oldest, so a lane 1 pod on an older core never
blocks a pinned runner; a runner pinned to a version checks it there, or per
pool in `cluster.status` `pools[].core_version`.

## Build and test

Linux is the target. On this Windows machine there is no MSVC linker, so build in WSL:

```sh
cargo build --workspace
cargo test --workspace          # 45 unit + 10 end-to-end tests (mock herdr-cores, real agents)
cargo clippy --workspace --all-targets -- -D warnings
```

The agent reads cgroup v2 from `/sys/fs/cgroup`. Elsewhere (macOS, Windows, cgroup v1)
it reports mock telemetry. `HERDR_CORE_SOCK` selects the core: a socket path,
`tcp:host:port`, or `cmd:hc connect --session s`. The default is `cmd:hc connect`.

## Deploy

Images, manifests and RBAC live in
[herdr-deploy](https://github.com/tyevco/herdr-deploy): its `Dockerfile` builds
the control image (with `herdr-cluster`) and the worker image (with
`herdr-agent`), and `k8s/stack.yaml` holds the namespace, ServiceAccounts,
RBAC, the control-plane Deployment, Services and the worker StatefulSet.

Two worker files stay here because they follow this repo's behaviour, and
herdr-deploy's `Dockerfile` copies them from it:

* `deploy/hc-shim.sh`: installed as `hc`; sends `hc` inside terminals to the
  agent's cluster socket.
* `deploy/worker-entrypoint.sh`: starts the pod's herdr-core, then runs
  `herdr-agent`.

What a deployment must provide for herdr-cluster:

* the cluster: `--auth k8s` (the default), a ServiceAccount allowed to
  `create` `authentication.k8s.io/tokenreviews`, `get/list/watch` pods and
  `statefulsets`, and `get/patch` `statefulsets/scale` in the namespace; `HERDR_CLUSTER_TOKEN`
  only for `--auth shared`.
* tailnet clients (`--client-auth tailscale`, the default with Kubernetes): a
  userspace `tailscaled` sidecar whose LocalAPI socket is shared with the
  cluster (`HERDR_TS_SOCKET`, default `/run/tailscale/tailscaled.sock`),
  serving the tailnet port with the PROXY protocol to `HERDR_TS_LISTEN`
  (default `127.0.0.2:9479`):
  `tailscale serve --bg --proxy-protocol=2 --tcp=9478 tcp://127.0.0.2:9479`
  (or `"TCP": {"9478": {"TCPForward": "127.0.0.2:9479", "ProxyProtocol": 2}}`
  in a serve config file), and `HERDR_TS_CAPABILITY` naming the grant
  capability. No NodePort or other TCP listener. The older names
  `HERDR_CLIENT_PROXY_LISTEN` and `HERDR_TS_LOCALAPI_SOCK` are still read
  (both set: they must agree).
  `HERDR_TS_LISTEN` must be a loopback IPv4 address other than `127.0.0.1`,
  or the cluster refuses to start: whoever reaches that listener writes the
  PROXY header and so picks who they are, and userspace tailscaled forwards
  tailnet connections `serve` does not take to `127.0.0.1` and `::1` on the
  same port.
* workloads (lane 2, optional): `HERDR_WORKLOAD_LISTEN`, `HERDR_WORKLOAD_POOLS`,
  and the cluster's ServiceAccount allowed to create `tokenreviews` (also
  with `--auth shared`); each workload pod gets a projected token with the
  workload audience (see [Workloads](#workloads-lane-2)).
* worker pods: ServiceAccount `herdr-worker`
  (`automountServiceAccountToken: false`), a projected token with audience
  `herdr-cluster` mounted at `/var/run/secrets/herdr/herdr-cluster/token`,
  and `HERDR_CLUSTER_TOKEN_FILE` pointing at it; no `HERDR_CLUSTER_TOKEN`.

## Security

**Agent identity** (`--auth`, env `AUTH_MODE`):

* `k8s` (the default with Kubernetes): each worker pod runs as the
  `herdr-worker` ServiceAccount and gets a projected token with audience
  `herdr-cluster`. The agent reads it from `HERDR_CLUSTER_TOKEN_FILE` on every
  connection (the kubelet rotates it) and sends it in the handshake. The
  cluster checks it with a `TokenReview` and takes the pod name from the token
  (`authentication.kubernetes.io/pod-name`). The agent's own claim must match
  it, and the pod must be a current pod of the worker StatefulSet (the cluster
  watches them). Verdicts are cached for a minute by the token's SHA-256. The
  cluster's ServiceAccount needs `create` on
  `authentication.k8s.io/tokenreviews`. `--worker-service-account` (env
  `WORKER_SERVICE_ACCOUNT`, default `herdr-worker`) names the workers'
  ServiceAccounts, comma-separated (`herdr-worker,pool-a-worker`; `ns/name`
  for another namespace): lane 2 pools run their workers as their own.
* `shared` (the default with `--no-k8s`): agents present `HERDR_CLUSTER_TOKEN`
  and name their own pod. For development and tests; never give the shared
  token to worker pods.

<a id="client-identity"></a>**Client identity** (`--client-auth`, env `HERDR_CLIENT_AUTH`):

* `tailscale` (the default with Kubernetes): clients reach the cluster only
  through the tailscaled sidecar's `tailscale serve`, which forwards each
  connection to `HERDR_TS_LISTEN` after a PROXY protocol header (v2 or v1)
  naming the real tailnet peer. The cluster asks the sidecar's LocalAPI
  (`GET /localapi/v0/whois?addr=<ip:port>` on `HERDR_TS_SOCKET`) who that is,
  and takes the role from the tailnet grant capability named by
  `HERDR_TS_CAPABILITY` (e.g. `example.com/cap/herdr`), valued
  `[{"role": "user"}]` or `[{"role": "admin"}]` (the highest one counts):

  ```json
  "grants": [{"src": ["alice@example.com"], "dst": ["tag:herdr"],
              "app": {"example.com/cap/herdr": [{"role": "user"}]}}]
  ```

  No PROXY header, or a `LOCAL`/`UNKNOWN` one: the connection is closed
  without an answer. WhoIs failing or not knowing the peer, a tagged node (no
  person), no capability, or no known role: the client's first request gets
  `data.kind: "unauthenticated"` with the reason, then the connection closes.
  It never falls back to letting a client in.

  **A second tailnet** (say a person's own, next to the work one): a second
  tailscaled sidecar serving `HERDR_TS2_LISTEN` the same way, asked on
  `HERDR_TS2_SOCKET`, with its own grant (`HERDR_TS2_CAPABILITY`, default
  `HERDR_TS_CAPABILITY`). Only the logins in `HERDR_TS2_LOGINS` get in that
  way (anyone else there is `unauthenticated`): that tailnet's people are not
  vetted by this one's admins. A login from it is a person like any other:
  their own sets, accounts, quota and `~/` documents. Its tailscaled's
  addresses mean nothing on the first tailnet, nor the other way round.
  To its people the cluster is **another core**: `hello` and `server.status`
  answer with a second core id (the first's reversed, so it never changes),
  and shared documents (the herdr app's layout, `herdr-app`) are their own
  copies, kept under `tailnet2/`. So one laptop can add both, e.g. `k3s` and
  `k3s-personal`, and each keeps its own spaces.

  `scripts/tailnet-e2e/run.sh` checks this end to end against real tailscaled
  (v1.106) and a throwaway Headscale (0.29.8; grants need 0.29) in podman: a
  user and an admin get in with their role, a person without the grant and a
  tagged node holding it are refused, a PROXY header a client sends itself
  stays payload, nothing answers on `127.0.0.1`, and stopping tailscaled
  refuses. On Headscale, a user without an email logs in as the bare user
  name (`bob`, not `bob@...`), and a tagged pre-auth key must not be combined
  with `--advertise-tags` (Headscale refuses the login).
* `none` (the default with `--no-k8s`): every client is an operator. Refused
  at startup with Kubernetes unless `HERDR_INSECURE_CLIENTS=1`. The plain TCP
  listener (`--client-listen`, env `HERDR_CLIENT_LISTEN`) exists only in this
  mode, for development and tests.

The in-pod unix socket (`HERDR_CLIENT_SOCK`, reached with `kubectl exec`) is
always an operator: whoever can exec into the control pod already controls it.

A newer verified connection for a pod replaces the old one: only that pod
holds a token for its name, so it is the pod's agent reconnecting before its
old link timed out. The scheduler trusts telemetry only from verified pods.

**Version and features** reported to clients come from the workers' cores:
the oldest version among them (or `--core-version`, env `HERDR_CORE_VERSION`),
and only the features every one of them announces. A workload (lane 2) is told
the oldest among its own pools' pods instead.

**Limits** (so one client or pod cannot exhaust the control plane):

| what | limit |
|---|---|
| client JSON-RPC line, or channel-0 frame | 12 MiB (hc sends at most 8 MB raw as base64); other channels are untouched |
| client connections (TCP and unix together) | 256 |
| agent connections | 256 |
| `hc` clients per pod through its agent | 32 |
| requests in progress per connection | 64 (more get `data.kind: "busy"`) |
| chunked puts open per connection | 8 |
| yamux per agent link | 224 streams open at once, both directions (more are refused with `data.kind: "at_capacity"`, the link stays up; yamux itself would end the whole link past 256), 64 MiB receive window; `cluster.status` reports each pod's `streams` |
| calls to a worker | 60 s; waits (`terminal.wait`, `machine.exec`, `wait: true`) their own `timeout` + 30 s, else 1 h (exec 630 s) |
| WAL rows per pod | `--wal-sessions-per-pod` (env `HERDR_WAL_SESSIONS_PER_POD`, 512); a new one displaces the pod's oldest finished row |
| WAL retention | exited rows 24 h, orphaned rows 7 days (children move up to the removed row's parent) |
| cluster documents | 1024, 64 MiB together |
| sessions per tailnet user | `HERDR_MAX_SESSIONS_PER_USER` (3), live + starting + queued |

A pod's session sync is written in one redb transaction, off the async
runtime. Before scaling a pod away, the cluster also asks the pod's core for
live terminals (`terminal.list`), so an agent that reports itself idle cannot
get a busy pod removed.

The agent link is plain TCP inside the cluster network; TLS on it is not done
yet. Clients come in only through the tailnet (above); `HERDR_TS_LISTEN` binds
a loopback address tailscaled never forwards to, where only the sidecar reaches it.
# herdr-cluster
