---
name: herdr-cluster
description: Start, watch and stop Claude Code agents (or any program) on a herdr-cluster, the shared Kubernetes pool your hc reaches as a machine (default name `k3s`). Use when asked to run work "on the cluster", to fan a task out to several agents there, to check on, read, message or stop cluster sessions, to clean up finished helpers, or when the cluster connection seems broken.
---

# Running agents on a herdr-cluster

The cluster appears in your local `hc` as one machine (here `k3s`; the
install script's `--name` may have chosen another). Its terminals have
addresses like `k3s/herdr-worker-alice-0/t3`. You see and touch only your own
sessions; your runs go to your own worker pod, which starts on your first run
and stops after it has been idle a while.

## First: is the connection fine?

```sh
herdr-bridge doctor --addr <cluster-host>:9478
```

It shows who the cluster takes you for, your pods (Claude account healthy or
waiting, draining, heartbeat age), latency, and whether the tailnet path is
direct or relayed (DERP). It starts nothing. If the identity line fails, you
are not on the tailnet or lack the grant: ask the cluster's admin. If your pod
says the account is waiting, new runs queue until a Claude account is free.

## Start

```sh
hc run --bg --on k3s --name fix-login claude          # an interactive Claude Code
hc send k3s/<pod>/t3 "fix the login redirect, run the tests, open a draft PR"
hc run --bg --on k3s --label repo=app claude          # prefer a pod that has `app` checked out
hc run --on k3s "cargo test"                          # a plain command; waits like a shell
```

- `--bg` returns at once with the new terminal's address; keep it.
- Give runs a `--name` you will recognise; names must be unique among your
  live sessions.
- You may hold a few sessions at once (live, starting and queued together; the
  admin sets the number, often 3). Past it a run is refused with
  `kind: quota`: remove finished ones first.
- `kind: closed` means an admin paused new runs; `at capacity` means no room
  came free in time; `forbidden` means it is not yours.

## Watch

```sh
hc ls                        # your sessions; --all adds finished ones
hc wait k3s/<pod>/t3         # until it stops working (use instead of sleep)
hc read k3s/<pod>/t3         # its screen and history
hc get k3s/<pod>/t3          # status: working, idle, done, blocked
hc events                    # follow changes live
hc attach k3s/<pod>/t3       # take it over (ctrl+\ detaches)
```

Prefer `hc wait` over polling `hc ls` in a loop. A session whose status is
`blocked` is waiting for an answer: read it, then `hc send` the answer.

## Stop and clean up

```sh
hc interrupt k3s/<pod>/t3    # press the stop key, report what happened
hc kill k3s/<pod>/t3         # end its program
hc rm k3s/<pod>/t3           # remove a finished terminal (frees its record)
```

Helpers you started for a sub-task: when their work is merged into yours,
`hc kill` then `hc rm` each one, so they stop counting toward your sessions.
Finish with `hc ls --all` and remove what you no longer need.

## A session whose pod went away

If a pod restarts, its sessions show as finished with reason `orphaned`. Bring
one back, under its old name, on its pod once that is back:

```sh
printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"cluster.resume","params":{"terminal":"herdr-worker-alice-0/t3"}}' \
  | herdr-bridge --addr <cluster-host>:9478
```

## Do not

- Run long loops of `hc ls` or `hc get`; use `hc wait` or `hc events`.
- Put secrets in run arguments or `hc send` text: they land in the agent's
  transcript.
- Start more helpers than you will watch; each takes a session slot.
