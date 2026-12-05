#!/bin/bash
# Smoke test: cluster + 2 agents in WSL; agents reach real hc.exe cores on Windows via interop.
set -u
T=$HOME/.cache/herdr-cluster-target/debug
HC=/mnt/c/Users/micro/AppData/Local/Programs/herdr-core/hc.exe
D=$(mktemp -d /tmp/herdr-smoke.XXXX); echo "dir $D"
mkdir -p $D/ws0 $D/ws1/app/.git $D/ws1/app/target
printf 'ref: refs/heads/main\n' > $D/ws1/app/.git/HEAD
printf '[remote "origin"]\n\turl = git@github.com:o/app.git\n' > $D/ws1/app/.git/config
export RUST_LOG=info,yamux=warn
$T/herdr-cluster --no-k8s --token smoke --agent-listen 127.0.0.1:19477 --client-listen 127.0.0.1:19478 \
  --client-sock $D/cluster.sock --db $D/state.redb --core-id 5m0ke5m0ke5m0ke5m0ke5m0ke5m0ke00 > $D/cluster.log 2>&1 &
sleep 0.5
for i in 0 1; do
  sess=cluster-trace; [ $i = 1 ] && sess=cluster-trace-b
  $T/herdr-agent --cluster-addr 127.0.0.1:19477 --token smoke --pod-name herdr-worker-$i --node-name wsl \
    --core "cmd:$HC connect --session $sess" --workspace $D/ws$i > $D/agent$i.log 2>&1 &
done
echo started; wait
