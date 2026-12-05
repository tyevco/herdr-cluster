#!/usr/bin/env bash
# End-to-end test of herdr-cluster's tailnet client identity against real
# tailscaled and a throwaway Headscale (grants need >= 0.29), all in podman.
#
#   scripts/tailnet-e2e/run.sh            build, run every check, tear down
#   scripts/tailnet-e2e/run.sh --keep     leave the containers up afterwards
#   scripts/tailnet-e2e/run.sh --down     only tear down
#   HERDR_CLUSTER_BIN=/path/to/linux/herdr-cluster scripts/tailnet-e2e/run.sh
#                                         use a prebuilt binary (no cargo build)
#
# What runs (podman network tailnet-e2e):
#   e2e-headscale   Headscale, policy headscale/policy.hujson: grant capability
#                   example.com/cap/herdr role user to alice, admin to boss and
#                   to tag:ci; carol gets network access only.
#   pod e2e-server  as deployed: a tailscale sidecar (userspace networking,
#                   tagged tag:herdr-cluster, serve.json: tailnet :9478 ->
#                   127.0.0.2:9479 with PROXY v2) and herdr-cluster
#                   (serve --no-k8s, HERDR_CLIENT_AUTH=tailscale) sharing
#                   tailscaled's LocalAPI socket on a volume.
#   e2e-<client>    tailscaled with a tun device, one per Headscale identity,
#                   running `herdr-cluster bridge --addr <server>:9478`.
# With --no-k8s nobody is onboarded for runs; this tests identity, not placement.
#
# Builds herdr-cluster for Linux in a rust container from the working tree
# (cargo caches in volumes tailnet-e2e-cargo, tailnet-e2e-target; remove
# them to reclaim the space). Needs internet for images and Tailscale's
# public DERP map.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../.." && pwd)
HEADSCALE_IMAGE=${HEADSCALE_IMAGE:-docker.io/headscale/headscale:0.29.8}
TS_IMAGE=${TS_IMAGE:-ghcr.io/tailscale/tailscale:v1.106.4}
RUST_IMAGE=${RUST_IMAGE:-docker.io/library/rust:1-bookworm}
NODE_IMAGE=localhost/tailnet-e2e/node:dev
NET=tailnet-e2e
CAP=example.com/cap/herdr
CLIENTS=(alice boss carol ci)
KEEP=0

down() {
    podman rm -f -t 2 "${CLIENTS[@]/#/e2e-}" e2e-server-hc e2e-server-ts e2e-headscale >/dev/null 2>&1 || true
    podman pod rm -f e2e-server >/dev/null 2>&1 || true
    podman volume rm -f e2e-tsrun >/dev/null 2>&1 || true
    podman network rm -f "$NET" >/dev/null 2>&1 || true
}
case ${1:-} in
    --down) down; exit 0 ;;
    --keep) KEEP=1 ;;
    "") ;;
    *) sed -n '2,28p' "$0"; exit 2 ;;
esac

PASS=0 FAIL=0
pass() { printf '\033[32mPASS\033[0m %s\n' "$*"; PASS=$((PASS + 1)); }
fail() { printf '\033[31mFAIL\033[0m %s\n' "$*"; FAIL=$((FAIL + 1)); }
step() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
hs() { podman exec e2e-headscale headscale "$@"; }
key() { hs preauthkeys create -e 1h -o json "$@" | jq -r .key; }

# --- image ------------------------------------------------------------------------
step "build"
CTX=$(mktemp -d)
trap 'rm -rf "$CTX"; [[ $KEEP == 1 ]] || down' EXIT
mkdir "$CTX/bin"
if [[ -n ${HERDR_CLUSTER_BIN:-} ]]; then
    cp "$HERDR_CLUSTER_BIN" "$CTX/bin/herdr-cluster"
else
    podman volume create --ignore tailnet-e2e-cargo >/dev/null
    podman volume create --ignore tailnet-e2e-target >/dev/null
    podman run --rm -v "$REPO":/src:ro -v tailnet-e2e-cargo:/usr/local/cargo/registry \
        -v tailnet-e2e-target:/target -v "$CTX/bin":/out -w /src -e CARGO_TARGET_DIR=/target \
        "$RUST_IMAGE" sh -c 'cargo build --release --locked -p herdr-cluster --bin herdr-cluster \
            && cp /target/release/herdr-cluster /out/'
fi
cp "$HERE/Containerfile" "$CTX/"
podman build -q --build-arg "TS_IMAGE=$TS_IMAGE" -t "$NODE_IMAGE" "$CTX" >/dev/null
echo "image $NODE_IMAGE"

# --- headscale --------------------------------------------------------------------
step "headscale ($HEADSCALE_IMAGE)"
down
podman network create "$NET" >/dev/null
podman run -d --name e2e-headscale --network "$NET" --network-alias headscale \
    -v "$HERE/headscale":/etc/headscale:ro "$HEADSCALE_IMAGE" serve >/dev/null
for _ in $(seq 30); do hs users list >/dev/null 2>&1 && break; sleep 1; done
hs version | head -1
uid() { hs users create "$@" -o json | jq -r .id; }
U_ALICE=$(uid alice --email alice@example.com -d "Alice A")
U_BOSS=$(uid boss -d "Boss B")
U_CAROL=$(uid carol)

# --- server pod -------------------------------------------------------------------
step "server pod: tailscale sidecar + herdr-cluster"
podman pod create --name e2e-server --network "$NET" >/dev/null
podman volume create e2e-tsrun >/dev/null
# Headscale refuses --advertise-tags with a tagged pre-auth key ("requested
# tags are invalid or not permitted"): the key's tags are the node's.
podman run -d --pod e2e-server --name e2e-server-ts \
    -v e2e-tsrun:/run/tailscale -v "$HERE/serve.json":/etc/tailscale-serve/serve.json:ro \
    -e TS_USERSPACE=true -e TS_STATE_DIR=/var/lib/tailscale -e TS_AUTH_ONCE=true \
    -e TS_SOCKET=/run/tailscale/tailscaled.sock -e TS_SERVE_CONFIG=/etc/tailscale-serve/serve.json \
    -e TS_ACCEPT_DNS=false -e TS_HOSTNAME=herdr \
    -e TS_AUTHKEY="$(key --tags tag:herdr-cluster)" \
    -e TS_EXTRA_ARGS=--login-server=http://headscale:8080 \
    "$TS_IMAGE" >/dev/null
podman run -d --pod e2e-server --name e2e-server-hc -v e2e-tsrun:/run/tailscale:ro \
    -e HERDR_CLIENT_AUTH=tailscale -e HERDR_TS_LISTEN=127.0.0.2:9479 \
    -e HERDR_TS_SOCKET=/run/tailscale/tailscaled.sock -e HERDR_TS_CAPABILITY=$CAP \
    -e HERDR_CLUSTER_TOKEN=tailnet-e2e -e RUST_LOG=info -e NO_COLOR=1 \
    "$NODE_IMAGE" sh -c 'exec herdr-cluster serve --no-k8s --no-client-sock \
        --agent-listen "$(hostname -i | cut -d" " -f1):9477" --db /tmp/state.redb' >/dev/null
SERVER=''
for _ in $(seq 30); do
    SERVER=$(podman exec e2e-server-ts tailscale ip -4 2>/dev/null || true)
    [[ -n $SERVER ]] && break
    sleep 1
done
[[ -n $SERVER ]] || { podman logs e2e-server-ts | tail -20; echo "server never joined"; exit 1; }
echo "server herdr = $SERVER"
podman exec e2e-server-ts tailscale serve status

# --- clients ----------------------------------------------------------------------
step "clients"
join() { # join <name> <key>
    podman run -d --name "e2e-$1" --network "$NET" --cap-add NET_ADMIN --cap-add NET_RAW \
        --device /dev/net/tun "$NODE_IMAGE" tailscaled --state=mem: >/dev/null
    for _ in $(seq 20); do
        podman exec "e2e-$1" test -S /var/run/tailscale/tailscaled.sock && break; sleep 0.5
    done
    podman exec "e2e-$1" tailscale up --login-server=http://headscale:8080 --authkey="$2" \
        --hostname="$1" --accept-dns=false --netfilter-mode=off 2>/dev/null
    podman exec "e2e-$1" tailscale ping -c 5 --until-direct=false "$SERVER" >/dev/null
}
join alice "$(key -u "$U_ALICE")"
join boss "$(key -u "$U_BOSS")"
join carol "$(key -u "$U_CAROL")"
join ci "$(key --tags tag:ci)"
podman exec e2e-alice tailscale status

HELLO='{"jsonrpc":"2.0","id":1,"method":"hello","params":{"client":"tailnet-e2e"}}'
LIST='{"jsonrpc":"2.0","id":2,"method":"terminal.list","params":{}}'
probe() { # probe <client> [prefix-bytes]: hello + terminal.list through the bridge
    podman exec -e PRE="${2:-}" -e HELLO="$HELLO" -e LIST="$LIST" "e2e-$1" bash -c '
        { printf "$PRE"; printf "%s\n" "$HELLO" "$LIST"; sleep 3; } \
          | timeout 10 herdr-cluster bridge --addr '"$SERVER"':9478 2>&1; echo "[exit $?]"'
}
hclog() { podman logs e2e-server-hc 2>&1 | perl -pe 's/\e\[[0-9;]*m//g'; }
audit_has() { # audit_has <login> <role> <method>
    hclog | grep '^{' | jq -e --arg l "$1" --arg r "$2" --arg m "$3" \
        'select(.login == $l and .role == $r and .method == $m and .outcome == "ok")' >/dev/null
}

# --- checks -----------------------------------------------------------------------
step "whois as tailscaled answers it (Headscale CapMap)"
for c in alice boss carol ci; do
    ip=$(podman exec "e2e-$c" tailscale ip -4)
    podman exec e2e-server-ts tailscale whois --json "$ip" \
        | jq -c --arg c "$c" '{client: $c, login: .UserProfile.LoginName, tags: .Node.Tags, cap: .CapMap}'
done

step "alice: grant role user"
out=$(probe alice); echo "$out" | cut -c1-160
if echo "$out" | grep -q '"id":2,"jsonrpc":"2.0","result"' && audit_has alice@example.com user terminal.list; then
    pass "alice accepted, role user; audit: $(hclog | grep '^{' | grep alice@ | tail -1)"
else fail "alice"; fi

step "boss: grant role admin"
out=$(probe boss); echo "$out" | cut -c1-160
BOSS_LOGIN=$(podman exec e2e-server-ts tailscale whois --json "$(podman exec e2e-boss tailscale ip -4)" | jq -r .UserProfile.LoginName)
if echo "$out" | grep -q '"id":2,"jsonrpc":"2.0","result"' && audit_has "$BOSS_LOGIN" admin terminal.list; then
    pass "boss accepted, role admin (login $BOSS_LOGIN)"
else fail "boss"; fi

step "carol: no grant"
out=$(probe carol); echo "$out"
if echo "$out" | grep -q '"kind":"unauthenticated"' && echo "$out" | grep -q "no $CAP grant"; then
    pass "carol refused"
else fail "carol"; fi

step "ci: tagged node (holds the grant)"
out=$(probe ci); echo "$out"
if echo "$out" | grep -q '"kind":"unauthenticated"' && echo "$out" | grep -q 'tagged node'; then
    pass "tagged node refused"
else fail "tagged node"; fi

step "alice sends her own PROXY header naming boss"
BOSS_IP=$(podman exec e2e-boss tailscale ip -4)
hex() { printf '\\x%02x' "$@"; }
IFS=. read -r a b c d <<<"$BOSS_IP"
FORGED="\\r\\n\\r\\n\\x00\\r\\nQUIT\\n\\x21\\x11\\x00\\x0c$(hex "$a" "$b" "$c" "$d" 127 0 0 2 0xd6 0xd8 0x25 0x07)"
before=$(hclog | grep -c '"role":"admin"' || true)
out=$(probe alice "$FORGED"); echo "$out" | cut -c1-160
after=$(hclog | grep -c '"role":"admin"' || true)
last=$(hclog | grep 'tailnet client' | tail -1)
if [[ $before == "$after" ]] && echo "$last" | grep -q 'login=alice@example.com'; then
    pass "still alice: tailscaled's header comes first, hers is payload"
else fail "PROXY header injection through serve ($last)"; fi

step "alice dials the unserved port 9479 on the server's tailnet IP"
out=$(podman exec e2e-alice bash -c "timeout 5 bash -c 'exec 3<>/dev/tcp/$SERVER/9479 && printf \"%s\n\" \"\$0\" >&3 && timeout 3 cat <&3' '$HELLO' 2>&1; echo \"[exit \$?]\"")
echo "$out"
if ! echo "$out" | grep -q '"result"'; then pass "no answer on $SERVER:9479"; else fail "$SERVER:9479 answered"; fi

inpod() { # inpod <host> <port> <prefix>: a connection from inside the server pod
    podman exec -e PRE="$3" -e HELLO="$HELLO" e2e-server-hc bash -c "
        exec 3<>/dev/tcp/$1/$2 || { echo '[connect failed]'; exit 0; }
        printf \"\$PRE\" >&3; printf '%s\n' \"\$HELLO\" >&3; timeout 3 cat <&3; echo '[closed]'" 2>&1
}
step "inside the server pod: PROXY header to 127.0.0.1:9478 and 127.0.0.1:9479"
IFS=. read -r a b c d <<<"$(podman exec e2e-alice tailscale ip -4)"
AS_ALICE="\\r\\n\\r\\n\\x00\\r\\nQUIT\\n\\x21\\x11\\x00\\x0c$(hex "$a" "$b" "$c" "$d" 127 0 0 2 0xd6 0xd8 0x25 0x07)"
o1=$(inpod 127.0.0.1 9478 "$AS_ALICE"); o2=$(inpod 127.0.0.1 9479 "$AS_ALICE"); echo "$o1"; echo "$o2"
if echo "$o1$o2" | grep -q '\[connect failed\]' && ! echo "$o1$o2" | grep -q '"result"'; then
    pass "nothing listens on 127.0.0.1 in the pod"
else fail "a 127.0.0.1 listener answered"; fi

step "inside the server pod: forged header to 127.0.0.2:9479 (the trust boundary)"
out=$(inpod 127.0.0.2 9479 "$AS_ALICE"); echo "$out" | cut -c1-160
if echo "$out" | grep -q '"result"'; then
    echo "note: accepted as alice. Expected: anything in the pod's network namespace is trusted"
    echo "      like the sidecar; nothing outside it can reach 127.0.0.2."
else echo "note: refused"; fi

step "tailscaled stopped: fail closed"
podman stop -t 5 e2e-server-ts >/dev/null
out=$(inpod 127.0.0.2 9479 "$AS_ALICE"); echo "$out"
if echo "$out" | grep -q '"kind":"unauthenticated"' && echo "$out" | grep -q 'tailnet identity unavailable'; then
    pass "refused while the LocalAPI is down"
else fail "LocalAPI down"; fi
out=$(probe alice); echo "$out"
if ! echo "$out" | grep -q '"result"'; then pass "alice cannot reach the cluster"; else fail "alice reached it"; fi
podman start e2e-server-ts >/dev/null
for _ in $(seq 30); do out=$(probe alice); echo "$out" | grep -q '"id":2,"jsonrpc":"2.0","result"' && break; sleep 2; done
if echo "$out" | grep -q '"id":2,"jsonrpc":"2.0","result"'; then pass "alice back after tailscaled restarts"; else fail "no recovery"; fi

step "herdr-cluster's view"
hclog | grep -E 'tailnet client|^\{' | tail -30

step "result: $PASS passed, $FAIL failed"
[[ $FAIL == 0 ]]
