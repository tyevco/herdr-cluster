#!/bin/sh
# Connect your own hc to a herdr-cluster (macOS, Linux, WSL):
#
#   curl -fsSL https://github.com/tyevco/herdr-cluster/releases/latest/download/install-bridge.sh \
#     | sh -s -- <cluster-host>
#
# 1. downloads herdr-bridge for this machine from the GitHub release, checks it
#    against the release's SHA256SUMS (and against --sha256 if given), and
#    installs it into ~/.local/bin;
# 2. checks hc (herdr-core) is installed; if not, says how to install it;
# 3. adds the cluster as an hc machine:
#      hc machine add --via "<bridge> --addr <cluster-host>:9478" --name k3s
#
# Safe to run again: an up-to-date bridge and an identical machine are left
# alone. A machine of the same name that points elsewhere is replaced only with
# --force.
#
# Options:
#   <cluster-host>     the cluster's tailnet host name (default: herdr)
#   --port N           its client port (default: 9478)
#   --name NAME        the machine name in hc (default: k3s)
#   --version vX.Y.Z   a release tag (default: the latest release)
#   --sha256 HEX       the archive's expected sha256, handed out out-of-band
#   --dir DIR          where herdr-bridge goes (default: ~/.local/bin)
#   --no-machine       install the bridge only
#   --force            replace an hc machine of the same name
#   --with-skill       also install the herdr-cluster skill for Claude Code into
#                      ${CLAUDE_CONFIG_DIR:-~/.claude}/skills/herdr-cluster/
#                      (checked against SHA256SUMS too)
# Env: HERDR_BRIDGE_REPO (default tyevco/herdr-cluster) for forks;
#      HERDR_BRIDGE_BASE_URL serves the release assets from elsewhere (tests).
set -eu

HC_VERSION=0.1.23
repo=${HERDR_BRIDGE_REPO:-tyevco/herdr-cluster}
host=herdr
port=9478
name=k3s
version=latest
pin=
dir=${HOME}/.local/bin
machine=1
force=0
skill=0

say() { printf '%s\n' "$*"; }
fail() { say "install-bridge: $*" >&2; exit 1; }
usage() {
  printf '%s\n' "usage: install-bridge.sh [<cluster-host>] [--port N] [--name NAME] [--version vX.Y.Z]" \
    "      [--sha256 HEX] [--dir DIR] [--no-machine] [--force] [--with-skill]" \
    "Installs herdr-bridge and adds the cluster to hc as a machine (default: herdr:9478 as k3s)."
}
need_arg() { [ "$#" -ge 2 ] || fail "$1 needs a value"; }

while [ "$#" -gt 0 ]; do
  case $1 in
    --port) need_arg "$@"; port=$2; shift 2 ;;
    --name) need_arg "$@"; name=$2; shift 2 ;;
    --version) need_arg "$@"; version=$2; shift 2 ;;
    --sha256) need_arg "$@"; pin=$2; shift 2 ;;
    --dir) need_arg "$@"; dir=$2; shift 2 ;;
    --no-machine) machine=0; shift ;;
    --force) force=1; shift ;;
    --with-skill) skill=1; shift ;;
    -h | --help) usage; exit 0 ;;
    -*) fail "unknown option $1 (try --help)" ;;
    *) host=$1; shift ;;
  esac
done
case $port in '' | *[!0-9]*) fail "--port must be a number" ;; esac
case $host in '' | *[!A-Za-z0-9.:_-]*) fail "not a host name: $host" ;; esac

command -v curl >/dev/null 2>&1 || fail "needs curl"
command -v tar >/dev/null 2>&1 || fail "needs tar"

case "$(uname -s)" in
  Darwin) os=apple-darwin; hc_os=macos ;;
  Linux) os=unknown-linux-musl; hc_os=linux ;;
  *) fail "this script is for macOS and Linux; on Windows use install-bridge.ps1" ;;
esac
case "$(uname -m)" in
  x86_64 | amd64) arch=x86_64 ;;
  arm64 | aarch64) arch=aarch64 ;;
  *) fail "no herdr-bridge build for $(uname -m)" ;;
esac
target=$arch-$os
asset=herdr-bridge-$target.tar.gz
if [ -n "${HERDR_BRIDGE_BASE_URL:-}" ]; then
  base=$HERDR_BRIDGE_BASE_URL
elif [ "$version" = latest ]; then
  base=https://github.com/$repo/releases/latest/download
else
  base=https://github.com/$repo/releases/download/$version
fi

sha256() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d' ' -f1
  else shasum -a 256 "$1" | cut -d' ' -f1; fi
}

# --- 1. herdr-bridge ---------------------------------------------------------
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -fsSL "$base/SHA256SUMS" -o "$tmp/SHA256SUMS" || fail "cannot fetch $base/SHA256SUMS"
want=$(awk -v a="$asset" '$2 == a || $2 == "*" a { print $1 }' "$tmp/SHA256SUMS")
[ -n "$want" ] || fail "no $asset in the $version release"
if [ -n "$pin" ] && [ "$pin" != "$want" ]; then
  fail "SHA256SUMS lists $want for $asset, not the --sha256 you gave ($pin)"
fi
curl -fsSL "$base/$asset" -o "$tmp/$asset" || fail "cannot fetch $base/$asset"
got=$(sha256 "$tmp/$asset")
[ "$got" = "$want" ] || fail "checksum mismatch for $asset: got $got, want $want"
tar -xzf "$tmp/$asset" -C "$tmp" herdr-bridge

mkdir -p "$dir"
bridge=$(cd "$dir" && pwd)/herdr-bridge
if [ -x "$bridge" ] && [ "$(sha256 "$bridge")" = "$(sha256 "$tmp/herdr-bridge")" ]; then
  say "herdr-bridge is up to date in $bridge"
else
  # Checked where it will live: the temp dir may be mounted noexec.
  cp "$tmp/herdr-bridge" "$bridge.new"
  chmod 755 "$bridge.new"
  "$bridge.new" --version >/dev/null 2>&1 || { rm -f "$bridge.new"; fail "the downloaded herdr-bridge does not run here"; }
  mv -f "$bridge.new" "$bridge"
  say "installed $("$bridge" --version) into $bridge"
fi

# --- 1b. the Claude Code skill (--with-skill) ---------------------------------
if [ "$skill" = 1 ]; then
  skill_asset=herdr-cluster-SKILL.md
  skill_want=$(awk -v a="$skill_asset" '$2 == a || $2 == "*" a { print $1 }' "$tmp/SHA256SUMS")
  [ -n "$skill_want" ] || fail "no $skill_asset in the $version release"
  curl -fsSL "$base/$skill_asset" -o "$tmp/$skill_asset" || fail "cannot fetch $base/$skill_asset"
  [ "$(sha256 "$tmp/$skill_asset")" = "$skill_want" ] || fail "checksum mismatch for $skill_asset"
  if [ "$name" != k3s ]; then
    # The skill says `k3s`; this hc calls the cluster something else.
    awk -v n="$name" 'NR > 1 && /^---$/ && !done { print; print ""; print "> On this computer the cluster is the hc machine `" n "`: read `k3s` below as `" n "`."; done = 1; next } { print }' \
      "$tmp/$skill_asset" > "$tmp/skill.md"
  else
    cp "$tmp/$skill_asset" "$tmp/skill.md"
  fi
  skill_dir=${CLAUDE_CONFIG_DIR:-$HOME/.claude}/skills/herdr-cluster
  mkdir -p "$skill_dir"
  if [ -f "$skill_dir/SKILL.md" ] && [ "$(sha256 "$skill_dir/SKILL.md")" = "$(sha256 "$tmp/skill.md")" ]; then
    say "the herdr-cluster skill is up to date in $skill_dir"
  else
    cp "$tmp/skill.md" "$skill_dir/SKILL.md"
    say "installed the herdr-cluster skill into $skill_dir"
  fi
fi
[ "$machine" = 1 ] || exit 0

# --- 2. hc ------------------------------------------------------------------
hc=$(command -v hc 2>/dev/null || command -v herdr-core 2>/dev/null || true)
# hc's installer puts it here, which may not be on PATH yet.
if [ -z "$hc" ] && [ -x "$HOME/.local/bin/herdr-core" ]; then hc=$HOME/.local/bin/herdr-core; fi
if [ -z "$hc" ]; then
  case $hc_os-$arch in
    macos-aarch64) hc_sum=42627cb9328d181b80aaa82f64e4f404fd7df12f9f8c723269d7208d5ea76d09 ;;
    macos-x86_64) hc_sum=e0fb56a1ed6209bfff082ad78344e2b5847fbe3122db55df355d5bbb4c2a8e33 ;;
    linux-aarch64) hc_sum=7ea2d4a3ed1d5b8b93331f72666aabf6e219dc73c1791a84ab4ff4a6ef93483d ;;
    linux-x86_64) hc_sum=c2779a183d8dae5183e08a3492b7fcb24e95d5da26386428365a884a9c02066d ;;
  esac
  cat >&2 <<EOF
hc (herdr-core) is not installed. Install hc $HC_VERSION with its own installer,
which checks the download against the release manifest:

  curl -fsSL https://releases.herdr.dev/core/install.sh | HC_VERSION=$HC_VERSION sh

or by hand: https://releases.herdr.dev/core/$HC_VERSION/herdr-core-$hc_os-$arch.tar.gz
  sha256 $hc_sum

Then run this script again.
EOF
  exit 1
fi
have=$("$hc" --version 2>/dev/null | awk '{ print $2 }')
if [ "$have" != "$HC_VERSION" ]; then
  say "note: hc is ${have:-of unknown version}; the cluster is tested with hc $HC_VERSION" \
    "(curl -fsSL https://releases.herdr.dev/core/install.sh | HC_VERSION=$HC_VERSION sh)" >&2
fi

# --- 3. the machine -----------------------------------------------------------
# hc runs --via as an sh line: quote the path only when it needs it.
case $bridge in
  *[!A-Za-z0-9_./-]*) qbridge="'$(printf '%s' "$bridge" | sed "s/'/'\\\\''/g")'" ;;
  *) qbridge=$bridge ;;
esac
via="$qbridge --addr $host:$port"

# hc prints one line of JSON; find this machine's object and its target
# (the --via line, for a machine added with --via).
current=$("$hc" machine ls --json 2>/dev/null | tr '}' '\n' | grep -F "\"name\":\"$name\"" || true)
if [ -n "$current" ]; then
  if printf '%s' "$current" | grep -qF "\"target\":\"$via\""; then
    say "hc machine $name already reaches the cluster ($via)"
    exit 0
  fi
  if [ "$force" != 1 ]; then
    fail "hc already has a machine named $name that points elsewhere; rerun with --force to replace it, or pick another --name"
  fi
  "$hc" machine rm "$name" >/dev/null
  say "removed the old hc machine $name"
fi
"$hc" machine add --via "$via" --name "$name"
say "done: try  hc ls  and  hc run --bg --on $name claude"
