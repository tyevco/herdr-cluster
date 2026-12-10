#!/bin/sh
# Start the pod's herdr-core, then run herdr-agent in the foreground.
set -eu
mkdir -p "$HOME" "$WORKSPACE_DIR"
# A private TMPDIR (herdr-deploy sets /tmp/herdr): the pod's /tmp is 2777 with
# no sticky bit, which Claude Code refuses for its sockets. Made before the
# core starts, so nothing runs without it.
[ -z "${TMPDIR:-}" ] || { mkdir -p "$TMPDIR" && chmod 0700 "$TMPDIR"; }
# Kept terminals from before a restart are resumed by the core on start.
hc server start >/dev/null 2>&1 || hc server status >/dev/null
# HERDR_CORE_SOCK unset: the agent reaches the core through `hc connect`.
# Neither call runs inside a terminal, so the hc shim leaves them on this pod's
# core; hc in a terminal goes to the cluster through $HERDR_HC_SOCKET.
exec herdr-agent
