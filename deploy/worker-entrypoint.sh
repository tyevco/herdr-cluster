#!/bin/sh
# Start the pod's herdr-core, then run herdr-agent in the foreground.
set -eu
mkdir -p "$HOME" "$WORKSPACE_DIR"
# Kept terminals from before a restart are resumed by the core on start.
hc server start >/dev/null 2>&1 || hc server status >/dev/null
# HERDR_CORE_SOCK unset: the agent reaches the core through `hc connect`.
exec herdr-agent
