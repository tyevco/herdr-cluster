#!/bin/sh
# `hc` on worker pods. Inside a herdr terminal (herdr-core sets HC_TERMINAL_ID),
# hc talks to the whole cluster through herdr-agent's socket, so `hc run` is
# scheduled, `hc ls` lists every pod and a bare `t3` still means this pod's t3.
# Everywhere else (the entrypoint's `hc server start`, herdr-agent's own
# `hc connect`) it talks to this pod's core, as it must.
#
# HC_LOCAL=1 forces this pod's core; an explicit HC_SOCKET always wins.
real=${HC_REAL:-/usr/local/lib/herdr/hc}
sock=${HERDR_HC_SOCKET:-/run/herdr/hc.sock}
if [ -n "${HC_TERMINAL_ID:-}" ] && [ -z "${HC_SOCKET:-}" ] && [ -z "${HC_LOCAL:-}" ] && [ -S "$sock" ]; then
    HC_SOCKET=$sock
    export HC_SOCKET
fi
exec "$real" "$@"
