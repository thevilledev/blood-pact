#!/usr/bin/env bash
# The two transports against each other, without Raft: Blood's (pkg/pact/net,
# on Blood's grpc) as node 1 and gopactd's (interop/go/gopact, on grpc-go)
# as node 2, as two processes on localhost. See docs/interop.md.
#
# Each side probes the other, then sends 200 heartbeats, an append of
# exactly 4 MiB (the largest message there is), 50 more heartbeats and a
# snapshot of 3 MiB, and checks that the other's arrive unchanged and in
# order. Each side then meets the other's refusals: of a node of another
# cluster, and of a node that takes it for somebody else.
#
# usage: interop/transport.sh
# Environment:
#   TRANSPORT_PLANT=cluster   to see it fail: the Go side is of another cluster
# Exit: 0 pass, 1 fail.
set -u

root=$(cd "$(dirname "$0")/.." && pwd)
PATH="$HOME/.blood/bin:$PATH"
export PATH
work=$(mktemp -d "${TMPDIR:-/tmp}/pact-transport.XXXXXX")
go_pid=""
cleanup() {
    local code=$?
    trap - EXIT
    [ -n "$go_pid" ] && kill -KILL "$go_pid" 2>/dev/null
    wait 2>/dev/null
    if [ "$code" -ne 0 ]; then echo "transport: FAILED. The output of both sides is in $work" >&2; else rm -rf "$work"; fi
    exit "$code"
}
trap cleanup EXIT

# Ports below those of scripts/kill_test.sh (from 10000), interop/mixed.sh
# (from 20000) and the socket tests (from 10000).
base=$(( 9000 + (RANDOM % 490) * 2 ))
blood="127.0.0.1:$base"
go="127.0.0.1:$(( base + 1 ))"
cluster=$(( 0x1A7E ))
[ "${TRANSPORT_PLANT:-}" = cluster ] && cluster=$(( cluster + 5 ))

(cd "$root/interop/go" && go build -o "$work/transportpeer" ./cmd/transportpeer) || exit 1
"$work/transportpeer" --listen "$go" --peer "$blood" --cluster "$cluster" > "$work/go.out" 2> "$work/go.err" &
go_pid=$!

(cd "$root" && PACT_INTEROP_LISTEN="$blood" PACT_INTEROP_GO="$go" PACT_INTEROP_DONE="$work/blood.done" blood test pkg/pact/net -k "interop:" --timeout 300) > "$work/blood.out" 2>&1
blood_status=$?
if [ "$blood_status" = 0 ]; then
    wait "$go_pid"
    go_status=$?
else
    kill -KILL "$go_pid" 2>/dev/null
    wait "$go_pid" 2>/dev/null
    go_status=1
fi
go_pid=""
cat "$work/go.out"
[ -f "$work/blood.done" ] && cat "$work/blood.done"
if [ "$blood_status" != 0 ] || [ ! -f "$work/blood.done" ]; then
    tail -n 20 "$work/blood.out" | cut -c1-600 >&2
    cat "$work/go.err" >&2
    echo "transport: the Blood side failed, or did not run" >&2
    exit 1
fi
if [ "$go_status" != 0 ] || ! grep -q "transportpeer: done" "$work/go.out"; then
    cat "$work/go.err" >&2
    echo "transport: the Go side failed (exit $go_status)" >&2
    exit 1
fi
echo "transport: PASS"
exit 0
