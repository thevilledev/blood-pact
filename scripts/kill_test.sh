#!/usr/bin/env bash
# The kill test: a real cluster of pactd processes on localhost, a workload
# through the real client, and nodes killed under it.
#
# usage: scripts/kill_test.sh [N]        N rounds of SIGKILL (default 5)
#
# What it does:
#   1. builds pactd, pactctl and pactload;
#   2. starts three nodes as processes with data directories under a
#      temporary directory, and a workload of five clients (pactload);
#   3. N rounds: SIGKILL one node at a random moment (the leader in every
#      odd round, any node in the even ones), restart it a little later;
#   4. one round of SIGTERM: the node must stop in order, with exit code 0;
#   5. membership under load: a fourth node is added as a learner and
#      promoted, an old member is removed and stopped;
#   6. all three members are killed at once and restarted;
#   7. the workload is stopped; it reads every key once more and writes the
#      history of what its clients saw.
# What must hold at the end:
#   - the members agree on a leader and hold the same state (same applied
#     index, same digest of the store);
#   - the history is linearizable (pactload check). The model counts every
#     key's writes in its version, so an acknowledged write that is missing
#     or one that was applied twice makes the history impossible;
#   - no process ended unless this script ended it, every clean stop exited
#     with 0, and no node logged an error.
#
# Environment:
#   KILL_TEST_SEED=N      the random choices (default: from the clock)
#   KILL_TEST_KEEP=1      keep the temporary directory also on success
#   KILL_TEST_BIN=DIR     use the programs in DIR instead of building them
#   KILL_TEST_PLANT=lose-disk
#                         sabotage, to see the test fail: after all members
#                         are killed, two of them lose their data directory
#
# SIGKILL ends a process; it does not take away what the process wrote but
# had not synced, because the kernel still holds it. So this test shows that
# a node recovers from dying at any point of its own code, not that the
# store syncs before it acknowledges: that is shown under simulated power
# cuts (docs/kv.md).
#
# On failure the logs stay; their place is printed. Exit: 0 pass, 1 fail.
set -u

rounds="${1:-5}"
case "$rounds" in ''|*[!0-9]*) echo "usage: scripts/kill_test.sh [N]" >&2; exit 2 ;; esac

root=$(cd "$(dirname "$0")/.." && pwd)
PATH="$HOME/.blood/bin:$PATH"
export PATH

seed="${KILL_TEST_SEED:-$(( $(date +%s) % 100000 ))}"
RANDOM=$seed
plant="${KILL_TEST_PLANT:-}"

work=$(mktemp -d "${TMPDIR:-/tmp}/pact-kill.XXXXXX")
mkdir -p "$work/bin" "$work/log" "$work/data"
started=$(date +%s)

# Process ids by node, and whether each is meant to be running.
declare -A pid up
load_pid=""
failed=0

say() { echo "[$(( $(date +%s) - started ))s] $*"; }

cleanup() {
    local code=$?
    trap - EXIT INT TERM
    [ -n "$load_pid" ] && kill -KILL "$load_pid" 2>/dev/null
    for i in "${!pid[@]}"; do
        [ -n "${pid[$i]}" ] && kill -KILL "${pid[$i]}" 2>/dev/null
    done
    wait 2>/dev/null
    if [ "$code" -ne 0 ] || [ "$failed" -ne 0 ]; then
        echo "kill test: FAILED (seed $seed). Logs, data and the history are in $work" >&2
        [ "$code" -eq 0 ] && code=1
    elif [ -n "${KILL_TEST_KEEP:-}" ]; then
        echo "kill test: kept $work"
    else
        rm -rf "$work"
    fi
    exit "$code"
}
trap cleanup EXIT
trap 'echo "kill test: interrupted" >&2; exit 130' INT TERM

fail() {
    failed=1
    echo "FAIL: $*" >&2
    for i in 1 2 3 4; do
        [ -f "$work/log/node$i.log" ] && { echo "--- last lines of node $i ---" >&2; tail -n 6 "$work/log/node$i.log" | cut -c1-400 >&2; }
    done
    exit 1
}

# --- programs ---------------------------------------------------------------
if [ -n "${KILL_TEST_BIN:-}" ]; then
    for p in pactd pactctl pactload; do cp "$KILL_TEST_BIN/$p" "$work/bin/$p" || fail "no $p in $KILL_TEST_BIN"; done
else
    say "building pactd, pactctl and pactload"
    for p in pactd pactctl pactload; do
        (cd "$root" && blood build "pact.$p.main" -o "$work/bin/$p") > "$work/log/build-$p.log" 2>&1 || { cat "$work/log/build-$p.log" >&2; fail "cannot build $p"; }
    done
fi
pactd="$work/bin/pactd"
pactctl="$work/bin/pactctl"
pactload="$work/bin/pactload"

# --- addresses --------------------------------------------------------------
# Below the ports the kernel hands to outgoing connections (from 32768 on
# Linux), or a client's connection could take a port a node is yet to bind.
base=$(( 10000 + (RANDOM % 2000) * 10 ))
peer() { echo "127.0.0.1:$(( base + $1 ))"; }
client() { echo "127.0.0.1:$(( base + 4 + $1 ))"; }
initial="1=$(peer 1)/$(client 1),2=$(peer 2)/$(client 2),3=$(peer 3)/$(client 3)"
all_clients="$(client 1),$(client 2),$(client 3),$(client 4)"
members="1 2 3"

endpoints_of() {
    local list="" i
    for i in "$@"; do list="$list${list:+,}$(client "$i")"; done
    echo "$list"
}

# --- nodes ------------------------------------------------------------------
start_node() {
    local i=$1 how
    if [ "$i" = 4 ]; then
        how="--join 1=$(peer 1),2=$(peer 2),3=$(peer 3) --listen-peer $(peer 4) --listen-client $(client 4)"
    else
        how="--initial-cluster $initial"
    fi
    # shellcheck disable=SC2086
    "$pactd" --id "$i" --data-dir "$work/data/n$i" $how --tick-ms 50 --election-ticks 10 \
        --snapshot-every 2000 --keep-entries 500 --request-timeout-ms 3000 >> "$work/log/node$i.log" 2>&1 &
    pid[$i]=$!
    up[$i]=1
}

# Ends node $1 with signal $2 and collects it. Sets `status`.
end_node() {
    local i=$1 sig=$2
    kill "-$sig" "${pid[$i]}" 2>/dev/null
    wait "${pid[$i]}" 2>/dev/null
    status=$?
    up[$i]=0
}

# Fails if a node that should be running is not.
check_alive() {
    local i
    for i in "${!pid[@]}"; do
        if [ "${up[$i]}" = 1 ] && ! kill -0 "${pid[$i]}" 2>/dev/null; then
            wait "${pid[$i]}" 2>/dev/null
            fail "node $i ended by itself (exit status $?), while $1"
        fi
    done
}

# The members' own status lines, one per endpoint.
status_of() { "$pactctl" --endpoints "$(endpoints_of "$@")" --timeout 3000 status --digest 2>/dev/null; }

field() { sed -n "s/.* $1=\([^ ]*\).*/\1/p"; }

# The leader, if the members named all agree on one; else nothing.
leader_of() {
    local lines n leaders
    lines=$(status_of "$@")
    n=$(echo "$lines" | grep -c " role=")
    [ "$n" = "$#" ] || return 0
    leaders=$(echo "$lines" | field leader | sort -u)
    [ "$(echo "$leaders" | wc -l)" = 1 ] && [ "$leaders" != 0 ] && echo "$leaders"
}

# Waits until the members named answer and agree on a leader. Prints it.
wait_leader() {
    local what=$1 deadline=$(( $(date +%s) + 45 )) lead
    shift
    while :; do
        check_alive "waiting for a leader $what"
        lead=$(leader_of "$@")
        [ -n "$lead" ] && { echo "$lead"; return 0; }
        [ "$(date +%s)" -ge "$deadline" ] && { status_of "$@" >&2; fail "no agreed leader among $* within 45 s $what"; }
        sleep 0.2
    done
}

# Waits until every member named has applied index $1.
wait_applied() {
    local index=$1 deadline=$(( $(date +%s) + 45 )) lines behind
    shift
    while :; do
        check_alive "waiting for index $index"
        lines=$(status_of "$@")
        behind=$(echo "$lines" | field applied | awk -v want="$index" '$1 < want' | wc -l)
        [ "$(echo "$lines" | grep -c " role=")" = "$#" ] && [ "$behind" = 0 ] && return 0
        [ "$(date +%s)" -ge "$deadline" ] && { echo "$lines" >&2; fail "not every member of $* applied index $index within 45 s"; }
        sleep 0.2
    done
}

pause() { sleep "$(awk -v r=$RANDOM -v lo="$1" -v hi="$2" 'BEGIN { printf "%.2f", lo + (hi - lo) * r / 32767 }')"; }

# --- 2. the cluster and the workload ----------------------------------------
say "seed $seed, ports from $base, work directory $work"
for i in 1 2 3; do start_node "$i"; done
lead=$(wait_leader "at the start" 1 2 3) || exit 1
deadline=$(( $(date +%s) + 30 ))
while [ "$("$pactctl" --endpoints "$(endpoints_of 1 2 3)" member list 2>/dev/null | grep -c "client=127")" != 3 ]; do
    [ "$(date +%s)" -ge "$deadline" ] && fail "the member table did not get its client addresses"
    sleep 0.2
done
say "three nodes are up, node $lead leads"

"$pactload" run --endpoints "$all_clients" --history "$work/history.txt" --until-file "$work/stop" \
    --seconds 1200 --clients 5 --timeout-ms 5000 --seed "$seed" > "$work/log/pactload.out" 2> "$work/log/pactload.err" &
load_pid=$!

check_load() {
    kill -0 "$load_pid" 2>/dev/null || { cat "$work/log/pactload.err" >&2; fail "the workload ended by itself"; }
}

# --- 3. SIGKILL rounds ------------------------------------------------------
killed_leaders=0
for round in $(seq 1 "$rounds"); do
    pause 0.5 2.5
    check_alive "the workload ran"
    check_load
    # shellcheck disable=SC2086
    lead=$(wait_leader "before round $round" $members) || exit 1
    if [ $(( round % 2 )) = 1 ]; then
        victim=$lead
        killed_leaders=$(( killed_leaders + 1 ))
    else
        victim=$(echo $members | tr ' ' '\n' | sed -n "$(( RANDOM % 3 + 1 ))p")
        [ "$victim" = "$lead" ] && killed_leaders=$(( killed_leaders + 1 ))
    fi
    end_node "$victim" KILL
    pause 0.2 1.5
    start_node "$victim"
    # shellcheck disable=SC2086
    now=$(wait_leader "after round $round" $members) || exit 1
    say "round $round: SIGKILL of node $victim$([ "$victim" = "$lead" ] && echo ", the leader"); restarted; node $now leads"
done

# --- 4. SIGTERM -------------------------------------------------------------
pause 0.5 1.5
check_load
victim=$(( RANDOM % 3 + 1 ))
end_node "$victim" TERM
[ "$status" = 0 ] || fail "node $victim ended with status $status on SIGTERM, not 0"
grep -q 'msg="stopped: the store is closed"' "$work/log/node$victim.log" || fail "node $victim did not log a clean stop"
pause 0.2 1.0
start_node "$victim"
lead=$(wait_leader "after the SIGTERM round" 1 2 3) || exit 1
say "SIGTERM of node $victim: stopped in order with exit code 0; restarted; node $lead leads"

# --- 5. membership under load -----------------------------------------------
check_load
start_node 4
"$pactctl" --endpoints "$(endpoints_of 1 2 3)" --timeout 20000 member add 4 "$(peer 4)" "$(client 4)" > /dev/null || fail "member add 4 failed"
deadline=$(( $(date +%s) + 45 ))
until "$pactctl" --endpoints "$(endpoints_of 1 2 3)" --timeout 10000 member promote 4 > /dev/null 2> "$work/log/promote.err"; do
    check_alive "the new member caught up"
    [ "$(date +%s)" -ge "$deadline" ] && { cat "$work/log/promote.err" >&2; fail "the learner was not promoted within 45 s"; }
    sleep 0.3
done
# Nothing more is changed before every member has applied the promotion.
mark=$("$pactctl" --endpoints "$(endpoints_of 1 2 3 4)" --timeout 20000 put kill-test/promoted yes | field revision)
[ -n "$mark" ] || fail "no write after the promotion"
wait_applied "$mark" 1 2 3 4
lead=$(wait_leader "with four members" 1 2 3 4) || exit 1
gone=1
[ "$lead" = 1 ] && gone=2
"$pactctl" --endpoints "$(endpoints_of 1 2 3 4)" --timeout 20000 member remove "$gone" > /dev/null || fail "member remove $gone failed"
members=$(echo "1 2 3 4" | tr ' ' '\n' | grep -v "^$gone\$" | tr '\n' ' ')
# The removed node is stopped only once the others have applied a write
# that came after its removal: until then they may still need it.
# shellcheck disable=SC2086
mark=$("$pactctl" --endpoints "$(endpoints_of $members)" --timeout 20000 put kill-test/removed yes | field revision)
[ -n "$mark" ] || fail "no write after the removal"
# shellcheck disable=SC2086
wait_applied "$mark" $members
end_node "$gone" TERM
[ "$status" = 0 ] || fail "the removed node $gone ended with status $status on SIGTERM, not 0"
# shellcheck disable=SC2086
lead=$(wait_leader "after the removal" $members) || exit 1
say "membership under load: node 4 added and promoted, node $gone removed and stopped; members $members, node $lead leads"

# --- 6. all at once ---------------------------------------------------------
pause 0.5 1.5
check_load
# (The braces keep the shell's own "Killed" notes out of the output.)
{
    for i in $members; do kill -KILL "${pid[$i]}"; done
    for i in $members; do wait "${pid[$i]}"; up[$i]=0; done
} 2>/dev/null
if [ "$plant" = lose-disk ]; then
    lost=$(echo $members | cut -d' ' -f1,2)
    for i in $lost; do rm -rf "$work/data/n$i"; done
    say "PLANTED: nodes $lost lost their data directories"
elif [ -n "$plant" ]; then
    fail "unknown KILL_TEST_PLANT=$plant"
fi
pause 0.2 1.0
for i in $members; do start_node "$i"; done
# shellcheck disable=SC2086
lead=$(wait_leader "after all members were killed" $members) || exit 1
say "all three members killed at once and restarted; node $lead leads"

# --- 7. the end -------------------------------------------------------------
pause 1.0 2.0
check_alive "the workload ran its last seconds"
check_load
touch "$work/stop"
wait "$load_pid"
load_status=$?
load_pid=""
[ "$load_status" = 0 ] || { cat "$work/log/pactload.err" >&2; fail "the workload ended with status $load_status"; }
say "workload: $(cat "$work/log/pactload.out")"

# The members hold the same state.
deadline=$(( $(date +%s) + 45 ))
while :; do
    # shellcheck disable=SC2086
    lines=$(status_of $members)
    if [ "$(echo "$lines" | grep -c " role=")" = 3 ] && [ "$(echo "$lines" | field applied | sort -u | wc -l)" = 1 ] \
        && [ "$(echo "$lines" | field digest | sort -u | wc -l)" = 1 ] && [ "$(echo "$lines" | field leader | sort -u | wc -l)" = 1 ]; then
        break
    fi
    [ "$(date +%s)" -ge "$deadline" ] && { echo "$lines" >&2; fail "the members did not reach the same state within 45 s"; }
    sleep 0.3
done
say "the members agree: applied=$(echo "$lines" | field applied | sort -u) digest=$(echo "$lines" | field digest | sort -u) keys=$(echo "$lines" | field keys | sort -u)"

# The history.
"$pactload" check "$work/history.txt" > "$work/log/check.txt" 2>&1
check_status=$?
say "$(head -n 1 "$work/log/check.txt" | cut -c1-300)"
[ "$check_status" = 0 ] || fail "the history is not linearizable (pactload check: exit $check_status; the whole verdict is in $work/log/check.txt)"

# Nobody ended by itself, everybody stops in order, and nobody complained.
check_alive "the test ended"
for i in $members; do
    end_node "$i" TERM
    [ "$status" = 0 ] || fail "node $i ended with status $status at the end, not 0"
done
if grep -h "level=error" "$work"/log/node*.log > "$work/log/errors.txt"; then
    head -n 5 "$work/log/errors.txt" | cut -c1-400 >&2
    fail "a node logged an error"
fi
unknown=$(sed -n 's/.*unknown_writes=\([0-9]*\).*/\1/p' "$work/log/pactload.out")
say "PASS: $rounds SIGKILL rounds ($killed_leaders of them the leader), SIGTERM, membership change, all killed at once; unknown outcomes: ${unknown:-?}; $(( $(date +%s) - started )) s"
exit 0
