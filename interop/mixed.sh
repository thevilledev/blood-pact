#!/usr/bin/env bash
# Mixed clusters: pactd (Blood) and gopactd (Go, on etcd-io/raft v3.7.0) as
# members of one cluster, as real processes on localhost, with a workload
# through the real client (pactload) and pactctl for everything an operator
# does. See docs/interop.md.
#
# usage: interop/mixed.sh [NAME...]      all scenarios, or the ones named
#
# Scenarios, each with its own cluster and its own workload:
#   blood-leader  one pactd and two gopactd; the Blood node leads
#   go-leader     one gopactd and two pactd; the Go node leads
#   transfer      two of each; the leadership is moved back and forth under
#                 load, between the implementations and within them
#   membership    three pactd are replaced one by one by three gopactd (each
#                 added as a learner, promoted, an old member removed), and
#                 these again by three pactd
#   snapshot      a Go member is stopped until a Blood leader has compacted
#                 its log past it, and a Blood member under a Go leader: each
#                 must be caught up by a snapshot. Then a new member of each
#                 kind joins by a snapshot from a leader of the other kind
#   kill          two of each; SIGKILL of leaders and of random nodes of both
#                 kinds, then of all nodes at once
# What must hold at the end of every scenario:
#   - the members agree on a leader, have applied the same index and hold
#     the same state (the digest of `pactctl status --digest`);
#   - where a Blood follower and a Go follower are left, a Go client asks
#     both the same 29 questions over the client API and gets the same
#     answers, refusals and redirects (interop/go/cmd/apicompare);
#   - the history the workload recorded is linearizable (pactload check);
#   - every node that was stopped with SIGTERM exited with 0, no process
#     ended unless this script ended it, and no node logged an error or
#     wrote anything that is not a log line.
# Wherever the cluster is mixed in the middle of a scenario, the workload is
# held for a moment (SIGSTOP) and the digests are compared there too.
#
# Environment:
#   MIXED_SEED=N          the random choices (default: from the clock)
#   MIXED_KEEP=1          keep the temporary directory also on success
#   MIXED_BIN=DIR         use pactd, pactctl, pactload and gopactd in DIR
#                         instead of building them
#   MIXED_SABOTAGE=state  to see the checks fail: every Go node runs a state
#                         machine with one rule changed (gopactd --sabotage)
#
# On failure the logs stay; their place is printed. Exit: 0 pass, 1 fail.
set -u

all_scenarios="blood-leader go-leader transfer membership snapshot kill"
scenarios=""
for a in "$@"; do
    case " $all_scenarios " in
        *" $a "*) scenarios="$scenarios $a" ;;
        *) echo "usage: interop/mixed.sh [NAME...]   names: $all_scenarios" >&2; exit 2 ;;
    esac
done
[ -n "$scenarios" ] || scenarios=$all_scenarios

root=$(cd "$(dirname "$0")/.." && pwd)
PATH="$HOME/.blood/bin:$PATH"
export PATH

seed="${MIXED_SEED:-$(( $(date +%s) % 100000 ))}"
RANDOM=$seed
sabotage="${MIXED_SABOTAGE:-}"
case "$sabotage" in ''|state) ;; *) echo "mixed: unknown MIXED_SABOTAGE=$sabotage" >&2; exit 2 ;; esac

work=$(mktemp -d "${TMPDIR:-/tmp}/pact-mixed.XXXXXX")
mkdir -p "$work/bin" "$work/log"
started=$(date +%s)

# Per scenario: process ids by node, whether each is meant to be running,
# its implementation (blood or go) and how it was told to start.
declare -A pid up kind how
load_pid=""
failed=0
name=""
dir="$work"
results=()

# say, end_node, check_alive, status_of, field, leader_of, wait_leader,
# wait_applied, wait_same_state, pause and endpoints_of.
# shellcheck source=scripts/cluster_lib.sh
. "$root/scripts/cluster_lib.sh"

cleanup() {
    local code=$?
    trap - EXIT INT TERM
    [ -n "$load_pid" ] && kill -KILL "$load_pid" 2>/dev/null
    for i in "${!pid[@]}"; do
        [ -n "${pid[$i]}" ] && kill -KILL "${pid[$i]}" 2>/dev/null
    done
    wait 2>/dev/null
    if [ "$code" -ne 0 ] || [ "$failed" -ne 0 ]; then
        echo "mixed: FAILED${name:+ in scenario $name} (seed $seed). Logs, data and the history are in $work" >&2
        [ "$code" -eq 0 ] && code=1
    elif [ -n "${MIXED_KEEP:-}" ]; then
        echo "mixed: kept $work"
    else
        rm -rf "$work"
    fi
    exit "$code"
}
trap cleanup EXIT
trap 'echo "mixed: interrupted" >&2; exit 130' INT TERM

fail() {
    failed=1
    echo "FAIL${name:+ ($name)}: $*" >&2
    for i in "${!pid[@]}"; do
        [ -f "$dir/node$i.log" ] && { echo "--- last lines of node $i (${kind[$i]}) ---" >&2; tail -n 5 "$dir/node$i.log" | cut -c1-400 >&2; }
    done
    exit 1
}

# --- programs ---------------------------------------------------------------
if [ -n "${MIXED_BIN:-}" ]; then
    for p in pactd pactctl pactload gopactd apicompare; do cp "$MIXED_BIN/$p" "$work/bin/$p" || fail "no $p in $MIXED_BIN"; done
else
    say "building pactd, pactctl, pactload, gopactd and apicompare"
    for p in pactd pactctl pactload; do
        (cd "$root" && blood build "pact.$p.main" -o "$work/bin/$p") > "$work/log/build-$p.log" 2>&1 || { cat "$work/log/build-$p.log" >&2; fail "cannot build $p"; }
    done
    for p in gopactd apicompare; do
        (cd "$root/interop/go" && go build -o "$work/bin/$p" "./cmd/$p") > "$work/log/build-$p.log" 2>&1 || { cat "$work/log/build-$p.log" >&2; fail "cannot build $p"; }
    done
fi
pactd="$work/bin/pactd"
gopactd="$work/bin/gopactd"
pactctl="$work/bin/pactctl"
pactload="$work/bin/pactload"
apicompare="$work/bin/apicompare"

# --- addresses --------------------------------------------------------------
# Below the ports the kernel hands to outgoing connections (from 32768 on
# Linux), and from 20000 on: scripts/kill_test.sh stays below that. Every
# scenario has a block of twenty of its own: node I has port I for its
# peers and port 10 + I for its clients.
base0=$(( 20000 + (RANDOM % 490) * 20 ))
base=$base0
peer() { echo "127.0.0.1:$(( base + $1 ))"; }
client() { echo "127.0.0.1:$(( base + 10 + $1 ))"; }

# The same settings for both implementations.
node_options="--tick-ms 50 --election-ticks 10 --snapshot-every 2000 --keep-entries 500 --request-timeout-ms 3000"

# --- nodes ------------------------------------------------------------------
start_node() {
    local i=$1 bin=$pactd extra=""
    if [ "${kind[$i]}" = go ]; then
        bin=$gopactd
        [ -n "$sabotage" ] && extra="--sabotage $sabotage"
    fi
    # shellcheck disable=SC2086
    "$bin" --id "$i" --data-dir "$dir/data/n$i" ${how[$i]} $node_options $extra >> "$dir/node$i.log" 2>&1 &
    pid[$i]=$!
    up[$i]=1
}

# Stops node $1 in order: it must exit with 0 and say that it stopped.
stop_node() {
    local i=$1
    end_node "$i" TERM
    [ "$status" = 0 ] || fail "node $i (${kind[$i]}) ended with status $status on SIGTERM, not 0"
    tail -n 3 "$dir/node$i.log" | grep -q 'msg="stopped: the store is closed"' || fail "node $i (${kind[$i]}) did not log a clean stop"
    clean_stops=$(( clean_stops + 1 ))
}

ctl() { "$pactctl" --endpoints "$(endpoints_of $members)" "$@"; }

# One number of a node's own status, by its JSON name.
number_of() { "$pactctl" --endpoints "$(client "$1")" --timeout 3000 --json status 2>/dev/null | sed -n "s/.*\"$2\":\([0-9]*\).*/\1/p"; }

# Members of one implementation, or of both.
members_of() {
    local out="" m
    for m in $members; do
        [ "$1" = any ] || [ "${kind[$m]}" = "$1" ] && out="$out $m"
    done
    echo $out
}

kinds_text() {
    local out="" m
    for m in $members; do out="$out${out:+ }$m:${kind[$m]}"; done
    echo "$out"
}

# One of the words given, by the seeded dice.
pick() { local n=$#; shift $(( RANDOM % n )); echo "$1"; }

# Starts a scenario: a new cluster of the implementations given, node 1
# first, in a directory and on ports of its own. Waits until it has a
# leader and the member table has every client address.
begin() {
    name=$1
    shift
    local k=0 s i n=$#
    for s in $all_scenarios; do [ "$s" = "$name" ] && break; k=$(( k + 1 )); done
    base=$(( base0 + 20 * k ))
    dir="$work/$name"
    mkdir -p "$dir/data"
    pid=(); up=(); kind=(); how=()
    members=""
    clean_stops=0; kills=0; quiet_checks=0
    installs_blood_to_go=0; installs_go_to_blood=0; installs_same=0
    scenario_started=$(date +%s)
    local initial=""
    for i in $(seq 1 "$n"); do initial="$initial${initial:+,}$i=$(peer "$i")/$(client "$i")"; done
    i=0
    for s in "$@"; do
        i=$(( i + 1 ))
        kind[$i]=$s
        how[$i]="--initial-cluster $initial"
        members="$members${members:+ }$i"
        start_node "$i"
    done
    local lead deadline
    # shellcheck disable=SC2086
    lead=$(wait_leader "at the start" $members) || exit 1
    deadline=$(( $(date +%s) + 30 ))
    while [ "$(ctl member list 2>/dev/null | grep -c "client=127")" != "$n" ]; do
        [ "$(date +%s)" -ge "$deadline" ] && fail "the member table did not get its client addresses"
        sleep 0.2
    done
    say "$name: seed $seed, ports from $base; nodes $(kinds_text); node $lead (${kind[$lead]}) leads"
}

# The workload, through the members whose ids are given (some of them may
# not exist yet, or no more).
start_load() {
    "$pactload" run --endpoints "$(endpoints_of "$@")" --history "$dir/history.txt" --until-file "$dir/stop" \
        --seconds 1200 --clients 5 --timeout-ms 5000 --seed "$seed" > "$dir/pactload.out" 2> "$dir/pactload.err" &
    load_pid=$!
}

check_load() {
    kill -0 "$load_pid" 2>/dev/null || { cat "$dir/pactload.err" >&2; fail "the workload ended by itself"; }
}

# Lets the workload run for the seconds given, and sees that all are alive.
run_for() {
    sleep "$1"
    check_alive "the workload ran"
    check_load
}

# The leader the members agree on.
leader() {
    # shellcheck disable=SC2086
    wait_leader "$1" $members
}

# Moves the leadership to node $1. Under load a transfer can time out at
# the old leader (the target must have caught up within an election
# timeout); it is asked again then.
transfer_to() {
    local to=$1 lead try
    for try in 1 2 3 4 5 6; do
        lead=$(leader "before a transfer") || exit 1
        [ "$lead" = "$to" ] && return 0
        ctl --timeout 10000 transfer-leader "$to" > /dev/null 2> "$dir/transfer.err"
        sleep 0.2
    done
    cat "$dir/transfer.err" >&2
    fail "the leadership did not move to node $to (${kind[$to]}) in six attempts"
}

# Holds the workload, waits until the members have applied the same index,
# and compares their states. For a point where the cluster is mixed.
quiet_check() {
    kill -STOP "$load_pid"
    # shellcheck disable=SC2086
    if ! wait_same_state $members; then
        kill -CONT "$load_pid"
        echo "$lines" >&2
        fail "$1: the members have applied the same index and hold different states"
    fi
    kill -CONT "$load_pid"
    quiet_checks=$(( quiet_checks + 1 ))
    say "$name: $1: nodes $(kinds_text) agree at applied=$(echo "$lines" | field applied | sort -u) digest=$(echo "$lines" | field digest | sort -u)"
}

# A write through the cluster; every member named must apply it.
mark() {
    local what=$1 at
    shift
    at=$(ctl --timeout 20000 put "mixed/$what" yes | field revision)
    [ -n "$at" ] || fail "no write $what"
    wait_applied "$at" "$@"
}

# Notes that node $1 was caught up by a snapshot: its counter of installed
# snapshots must be above zero within 45 s. The leader then says from which
# implementation the snapshot came.
expect_install() {
    local i=$1 what=$2 deadline=$(( $(date +%s) + 45 )) n lead
    while :; do
        check_alive "waiting for node $i to install a snapshot"
        n=$(number_of "$i" installs)
        [ -n "$n" ] && [ "$n" -ge 1 ] && break
        [ "$(date +%s)" -ge "$deadline" ] && fail "node $i (${kind[$i]}) $what, and installed no snapshot within 45 s (installs=${n:-?})"
        sleep 0.2
    done
    grep -q "snapshot" "$dir/node$i.log" || fail "node $i counts an installed snapshot and its log says nothing of one"
    lead=$(leader "after a snapshot") || exit 1
    case "${kind[$lead]}-${kind[$i]}" in
        blood-go) installs_blood_to_go=$(( installs_blood_to_go + 1 )) ;;
        go-blood) installs_go_to_blood=$(( installs_go_to_blood + 1 )) ;;
        *) installs_same=$(( installs_same + 1 )) ;;
    esac
    say "$name: node $i (${kind[$i]}) $what: caught up by a snapshot from node $lead (${kind[$lead]})"
}

# Adds node $1 of implementation $2: started with --join, added as a
# learner, promoted once it has caught up. Nothing more is changed before
# every member has applied the promotion.
add_member() {
    local i=$1 list="" m deadline
    kind[$i]=$2
    for m in $members; do list="$list${list:+,}$m=$(peer "$m")"; done
    how[$i]="--join $list --listen-peer $(peer "$i") --listen-client $(client "$i")"
    start_node "$i"
    ctl --timeout 20000 member add "$i" "$(peer "$i")" "$(client "$i")" > /dev/null 2> "$dir/add.err" || { cat "$dir/add.err" >&2; fail "member add $i failed"; }
    deadline=$(( $(date +%s) + 45 ))
    until ctl --timeout 10000 member promote "$i" > /dev/null 2> "$dir/promote.err"; do
        check_alive "the new member $i caught up"
        [ "$(date +%s)" -ge "$deadline" ] && { cat "$dir/promote.err" >&2; fail "the learner $i (${kind[$i]}) was not promoted within 45 s"; }
        sleep 0.3
    done
    members="$members $i"
    # shellcheck disable=SC2086
    mark "promoted-$i" $members
}

# Removes member $1 and stops it. If it leads, the leadership goes to node
# $2 first. The removed node is stopped only once the others have applied a
# write that came after its removal: until then they may still need it.
remove_member() {
    local gone=$1 heir=$2 lead m rest=""
    lead=$(leader "before the removal of $gone") || exit 1
    [ "$lead" = "$gone" ] && transfer_to "$heir"
    ctl --timeout 20000 member remove "$gone" > /dev/null 2> "$dir/remove.err" || { cat "$dir/remove.err" >&2; fail "member remove $gone failed"; }
    for m in $members; do [ "$m" = "$gone" ] || rest="$rest${rest:+ }$m"; done
    members=$rest
    # shellcheck disable=SC2086
    mark "removed-$gone" $members
    stop_node "$gone"
}

# Ends a scenario: stops the workload and checks everything that must hold.
finish() {
    local load_status check_status wrong="" i out leaders lead numbers
    check_alive "the workload ran its last seconds"
    check_load
    touch "$dir/stop"
    wait "$load_pid"
    load_status=$?
    load_pid=""
    [ "$load_status" = 0 ] || { cat "$dir/pactload.err" >&2; fail "the workload ended with status $load_status"; }
    out=$(cat "$dir/pactload.out")
    # shellcheck disable=SC2086
    mark compare $members

    # The members hold the same state.
    # shellcheck disable=SC2086
    if wait_same_state $members; then
        say "$name: the members agree: nodes $(kinds_text) applied=$(echo "$lines" | field applied | sort -u) digest=$(echo "$lines" | field digest | sort -u) keys=$(echo "$lines" | field keys | sort -u)"
    else
        echo "$lines" | cut -c1-80,200- >&2
        wrong="the members have applied the same index and hold different states"
    fi
    lead=$(echo "$lines" | field leader | sort -u)

    # The history.
    "$pactload" check "$dir/history.txt" > "$dir/check.txt" 2>&1
    check_status=$?
    say "$name: $(head -n 1 "$dir/check.txt" | cut -c1-300)"
    [ "$check_status" = 0 ] || wrong="$wrong${wrong:+; }the history is not linearizable (pactload check: exit $check_status; the whole verdict is in $dir/check.txt)"
    [ -z "$wrong" ] || fail "$wrong"

    # A Blood follower and a Go follower, asked the same over the client
    # API by a Go client, give the same answers.
    local b="" g=""
    for i in $members; do
        [ "$i" = "$lead" ] && continue
        if [ "${kind[$i]}" = go ]; then g=$i; else b=$i; fi
    done
    if [ -n "$b" ] && [ -n "$g" ]; then
        "$apicompare" --blood "$(client "$b")" --go "$(client "$g")" --key mixed/compare > "$dir/apicompare.txt" 2>&1 \
            || { cut -c1-600 "$dir/apicompare.txt" >&2; fail "nodes $b (blood) and $g (go) answer the client API differently"; }
        say "$name: $(tail -n 1 "$dir/apicompare.txt")"
    fi

    # Nobody ended by itself, everybody stops in order, and nobody complained.
    check_alive "the scenario ended"
    for i in $members; do stop_node "$i"; done
    if grep -h "level=error" "$dir"/node*.log > "$dir/errors.txt"; then
        head -n 5 "$dir/errors.txt" | cut -c1-400 >&2
        fail "a node logged an error"
    fi
    if grep -hv "^ts=" "$dir"/node*.log > "$dir/noise.txt"; then
        head -n 5 "$dir/noise.txt" | cut -c1-400 >&2
        fail "a node wrote something that is not a log line"
    fi
    leaders=$(cat "$dir"/node*.log | grep -c "became leader at term")
    numbers="operations=$(echo " $out" | field operations) acked_writes=$(echo " $out" | field acked_writes) unknown=$(echo " $out" | field unknown_writes) retried=$(echo " $out" | field retries_after_maybe)"
    numbers="$numbers leader_changes=$(( leaders - 1 )) snapshots_blood_to_go=$installs_blood_to_go snapshots_go_to_blood=$installs_go_to_blood kills=$kills"
    numbers="$numbers digest_checks=$(( quiet_checks + 1 )) clean_stops=$clean_stops seconds=$(( $(date +%s) - scenario_started ))"
    results+=("$(printf '%-12s %s' "$name" "$numbers")")
    say "$name: PASS: $numbers; node $lead (${kind[$lead]}) led at the end"
    name=""
}

# --- 1 and 2. one implementation leads, the other follows ---------------------
# $1: the scenario's name; $2: the leader's implementation; $3: the other.
scenario_leader() {
    local leg t0 t1 lead ok=0
    begin "$1" "$2" "$3" "$3"
    transfer_to 1
    start_load 1 2 3
    # A leg counts if node 1 led it from its first moment to its last.
    for leg in 1 2 3; do
        t0=$(number_of 1 term)
        run_for 6
        lead=$(leader "after a leg of the workload") || exit 1
        t1=$(number_of 1 term)
        if [ "$lead" = 1 ] && [ -n "$t0" ] && [ "$t0" = "$t1" ]; then ok=1; break; fi
        say "$name: the leadership moved during leg $leg (term $t0 to $t1, node $lead leads); once more"
        transfer_to 1
    done
    [ "$ok" = 1 ] || fail "node 1 ($2) did not lead a whole leg of the workload in three"
    say "$name: node 1 ($2) led nodes 2 and 3 ($3) for 6 s of the workload in term $t1"
    finish
}

# --- 3. the leadership moves back and forth ---------------------------------
scenario_transfer() {
    local n lead to other moves_bg=0 moves_gb=0 moves_same=0
    begin transfer blood go blood go
    start_load 1 2 3 4
    run_for 2
    for n in 1 2 3 4 5 6 7 8; do
        lead=$(leader "before transfer $n") || exit 1
        if [ $(( n % 2 )) = 1 ]; then
            # To the other implementation.
            other=go
            [ "${kind[$lead]}" = go ] && other=blood
            # shellcheck disable=SC2046
            to=$(pick $(members_of "$other"))
        else
            # To any other member.
            # shellcheck disable=SC2046
            to=$(pick $(echo $members | tr ' ' '\n' | grep -v "^$lead\$"))
        fi
        transfer_to "$to"
        case "${kind[$lead]}-${kind[$to]}" in
            blood-go) moves_bg=$(( moves_bg + 1 )) ;;
            go-blood) moves_gb=$(( moves_gb + 1 )) ;;
            *) moves_same=$(( moves_same + 1 )) ;;
        esac
        say "$name: transfer $n: from node $lead (${kind[$lead]}) to node $to (${kind[$to]})"
        pause 0.8 2.0
        check_alive "the workload ran"
        check_load
        [ $(( n % 4 )) = 0 ] && quiet_check "after transfer $n"
    done
    say "$name: 8 transfers under load: $moves_bg from Blood to Go, $moves_gb from Go to Blood, $moves_same within one implementation"
    finish
}

# --- 4. membership: every node replaced, and back -----------------------------
scenario_membership() {
    local new old
    begin membership blood blood blood
    start_load 1 2 3 4 5 6 7 8 9
    run_for 2
    # Go nodes 4, 5 and 6 take the places of the Blood nodes 1, 2 and 3.
    for new in 4 5 6; do
        old=$(( new - 3 ))
        add_member "$new" go
        run_for 1
        remove_member "$old" "$new"
        run_for 1
        say "$name: node $new (go) added as a learner and promoted, node $old (blood) removed and stopped; members $(kinds_text)"
        [ "$new" = 6 ] || quiet_check "after node $new replaced node $old"
    done
    [ -z "$(members_of blood)" ] || fail "a Blood node is still a member: $(kinds_text)"
    say "$name: the cluster is all Go: $(kinds_text)"
    # And Blood nodes 7, 8 and 9 those of the Go nodes: the first of them
    # is added to a cluster that a Go node leads.
    for new in 7 8 9; do
        old=$(( new - 3 ))
        add_member "$new" blood
        run_for 1
        remove_member "$old" "$new"
        run_for 1
        say "$name: node $new (blood) added as a learner and promoted, node $old (go) removed and stopped; members $(kinds_text)"
        [ "$new" = 9 ] || quiet_check "after node $new replaced node $old"
    done
    [ -z "$(members_of go)" ] || fail "a Go node is still a member: $(kinds_text)"
    finish
}

# --- 5. snapshots in both directions ------------------------------------------
# Stops node $1 until a leader of implementation $2 has compacted its log
# past what the node has; then the node can only be caught up by a snapshot.
fall_behind() {
    local i=$1 from=$2 lead last first deadline
    lead=$(leader "before node $i is stopped") || exit 1
    if [ "${kind[$lead]}" != "$from" ] || [ "$lead" = "$i" ]; then
        # shellcheck disable=SC2046
        transfer_to "$(pick $(members_of "$from" | tr ' ' '\n' | grep -v "^$i\$"))"
    fi
    last=$(number_of "$i" last_index)
    stop_node "$i"
    deadline=$(( $(date +%s) + 60 ))
    while :; do
        check_alive "node $i was down"
        check_load
        lead=$(leader_of $(echo $members | tr ' ' '\n' | grep -v "^$i\$"))
        first=""
        [ -n "$lead" ] && first=$(number_of "$lead" first_index)
        [ -n "$first" ] && [ "$first" -gt $(( last + 1 )) ] && [ "${kind[$lead]}" = "$from" ] && break
        if [ -n "$lead" ] && [ "${kind[$lead]}" != "$from" ]; then
            # shellcheck disable=SC2046
            ctl --timeout 10000 transfer-leader "$(pick $(members_of "$from" | tr ' ' '\n' | grep -v "^$i\$"))" > /dev/null 2>&1
        fi
        [ "$(date +%s)" -ge "$deadline" ] && fail "no $from leader compacted its log past index $last within 60 s (first_index=${first:-?})"
        sleep 0.3
    done
    say "$name: node $i (${kind[$i]}) was stopped at index $last; node $lead (${kind[$lead]}) leads and its log now starts at $first"
    start_node "$i"
    expect_install "$i" "came back behind the leader's log"
    # shellcheck disable=SC2086
    mark "back-$i" $members
}

# A new member of implementation $2 joins as node $1 under a leader of the
# other implementation, whose log no longer starts at the beginning.
join_by_snapshot() {
    local i=$1 from=go first lead
    [ "$2" = go ] && from=blood
    # shellcheck disable=SC2046
    lead=$(pick $(members_of "$from"))
    transfer_to "$lead"
    first=$(number_of "$lead" first_index)
    [ -n "$first" ] && [ "$first" -gt 1 ] || fail "the leader's log still starts at ${first:-?}: a new member would not need a snapshot"
    add_member "$i" "$2"
    expect_install "$i" "joined a cluster whose log starts at $first"
}

scenario_snapshot() {
    begin snapshot blood go blood
    start_load 1 2 3 4 5
    run_for 2
    fall_behind 2 blood
    quiet_check "after the Go node was caught up by a Blood leader"
    fall_behind 3 go
    quiet_check "after a Blood node was caught up by the Go leader"
    join_by_snapshot 4 blood
    join_by_snapshot 5 go
    run_for 1
    [ "$installs_blood_to_go" -ge 2 ] && [ "$installs_go_to_blood" -ge 2 ] \
        || fail "snapshots installed: $installs_blood_to_go from Blood to Go and $installs_go_to_blood from Go to Blood; two of each were to be seen"
    finish
}

# --- 6. kills -------------------------------------------------------------------
scenario_kill() {
    local round lead victim now killed_leaders=0 killed_blood=0 killed_go=0 want i
    begin kill blood go blood go
    start_load 1 2 3 4
    for round in 1 2 3 4 5 6; do
        pause 0.5 2.0
        check_alive "the workload ran"
        check_load
        case $round in
            1|3|5)
                # The leader: a Go one in round 1, a Blood one in round 3.
                want=any
                [ "$round" = 1 ] && want=go
                [ "$round" = 3 ] && want=blood
                lead=$(leader "before round $round") || exit 1
                if [ "$want" != any ] && [ "${kind[$lead]}" != "$want" ]; then
                    # shellcheck disable=SC2046
                    transfer_to "$(pick $(members_of "$want"))"
                    lead=$(leader "before round $round") || exit 1
                fi
                victim=$lead ;;
            2) victim=$(pick $(members_of go)) ;;
            4) victim=$(pick $(members_of blood)) ;;
            *) victim=$(pick $members) ;;
        esac
        lead=$(leader "before round $round") || exit 1
        end_node "$victim" KILL
        kills=$(( kills + 1 ))
        [ "$victim" = "$lead" ] && killed_leaders=$(( killed_leaders + 1 ))
        if [ "${kind[$victim]}" = go ]; then killed_go=$(( killed_go + 1 )); else killed_blood=$(( killed_blood + 1 )); fi
        pause 0.2 1.5
        start_node "$victim"
        now=$(leader "after round $round") || exit 1
        say "$name: round $round: SIGKILL of node $victim (${kind[$victim]})$([ "$victim" = "$lead" ] && echo ", the leader"); restarted; node $now (${kind[$now]}) leads"
    done
    quiet_check "after the rounds"
    pause 0.5 1.5
    check_load
    # (The braces keep the shell's own "Killed" notes out of the output.)
    {
        for i in $members; do kill -KILL "${pid[$i]}"; done
        for i in $members; do wait "${pid[$i]}"; up[$i]=0; done
    } 2>/dev/null
    kills=$(( kills + 4 ))
    pause 0.2 1.0
    for i in $members; do start_node "$i"; done
    now=$(leader "after all members were killed") || exit 1
    say "$name: all four members killed at once and restarted; node $now (${kind[$now]}) leads"
    run_for 2
    say "$name: $kills kills: $killed_go of a Go node and $killed_blood of a Blood node one at a time ($killed_leaders of them the leader), then all four at once"
    finish
}

# --- the run ----------------------------------------------------------------
# (In braces, so that the shell has read all of it before it starts: the
# script can then be edited while it runs.)
{
say "seed $seed, work directory $work${sabotage:+, SABOTAGE: $sabotage}"
for s in $scenarios; do
    case $s in
        blood-leader) scenario_leader blood-leader blood go ;;
        go-leader) scenario_leader go-leader go blood ;;
        transfer) scenario_transfer ;;
        membership) scenario_membership ;;
        snapshot) scenario_snapshot ;;
        kill) scenario_kill ;;
    esac
done
echo "mixed: PASS (seed $seed, $(( $(date +%s) - started )) s)"
for r in "${results[@]}"; do echo "  $r"; done
exit 0
}
