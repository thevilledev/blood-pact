#!/bin/sh
# Planted bugs for the cluster simulation: plants one bug at a time in the
# node driver, the store or the core, runs the default sweep of
# pkg/pact/testkit/cluster (256 seeds), and reports in how many seeds the
# sweep caught it and by which checker. The file is restored after each
# bug, also when interrupted.
#
# usage: scripts/planted.sh [--list] [NAME...]
#
# One line per bug:
#
#   CAUGHT    N of 256 seeds failed, with the checkers that fired; or, if
#             the default sweep passed, N seeds of the large sweep (16384
#             seeds, release build); or the sweep ended in a trap, the core
#             asserting one of its own invariants, and 32 seeds are then
#             run one by one to count
#   MISSED    both sweeps passed with the bug in place
#   BROKEN    the bug did not apply or did not compile: fix the table
#
# The exit status is 0 only if every bug run was CAUGHT. docs/node.md
# records the last full run. Needs python3 for the exact-text replacement.
set -u

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
PATH="$HOME/.blood/bin:$PATH"
export PATH

list=0
only=""
for arg in "$@"; do
    case "$arg" in
        --list) list=1 ;;
        -*) echo "usage: scripts/planted.sh [--list] [NAME...]" >&2; exit 2 ;;
        *) only="$only $arg " ;;
    esac
done

work=$(mktemp -d "${TMPDIR:-/tmp}/pact-planted.XXXXXX")
mutated=""
child=""

restore() {
    if [ -n "$mutated" ] && [ -f "$work/original" ]; then
        cp "$work/original" "$mutated"
        mutated=""
    fi
}
cleanup() {
    if [ -n "$child" ]; then
        kill "$child" 2>/dev/null
        wait "$child" 2>/dev/null
        child=""
    fi
    restore
    rm -rf "$work"
}
trap cleanup EXIT
trap 'cleanup; trap - EXIT; exit 130' INT TERM HUP

caught=0
bad=0
total=0

# bug NAME FILE WHAT, with the text to find on fd 3 and its replacement on
# fd 4. The text must occur exactly once.
bug() {
    name=$1 file=$2 what=$3
    cat <&3 >"$work/old"
    cat <&4 >"$work/new"
    if [ -n "$only" ]; then
        case "$only" in *" $name "*) ;; *) return 0 ;; esac
    fi
    if [ "$list" = 1 ]; then
        printf '%-22s %s: %s\n' "$name" "$file" "$what"
        return 0
    fi
    total=$((total + 1))
    cp "$file" "$work/original"
    mutated=$file
    if ! python3 - "$file" "$work/old" "$work/new" <<'PY'
import sys
path, old, new = sys.argv[1:4]
text = open(path).read()
old = open(old).read().rstrip("\n")
new = open(new).read().rstrip("\n")
if text.count(old) != 1:
    sys.exit(1)
open(path, "w").write(text.replace(old, new))
PY
    then
        printf 'BROKEN    %-22s the text to replace is not there exactly once\n' "$name"
        bad=$((bad + 1))
        restore
        return 0
    fi
    # The driver's own tests first: how many of them the bug fails.
    blood test pkg/pact/node/ >"$work/unit" 2>&1 &
    child=$!
    wait "$child"
    child=""
    unit=$(sed -n 's/.*listed=[0-9]* .* failed=\([0-9]*\).*/\1/p' "$work/unit" | tail -n 1)
    blood test pkg/pact/testkit/cluster/ -k "the default sweep" --show-output >"$work/out" 2>&1 &
    child=$!
    wait "$child"
    status=$?
    child=""
    restore
    printf '          %-22s fails %s of the tests in pkg/pact/node\n' "$name" "${unit:-?}"
    failed=$(sed -n 's/^\([0-9]*\) of \([0-9]*\) seeds failed.*/\1 of \2/p' "$work/out" | head -n 1)
    if [ "$status" = 0 ]; then
        # Not in 256 seeds. Ask the large sweep, in a release build.
        python3 - "$file" "$work/old" "$work/new" <<'PY'
import sys
path, old, new = sys.argv[1:4]
text = open(path).read()
open(path, "w").write(text.replace(open(old).read().rstrip("\n"), open(new).read().rstrip("\n")))
PY
        mutated=$file
        blood test --release --tag slow pkg/pact/testkit/cluster/ --show-output >"$work/out" 2>&1 &
        child=$!
        wait "$child"
        status=$?
        child=""
        restore
        failed=$(sed -n 's/^\([0-9]*\) of \([0-9]*\) seeds failed.*/\1 of \2/p' "$work/out" | head -n 1)
        if [ "$status" = 0 ] || [ -z "$failed" ]; then
            if grep -q 'blood trap' "$work/out"; then
                printf 'CAUGHT    %-22s not by the default sweep; the large sweep ended in a trap\n' "$name"
                caught=$((caught + 1))
            else
                printf 'MISSED    %-22s the default and the large sweep passed: %s\n' "$name" "$what"
                bad=$((bad + 1))
            fi
        else
            first=$(sed -n 's/^  \(seed [0-9]*, step [0-9]*: .*\)/\1/p' "$work/out" | head -n 1 | cut -c1-200)
            printf 'CAUGHT    %-22s not by the default sweep; by %s seeds of the large one\n          first: %s\n' "$name" "$failed" "$first"
            caught=$((caught + 1))
        fi
    elif [ -z "$failed" ] && grep -q 'blood trap' "$work/out"; then
        # The core asserted one of its own invariants (etcd would panic),
        # which ends the whole sweep. Count over single seeds instead.
        where=$(grep -m 1 '#1 ' "$work/out" | sed 's/.*#1 \([^ ]*\).*/\1/' | sed 's/_[0-9a-f]\{20,\}$//')
        cp "$work/original" "$work/keep"
        python3 - "$file" "$work/old" "$work/new" <<'PY'
import sys
path, old, new = sys.argv[1:4]
text = open(path).read()
open(path, "w").write(text.replace(open(old).read().rstrip("\n"), open(new).read().rstrip("\n")))
PY
        mutated=$file
        hit=0
        seed=0
        while [ "$seed" -lt 32 ]; do
            if ! blood test pkg/pact/testkit/cluster/ -k "cluster: one run per seed" --seed "$seed" >"$work/one" 2>&1; then hit=$((hit + 1)); fi
            seed=$((seed + 1))
        done
        restore
        printf 'CAUGHT    %-22s %s of 32 seeds sampled one by one; the sweep ended in a trap in %s\n' "$name" "$hit" "$where"
        caught=$((caught + 1))
    elif [ -z "$failed" ]; then
        printf 'BROKEN    %-22s the sweep did not run:\n' "$name"
        grep -m 5 -E 'refused|rejected|error' "$work/out" | sed 's/^/    /'
        bad=$((bad + 1))
    else
        # The checkers that fired, with how many seeds each.
        by=$(grep '^  seed [0-9]*, step [0-9]*: ' "$work/out" | sort -u |
            sed 's/^  seed [0-9]*, step [0-9]*: \([a-z ]*\): .*/\1/' | sort | uniq -c | sort -rn |
            awk '{ n = $1; $1 = ""; sub(/^ /, ""); printf "%s%s %d", sep, $0, n; sep = ", " }')
        first=$(sed -n 's/^  \(seed [0-9]*, step [0-9]*: .*\)/\1/p' "$work/out" | head -n 1 | cut -c1-200)
        printf 'CAUGHT    %-22s %s seeds (%s)\n          first: %s\n' "$name" "$failed" "$by" "$first"
        caught=$((caught + 1))
    fi
}

bug send-before-persist pkg/pact/node/node.blood \
    "the driver hands out a Ready's messages before its hard state and entries are saved" 3<<'OLD' 4<<'NEW'
        // 1. Persist.
OLD
        for m in rd.messages { out.messages.push(m.clone()) }
        // 1. Persist.
NEW

bug unsynced-write pkg/pact/store/store.blood \
    "the store writes its batches without syncing them" 3<<'OLD' 4<<'NEW'
    try { st.db.write_batch_with(batch, kv.Durability.Stable)? } catch {
OLD
    try { st.db.write_batch_with(batch, kv.Durability.Async)? } catch {
NEW

bug skip-reapply pkg/pact/node/node.blood \
    "a restarted node takes everything up to its commit index for applied" 3<<'OLD' 4<<'NEW'
    let applied = snap.index()
    let applied_term = snap.term()
    if applied > 0 {
        if !sm.restore(applied, applied_term, snap.data()) { fail Error.Stopped(Failure { phase: .Restore, cause: .BadSnapshot }) }
    }
OLD
    let applied = snap.index()
    let applied_term = snap.term()
    if applied > 0 {
        if !sm.restore(applied, applied_term, snap.data()) { fail Error.Stopped(Failure { phase: .Restore, cause: .BadSnapshot }) }
    }
    if log.hard_state().commit() > applied {
        applied = log.hard_state().commit()
        applied_term = (try log.term(applied)).ok() ?? applied_term
    }
NEW

bug hup-unapplied pkg/pact/raft.blood \
    "the core lets a node campaign with committed, unapplied conf changes" 3<<'OLD' 4<<'NEW'
    if r.has_unapplied_conf_changes() {
OLD
    if r.has_unapplied_conf_changes() && r.id == 0 {
NEW

bug read-not-waited pkg/pact/node/node.blood \
    "the driver hands a read out before the node has applied up to its index" 3<<'OLD' 4<<'NEW'
        if r.index <= n.applied {
OLD
        if r.index <= n.applied || r.index > 0 {
NEW

bug lost-as-applied pkg/pact/node/node.blood \
    "the driver reports a proposal applied when another entry took its index" 3<<'OLD' 4<<'NEW'
        } else if p.term == term {
OLD
        } else if p.term <= term {
NEW

bug stale-snapshot pkg/pact/node/node.blood \
    "the driver sends the stored snapshot, which may not name the receiver (found by seed 10)" 3<<'OLD' 4<<'NEW'
            if m.kind() is .MsgSnap { out.messages.push(fresh_snapshot(n, m)) } else { out.messages.push(m.clone()) }
OLD
            out.messages.push(m.clone())
NEW

bug removed-leader-reads pkg/pact/node/node.blood \
    "a removed leader serves reads: upstream's singleton shortcut (found by seed 2007 of the large sweep)" 3<<'OLD' 4<<'NEW'
    if n.is_removed() { fail Error.Dropped }
OLD
NEW

bug vote-any-log pkg/pact/raft.blood \
    "the core grants a vote without comparing logs" 3<<'OLD' 4<<'NEW'
    if can_vote && r.raft_log.is_up_to_date(cand_last_id) {
OLD
    if can_vote && (r.raft_log.is_up_to_date(cand_last_id) || r.id != 0) {
NEW

bug commit-old-term pkg/pact/log.blood \
    "the core commits an entry of an earlier term by counting replicas" 3<<'OLD' 4<<'NEW'
    if at.term != 0 && at.index > l.committed && l.match_term(at) {
OLD
    if at.term != 0 && at.index > l.committed && at.index <= l.last_index() {
NEW

if [ "$list" = 1 ]; then exit 0; fi
echo "$caught of $total planted bugs caught"
[ "$bad" = 0 ]
