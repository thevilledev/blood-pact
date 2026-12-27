#!/bin/sh
# The mutation gate for the real core: plants one bug at a time in pkg/pact
# and requires a refinement test of pkg/pact/model to fail.
#
# usage: scripts/mutants.sh [--list] [--no-baseline] [NAME...]
#
# Each mutant is one sed expression on one core file. For each, the script
# checks that the expression changed the file, runs the refinement tests
# named beside it, and restores the file, also when interrupted. It prints
# one line per mutant:
#
#   KILLED    the tests failed, as they must
#   SURVIVED  the tests passed with the bug in place
#   KNOWN     the refinement tests passed, the mutant is listed as one these
#             bounds cannot catch (docs/verification.md says why), and the
#             tests ported from etcd fail with it in place
#   BROKEN    the mutant did not apply or did not compile: fix the table
#
# The exit status is 0 only if every mutant is KILLED or KNOWN, so no mutant
# gets past every gate. A mutant
# listed as a known survivor that is killed after all counts as a failure,
# so that the list stays true.
set -u

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
PATH="$HOME/.blood/bin:$PATH"
export PATH

list=0
baseline=1
only=""
for arg in "$@"; do
    case "$arg" in
        --list) list=1 ;;
        --no-baseline) baseline=0 ;;
        -*) echo "usage: scripts/mutants.sh [--list] [--no-baseline] [NAME...]" >&2; exit 2 ;;
        *) only="$only $arg " ;;
    esac
done

work=$(mktemp -d "${TMPDIR:-/tmp}/pact-mutants.XXXXXX")
mutated=""

child=""

# Puts the file being mutated back.
restore() {
    if [ -n "$mutated" ] && [ -f "$work/original" ]; then
        cp "$work/original" "$mutated"
        mutated=""
    fi
}
# Stops a test run in progress, restores, and removes the scratch directory.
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

killed=0
known=0
bad=0
total=0

# run_tests FILTER: runs the refinement tests whose name contains FILTER,
# leaving the output in $work/out. Slow tests are left out.
run_tests() {
    # In the background, so that a signal reaches this script's trap at once
    # instead of after the tests end.
    blood test pkg/pact/model/ --skip-tag slow -k "$1" --show-output >"$work/out" 2>&1 &
    child=$!
    wait "$child"
    status=$?
    child=""
    return "$status"
}

# run_suite: the tests ported from etcd that cover what the model leaves
# out (the tracker's unit tests and the interaction files), into $work/out.
run_suite() {
    blood test pkg/pact/tracker/ pkg/pact/testkit/interaction_tests.blood >"$work/out" 2>&1 &
    child=$!
    wait "$child"
    status=$?
    child=""
    return "$status"
}

# The number after KEY= on the runner's summary line, or nothing.
summary() {
    sed -n "s/.*listed=[0-9]* .*$1=\([0-9]*\).*/\1/p" "$work/out" | tail -n 1
}

# mutant NAME EXPECT FILE SED FILTER WHAT
#   EXPECT  kill, or known for a mutant these bounds are known not to catch
#   FILE    the core file, relative to the repository root
#   SED     the sed expression that plants the bug
#   FILTER  the refinement tests to run: a substring of their names
#   WHAT    the bug, in words
mutant() {
    name=$1 expect=$2 file=$3 expr=$4 filter=$5 what=$6
    if [ -n "$only" ]; then
        case "$only" in *" $name "*) ;; *) return 0 ;; esac
    fi
    if [ "$list" = 1 ]; then
        printf '%-28s %-5s %s: %s\n' "$name" "$expect" "$file" "$what"
        return 0
    fi
    total=$((total + 1))
    if [ ! -f "$file" ]; then
        printf 'BROKEN    %-28s %s does not exist\n' "$name" "$file"
        bad=$((bad + 1))
        return 0
    fi
    cp "$file" "$work/original"
    mutated=$file
    sed "$expr" "$work/original" >"$file"
    if cmp -s "$work/original" "$file"; then
        restore
        printf 'BROKEN    %-28s the expression changed nothing in %s\n' "$name" "$file"
        bad=$((bad + 1))
        return 0
    fi
    changed=$(diff "$work/original" "$file" | grep -c '^>')
    run_tests "$filter"
    status=$?
    restore
    failed=$(summary failed)
    refused=$(summary refused)
    executed=$(summary executed)
    if [ -z "$failed" ] || [ "${refused:-0}" != 0 ] || [ "${executed:-0}" = 0 ]; then
        printf 'BROKEN    %-28s did not build or ran no test (see below)\n' "$name"
        sed 's/^/    | /' "$work/out" | tail -n 15
        bad=$((bad + 1))
    elif [ "$failed" != 0 ]; then
        # Which test failed, and the first line of what the refinement said.
        by=$(sed -n 's/^pact\.model\.\(refine[^(]*\) (depth.*/\1/p' "$work/out" | while read -r t; do
                 if grep -A1 -F "pact.model.$t (depth" "$work/out" | grep -q -E '^ +(fail|crash)'; then printf '%s; ' "$t"; fi
             done)
        why=$(grep -m 1 -E 'VIOLATED|blood failure|fatal|crash' "$work/out" | sed 's/^ *//' | cut -c 1-160)
        if [ "$expect" = known ]; then
            printf 'KILLED    %-28s but listed as a known survivor: update the table | %s\n' "$name" "$why"
            bad=$((bad + 1))
        else
            printf 'KILLED    %-28s %s (%s line) | by %s| %s\n' "$name" "$what" "$changed" "$by" "$why"
            killed=$((killed + 1))
        fi
    elif [ "$status" = 0 ]; then
        if [ "$expect" = known ]; then
            # Out of the model's reach. It must still not get past etcd's
            # own tests: plant it again and run those.
            cp "$file" "$work/original"
            mutated=$file
            sed "$expr" "$work/original" >"$file"
            run_suite
            status=$?
            restore
            failed=$(summary failed)
            if [ -n "$failed" ] && [ "$failed" != 0 ] && [ "$(summary refused)" = 0 ]; then
                printf 'KNOWN     %-28s %s | survives refinement, as listed; killed by %s of etcd'"'"'s tests\n' "$name" "$what" "$failed"
                known=$((known + 1))
            else
                printf 'SURVIVED  %-28s %s | passes refinement and etcd'"'"'s tests (status %s)\n' "$name" "$what" "$status"
                bad=$((bad + 1))
            fi
        else
            printf 'SURVIVED  %-28s %s | %s tests passed\n' "$name" "$what" "$executed"
            bad=$((bad + 1))
        fi
    else
        printf 'BROKEN    %-28s the test run failed without a failed test (status %s)\n' "$name" "$status"
        sed 's/^/    | /' "$work/out" | tail -n 15
        bad=$((bad + 1))
    fi
}

if [ "$list" = 0 ] && [ "$baseline" = 1 ]; then
    # Without a mutant every refinement test must pass, or a kill means
    # nothing.
    run_tests "refine"
    if [ $? != 0 ]; then
        echo "the refinement tests fail without any mutant:" >&2
        tail -n 20 "$work/out" >&2
        exit 1
    fi
    echo "baseline: $(summary passed) refinement tests pass without a mutant"
fi

raft=pkg/pact/raft.blood
log=pkg/pact/log.blood
progress=pkg/pact/tracker/progress.blood
tracker=pkg/pact/tracker/tracker.blood
majority=pkg/pact/quorum/majority.blood

one="refine: one timeout"
two="refine: two timeouts"
entry="refine: one entry per append"
lossy="refine: one election, a message lost"
same="refine: two elections, node 1 twice"

# Elections.
mutant double-vote kill $raft \
    's/let can_vote = r.vote == m.from() ||/let can_vote = true || r.vote == m.from() ||/' \
    "$two" "a node votes again in a term it has voted in"
mutant vote-without-log-check kill $raft \
    's/if can_vote && r.raft_log.is_up_to_date(cand_last_id) {/if can_vote \&\& (true || r.raft_log.is_up_to_date(cand_last_id)) {/' \
    "$two" "a vote is granted to a candidate whose log is behind"
mutant up-to-date-strict kill $log \
    's/their.term == our.term && their.index >= our.index/their.term == our.term \&\& their.index > our.index/' \
    "$one" "a log of the same length does not count as up to date"
mutant vote-not-recorded kill $raft \
    's/^\( *\)r.vote = m.from()$/\1r.vote = NONE/' \
    "$one" "a node forgets whom it voted for"
mutant election-quorum kill $majority \
    's/let q = n \/ 2 + 1$/let q = n \/ 2/' \
    "$one" "one vote of three wins an election"
mutant stale-term-processed kill $raft \
    's/} else if m.term() < r.term {/} else if false \&\& m.term() < r.term {/' \
    "$two" "a message of an earlier term is acted on"
mutant first-vote-overwritten known $tracker \
    's/if !p.votes.contains(id) { p.votes.insert(id, v) }/p.votes.insert(id, v)/' \
    "refine" "a voter's later answer replaces its first"

# Replication.
mutant no-truncate kill $log \
    's/if !l.match_term(id) {/if id.index > l.last_index() {/' \
    "$two" "a follower keeps its own entries where the leader's conflict"
mutant probe-not-paused kill $progress \
    's/if entries > 0 { pr.msg_app_flow_paused = true }/if entries > 0 { pr.msg_app_flow_paused = false }/' \
    "$one" "a probing leader does not wait for the answer"
mutant ack-not-recorded kill $progress \
    's/pr.next = std.num.max(pr.next, n + 1)/pr.next = pr.next/' \
    "$one" "an acknowledgement does not move the next index"
mutant stale-reject-accepted kill $progress \
    's/if rejected <= pr.matched { return false }/if rejected < pr.matched { return false }/' \
    "$entry" "a replicating leader acts on a rejection of what already matched"
mutant reject-hint-term kill $log \
    's/\.Ok(our_term) => if our_term <= term { return (i, our_term) },/.Ok(our_term) => if our_term < term { return (i, our_term) },/' \
    "$same" "a rejection's hint skips entries of the leader's own term"
mutant reply-below-commit kill $raft \
    '/^pub fn Raft.handle_append_entries/,/^}/s/kind: .Some(.MsgAppResp), index: .Some(r.raft_log.committed) })/kind: .Some(.MsgAppResp), index: .Some(a.prev.index) })/' \
    "$lossy" "an append below the commit index is acknowledged at its own index"
mutant recent-active-not-set known $raft \
    '/follower gets at most one append per heartbeat interval/{n;s/recent_active = true/recent_active = false/;}' \
    "refine" "the leader does not note that a follower answered (check-quorum bookkeeping)"

# Commit.
mutant commit-quorum kill $majority \
    's/srt\[n - (n \/ 2 + 1)\]/srt[n - (n \/ 2)]/' \
    "$one" "the leader commits what it alone holds"
mutant commit-earlier-term kill $log \
    's/if at.term != 0 && at.index > l.committed && l.match_term(at) {/if at.term != 0 \&\& at.index > l.committed {/' \
    "$entry" "the leader commits an entry of an earlier term by counting (Figure 8)"
mutant commit-not-capped kill $log \
    's/l.commit_to(std.num.min(committed, lastnewi))/l.commit_to(committed)/' \
    "$entry" "a follower commits past the entries an append carried"
mutant commit-not-sent kill $progress \
    's/index > pr.sent_commit && pr.sent_commit < pr.next.wrapping_sub(1)/index > pr.sent_commit \&\& pr.sent_commit > pr.next.wrapping_sub(1)/' \
    "$one" "the leader does not tell a follower of a new commit index"

if [ "$list" = 1 ]; then exit 0; fi

echo "mutants: $total run, $killed killed, $known known survivors, $bad not as required"
if [ "$bad" != 0 ] || [ "$total" = 0 ]; then exit 1; fi
exit 0
