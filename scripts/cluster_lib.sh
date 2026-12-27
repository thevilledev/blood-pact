# Helpers for the scripts that run a cluster of real processes on localhost:
# scripts/kill_test.sh and interop/mixed.sh. Sourced, not run.
#
# The script that sources this provides:
#   pactctl        path of the pactctl program
#   client I       function: the client address of node I
#   fail TEXT      function: reports the failure and exits
#   pid, up        associative arrays: process id by node, and whether the
#                  node is meant to be running
#   started        the time the script started, in seconds
# and RANDOM seeded as it likes.

say() { echo "[$(( $(date +%s) - started ))s] $*"; }

endpoints_of() {
    local list="" i
    for i in "$@"; do list="$list${list:+,}$(client "$i")"; done
    echo "$list"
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

# Waits until the members named answer, name one leader and have applied
# the same index. Leaves their status lines in `lines`. Returns 0 if they
# then hold the same state (one digest), 1 if they do not: at the same
# index, that is final. Fails if they do not get that far within 45 s.
wait_same_state() {
    local deadline=$(( $(date +%s) + 45 ))
    while :; do
        lines=$(status_of "$@")
        if [ "$(echo "$lines" | grep -c " role=")" = "$#" ] && [ "$(echo "$lines" | field applied | sort -u | wc -l)" = 1 ] \
            && [ "$(echo "$lines" | field leader | sort -u | wc -l)" = 1 ] && [ "$(echo "$lines" | field leader | sort -u)" != 0 ]; then
            # Asked again: the same index twice means nothing is on its way.
            local again
            again=$(status_of "$@")
            if [ "$(echo "$again" | field applied | sort -u)" = "$(echo "$lines" | field applied | sort -u)" ]; then
                lines=$again
                [ "$(echo "$lines" | field digest | sort -u | wc -l)" = 1 ]
                return
            fi
        fi
        [ "$(date +%s)" -ge "$deadline" ] && { echo "$lines" >&2; fail "the members $* did not reach the same applied index and leader within 45 s"; }
        sleep 0.3
    done
}

pause() { sleep "$(awk -v r=$RANDOM -v lo="$1" -v hi="$2" 'BEGIN { printf "%.2f", lo + (hi - lo) * r / 32767 }')"; }
