#!/bin/sh
# Differential test of the Blood port against etcd-io/raft.
#
# usage: interop/diff.sh N [FIRST_SEED]
#
# Writes the files for the N seeds FIRST_SEED..FIRST_SEED+N-1 into
# testdata/oracle-gen/ (not checked in; emptied first), replays each through
# the Blood port and compares the output byte for byte. Prints a summary
# line; exits 1 if any output differs. Each file is a random interaction script with the output real
# etcd-io/raft v3.7.0 gives for it; see testdata/oracle/README.md. Seeds whose
# script makes etcd raft panic have no file.
#
# FIRST_SEED defaults to 1000000. Pass another to try scripts nobody has run
# yet. The seeds of the checked-in corpus (testdata/oracle/) are refused, so
# the two never overlap.
set -eu

n=${1:?usage: interop/diff.sh N [FIRST_SEED]}
first=${2:-1000000}
root=$(cd "$(dirname "$0")/.." && pwd)
out=$root/testdata/oracle-gen

# The checked-in corpus starts at seed 0; stay above its highest seed.
committed=$(ls "$root/testdata/oracle" | sed -n 's/^oracle_\([0-9][0-9]*\)\.txt$/\1/p' | sort -n | tail -n 1)
if [ -n "$committed" ] && [ "$first" -le "$committed" ]; then
	echo "diff.sh: FIRST_SEED must be above $committed, the last seed of testdata/oracle" >&2
	exit 2
fi

mkdir -p "$out"
rm -f "$out"/oracle_*.txt
(cd "$root/interop/go" && go run ./cmd/oracle -seed "$first" -n "$n" -out "$out") >&2

# Replay every file through the Blood port. The replay tool prints the first
# differences on stderr and a summary line on stdout, and exits 1 if any
# output differs.
(cd "$out" && ls | grep '^oracle_[0-9]*\.txt$' > index.txt)
bin=$out/replay
(cd "$root" && blood build pact.replay.main -o "$bin") >&2
"$bin" --list "$out/index.txt"
