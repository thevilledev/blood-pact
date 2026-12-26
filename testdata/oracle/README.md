# Oracle corpus

200 randomly generated interaction scripts, each with the output real
[etcd-io/raft](https://github.com/etcd-io/raft) v3.7.0 gives for it. The Blood
port replays the same commands and must reproduce the recorded output byte for
byte, as it does for etcd's own files in `testdata/etcd/interaction/`.

Do not edit these files. They are generated:

```sh
cd interop/go
go run ./cmd/oracle -seed 0 -n 200 -fill -out ../../testdata/oracle     # write
go run ./cmd/oracle -seed 0 -n 200 -fill -check ../../testdata/oracle   # compare, exit 1 on a difference
go test ./oracle -run TestCorpusIsCurrent                               # the same check, as a test
```

## What is in a file

`oracle_<seed>.txt` is a [datadriven](https://github.com/cockroachdb/datadriven)
file in the format of etcd's interaction tests: a command line, optional
input lines, `----`, the expected output, a blank line. Output that contains a
blank line sits between doubled `----` separators.

The commands are those of etcd's `rafttest.InteractionEnv`. The script for a
seed comes from `oracle.Generate(seed)`; the outputs come from `oracle.Run`,
which feeds the script through a fresh `InteractionEnv` the way etcd's
`interaction_test.go` does and writes what `go test -rewrite` would write.
Running datadriven itself over these files finds no difference
(`TestDatadrivenAcceptsCorpus`).

The corpus is the first 200 seeds, counting from 0, whose script runs to the
end. A seed is skipped when its script makes etcd raft panic, since there is
then no output to record; `cmd/oracle` prints the skipped seeds and why. At
the time of writing none of the seeds 0..199 is skipped, so the files are
exactly `oracle_0.txt` to `oracle_199.txt`.

## Why the output is reproducible

etcd raft is deterministic except for two things, and the generator keeps
both out of the files.

- **The randomized election timeout** is drawn from `crypto/rand` whenever a
  node resets. It is only read while ticking, so every `tick-election` and
  `tick-heartbeat` is preceded by `set-randomized-election-timeout` for the
  same node. A replay has to honour that command; it then never needs a
  random number.
- **One warning is printed in protobuf text format** (`... attempted to
  restore snapshot but it is not in the ConfState voters:1 learners:2 ...`).
  protobuf-go varies the whitespace of that format from one build of a
  program to the next. When a command would print this line, the generator
  wraps it in `log-level error` and a `log-level` back to what it was, so the
  refusal happens but the line is not recorded. `oracle.Run` refuses to return
  a file that contains it.

`go test ./...` in `interop/go` checks both: every script is run several
times and must give the same file, also from two binaries that differ in the
protobuf whitespace.

## More scripts

`interop/diff.sh N` writes N files for seeds outside this corpus into
`testdata/oracle-gen/` (not checked in). `go run ./cmd/oracle -seed S -n N
-stats` prints how often each command and each notable event (leader elected,
joint configuration entered and left, snapshot sent, leadership transferred,
message dropped, ...) occurs over a range of seeds, and what the interaction
env cannot reach at all (ReadIndex among others).
