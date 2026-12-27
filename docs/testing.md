# Testing Blood Pact

Install Blood 0.0.25 with its
[official installer](https://github.com/anomalyco/blood/blob/v0.0.25/tools/install/install.sh)
and put `~/.blood/bin` on `PATH`. Then, from the repository root:

```sh
blood test --skip-tag slow       # all tests but the large model-checking runs
blood test --release --tag slow  # those (about 9 GB of memory all at once)
blood check && blood lint        # type and lint checks
scripts/mutants.sh               # 18 bugs planted in the core, each must be caught
blood test pkg/pact/testkit/ --seeds 0:256   # the cluster simulation, 256 seeds
scripts/planted.sh               # bugs planted under the simulation (see node.md)
scripts/planted_kv.sh            # bugs planted in the key-value server (see kv.md)
scripts/kill_test.sh 5           # three pactd processes, killed under load (about half a minute)
```

Run the process tests and Blood tests one at a time. They use overlapping loopback ports.

What the model checking proves, and at which bounds, is in
[verification.md](verification.md) and
[verification-confchange.md](verification-confchange.md).

## Go interoperability

The Go harness needs Go 1.26 or newer:

```sh
(cd interop/go && go test ./...)
```

The differential test needs both. It generates random interaction scripts, runs
them through the real etcd-io/raft, replays them through the Blood core and
compares the output byte for byte:

```sh
./interop/diff.sh 10000
```

The mixed-cluster test needs both as well. It runs `pactd` and `gopactd` (a Go
node on the unmodified etcd-io/raft) as members of one cluster, in six
scenarios with a workload, and requires the same state on every member and a
linearizable history ([interop.md](interop.md)):

```sh
./interop/mixed.sh               # all scenarios; ./interop/mixed.sh kill for one
./interop/transport.sh           # the two transports alone
```
