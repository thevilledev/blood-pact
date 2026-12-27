# Blood Pact

A Raft consensus implementation in [Blood](https://github.com/anomalyco/blood),
ported from [etcd-io/raft](https://github.com/etcd-io/raft) v3.7.0 and built to
be interoperable with it: the same `raftpb` messages on the wire and the same
behaviour, so Blood and Go nodes can sit in one cluster.

> **Status: feature complete, not released.** Every part in the table below is
> built and its gate holds in CI, except the release: it asks for 7 clean fuzz
> runs and 2 exist, and the fuzz workflow runs once a week, so `v0.1.0` is not
> tagged. One row of the compatibility ledger
> ([docs/compat.md](docs/compat.md)) is still unproven: behaviour on a real
> disk under a real power cut, which is covered only in simulation.

## Limits you should know first

- **Blood is pre-alpha** (the workspace pins toolchain `0.0.24`; Blood makes no
  backward-compatibility promise before 1.0). Toolchain upgrades are deliberate.
- **Blood's TLS is unaudited** and its own docs say not to use it in
  production. Until that changes, run Blood Pact on a trusted network or inside
  a tunnel.
- Compatibility is with the etcd **raft library**, not the etcd server: there
  is no `rafthttp` transport and no etcd v3 client API.
- `pactd` has **no TLS, no authentication and no authorisation**, keeps its
  state in memory beside the log (256 MiB of keys and values at most), and
  has no tool yet to restore a backup or to recover from a lost majority
  ([docs/operations.md](docs/operations.md), "Limits").

## Parts and gates

Each part had to pass its gate before the next was started.

| Part | Gate | State |
|---|---|---|
| Bootstrap and spikes | CI green on the skeleton; spike results in `docs/design.md` | done |
| Wire format and primitives | etcd's 13 quorum and confchange data files pass byte for byte; Go vectors round-trip | done |
| Consensus core | etcd's 28 interaction files pass byte for byte; 10,000 random scripts match the Go oracle | done |
| Model checking | models and refinement proved; every planted mutant caught | done |
| Durable store | power-cut sweep passes on every write edge | done |
| Transport and node runtime | simulated-cluster seed sweep passes with every reach site hit | done: the node driver and the simulated cluster ([docs/node.md](docs/node.md)), the transport ([docs/net.md](docs/net.md)), the node runtime ([docs/runtime.md](docs/runtime.md)) |
| `pactd` and `pactctl` | linearizability across the sweep; real-process kill test | done: a replicated key-value server with linearizable operations and exactly-once writes, its client, and the evidence ([docs/kv.md](docs/kv.md)); how to run it is in [docs/operations.md](docs/operations.md) |
| Interoperability | mixed Blood/Go cluster scenarios pass in CI | done: `gopactd`, a Go node on the unmodified etcd-io/raft v3.7.0, is a member of `pactd` clusters in six scenarios with real processes; the members end in the same state and the client histories are linearizable ([docs/interop.md](docs/interop.md)). The `mixed` job runs them on every push |
| Hardening and release | 7 clean fuzz runs, then `v0.1.0` | in progress: 2 clean runs so far. The fuzz workflow (`.github/workflows/fuzz.yml`: 100,000 differential scripts, 20,000 simulated clusters, 2,000 seeds of the runtime's scenarios and 20,000 key-value histories, all on seeds no earlier run used) runs once a week, to keep the cost down, so the gate of seven is weeks away |

## Layout

```
pkg/pact/          the consensus core (no capabilities, no I/O)
pkg/pact/pb/       raftpb wire codecs
pkg/pact/testkit/  port of etcd's interaction test environment
pkg/pact/model/    message-level Raft model; the core is proved to refine it
pkg/pact/confmodel/ model of membership change
pkg/pact/store/    durable Storage on Blood's kv
pkg/pact/net/      transport: Raft messages over gRPC, and an in-process twin
proto/             the transport's protocol and the client API (scripts/gen_proto.sh generates from them)
pkg/pact/node/     the node driver: a RawNode on the store with a state machine
pkg/pact/runtime/  the node runtime: one event loop per node between driver and transport
pkg/pact/testkit/cluster/ seeded simulation of a cluster: nemesis, checkers, sweeps
pkg/pact/kv/       the key-value server's parts: state machine, client API, client, node assembly
pkg/pact/kv/check/ client histories and the black-box linearizability check
apps/pactd/        the server: one process per node
apps/pactctl/      the command-line client and admin tool
tools/pactload/    a workload that records what its clients saw, and checks the record
scripts/kill_test.sh  a real cluster of processes, killed under load; the history must be linearizable
scripts/planted_kv.sh plants bugs in the server; the linearizability sweep must fail
scripts/mutants.sh plants bugs in the core; the proofs must fail
scripts/planted.sh plants bugs in the driver, the store and the core; the sweeps must fail
scripts/planted_runtime.sh plants bugs in the runtime; its tests must fail
tools/replay/      replays interaction scripts through the core
tools/protogen/    runs Blood's proto.gen for scripts/gen_proto.sh
testdata/etcd/     etcd's data-driven test files, unmodified (see PROVENANCE.md)
testdata/oracle/   200 random scripts with etcd's recorded output
interop/go/        Go harness built on the real etcd raft: wire vectors (raftpb, transport, KV API, state machine), script oracle
interop/go/cmd/gopactd  a Go node of a pactd cluster, for testing mixed clusters (interop/go/gopact, interop/go/kvsm)
interop/diff.sh    differential test against etcd-io/raft
interop/mixed.sh   mixed clusters of pactd and gopactd as real processes, six scenarios
interop/transport.sh  Blood's transport against grpc-go, without Raft
scripts/cluster_lib.sh  what the kill test and interop/mixed.sh share
docs/              design notes, verification results and the compatibility ledger
```

## Building and testing

Install Blood 0.0.24 with its
[official installer](https://github.com/anomalyco/blood/blob/v0.0.24/tools/install/install.sh)
and put `~/.blood/bin` on `PATH`. Then, from the repository root:

```sh
blood test --skip-tag slow       # all tests but the large model-checking runs
blood test --release --tag slow  # those (about 9 GB of memory all at once)
blood check && blood lint        # finish gate
scripts/mutants.sh               # 18 bugs planted in the core, each must be caught
blood test pkg/pact/testkit/ --seeds 0:256   # the cluster simulation, 256 seeds
scripts/planted.sh               # bugs planted under the simulation (docs/node.md)
scripts/planted_kv.sh            # bugs planted in the key-value server (docs/kv.md)
scripts/kill_test.sh 5           # three pactd processes, killed under load (about half a minute)
```

## Quick start

A three-node cluster on one machine ([docs/operations.md](docs/operations.md)
is the runbook; there is no TLS and no authentication, so keep it on
loopback or a trusted network):

```sh
blood build pact.pactd.main -o bin/pactd
blood build pact.pactctl.main -o bin/pactctl
C='1=127.0.0.1:2381/127.0.0.1:2391,2=127.0.0.1:2382/127.0.0.1:2392,3=127.0.0.1:2383/127.0.0.1:2393'
mkdir -p /tmp/pact
for i in 1 2 3; do bin/pactd --id $i --data-dir /tmp/pact/n$i --initial-cluster "$C" 2> /tmp/pact/n$i.log & done
export PACTCTL_ENDPOINTS=127.0.0.1:2391,127.0.0.1:2392,127.0.0.1:2393
bin/pactctl status
bin/pactctl put greeting hello
bin/pactctl get greeting
bin/pactctl cas greeting hi --value hello
bin/pactctl range --prefix g
bin/pactctl member list
```

Reads are linearizable by default and writes are carried out exactly once,
also when the client has to retry across a leader change; what a caller can
conclude from each outcome is in [docs/kv.md](docs/kv.md).

What the model checking proves, and at which bounds, is in
[docs/verification.md](docs/verification.md) and
[docs/verification-confchange.md](docs/verification-confchange.md).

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
linearizable history ([docs/interop.md](docs/interop.md)):

```sh
./interop/mixed.sh               # all scenarios; ./interop/mixed.sh kill for one
./interop/transport.sh           # the two transports alone
```

## Licence

Apache-2.0. The core and the test data derive from etcd-io/raft; see `NOTICE`.
