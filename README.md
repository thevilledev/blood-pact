# Blood Pact

A Raft consensus implementation in [Blood](https://github.com/anomalyco/blood),
ported from [etcd-io/raft](https://github.com/etcd-io/raft) v3.7.0 and built to
be interoperable with it: the same `raftpb` messages on the wire and the same
behaviour, so Blood and Go nodes can sit in one cluster.

> **Status: under construction.** See the milestone table below for what exists
> and what has been proven. Nothing here is released.

## Limits you should know first

- **Blood is pre-alpha** (the workspace pins toolchain `0.0.24`; Blood makes no
  backward-compatibility promise before 1.0). Toolchain upgrades are deliberate.
- **Blood's TLS is unaudited** and its own docs say not to use it in
  production. Until that changes, run Blood Pact on a trusted network or inside
  a tunnel.
- Compatibility is with the etcd **raft library**, not the etcd server: there
  is no `rafthttp` transport and no etcd v3 client API.

## Milestones

| | Milestone | Gate | State |
|---|---|---|---|
| M0 | Bootstrap and spikes | CI green on the skeleton; spike results in `docs/design.md` | in progress |
| M1 | Wire format and primitives | etcd's 13 quorum and confchange data files pass byte for byte; Go vectors round-trip | in progress |
| M2 | Consensus core | etcd's 28 interaction files pass byte for byte; 10,000 random scripts match the Go oracle | not started |
| M3 | Model checking | models and refinement proved; every planted mutant caught | not started |
| M4 | Durable store | power-cut sweep passes on every write edge | not started |
| M5 | Transport and node runtime | simulated-cluster seed sweep passes with every reach site hit | not started |
| M6 | `pactd` and `pactctl` | linearizability across the sweep; real-process kill test | not started |
| M7 | Interoperability | mixed Blood/Go cluster scenarios pass in CI | not started |
| M8 | Hardening and release | 7 clean nightly fuzz runs, then `v0.1.0` | not started |

## Layout

```
pkg/pact/          the consensus core (no capabilities, no I/O)
pkg/pact/pb/       raftpb wire codecs
testdata/etcd/     etcd's data-driven test files, unmodified (see PROVENANCE.md)
interop/go/        Go harness built on the real etcd raft
docs/              design notes, compatibility matrix, verification, operations
```

## Building and testing

Install Blood 0.0.24 with its
[official installer](https://github.com/anomalyco/blood/blob/v0.0.24/tools/install/install.sh)
and put `~/.blood/bin` on `PATH`. Then, from the repository root:

```sh
blood test                 # all tests
blood check && blood lint  # finish gate
```

The Go harness needs Go 1.23 or newer:

```sh
(cd interop/go && go test ./...)
```

## Licence

Apache-2.0. The core and the test data derive from etcd-io/raft; see `NOTICE`.
