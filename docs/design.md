# Design

Blood Pact is a port of [etcd-io/raft](https://github.com/etcd-io/raft) v3.7.0
(commit `b867cf13f6bc0dae21204302df97bc2355c3af55`) to Blood (toolchain 0.0.28 now; written and measured on 0.0.24). This file
records the decisions the code depends on, the results of the first spikes, and
every place the port departs from the original plan or from the Go source.

## Decisions

| Area | Decision |
|---|---|
| Core | Port of etcd's `RawNode`: pure `step` / `tick` / `ready` / `advance`. `pkg/pact` and `pkg/pact/pb` declare `caps: []`. |
| Wire | Hand-written proto2 codecs on `pkg/proto`'s `Writer` and `Reader`, with protoc-gen-go presence semantics (see below). |
| Entry size | `size()` returns exactly what Go's `proto.Size` returns, because etcd's flow control counts those bytes. |
| Randomness | A seeded generator in `Config`. No global randomness. |
| Time | `tick()` only. |
| Transport | gRPC (`pkg/grpc`) with opaque `bytes` payloads and a separate snapshot stream. Confirmed by spike 2, with one adjustment for cluster simulation (see below). |
| Client API | gRPC, proto3, generated with `proto.gen`. |
| Durable store | `pkg/kv` behind the `Storage` interface. One open risk from spike 4 (see below). |
| Licence | Apache-2.0, with `NOTICE` crediting etcd. |

Out of scope: `rafthttp`, the etcd v3 client API, Multi-Raft, Windows.

## Spike results

The spike code and the full reports are kept in `docs/spikes/`. They are not
workspace members and are not built by `blood check` or `blood test`.

### 1. Dependencies resolve from outside the Blood repository: confirmed

`Dep { name: "verify", source: .Blood }` and the same for `proto`, `proto.gen`,
`grpc` and `kv` resolve at the compiler's tag after `blood pkg lock`. Sibling
packages in this workspace are named without a `source`. `grpc` needs
workspace-level `Grant` entries for the capabilities its own dependencies use
(`docs/spikes/grpc/workspace.blood`).

### 2. gRPC over the network simulator: works, with a wrapper

Report: `docs/spikes/grpc/REPORT.md`.

- Unary, client-streaming and bidirectional calls run over `std.sim.SimNet`
  with forked client and server fibers under `--engine vm`. The same code runs
  on real localhost sockets as native tests and as a built binary.
- **A wrapper is required.** `SimPoll.wait` does not yield: with nothing ready
  it jumps the simulated clock to the deadline, so a client times out before
  the server fiber runs. `CoopPoll` (`docs/spikes/grpc/pkg/spike/coop.blood`)
  probes with a zero timeout and parks the fiber between probes. `pact.net`'s
  test support will carry this layer.
- Partition, connection reset and added delay are observable to the client as
  `DeadlineExceeded` or `Unavailable`, and the channel recovers after heal.
- **A partition discards TCP bytes instead of delaying them.** After a failed
  call the transport must redial; it must not assume the old channel is intact.
- **SimNet models one host.** A partition rule can name a listener but not the
  node that dialled it. Per-link partitions need one listening port per
  directed link, or a `Net` layer that knows the current node.
- `grpc.serve_reactor` cannot be stopped under the VM. `pact.net` uses its own
  accept loop over `ServerConnection.poll`.

Cost, in VM steps for both fibers together (the VM allows 200,000,000 steps per
test case and there is no flag to raise it):

| Operation | VM steps |
|---|---|
| `Channel.open` | about 15,000 |
| Unary call, 256-byte payload | about 198,000 |
| Round trip on an open bidi stream | about 142,000 |
| Round trip with raw length-prefixed frames | about 18,800 |
| 1 MiB client-streaming upload | about 56,000,000 |

**Transport decision.** gRPC stays as the production transport; the fallback
(length-prefixed TCP) is not needed. One change to the plan follows from the
step budget: about 1,000 unary calls fit in one VM test case, which is too few
for a multi-node cluster under a nemesis. So:

- `pact.net` defines a `Transport` interface with two implementations: gRPC,
  and an in-memory transport that delivers `pb.Message` values directly.
- The seed sweeps of the simulated cluster (crashes, partitions) run on the in-memory
  transport, natively, at high volume.
- A smaller set of simulator tests runs the real gRPC transport over `SimNet`
  to cover dialling, streams, redial after faults and the snapshot stream.
- Snapshots are sent in chunks. A 4 MiB snapshot in one simulator test case is
  expected to exceed the step budget, so simulator tests use small snapshots.

Not covered by the spike: TLS, a multi-node mesh, `reset_socket(fd)`.

The transport is built: `docs/net.md` describes it, its limits and its tests.
It has no TLS, because `pkg/tls` in 0.0.24 cannot authenticate a client.

### 3. Model checking with `pkg/verify`: works, with size limits

Report: `docs/spikes/verify/REPORT.md`.

- `verify.spec(model).explore`, liveness under weak or strong fairness,
  `conform`, `refine`, mutation tests (`verify.breaks`, `assert_all_break`),
  linearizability checking and `ReachTracker` all work on a toy 3-node election.
- Exploration is exact, in-memory, single-threaded breadth-first search: about
  250,000 to 350,000 states per second in a dev build, 600,000 to 750,000 with
  `--release`. 10.7 million states took 43 s and about 2 GB.
- Symmetry reduction (`Spec.fold`) is limited to 32,768 concrete states, so it
  does not extend the reachable model size.
- `refine` is exhaustive and strict: one model action is one deterministic
  `Sut.apply`; the harness must refuse every action the model calls illegal;
  at most 64 implementation states may map to one abstract state.
- Linearizability checking is fast up to about 16 concurrent clients per key.
- A `ReachTracker` lives inside one test. "Reached at least once across a seed
  sweep" must be one `verify.simulate_with` call whose `trials` is the sweep.

Consequences for the model checking:

- Model size per test: 3 nodes, 2 terms, log length at most 2, at most 3 or 4
  distinct in-flight messages with set semantics, 1 or 2 client values. Target
  1 to 3 million states per test in CI, 10 to 20 million nightly.
- The abstract model is written at the implementation's granularity (`Step`,
  `Tick`, `Ready`/`Advance`) so that `refine` can match one action to one
  `apply`. The election timeout is an input the harness controls.
- The projection from implementation state to model state must canonicalise
  anything the model does not distinguish (message order, for example), or the
  64-states cap is hit.
- Mutation tests decide whether a bound is large enough: a mutant that
  survives at a small bound is rerun at the next size.

### 4. `proto.gen` and `pkg/kv` from this repository: works; one open risk

Report: `docs/spikes/gen/REPORT.md`.

**Code generation.** A small package (`docs/spikes/gen/tools/gen`) depending on
`proto.gen` generates messages and gRPC stubs from `.proto` files in this
repository and has a `check` mode that exits 1 on drift, for CI. Its output is
byte-identical to upstream's `bproto generate --grpc`. `proto.gen` accepts
proto3 only, which is why `pact.pb` (proto2) is hand-written. The generated
Blood namespace is the proto `package` verbatim. Streaming stubs are generated.
`proto.Options.standard()` and gRPC both cap a message at 4 MiB by default.

**kv as a log store.** The API is sufficient: atomic batches, one WAL write and
one fsync per `Stable` batch, prefix scans, no background tasks, and the same
code runs on the real file system and on `std.sys.SimFs`. No range delete and
no reverse scan, so the store keeps first and last index in a meta key written
in the same batch. Large values go to blob files; snapshots will be separate
files written with `write_atomic`, with a pointer in kv.

**Entries and HardState go in one batch.** This is a safety requirement, not
an optimisation. The membership-change model found that the write order
etcd's README allows, entries first and HardState second, is unsafe when a
node crashes between the two while conf changes are in flight: the node
restarts holding a later conf change but not the commit index that arrived
with it, `hup` sees no unapplied change, and the node can win an election
under a configuration the rest of the cluster has left. The schedule ends
with two entries committed at one index, on the Blood core and on etcd's Go
code alike (`docs/verification-confchange.md`, "Torn appends";
`interop/go/tornappend`). The durable store writes both in the same kv batch, and
its crash sweep must show that no cut leaves entries without their HardState.

**Crash behaviour.** In a power-cut sweep (1,328 crash checks with the default
configuration, 7,632 with a tiny memtable) plus EIO and ENOSPC injection,
nothing acknowledged was lost and nothing torn was accepted.

**Open risk, settled in the durable store.** In 20 of 1,312 checks (1 of 16 crash seeds for a
cut between a WAL write and its fsync), `kv` refused to reopen with
`Error.Corrupt`. The unsynced tail frame crossed a 512-byte sector boundary and
the later sector reached the disk while the earlier one did not. `kv` treats
that as damage by design. `pact.store` now recognises that case when it opens:
a single final frame with a lost sector before a written one is cut off (the
bytes are kept beside the log) and `kv` then validates the whole log again.
Damage to a synced frame is still refused. `docs/store.md` has the rule, its
limit and the evidence.

## The durable store

`pact.store` is described in [store.md](store.md): a linear `Store` that owns
the `kv` database and makes every write, and a `Mirror` that implements the
core's `Storage` trait from memory, because a trait method in Blood 0.0.24
cannot need the file system. One call writes a `Ready`'s entries, hard state
and snapshot in one synced `kv` batch; there is no call that writes entries
without the hard state.

## Departures from the plan

- **Presence semantics, not always-emit.** The plan assumed gogoproto. etcd
  v3.7.0 is generated by `protoc-gen-go`: proto2 `optional` scalars are
  pointers, an unset field is absent from the wire and from `proto.Size`, and
  a field set to zero is present. `optional bytes` distinguishes nil (absent)
  from empty (present, length zero). Because `proto.Size` drives `limitSize`
  and the uncommitted-size accounting, presence is behaviour, not formatting.
  `pact.pb` models every optional field as `Option<T>` with a same-named getter
  returning the proto default. Enums are open: unknown numbers are preserved.
  Unknown fields are preserved and re-emitted after known fields.
- **`pact.datadriven` is its own package.** The plan put the data-driven file
  parser in `pact.testkit`. `pact`'s own tests need it and `pact.testkit` will
  depend on `pact`, so the parser lives in `pkg/pact/datadriven` to avoid a
  cycle.
- **Cluster simulation uses an in-memory transport.** See spike 2.
- **Durable store may not be `kv` alone.** See spike 4.

## Departures from the Go source

These do not change behaviour that etcd's tests or wire format can observe.

- **Naming.** Go names are kept in snake case (`MaybeUpdate` is
  `maybe_update`). Go's `Type` fields are `kind`. `Progress.Match` is `matched`
  because `match` is a keyword. Enum variants keep etcd's spelling (`MsgApp`).
- **Interfaces as closures.** `quorum.AckedIndexer` and the vote lookup are
  closures (`u64 -> Option<u64>`, `u64 -> Option<bool>`).
- **Maps.** Go maps keyed by node ID are `tracker.IdMap<V>`: two parallel
  vectors sorted by ID. Iteration order is therefore always ascending, which is
  the order etcd sorts into wherever output is observable.
- **nil and empty sets** are the same value. Go distinguishes a nil map from an
  empty one for `Learners`, `LearnersNext` and the outgoing voters; nothing
  observable depends on it.
- **Arithmetic.** Blood traps on overflow. The port uses checked arithmetic,
  and `wrapping_sub` only where the Go code relies on unsigned wrap-around and
  etcd's own tests exercise it (`Progress.can_bump_commit`,
  `Progress.maybe_decr_to`, both for `next - 1` with `next == 0`), or where an
  index from a peer can reach it (`RaftLog.term`, `i + 1` with the largest
  index, which Go reports as compacted).
- **Panics.** Go `panic` on an invariant violation is a trap (`assert false`
  through a private `fatal`). The vendored test data never records a panic.
- **Decoding** takes `proto.Options` (size and depth limits) and fails with
  `proto.Error`; a field with an unexpected wire type is kept as an unknown
  field, as protoc-gen-go does.
- **Logging.** The core does no I/O, so `Logger` only buffers lines
  (`level`, `text`). `Raft` owns the logger; the application drains it with
  `logger.drain()`. Functions of the log that write lines take the logger as an
  argument. Debug lines are formatted only when the level is on.
- **Storage.** `Storage` is a trait with read-only methods. `RaftLog<S>` owns
  the store, so the application reaches it as `raw_node.raft.raft_log.storage`
  to append entries and set the hard state. Go shares one store by pointer.
- **`RawNode.advance()` takes no argument.** etcd's `Advance(rd Ready)` ignores
  its argument too.
- **Progress pointers.** Go's `pr := r.trk.Progress[id]` is a position lookup
  followed by indexing. `trk.Visit` is a loop over a copy of the sorted IDs.
- **Randomness.** The election timeout is drawn from a SplitMix64 generator in
  `Raft`, seeded from `Config.seed` and the node ID. etcd uses a locked global
  `math/rand`. Tests set `randomized_election_timeout` directly, as etcd's do.
- **`MemoryStorage`** has no `callStats`, which only etcd's own tests read.
- **Field presence** follows protoc-gen-go, not gogoproto: a field Go sets with
  `new(x)` is present even when zero, and that shows in encoded sizes, which
  flow control counts. `pb.ensure_snapshot` and `pb.ensure_conf_state` port
  `raftpb/util.go` and are applied where etcd applies them.

### Hardening: where the port refuses input that makes etcd panic

A peer's message must not be able to stop a node. In these places etcd v3.7.0
panics or misbehaves on malformed input and the port does not. None of them is
reachable with messages a correct etcd peer sends, so they do not affect
interoperation or the recorded test output.

| Place | etcd v3.7.0 | Blood Pact |
|---|---|---|
| `ReadOnly.recv_ack` with a context shorter than 8 bytes | index out of range panic | the acknowledgement is ignored |
| `ReadOnly.recv_ack` for a read position that was never issued | counted, and can confirm reads early | ignored |
| `step_leader`, `MsgProp` with a conf change entry that does not decode | panic | proposal dropped with `ProposalDropped` and an error line |
| `response_to_read_index_req` for a request without entries | index out of range panic | answered with an empty context |
| `step_leader`, `MsgProp` with an empty conf change carrying an explicit or implicit transition, while joint | accepted as a "leave joint", then every node that applies it panics with "config is already joint" | refused like any other change proposed while joint (replaced by an empty entry), unless conf change validation is disabled |
| `Status.to_str` progress order | Go map order (unspecified) | ascending by ID |
| `quote` of bytes above Latin-1 | `unicode.IsPrint` | approximated; etcd's data only has ASCII |

## Testing the core

- **etcd's interaction files.** `pact.testkit` holds a port of
  `rafttest.InteractionEnv`. `pkg/pact/testkit/interaction_tests.blood` replays
  the 28 files of etcd's `testdata/` (558 cases) and compares the output byte
  for byte, with a pinned case count per file.
- **etcd's unit tests** are ported next to the code as `*_tests.blood`, one
  Blood test per Go test, same name and table rows. Rows where Go expects a
  panic are skipped and named in a comment, because a trap cannot be caught.
- **Differential test.** `interop/go/oracle` generates random interaction
  scripts and records what etcd prints. `tools/replay` runs script files
  through the Blood core and compares. The election timeout is set by the
  script before every tick, so both sides are deterministic.
- **Allocation budgets.** `pkg/pact/budget_tests.blood` pins heap allocations
  for the hot paths with `@budget` on test-only wrappers. With a silent
  logger: tick 0, idle `has_ready` 0, follower heartbeat 1, follower append of
  one entry 5, leader heartbeat round to two followers 2, proposal replicated
  to two followers 11, committing acknowledgement 3.

## Test data

- `testdata/etcd/` is copied unmodified from etcd v3.7.0 (`PROVENANCE.md`).
  `scripts/check_testdata.sh` compares it with an upstream checkout in CI.
- `testdata/vectors/raftpb.txt` is generated by `interop/go/cmd/vectors`. A Go
  test fails if the checked-in file is stale.
- The data-driven tests assert the number of cases in each file, so a file
  that silently parses to nothing fails.
