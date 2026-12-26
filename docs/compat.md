# Compatibility with etcd-io/raft v3.7.0

Every claim of compatibility is a row here, with the check that proves it. A
row is **proven** only when the check runs in CI and passes. The project is
done when no row is unproven.

State: `proven`, `partly` (some evidence, more planned) or `unproven`.

## Wire format (`raftpb`)

| Claim | Check | State |
|---|---|---|
| Every `raftpb` message encodes to the bytes protoc-gen-go produces, and decodes them | `pkg/pact/pb/vectors_tests.blood` against 1,876 vectors written by `interop/go/cmd/vectors`; the Go test `vectors/gen_test.go` fails if the committed file is stale | proven |
| Encoded sizes match `proto.Size` (they drive flow control) | `size()` is compared with the encoded length of every vector | proven |
| Field presence follows protoc-gen-go (a present zero differs from absent) | vectors with explicit zeros; `MemoryStorage` snapshot vectors in `storage_tests.blood` | proven |
| Unknown enum values survive; random and truncated bytes fail cleanly or decode to a stable message | `pb_tests.blood`, `property_tests.blood` | proven |
| Unknown fields survive a decode and encode | vectors of an `Entry` and a `Message` carrying unknown fields | proven |

## Primitives

| Claim | Check | State |
|---|---|---|
| Majority and joint quorum commit index and vote result | etcd's 4 quorum data files, byte for byte; property tests | proven |
| Configuration changes (simple, joint, auto-leave) and restore | etcd's 9 confchange data files, byte for byte; restore property test | proven |
| Progress tracking and inflight windows | unit tests after etcd's `inflights_test.go` and `progress_test.go`; exercised by every interaction file | proven |

## Consensus core

| Claim | Check | State |
|---|---|---|
| Log, unstable log, storage | ported `log_test.go`, `log_unstable_test.go`, `storage_test.go`, `types_test.go`, `util_test.go` (48 tests) | proven |
| The state machine prints what etcd prints for etcd's own scenarios: elections, pre-vote, check-quorum, replication, flow control, snapshots, conf changes v1 and v2, leader transfer, forget-leader, async storage writes, lease-based reads | etcd's 28 interaction files (558 cases), byte for byte, in `pkg/pact/testkit` | proven |
| The same for random scenarios | differential test: scripts generated and recorded by `interop/go/oracle`, replayed by `tools/replay`. CI runs `interop/diff.sh 10000` on every push; a committed corpus of 200 scripts runs in `blood test`. The scripts cannot reach ReadIndex, ReportSnapshot or restarts (the interaction environment has no command for them); those are covered by the ported unit tests | proven |
| etcd's unit tests of the state machine pass | ports of `raft_test.go` (118 tests, `raft_p1`–`raft_p4_tests.blood`), `raft_paper_test.go` (26), `raft_flow_control_test.go` (3), `raft_snap_test.go` (5) and `rawnode_test.go` (12), one Blood test per Go test under the Go name. Not ported: benchmarks; 2 steps and 3 table rows where Go expects a panic; `node_test.go`, which tests the channel-based `Node` this port does not have | proven |
| Safety (election safety, log matching, leader completeness, state machine safety) | model checking of an abstract model and refinement of the real core (M3) | unproven |

## Durability, transport, runtime

| Claim | Check | State |
|---|---|---|
| The durable store keeps the `Storage` contract across power cuts | cut sweep (M4) | unproven |
| A cluster of Blood nodes stays safe and live under crashes and partitions | simulated-cluster seed sweep (M5) | unproven |
| The KV server is linearizable | history checker over the sweep, and a real-process kill test (M6) | unproven |

## Interoperation

| Claim | Check | State |
|---|---|---|
| A Blood node and a Go etcd-raft node exchange `raftpb` messages and agree | mixed clusters: Blood leader with Go followers, Go leader with Blood followers, conf changes, snapshots, leader transfer (M7) | unproven |

## Known differences

These are deliberate and listed in `docs/design.md`:

- No `Node` type with channels; the runtime is `pkg/pact/node` (M5).
- Where malformed input from a peer makes etcd panic, the port refuses the
  input instead (the hardening table in `docs/design.md`).
- An invariant violation traps instead of panicking, and cannot be recovered.
- `Status.to_str` lists progress in ascending order of ID.
