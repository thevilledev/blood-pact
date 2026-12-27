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
| Safety of elections, replication and commit (election safety, log matching, leader completeness, state machine safety), within bounds: three nodes, up to three elections, logs of two entries, one client value, with and without one lost or duplicated message | exhaustive exploration of a message-level model in `pkg/pact/model` (up to 6.5 million states), and refinement: three real `RawNode`s give exactly the model's state for every input in every reachable state of the two-election bound. 8 planted model bugs and 18 planted core bugs are each caught. See `docs/verification.md` | proven within the bounds |
| Safety of membership change (simple changes, joint consensus, auto-leave, changes taking effect on apply), within bounds: three to five node ids, up to three terms, up to two changes | exhaustive exploration of a model in `pkg/pact/confmodel` whose configuration algebra is the real `Changer` and `JointConfig` (up to 7.3 million states); 8 planted bugs caught. The election and replication rules are restated in the model, not executed from the core. See `docs/verification-confchange.md` | proven within the bounds |
| No split after a crash between writing entries and writing HardState | not true of etcd's rules, and so not of this port: the application must write both in one batch (`docs/verification-confchange.md`, "Torn appends"). The M4 store has to show it does | unproven |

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
