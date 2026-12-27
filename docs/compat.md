# Compatibility with etcd-io/raft v3.7.0

Every claim of compatibility is a row here, with the check that proves it. A
row is **proven** only when the check runs in CI and passes. The project is
done when no row is unproven.

One row is still unproven: behaviour on a real disk under a real power cut.
Power cuts are simulated at every write edge of the store (M4) and real
processes are killed under load (M6, M7), but no test takes the power from a
real disk, and nothing in CI can.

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
| No split after a crash between writing entries and writing HardState | not true of etcd's rules: the application must write both in one batch (`docs/verification-confchange.md`, "Torn appends"). `pact.store` has no call that writes one without the other, and the cut sweep checks after every cut that a `Ready`'s entries, hard state and snapshot are all there or all absent | shown for `pact.store` in simulation |

## Durability, transport, runtime

| Claim | Check | State |
|---|---|---|
| The durable store keeps the `Storage` contract across power cuts: every acknowledged write is there, the write in flight is whole or absent, the store reopens without repair | cut sweep in `pkg/pact/store`: every mutating file-system edge, before and after, 16 seeds (80 edges with `kv` defaults; 417 with a tiny memtable at 2 seeds, and at 64 seeds in the `slow` run) | shown in simulation |
| A power cut that leaves a hole in the last WAL frame is recovered; a damaged synced frame is refused | `-k repair`: all 32 loss patterns of an in-flight frame; zeroed sectors and changed bytes in synced frames | shown in simulation. Limit: a synced sector that later reads as zeros at the tail of the log is taken for a torn write, as in etcd's WAL |
| `MemoryStorage` and the durable store answer every `Storage` call alike | `-k contract`: etcd's `storage_test.go` on both, and 720 random writes compared answer by answer | shown |
| I/O errors fail closed | `-k fault`: EIO, short writes and a full disk at every operation of the workload, 646 rounds | shown in simulation |
| A node restarted from the store carries on | `-k restart`: a `RawNode` stopped at 11 points of an election, proposal, conf-change, snapshot, follower and snapshot-install scenario | shown in simulation |
| Writes torn inside a 512-byte sector | `slow` sweep with the simulator's sub-sector tears | not claimed: the store never opens wrong, but 2 of 10,304 cuts needed the WAL tail removed by hand |
| Behaviour on a real disk under a real power cut | none | unproven |
| The transport carries each `raftpb.Message` as the bytes etcd's `raftpb` writes; Go protobuf with the etcd types reads what Blood sends and Blood reads what Go sends | `-k wire` in `pkg/pact/net` over the 200+ `Message` vectors, and two corpora checked from both sides (`interop/go/transport`) | shown |
| The transport delivers at most once and in order on a stream, reports an unreachable peer once per outage and the outcome of every snapshot, refuses what is misaddressed, malformed or too large, and holds bounded memory per peer | `-k sim` in `pkg/pact/net`: 16 scenarios on the network simulator, 8 seeds each (64 in a manual sweep); `-k live`: three nodes on localhost sockets | shown in simulation and on loopback. Not shown: real networks, TLS (there is none). See `docs/net.md` |
| A cluster of Blood nodes (core, store and driver) stays safe under crashes with power cuts, restarts, partitions, loss, duplication, reordering, clock skew and membership changes, and settles when the faults stop | `pkg/pact/testkit/cluster`: 256 seeds in the default run and 16,384 in the `slow` run, every "sometimes" site reached, planted bugs caught (`docs/node.md`) | shown in simulation; three upstream liveness hazards are stepped around and listed there |
| The driver handles a `Ready` in etcd's order: persist, send, apply, advance | `pkg/pact/node` tests; the planted bug that sends first is caught | shown in simulation |
| Reads through `read_index` and acknowledged writes are linearizable | the simulation's checker, with the applied log as witness (not a black-box history search) | shown in simulation |
| Every request to a node's runtime gets exactly one answer, and `Applied` is said only for what was applied: a cut-off leader, a stopping node, a full queue, a failed disk and a node without a leader answer with a definite "no", `Unknown` or `TimedOut`, never a success | `-k "mem:"` in `pkg/pact/runtime`: 25 scenarios on whole nodes (runtime, driver, core, store) over the in-process transport, 8 seeds each (200 in CI); every acknowledged command is in every node's state exactly once; four planted bugs are each caught (`scripts/planted_runtime.sh`) | shown in simulation. See `docs/runtime.md` |
| Members' addresses are replicated state: the transport's peer table follows the applied configuration through adds, removals, a replacement and a re-addressing; a new node is caught up by log or by snapshot; a node restarts with its directory and its own address alone | the same tests, with a recording transport for the order of the changes; the live test for restart and join | shown in simulation and on loopback |
| Proposals that arrive together share one synced write | 200 proposals: 1 write at the leader and 1 at a follower; one by one, and with `max_batch` 1, a write each | shown in simulation (counted, not timed) |
| Nodes built from the runtime, the driver, the store and the gRPC transport form a cluster: elect, commit under concurrent clients, lose and regain a node, take in a fourth by snapshot, stop without leaving a thread, socket or descriptor | `-k "live:"` in `pkg/pact/runtime`: four runtimes in one process on localhost sockets and real directories, 500 commands | shown on loopback, 190 runs in a row on the final code; one hang in 277 runs of an earlier version of the test is unexplained (`docs/runtime.md`). Not shown: whole nodes on the network simulator (Blood's `kv` does not run under the VM the simulator needs; only the runtime's pump is tested there), cut links between live nodes, several processes, real networks |
| A member that is behind can answer a leader that was added after the point it has applied | `pkg/pact/runtime` `-k "mem:"`: the member takes the leader as a peer on its word (`Event.Introduced`); the test fails with that switched off; `pkg/pact/net` `-k sim:` for the transport's side | shown in simulation |
| The KV client API (`proto/pact/v1/kv.proto`) is on the wire what Go protobuf makes of the same file | `interop/go/kv` compiles the .proto and encodes 32 messages; `-k "vectors:"` in `pkg/pact/kv` builds the same messages with the generated Blood code and requires the same bytes, and reads them back; the Go test reads Blood's file likewise | shown for these messages; the calls themselves are compared between a `pactd` and a Go server by a grpc-go client (Interoperation, below) |
| The KV server's operations are linearizable: every answer every client got is explained by one store doing one operation at a time, in an order that respects real time | a black-box search over the recorded history (`pact.kv.check`, complete, per key; every history `Proved`, none undecided) across the seeded nemesis sweep of `pkg/pact/kv`: crashes with power cuts, partitions, leader transfers, membership changes, lost requests and replies. 200 seeds on every push, 20,000 in the `slow` run (7.8 million operations). Three planted bugs (local read, double apply, early acknowledgement) are each caught at the first seed (`scripts/planted_kv.sh`) | shown in simulation |
| A write through the client is carried out exactly once however often it is retried, across leader changes, restarts and snapshots; a failed write not at all; a write of unknown outcome at most once | the same sweep, counted in the applied logs: 4.5 million acknowledged writes each applied once, 1.46 million attempts sent again after one that may have been applied | shown in simulation |
| The same holds for real `pactd` processes on real sockets and files when nodes are killed | `scripts/kill_test.sh`: three processes, five clients, SIGKILL of the leader and of random nodes, SIGTERM, a member added and one removed under load, all nodes killed at once; the recorded history is searched like the simulated ones and the nodes' final states are compared. Fails when two nodes lose their directories, and with the double-apply bug built in | shown for process kills on Linux. Not shown: partitions between real processes, real power loss |

## Interoperation

| Claim | Check | State |
|---|---|---|
| A Blood node and a node built on the unmodified `go.etcd.io/raft/v3` v3.7.0 are members of one cluster: they elect each other, replicate each other's entries and end in the same state | `interop/mixed.sh`: `pactd` and `gopactd` as real processes with a `pactload` workload, six scenarios: a Blood leader with Go followers, a Go leader with Blood followers, 8 leader transfers between and within the implementations, every member replaced by one of the other implementation and back (learner, promotion, removal), snapshots in both directions for a member that fell behind and for a new member, SIGKILL of leaders and followers of both kinds and of all nodes at once. At the end of each, and at every mixed stage in the middle: one leader, one applied index, one state digest; the recorded history linearizable; every clean stop exit 0; no error in any log. 20 consecutive full runs passed: 2,004,963 operations, 1,301,356 acknowledged writes, 382 leader changes, 80 snapshots installed across the implementations (40 each way), 200 SIGKILLs, 300 comparisons of all members' state, 600 clean stops. `MIXED_SABOTAGE=state` (one rule of the Go state machine changed) fails the script by the digests or by the history | shown for processes on one Linux host over loopback. Not shown: cut links and lost messages between real processes, power loss, joint configurations in a mixed cluster. See `docs/interop.md` |
| A new cluster's first members start from the same log whichever implementation they are | `testdata/vectors/bootstrap_go.txt`, written by etcd's `RawNode.Bootstrap` with the members' addresses as contexts; `pkg/pact/runtime` `-k "vectors:"` requires the same entry bytes of Blood's `bootstrap` | shown |
| Blood's transport on Blood's `grpc` and the same `.proto` on grpc-go carry each other's calls: probe, message stream, snapshot transfer, and the refusals | `interop/transport.sh`: in each direction 250 heartbeats in order, an append of exactly 4 MiB, a 3 MiB snapshot reported delivered; a wrong cluster and a wrong node refused with the same code and text by either server; fails when the Go side is of another cluster. And every run of `interop/mixed.sh` | shown on loopback |
| The KV state machine in Go and in Blood give the same result for every command, the same digest and the same snapshot bytes, and each restores the other's snapshots | `testdata/vectors/kvsm_blood.txt` and `kvsm_go.txt`: 3,000 entries each from independent generators, replayed by the other side (`pkg/pact/kv` `-k "machine vectors"`, `interop/go/kvsm`); both readers refuse a changed result, digest, snapshot or dump; the `snapshot` scenario of `interop/mixed.sh` for snapshots sent between running nodes | shown |
| A `pactd` and a Go server answer the client API alike: the same bodies, error codes, texts, headers and redirects | `interop/go/cmd/apicompare`: a grpc-go client asks a `pactd` follower and a `gopactd` follower the same 29 calls at the end of the `transfer`, `snapshot` and `kill` scenarios; `pactctl` and `pactload` run unchanged against Go nodes in all six | shown for followers call by call; a leader's answers are covered by the workload's history, not compared field by field |

## Known differences

These are deliberate and listed in `docs/design.md`:

- No `Node` type with channels; the runtime is `pkg/pact/node` with `pkg/pact/runtime` (M5).
- Where malformed input from a peer makes etcd panic, the port refuses the
  input instead (the hardening table in `docs/design.md`).
- An invariant violation traps instead of panicking, and cannot be recovered.
- `Status.to_str` lists progress in ascending order of ID.

One difference is in the driver, not the core. etcd's leader, once it has
applied its own removal and is left with a one-voter configuration, answers
`ReadIndex` from its own commit index without asking anyone
(`interop/go/findings` reproduces it on etcd-io/raft v3.7.0). The core does
the same; `pkg/pact/node` refuses reads at a node outside its own
configuration (`docs/node.md`, "Found by the simulation").
