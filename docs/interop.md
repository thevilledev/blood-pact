# Interoperation with etcd-io/raft (M7)

Blood Pact claims to be the same protocol as etcd-io/raft v3.7.0, not a
protocol like it. Until this milestone the evidence was indirect: the same
bytes for every message, the same output for etcd's test files and for
random scripts, a ported core proved against a model. Here the two
implementations run in one cluster: `pactd`, and a Go program built on the
unmodified `go.etcd.io/raft/v3` v3.7.0 that is a member like any other.

```sh
./interop/mixed.sh               # all six scenarios, about a minute and a half after the build
./interop/mixed.sh snapshot      # one of them: blood-leader go-leader transfer membership snapshot kill
MIXED_SEED=7 MIXED_KEEP=1 ./interop/mixed.sh kill        # the same random choices; keep logs and data
MIXED_SABOTAGE=state ./interop/mixed.sh go-leader        # must fail: see "Sabotage"
./interop/transport.sh           # the two transports against each other, without Raft
(cd interop/go && go test ./gopact ./kvsm ./kvpb)        # the Go node's own tests and the vectors
```

CI runs both scripts in the `mixed` job and the Go tests in the `go` job. The
`mixed` job takes about 4 minutes on GitHub's Linux runner, build included.

## What `gopactd` is

`interop/go/cmd/gopactd`, with its parts in `interop/go/gopact` and
`interop/go/kvsm`. It takes `pactd`'s command line (the same flags where they
mean the same, the same defaults, the same exit codes) and is started,
stopped, added and removed like a `pactd`.

| Part | In Go | The Blood side it mirrors |
|---|---|---|
| Consensus | `go.etcd.io/raft/v3` v3.7.0, `RawNode`, untouched | `pkg/pact` |
| Settings of the core | pre-vote, check-quorum, step down on removal, no proposal forwarding, 1 MiB per append, 256 in flight, 64 MiB uncommitted, the ticks of the command line | `pkg/pact/node`, `Config` |
| The loop | `gopact/node.go`: one goroutine owns `RawNode`, log and state machine; a turn takes events, at most two overdue ticks, up to 1,024 requests, then handles every `Ready` in etcd's order (persist, send, apply, advance) | `pkg/pact/runtime`, `pkg/pact/node` |
| Log | `gopact/storage.go`: a file of checksummed records of its own format, written and synced before any message of that `Ready` leaves; a snapshot file; the log rewritten on compaction; a torn last record cut off at start | `pkg/pact/store` (another format: nothing on disk is shared) |
| Snapshots, compaction | a snapshot every `--snapshot-every` applied entries, the log kept `--keep-entries` behind it: `pactd`'s rule | `Node.advance` |
| Transport | `gopact/transport.go`: `proto/pact/v1/transport.proto` on grpc-go, both directions, with the rules of [net.md](net.md): probe first, one stream renewed every 2 s, snapshots in 64 KiB chunks with a CRC-32C on a call of their own, one `Unreachable` per outage, one `SnapshotStatus` per snapshot, the same refusals with the same codes and texts | `pkg/pact/net` |
| Replicated conventions | `kvsm/members.go`: a member's address in the context of the change that adds it (`PMA1`), the member book, addresses of removed members never reused, the snapshot wrapper (`PRS1`), the peer table following the applied configuration, a stranger taken as a peer on its word until the book knows it | `pkg/pact/runtime/members.blood` |
| State machine | `kvsm/store.go`, `wire.go`: commands, results, sessions, limits, dump and digest byte for byte | `pkg/pact/kv/store.blood`, `wire.blood` |
| Client API | `gopact/api.go`: every call of `proto/pact/v1/kv.proto` on grpc-go, with `pactd`'s checks, error codes, texts, headers and redirects, and the same order of steps for the membership calls | `pkg/pact/kv/exchange.blood`, `server.blood` |
| Upkeep | client addresses written to the member table by whoever leads; log lines in `pactd`'s format | `pkg/pact/kv/node.blood` |

Two things the unmodified Go library does not do by itself are done around it
as `pactd` does them, because the cluster needs both ends to agree:

- **A snapshot that leaves is taken from the state machine as it is**, not
  from the log's stored snapshot, when the node has applied more: the stored
  one can be older than the change that added the receiver, and a snapshot
  whose configuration does not contain the receiver is useless to it. (etcd's
  own server does the same in `createMergedSnapshotMessage`.)
- **A node outside its own configuration answers no reads** and drops
  `MsgReadIndex`: see "Known divergences".

### What it is not

- Not a product, and not a second implementation to run in production. It
  exists to test interoperation. Mixed clusters are for testing.
- Not hardened: no limit on client connections (`--max-connections` is
  accepted and ignored), snapshots and the whole state in memory, the log
  rewritten in full at each compaction, no protection of the data directory
  beyond a lock file and an identity file.
- Not `pactd`'s storage. A data directory belongs to the implementation that
  made it; a node changes implementation by being removed and added again
  (the `membership` scenario), not by being restarted on the other program.
- Not tested on its own beyond `interop/go/gopact` (the log across restarts,
  a torn record, a snapshot and a compaction; three nodes in one process with
  the API's answers, a join by snapshot, a removal, a transfer, a restart)
  and the scenarios here. It has no power-cut simulation and no fault
  injection of its own; the Blood side's are in [store.md](store.md),
  [node.md](node.md) and [kv.md](kv.md).

## What a mixed cluster shares

Everything that crosses a process boundary or is replicated, and nothing else.

| Shared | Pinned by |
|---|---|
| `raftpb` messages, byte for byte | `testdata/vectors/raftpb.txt` (M1): written by etcd's Go code, read and rewritten by Blood |
| Transport envelopes, snapshot chunks, probes | `testdata/vectors/transport_{go,blood}.txt`, each read by the other side; `interop/transport.sh` for the calls themselves |
| The first log entries of a new cluster (each first member writes its own) | `testdata/vectors/bootstrap_go.txt`: written by etcd's `RawNode.Bootstrap` (`interop/go/gopact`), required byte for byte of Blood's `bootstrap` (`pkg/pact/runtime`, `-k "vectors:"`) |
| Conf-change contexts, the member book, the snapshot wrapper | `testdata/vectors/kvsm_{go,blood}.txt` (below) |
| KV commands, results, the store's dump and digest | the same files |
| The client API's messages | the KV API vectors of M6 (`interop/go/kv`, `pkg/pact/kv` `-k "vectors:"`); the calls by `interop/go/cmd/apicompare` |

Not shared: the format on disk, the election timeouts' random numbers, the
log lines (the same shape, not the same text), the HTTP/2 implementation.

### State machine and snapshot vectors

`testdata/vectors/kvsm_blood.txt` is written by Blood
(`PACT_WRITE_VECTORS=1 blood test pkg/pact/kv -k "machine vectors"`) and
`kvsm_go.txt` by Go (`go test ./kvsm -update`). Each is a log of 3,000
entries from a seeded generator (every kind of command, session writes sent
again, stale and unknown sessions, a store that fills up, conf changes with
and without addresses, empty entries) with the result of every entry, the
state digest every 100 entries, three snapshots and the final dump. Each side
replays the other's file through its own state machine and must get the same
result bytes at every entry, the same digests, the same snapshot bytes and
the same dump; a second machine restored from the file's first snapshot runs
along and must agree to the end. Both readers refuse a changed result,
digest, snapshot or dump line, and the Go reader fails at entry 83 of Blood's
file when the sabotaged rule is on.

### The transports without Raft

`interop/transport.sh` starts gopactd's transport as node 2
(`interop/go/cmd/transportpeer`) and Blood's as node 1 (the test `interop:`
of `pkg/pact/net`, which does nothing unless the script gives it the
addresses and fails the script if it did not run). In each direction: a
probe, 200 heartbeats, an append whose encoding is exactly 4 MiB (the
largest message there is), 50 more heartbeats that must not overtake it, and
a snapshot of 3 MiB that must arrive unchanged and be reported delivered.
Then the refusals:

| Who refuses | What | Answer |
|---|---|---|
| Blood's server, to grpc-go | a probe, a stream and a snapshot from another cluster | `FAILED_PRECONDITION`, "cluster id mismatch" |
| | a probe and a stream for node 9 | `FAILED_PRECONDITION`, "not the node this was sent to" |
| | a message of 4 MiB + 1 byte in a stream | counted as rejected; the next message on the stream is accepted |
| grpc-go's server, to Blood | a transport of another cluster | reported unreachable; its last error says `FailedPrecondition`, "cluster id mismatch" |
| | a transport that takes the Go node for node 3 | reported unreachable; `FailedPrecondition`, "not the node this was sent to" |

`TRANSPORT_PLANT=cluster ./interop/transport.sh` gives the Go side another
cluster id; the script fails on both sides.

## The scenarios

`interop/mixed.sh` builds the four programs and runs six scenarios, each
with a cluster of its own in its own directory and on its own ports
(20000 to 29999; `scripts/kill_test.sh` stays below 20000). Every node runs
with `--tick-ms 50 --election-ticks 10 --snapshot-every 2000 --keep-entries
500`, as in the kill test. The workload is `pactload` with five clients,
through the real client library; everything an operator does goes through
`pactctl`.

| Scenario | Cluster | What happens under the workload |
|---|---|---|
| `blood-leader` | 1 `pactd`, 2 `gopactd` | the leadership is moved to the Blood node, which must lead a leg of 6 s from its first moment to its last (same term) |
| `go-leader` | 1 `gopactd`, 2 `pactd` | the same with the Go node leading |
| `transfer` | 2 of each | 8 transfers of the leadership: every odd one to the other implementation, every even one to any other member; the states are compared after the fourth and the eighth |
| `membership` | 3 `pactd` at first | three Go nodes take the places of the three Blood nodes one by one (started with `--join`, `member add`, `member promote`, then `member remove` of an old member, which is stopped), then three Blood nodes those of the Go nodes: every member is replaced twice, the cluster is all Go in the middle and all Blood at the end. The first Blood node of the second half joins a cluster that a Go node leads. The states are compared at each of the four mixed stages |
| `snapshot` | 2 `pactd`, 1 `gopactd`, then one more of each | the Go member is stopped until a Blood leader's log starts past what it has; restarted, it must count an installed snapshot. The same for a Blood member under the Go leader. Then a new Blood member joins under a Go leader whose log no longer starts at 1, and a new Go member under a Blood leader: each must count an installed snapshot |
| `kill` | 2 of each | six rounds of SIGKILL and restart: a Go leader, a Go node, a Blood leader, a Blood node, whoever leads, any node; the states are compared; then all four are killed at once and restarted |

At the end of every scenario, and it fails otherwise:

1. the workload stops, reads every key once more and writes its history;
2. every member answers `pactctl status --digest`, names the same leader,
   has applied the same index, and reports the same digest of its state. The
   digest is asked for twice at an unchanged index, so it is of the same
   state on every member;
3. `pactload check` finds the history linearizable (a complete search, per
   key; the versions in it count every write, so a lost or doubled write
   makes the history impossible);
4. where a Blood follower and a Go follower are left (`transfer`, `snapshot`,
   `kill`), `apicompare` asks both the same 29 questions with a grpc-go
   client and requires the same answers, apart from the member's own id in
   the header and the per-node counters of a status: reads of both kinds,
   ranges, the member list, a status with digest, writes at a follower (the
   refusal and the redirect to the leader's client address), malformed
   requests of every call, a comparison nobody knows (a gRPC status), the
   membership calls and a snapshot;
5. every member is stopped with SIGTERM and must exit with 0 and log a clean
   stop (so must every node stopped in the middle); no process may have
   ended by itself; no log may hold a line with `level=error`, or anything
   that is not a log line (a Go panic, a line from grpc-go).

In the middle of a scenario the workload is held with SIGSTOP for the
comparison of states and continued after it: under load no two members are
asked at the same index.

### Numbers

The script was run 20 times in a row on the final code, each run with a
seed of its own (4 cores, 15 GB, Linux, loopback; the programs built once
before the runs). **All 20 runs passed**, 81 to 90 s each. One more run in
which the script built the programs itself passed as well (94 s after the
build). Totals of the 20 runs, with the smallest and largest run in
brackets:

| Scenario | Operations | Acknowledged writes | Leader changes | What else | Comparisons of all members' state | Clean stops | Seconds |
|---|---|---|---|---|---|---|---|
| `blood-leader` | 186,762 (8,227 to 9,878) | 121,270 | 12 | 20 legs led by the Blood node | 20 | 60 | 7 to 8 |
| `go-leader` | 190,684 (8,695 to 10,141) | 123,783 | 11 | 20 legs led by the Go node | 20 | 60 | 7 to 8 |
| `transfer` | 454,374 (20,467 to 26,195) | 295,087 | 160 | 8 transfers in every run | 60 | 80 | 16 to 19 |
| `membership` | 426,951 (18,445 to 22,662) | 276,992 | 40 | 120 members added as learners and promoted, 120 removed | 100 | 180 | 19 to 21 |
| `snapshot` | 278,379 (12,836 to 15,872) | 180,779 | 48 | 40 snapshots from a Blood leader installed by a Go node, 40 from a Go leader by a Blood node; half of each by a member that fell behind, half by a new member | 60 | 140 | 10 to 13 |
| `kill` | 467,813 (18,886 to 27,959) | 303,445 | 111 | 200 SIGKILLs: 120 in the rounds, 80 when all four die at once | 40 | 80 | 19 to 25 |
| all | 2,004,963 | 1,301,356 | 382 | | 300 | 600 | |

In all of it: every one of the 300 comparisons found one digest on all
members; all 120 histories were linearizable; no write was left with an
unknown outcome (2,419 attempts were sent again after one that may have
been applied, 2,406 of them in the kill scenario, and the histories show
none of them applied twice); all 600 clean stops exited with 0; `apicompare`
ran 60 times (1,740 calls) and found the same answers; no process ended by
itself and no log held an error or a foreign line.

Before these, while the script was being written, each scenario passed the
first time it was run, and a batch of six full runs passed its scenarios
six times; the sixth run then ended with a shell syntax error, because the
script was edited while it ran (see "Divergences found"). No run of a
finished script has failed for a reason in either node.

A "leader change" is one the script made or saw between two of its own
steps; elections it did not look at are not counted.

### Sabotage

`MIXED_SABOTAGE=state` starts every Go node with `--sabotage state`: one
rule of its state machine is changed (a compare-and-swap on a key's version
also succeeds when the key is one version further than expected). The
script must then fail, and does:

| Scenario | What failed |
|---|---|
| `blood-leader` (Go followers) | "the members have applied the same index and hold different states"; the history was linearizable |
| `go-leader` | the same, and "the history is not linearizable" |
| `transfer` | the same, at the comparison after the fourth transfer |
| `kill` | the same, at the comparison after the rounds |

So a Go follower with another rule is caught by the comparison of digests,
and a Go leader with another rule by the history (its clients are told of
swaps that cannot have happened) and by the digests. One observation worth
keeping: in one earlier sabotaged `go-leader` run the digests agreed at the end,
because the keys the wrong swaps had touched were deleted later by the
workload; the history check failed all the same. The digest compares final
states, the history everything the clients saw; the script needs both.

## Divergences found

**None between the two implementations.** The first mixed cluster (one
`pactd`, two `gopactd`) elected a leader, replicated and agreed on its first
start, and each of the six scenarios passed the first time it ran; the
runs above found no disagreement on the wire, in the replicated conventions,
in the state machine or in the client API. Nothing in the core, the store,
`pkg/pact/net`, the runtime or the KV server was changed for a bug in this
milestone. What was changed on the Blood side was planned: the probe's
`from_address` moved from gRPC metadata to a field of `ProbeRequest`, so
that an implementation written against the `.proto` alone sends and reads
it.

That is a weaker statement than it sounds in one respect: the Go node's
loop, conventions, state machine and API were written by reading the Blood
sources, so an error of understanding could be in both. What guards against
that is that the consensus is not shared (etcd's own code on one side), that
the state machine is pinned in both directions by vectors generated
independently on each side, and that the clients' histories are checked
against a model that knows neither implementation.

**The two gRPC stacks.** Blood's `grpc` and grpc-go got along without a
workaround on either side; gopactd sets grpc-go's HTTP/2 windows to the
values of Blood's preset (4 MiB + 64 KiB per stream, 16 MiB per connection)
and the message limits of [net.md](net.md). What grpc-go's messages say
about the HTTP/2 error that `pkg/pact/net` avoids by bounding the bytes
outstanding is in [net.md](net.md), "Working around `grpc`": grpc-go saw
no protocol violation from Blood's client, and the experiment explains why
the bound is needed, not the error between two Blood ends.

**Found in the script, not in the nodes.** A script that is edited while it
runs is read on by the shell at the old offset; `mixed.sh` now keeps its
last part in braces.

## Known divergences in a mixed cluster

The hardening table of [design.md](design.md) lists where the port refuses
input on which etcd v3.7.0 panics or misbehaves, and [compat.md](compat.md)
the one difference in the driver. What each means when both implementations
are in one cluster. None of them was reached in the runs here, and none can
be by the two programs talking to each other; the statements about a third
party follow from the code and were not tested with one.

| Difference | In a mixed cluster |
|---|---|
| `ReadOnly.recv_ack` with a context shorter than 8 bytes | Not reachable between `pactd` and `gopactd`: both name a read by 24 bytes (id, start count, number), and a follower of either kind echoes the leader's context unchanged. A third party that can reach a peer port and sends such a heartbeat response stops a Go leader (panic) and is ignored by a Blood leader |
| `recv_ack` for a read that was never issued | Not reachable: followers of both kinds acknowledge only what the leader sent. A forged acknowledgement can confirm a read early at a Go leader and not at a Blood leader; the Blood leader is the stricter one, so its reads are never weaker than etcd's |
| `MsgProp` with a conf change that does not decode | Not reachable: both nodes run with proposal forwarding off and never send `MsgProp` to a peer; conf changes are built by the node from a checked request. Sent by a third party, it stops a Go leader and is dropped by a Blood leader |
| `response_to_read_index_req` without entries | Not reachable: both send `MsgReadIndex` with exactly one entry. Sent by a third party, it stops a Go leader; a Blood leader answers with an empty context |
| An empty conf change with a transition, proposed while joint | Not reachable: neither program's client API proposes a V2 change, so a cluster of these programs is never in a joint configuration. If one were, a Go leader would accept the entry and every member that applies it would stop (a Go node panics, a Blood node traps: the apply path is the same code, ported); a Blood leader refuses the proposal, so the cluster is safe as long as the leader is a Blood node |
| `Status.to_str` order | Not on the wire and not in any answer of the client API. No effect |
| `quote` of bytes above Latin-1 | Only in describe and log output. No effect |
| Reads at a node outside its own configuration (driver) | Both programs refuse: `gopactd` wraps the unmodified library, where a removed leader left alone in a one-voter configuration answers `ReadIndex` from its own commit index (`interop/go/findings`), so `gopactd`'s loop refuses local reads and drops `MsgReadIndex` at a node that is not in its own configuration, as `pkg/pact/node` does. Ported; a read at a removed Go member that knows of its removal is refused in the Go test of three nodes, but the stale read itself was not provoked against a Go node |

For an operator the summary is: in a mixed cluster the Go members keep
etcd's exposure to malformed peer messages, the Blood members do not, and
there is no authentication on the peer port either way
([operations.md](operations.md)).

## What is not covered

- **Partitions and message loss between real processes.** The scenarios
  stop, kill and restart processes; they do not cut links. Those faults are
  simulated for Blood-only clusters ([node.md](node.md), [kv.md](kv.md)).
- **Power loss.** SIGKILL does not take away what the kernel holds.
  `gopactd`'s log has no power-cut simulation; that a Go node syncs before
  it sends is by construction and by the kill rounds, not by a fault model.
- **A second sabotage.** Only the state-machine rule is planted. A Go node
  that skips its sync is not: process kills cannot show the loss (the kernel
  still holds what was written), and a variant that forgets the end of its
  log at each start was written and dropped without being run, because Raft
  repairs one follower's lost tail from the leader in most orders of events:
  it would have been a check that usually passes.
- **Joint configurations (`ConfChangeV2`)** in a mixed cluster: neither API
  proposes them.
- **Large values, a full store, 10,000 sessions** in a mixed cluster: the
  workload's values are a few bytes. The limits are compared in the vectors
  with small limits, not at the real ones.
- **More than five members, long runs, other machines.** The clusters have 3
  to 5 members, a scenario takes 7 to 30 s, everything is on one Linux
  host over loopback.
- **Other etcd-raft applications.** `gopactd` shows that the Blood core
  talks to etcd's core. It does not make `pactd` a member of an etcd
  cluster: etcd's server has its own transport, storage and state machine.
- **The Go node's leader-only API paths against Blood's**, call by call:
  `apicompare` asks followers. The leader's answers are exercised by the
  workload and by `pactctl` in every scenario, and checked by the history
  and by the Go test of three nodes in one process, but not compared field
  by field with `pactd`'s.
- **Snapshots installed in the `membership` and `kill` scenarios** are not
  counted; the counts above are those the `snapshot` scenario asserts.
