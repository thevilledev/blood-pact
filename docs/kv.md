# The key-value server

`pactd` is a replicated key-value store: one process per node, each with the
node runtime (`docs/runtime.md`), the durable store (`docs/store.md`), the
transport (`docs/net.md`) and a client API. `pactctl` is its command-line
client. This document says what the API promises, how the promises are kept,
what was run to check them and what was not.

How to run a cluster is in [operations.md](operations.md).

```
apps/pactd/        the server: flags, signals, exit codes
apps/pactctl/      the client and admin tool
tools/pactload/    a workload that records what its clients saw, and checks such a record
pkg/pact/kv/       everything they share: state machine, server side, client side, node assembly
pkg/pact/kv/check/ client histories and the black-box linearizability check
proto/pact/v1/kv.proto   the API; pkg/pact/kv/pact/v1/ is generated from it (scripts/gen_proto.sh)
```

## The API

gRPC, proto3, package `pact.v1`, service `KV` (`proto/pact/v1/kv.proto`).

| Call | What it does |
|---|---|
| `Get(key, serializable)` | the key's value, version and revisions |
| `Put(session, sequence, key, value)` | writes the key; answers its new version |
| `Delete(session, sequence, key)` | deletes the key; answers whether it was there |
| `CompareAndSwap(session, sequence, key, compare, expected, value or delete)` | writes or deletes the key if its version, value or mod revision is the expected one; answers whether it did, and the key's version and mod revision afterwards |
| `Range(start, end, prefix, limit, keys_only, serializable)` | keys in order from `start` up to but not including `end`, or those with `prefix`; at most `limit` (and at most 1,000 pairs or 2 MiB); `more` and `next` say where to go on |
| `OpenSession()`, `CloseSession(session)` | see [Exactly-once writes](#exactly-once-writes) |
| `Status(digest)` | this member's own view: role, leader, term, commit, applied, snapshot and log indexes, keys, bytes, sessions, members, the leader's view of each follower, counters; with `digest`, a checksum of the whole state |
| `MemberList()` | members with their peer and client addresses, and who is a learner |
| `MemberAdd(id, peer_address, client_address)` | adds a member as a learner |
| `MemberPromote(id)` | makes a learner a voter; refused (`NOT_READY`) until it has caught up to within 64 entries of the leader |
| `MemberRemove(id)` | removes a member; the leader refuses to remove itself (move the leadership first) |
| `TransferLeadership(target_id)` | moves the leadership to a voter |
| `Snapshot()` | has this member take a snapshot now |

Every response carries a header and, if the call was not carried out, an
error:

```
ResponseHeader { cluster_id, member_id, raft_term, revision }
Error          { code, message, leader_id, leader_address }
```

- `member_id` is the member that answered.
- `revision` is a log index. For a write it is the index of the entry that
  carried the write out; for a read it is the applied index of the state the
  answer was read from. A key's `mod_revision` is the revision of the write
  that last changed it, and its `version` counts the writes since it was
  created (a delete ends the key; the next put starts at 1).
- `raft_term` is the term of the last entry applied to the state the answer
  came from.

Errors are in the response, not in the gRPC status, so that a client can tell
a refusal by the store from a failure of the call. The gRPC status is used for
what never reached the store: a request that does not decode or names a kind
of comparison that does not exist (`INVALID_ARGUMENT`), a message above
4,000,000 bytes (`RESOURCE_EXHAUSTED`), a call that is not ours
(`UNIMPLEMENTED`). The client library reads the first as `INVALID` and the
second as `TOO_LARGE`; any other status, and a connection that breaks, is "no
reply".

| `ErrorCode` | Meaning | Was anything done? |
|---|---|---|
| `NOT_LEADER` | this member does not lead; `leader_id` and `leader_address` name the leader's **client** address if it knows one | no |
| `UNAVAILABLE` | no leader, the member is stopping, or its queue is full | no |
| `TIMED_OUT` | the member gave up waiting | **not known** for a write; nothing for a read |
| `UNKNOWN_OUTCOME` | the write may have applied, or a membership change applied and a follow-up failed. Check the member list before retrying a change | **not known** |
| `INVALID` | an empty key for a single-key operation, an unknown member, a change the configuration does not allow | no |
| `TOO_LARGE` | key above 4,096 bytes, value above 1 MiB | no |
| `STORE_FULL` | the write would take the store above 256 MiB of keys and values | no |
| `SESSION_NOT_FOUND` | the session was never opened, was closed, or has been evicted | no, by this attempt |
| `STALE_SEQUENCE` | the session has already carried out a later sequence number | no, by this attempt |
| `REMOVED` | this member has been removed from the cluster | no |
| `NOT_READY` | a learner that has not caught up cannot be promoted yet | no |

### Linearizable by default

- **Writes** go through the log. A member that does not lead answers
  `NOT_LEADER` with the leader's client address. The server does not forward:
  the client goes there itself, so that the path of a write is one hop and
  its outcome is judged in one place.
- **Reads** (`Get`, `Range`, `MemberList`) are linearizable: the member asks
  the leader for a read index (a round of heartbeats to a quorum, no log
  entry), waits until it has applied that index and answers from its own
  state. Any member serves them, voter or learner, as long as it can reach a
  leader that reaches a quorum; the request itself is not forwarded. The
  answer never shows a state older than one that had been acknowledged to
  anyone when the read began.
- **Serializable reads** (`serializable: true`) are answered from the
  member's own state at once, without asking anyone. They can be stale by any
  amount (a member cut off from the others still answers), and `revision`
  says how old the state is. They are never from the future and never show a
  state that did not exist: every answer is the store exactly as it was at
  that revision.
- After a member applies its removal, both read modes return `REMOVED`.
  Local `Status` remains available for diagnostics.
- An interval with a nonempty end at or before its start returns an empty
  page. An empty end leaves the upper bound open.

No guarantee depends on a clock: there are no leases. A clock that jumps
costs an election or a timeout.

### Member addresses

A member has two addresses: the one its peers dial (in the runtime's address
book, `docs/runtime.md`) and the one its clients dial. The client address is
replicated state of the store: `MemberAdd` writes both, the first members'
come from `--initial-cluster` (the leader writes them into the log, one
command each, when it sees a member without one), and they are part of every
snapshot. A redirect therefore names an address the client can use.

## Exactly-once writes

A write that is sent twice must not be carried out twice, and a client must be
able to send it twice: when the leader dies after committing and before
answering, nobody can tell the client what happened.

- `OpenSession` is itself a log entry. The session's id is the index of that
  entry: unique, and the same on every member.
- Every write names `(session, sequence)`. The client numbers its writes 1,
  2, 3, ... within the session and keeps the number when it sends a write
  again, to any member.
- The state machine keeps, per session, the highest sequence number it has
  carried out and the answer it gave. A write with that number again gets the
  same answer and is not carried out. A higher number is carried out (gaps
  are allowed: a write the client gave up on leaves one). A lower number is
  refused (`STALE_SEQUENCE`).
- The session table is part of the state: it is in every snapshot, and a
  member that restarts or is caught up by a snapshot answers a repeat as the
  member that first applied the write did.
- **Expiry is a function of the log, not of time.** A store keeps at most
  10,000 sessions (`Limits.max_sessions`). Opening one more evicts the
  session whose last use lies furthest back in the log. Every member evicts
  the same session at the same entry. `CloseSession` ends a session at once.
- A write on a session the store does not have fails with
  `SESSION_NOT_FOUND` and does nothing, on every member alike. This is what
  makes eviction safe: a retry that arrives after its session is gone cannot
  be mistaken for a new write.
- `session: 0` means "no session": the write is taken and carried out once
  per time it is proposed. A caller that sends such a write twice may get it
  twice. The client library never retries one.

The client library (`pact.kv.Client`, and `Remote` over connections) does
this by itself: it opens a session with the first write, numbers the writes,
follows redirects, tries the next endpoint after a failure, and sends a write
whose outcome it does not know again with the same number.

### What a caller can conclude

An operation through the client ends in one of three ways.

| Ending | A write | A read |
|---|---|---|
| `Done` | Carried out **exactly once**, however many attempts it took. The answer is the state machine's answer to that one time. | The answer, linearizable unless serializable was asked for. |
| `Failed` | **Not carried out, and it will not be.** No attempt is left that could still be applied. (Refused by the store: invalid, too large, store full; or no member could be reached before any attempt was sent; or every attempt was answered with a definite no.) | No answer. Nothing happened. |
| `Unknown` | **Carried out once or not at all**, never twice. If not yet, it may still be, until the session ends. | does not occur |

When does a write end `Unknown`? When at least one attempt may have reached
a leader, and then either the time ran out, or the session was gone when the
retry arrived (`SESSION_NOT_FOUND` after a "maybe": if the first attempt was
applied, it was applied before the session was evicted, and nobody is left
who remembers), or the write had no session.

What to do with `Unknown`: read the key (a linearizable read after the
`Unknown` shows whether the write has happened so far), or make the write
conditional (`CompareAndSwap` on the version) so that a second, new write
cannot do harm. To rule out that the old write is still applied later, close
the session (`CloseSession` through the client, or let it be evicted): a
write on a closed session fails on every member.

Two assumptions the guarantee rests on:

1. **One attempt is delivered at most once.** True for a gRPC call on one
   HTTP/2 stream. A proxy between client and server that replays requests
   would break exactly-once for writes with `session: 0`; with a session a
   replay is recognised like any other repeat.
2. **A session is used by one client at a time, in order.** Two callers that
   share a session and its numbers can lose each other's writes to
   `STALE_SEQUENCE`. A `Client` is not shared between tasks.

## The state machine

`pkg/pact/kv/store.blood`. An ordered map from a key (bytes) to
`(value, version, create_revision, mod_revision)`, the session table, and the
member table. It is deterministic: it reads no clock and no random number,
iterates ordered maps only, and two stores given the same entries hold the
same state and write the same snapshot, byte for byte. `Status(digest)` hashes
that snapshot (FNV-1a), which is how the kill test compares nodes.

Limits (`pact.kv.Limits`; they are part of the state machine, so every member
must run with the same, and `pactd` has no flags for them):

| | |
|---|---|
| Key | 1 to 4,096 bytes |
| Value | up to 1 MiB (1,048,576 bytes) |
| Keys and values in the whole store | 256 MiB; a write beyond is refused with `STORE_FULL` |
| Sessions | 10,000; one more evicts the least recently used |
| One range answer | 1,000 pairs and 2 MiB, always at least one pair |
| One log entry | `2 * max value + max key + 128` bytes, about 2.1 MiB: below the 4 MiB the transport moves as one message |
| Client connections per member | 128 (`--max-connections`), one request at a time on each |

Commands and answers have their own versioned binary encoding
(`pkg/pact/kv/wire.blood`); an entry that does not decode is answered
`INVALID` and changes nothing, on every member alike.

**Snapshots.** A snapshot is the whole state: the bytes `PKV`, a format
version (1), the last applied index and term, the keys in order, the sessions
by id and the members by id. A snapshot of another version, cut short, with
bytes left over, or for another index than the one it is installed at, is
refused. Snapshots are **built and held in memory**, and sent to a member
that is behind in 64 KiB pieces: a node needs room for its state twice while
it takes or installs one. With the 256 MiB limit that is bounded, and it is
the reason for the limit. `--snapshot-every` (default 10,000 applied entries)
sets how often; `--keep-entries` how much log stays behind a snapshot for
followers to catch up from.

## Evidence

All numbers are from Blood 0.0.24 on Linux x86-64.

### What "linearizable" was checked with

`pact.kv.check` records what clients saw (every operation with the times it
began and ended on one clock, and its answer) and searches for an order of
the operations, consistent with those times, that a single store doing one
operation at a time would have answered the same way. The model is one
register per key with a version that counts writes: so a put that was
acknowledged with version 3 must be the third write since the key was
created, a get must return the value and version of the latest write before
it, and a delete says whether the key was there. Values are never written
twice, so every write can be told from every other. An operation without an
answer may have taken effect at any time after it began, or never, but not
twice.

The search is Blood's `verify` linearizability checker (Wing and Gong's
search with Lowe's memo), per key, complete: it tries every order.

- **`Proved`** is its verdict when the full search found an order: this
  history, as recorded, is linearizable. It is a proof about one history, not
  about the server.
- **`Sampled`** would mean a verdict from replaying a saved token instead of a
  search. It does not occur here: every history in the sweeps and in the kill
  test is searched in full, and a search that does not finish within its
  budget (20,000,000 configurations per history in the sweep, 50,000,000 in
  `pactload check`) **fails** the run as undecided. No history was undecided.

The checker returned **`Proved`** for every history it examined. The next
sections describe the workloads and failures those histories cover.

The checker itself is tested on hand-made histories
(`pkg/pact/kv/check/history_tests.blood`, permanent): a sequential and an
overlapping linearizable one pass; a stale read, a write applied twice, a
lost acknowledged write and a read of a value nobody wrote are each
`Violation`; an unanswered write is accepted at any later time or never, and
not twice.

### The sweep (simulation)

`pkg/pact/kv/sim_tests.blood`, `sweep_tests.blood`. Whole nodes (runtime,
durable store on a simulated disk, state machine, the server's request
handling) on the in-process transport, with the **real client logic**
(`pact.kv.Client`: sessions, retries, redirects) driven by the simulation's
clock. One seed is one run: three nodes at the start, five clients on four
keys and an operator who replaces two of the nodes one after the other, 3,000
steps under load and faults, then the faults stop and the cluster must
settle. The seed decides everything.

The nemesis: crash and restart (a process kill, or a power cut that loses
what was not synced, also in the middle of a write to disk, also all nodes at
once); partitions; leadership transfers; membership change by the operator
through the API (add a learner, promote it, remove an old member, again and
again); one request or reply in 40 between a client and a node lost; a store
of at most five sessions for six users, so sessions are evicted all the time;
a snapshot every 50 entries, so restarts and laggards go through snapshots.

A run passes if (1) its history is `Proved` linearizable; (2) by the log,
every acknowledged write was applied exactly once, every failed write not at
all, every write of unknown outcome at most once; (3) every range and every
serializable read shows the store exactly as it was at the revision it
names, and no linearizable answer comes from a revision older than one
already shown; (4) any two nodes that applied the same index applied the same
command with the same answer, and at the end all hold the same state; (5)
after the faults stop the cluster serves again by itself. The sweep also
fails if a fault it claims to cover never happened (`Sweep.exercised`).

| Sweep | Seeds | Histories `Proved` | Operations | Acknowledged writes | Unknown-outcome writes | Failed |
|---|---|---|---|---|---|---|
| default (`blood test`, every push) | 0 to 199 | 200 | 74,450 | 42,678 | 469 | 0 |
| large (`slow`, release build) | 200 to 20,199 | 20,000 | 7,824,560 | 4,505,628 | 45,080 | 0 |

The large sweep in more detail (`blood test --release pkg/pact/kv/ --tag
slow`, five minutes on one core):

| | |
|---|---|
| Client operations | 7,824,560 (reads 2,342,941, ranges 542,347, serializable reads checked against their revision 382,248) |
| Attempts made for them | 12,280,506; redirects followed 843,950 |
| Crashes and restarts | 212,989, of them power cuts inside a disk write 49,082, all nodes down at once 30,523 |
| Partitions, leader transfers | 83,339, 44,948 |
| Members added, removed | 39,971, 39,971 |
| Snapshots taken, installed from a leader | 56,412, 4,335 |
| Log entries applied | 5,085,295 |

### Exactly-once, in numbers

From the same large sweep. The simulation reads every node's applied log at
the end and counts, for every write a client made, how often it was carried
out.

| | |
|---|---|
| Writes acknowledged to a client | 4,505,628: each found applied **exactly once** |
| Writes that failed (the client was told "not done") | 2,369: each found applied **zero times** |
| Writes whose outcome the client was told is unknown | 45,080: each found applied at most once |
| Attempts sent again after one that may have been applied | 1,458,348 |
| Of those, repeats that reached the state machine and were answered from the session's record instead of applied again | 135,184 |
| Sessions opened; evicted | 198,011; 39,442 |

### Planted bugs

`scripts/planted_kv.sh` plants one bug at a time in the source, runs the
sweep seed by seed from 0 until the first failure, and restores the file
(also on interrupt). Without a bug it runs 400 seeds clean.

| Planted bug | Where | Caught at | By |
|---|---|---|---|
| none | | 400 seeds, no failure | |
| `local-read`: a linearizable read is answered from the member's own state without a read index | `exchange.blood` | seed 0 (first run) | linearizability check; "no answer from an older revision" |
| `double-apply`: the state machine ignores sessions and applies a repeated write again | `store.blood` | seed 0 (first run) | linearizability check; exactly-once count |
| `early-ack`: a write is acknowledged before it is applied (answered from a guess when the wait times out) | `exchange.blood` | seed 0 (first run) | linearizability check; exactly-once count |

A first form of `early-ack` (acknowledge on timeout with what a local read
shows) was **not** caught in 400 seeds, because a timed-out write was nearly
always applied a moment later and the guess was right; the form in the table
guesses before proposing and is caught at once. That a wrong
acknowledgement which happens to come true is invisible to a black-box check
is a limit of the method, not of this sweep.

The double-apply bug was also built into a `pactd` and put under the kill
test: two of three runs failed ("the history is not linearizable"), one
passed because no retry happened to be applied twice in it.

### Real processes: the kill test

`scripts/kill_test.sh N` (its header says exactly what it does) builds
`pactd`, `pactctl` and `pactload`, starts three `pactd` processes on
localhost with data directories under a temporary directory, and runs
`pactload` against them: five clients through the real client library over
real sockets, each write a value never written before, the keys rotated
every four seconds so that no key's history grows too long to check, every
operation recorded with its times and its answer. Under that load:

1. N rounds: SIGKILL one node at a random moment (the leader in every odd
   round, any node in the even ones), restart it 0.2 to 1.5 s later;
2. one SIGTERM: the node must stop in order and exit 0;
3. a fourth node is added as a learner and promoted, an old member is
   removed and stopped;
4. all three members are killed at once and restarted.

At the end the workload reads every key it used once more, and the script
requires: the members agree on a leader and report the same applied index
and the same digest of their state; `pactload check` finds the recorded
history linearizable (the model's version counter makes a lost acknowledged
write, and a write applied twice, impossible to explain); no process ended
except by the script's own signals; every orderly stop exited 0; no node
logged an error.

Runs of the last builds, all passed (in every one of them no write ended
with an unknown outcome: the client's retries under its sessions settled
them all):

| Runs | SIGKILL rounds each | Seconds each | Operations checked per run |
|---|---|---|---|
| 16 | 5 | 20 to 30 | 14,000 to 28,000 |
| 1 | 25 | 82 | 108,705 |

Before that, 23 runs with 5 rounds and one with 25 were made on earlier
builds. One of them failed, and the fault was the script's: it took its
ports from a range that overlapped the one the kernel hands to outgoing
connections (from 32768 on Linux), a client's connection got the port the
fourth node was about to bind, and the node exited with code 1 ("Address
already in use"). The ports are now taken from below that range.

In CI it is its own job (`kill`).

**It can fail.** `KILL_TEST_PLANT=lose-disk` deletes the data directories of
two members after all three have been killed: the test fails ("no agreed
leader ... within 45 s"; the two empty nodes refuse to invent a cluster and
the third cannot elect itself). With the double-apply bug built in it fails
on the history, as said above.

**What SIGKILL does not show.** A killed process loses nothing it has
written: the kernel still has it. The kill test therefore shows that a node
recovers from stopping at any point of its own code, that clients ride
through it, and that the real sockets, signals and files work; it does not
show that the store syncs before it acknowledges. The store cannot be told
not to sync (`docs/store.md`), so there is no "syncing off" switch to plant.
Durability under power loss is covered where it can be controlled: the
store's own power-cut sweeps (`docs/store.md`), and this sweep's power cuts
(49,082 inside a disk write in the large run).

### The API on sockets

`pkg/pact/kv/live_tests.blood`, in every `blood test`, on 127.0.0.1 with
three whole nodes:

- every operation over real sockets: reads and writes, ranges with paging,
  sessions, serializable reads, redirects from followers to the leader,
  limits (key, value, message size), bad input, status, snapshot, and a
  membership change (add, promote, remove) through the API;
- three clients keep writing while the leader is stopped, comes back, and
  the leadership is moved: 450 writes, each acknowledged and found applied
  exactly once (a typical run: 474 attempts, 9 redirects, 21 attempts sent
  again after one that may have been applied);
- garbage on the socket, a call that is not ours, more connections than
  allowed, and a stop with clients connected.

Each of these tests holds a block of sixteen loopback ports of its own, below
the range the kernel gives out by itself. The first version asked the kernel
for a free port and closed it again, and failed twice in about fifty runs
beside other socket tests: once two of a test's addresses were the same port,
and once a read at a node that had stopped was answered. The first is the
kernel giving one port twice; the second is most likely another test's node
that was given the port in the meantime, which was not confirmed: it did not
happen again before the change.

State machine and codec tests (`store_tests.blood`, 14 tests) cover
versions, compare-and-swap, ranges and their budgets, limits, sessions
(repeat, stale, unknown, closed, evicted), snapshot round trips and refused
snapshots, the member table, byte-identical replicas on random logs, and
random bytes against the decoders.

## What is not covered

- **The simulation does not run the gRPC layer.** It runs the server's
  request handling and the client's logic with requests handed over
  directly; framing, connections and the generated code are exercised by the
  socket tests and the kill test, which have far fewer runs and no
  partitions.
- **No partitions between real processes.** The kill test kills and stops
  processes; it does not cut the network between them. Partitions are in the
  simulation only.
- **No real power cut**, as said above.
- **Clock skew and pauses** of real processes (a stopped process that
  continues later) are not tested with real processes. No safety property
  uses a clock; the simulation's nodes share one clock.
- **The checker's model is per key.** Range reads are not in the history
  that the linearizability search sees; they are checked separately, against
  the store as it was at the revision each answer names.
- **Long histories.** A key's history is searched in full, which is feasible
  because the workloads keep histories per key short (four keys and 3,000
  steps in the simulation; rotating keys in `pactload`). A history the
  search cannot finish is reported as undecided and fails; it is not passed.
- **Large values and a full store** are tested at the state machine and once
  over sockets, not under the nemesis.
- **The API between implementations** is exercised as far as the mixed-cluster tests go (`docs/interop.md`): its
  messages are checked against Go protobuf byte for byte (`interop/go/kv`),
  `pactctl` and `pactload` run unchanged against a Go server of the same
  `.proto` (`gopactd`) in every scenario of `interop/mixed.sh`, and a grpc-go
  client gets the same answers to 29 calls from a `pactd` follower and a Go
  follower (`interop/go/cmd/apicompare`). A leader's answers are not
  compared field by field, and there is no Go client library
  ([interop.md](interop.md)).
- **No TLS, no authentication, no authorisation.** Anyone who can reach the
  client port can read, write and change the membership.
- **No restore tool.** A snapshot is a member's state; putting one into a new
  cluster is not implemented (`operations.md`, "Backup").
- **No watch, no transactions over several keys, no leases, no compaction of
  history** (the store keeps only the latest value of a key).
