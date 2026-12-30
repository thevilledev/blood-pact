# The node runtime

`pkg/pact/runtime` (package `pact.runtime`) is the event loop of one node. It
sits between the node driver (`pact.node`, `docs/node.md`) and a transport
(`pact.net`, `docs/net.md`), and gives the rest of the process one way in: a
queue of requests, each of which gets exactly one answer.

This document describes the runtime as built, the contract a server on top of
it can rely on, and what the tests showed. The numbers are in
[The tests](#the-tests); what is missing is in [Not covered](#not-covered).

## The parts

| File | What |
| --- | --- |
| `runtime.blood` | `Config`, `Runtime` (`open`, `turn`, `run`, `release`, `close`), `serve`, the identity file |
| `request.blood` | `Request`, `Change`, `Answer`, `Refusal`, `Port`, `Ticket`, `Stage` |
| `members.blood` | `Member`, the context bytes of a membership change, `Book`, `Machine`, `Query` |

A `Runtime<M>` owns a `pact.node.Node`; nothing else touches the driver. `M` is
the application's state machine: it implements `pact.node.StateMachine` and
`pact.runtime.Query` (one method, `query(request) -> bytes`, which answers a
read from the state as it is).

The runtime does not hold the transport or the port. Both are handed to every
call:

```blood
let rt = Runtime.open(dir, config, start, app)?   // nothing runs yet
rt.run(transport, port)                           // until a stop or a failure
let exit = rt.close(port)                         // answers what is unanswered, closes the store
```

`Runtime.turn(transport, port)` is one pass of the loop and never blocks;
`run` is `turn` in a loop with a sleep. The deterministic tests call `turn`
themselves, with a test clock, so that no thread and no real time is involved.

`serve(dir, config, start, app, listener, port)` is the whole life of a node on
the network transport: it makes the `GrpcTransport`, runs it on a task, runs the
loop, and takes everything down again in order.

## The loop

One turn takes one batch of inputs and handles it:

1. **Transport events.** Everything the transport has: a received message goes
   to `Node.step`, `Unreachable` to `Node.report_unreachable`, a snapshot's
   outcome to `Node.report_snapshot` (`Finish` or `Failure`; the driver's
   contract says every `MsgSnap` must be reported, and the transport reports
   every one). A message whose sender the address book knows as removed is
   dropped and counted (`Stats.from_removed`): the transport does not know who
   is a member, and a node that was removed while it could not hear still
   stands for election.
2. **The clock.** One `Node.tick` for every `tick_ms` that has passed on
   `std.sys.Clock`. After the messages, so that a heartbeat that was waiting is
   seen before the ticks that would have missed it. At most two ticks are made
   up in one turn; the rest are dropped and counted (`ticks_skipped`). A loop
   that was held up by a slow write must not mistake the time it lost for
   silence from its leader.
3. **Requests.** Up to `max_batch` requests are taken from the port and started
   (see [Requests](#requests)). Everything a turn takes shares what follows.
4. **`Node.advance_ready`**, once. The driver persists what the batch produced
   (one synced write per `Ready`), collects the messages that may leave now,
   applies what is committed. If it fails, the loop ends there: nothing of the
   failed write is sent or answered.
5. **The peer table**, if a membership change was applied or a snapshot
   installed: new peers are added and moved ones re-addressed before step 6,
   because some of the messages may be for a peer that was added in this very
   turn.
6. **`Transport.send`** with the driver's messages. This is after the write of
   step 4, which is the order the driver's contract requires; `send` never
   blocks.
7. **`Node.sync`**, if a membership change was applied: what a node knows of
   the configuration after a restart is what it had applied and made durable
   (`docs/node.md`, "Removing a node").
8. **Answers.** Every waiting request whose outcome is now known is answered:
   applied, lost, unknown, a read whose index has been reached, a transfer that
   has taken place, a deadline that has passed.

Between turns `run` sleeps until the next tick is due, or until the port's bell
rings: a request arrived, or the pump brought events.

### Two things to wait for

The loop has to wake for a request and for a transport event, and Blood's
channels wait on one channel at a time. So the port has a bell (a channel that
holds one token), and when the transport is the network one, a **pump** task
(`pump`) is the only reader of the transport: it waits on the transport's
inbox, moves what arrives to the port and rings. The loop then waits on the
bell alone (`Config.pumped`, set by `serve`). Without a pump, as with the
in-process transport in tests, the loop polls the transport itself every turn
and sleeps at most `poll_ms`.

### Group commit

Requests that are in the queue when a turn starts are proposed one after the
other and then persisted together: the driver hands the core's whole `Ready` to
the store as one synced batch. `pact.node.Stats.writes` counts those batches,
`Stats.batches` the turns that proposed something, `Stats.proposals` the
entries. Measured (see the tests): 200 proposals that arrive together cost the
leader one write and each follower one; the same clients one after another cost
one write each.

## Requests

`Port.submit(request, timeout_ms)` queues a request and returns a `Ticket`, the
claim on its answer; `Port.call` does that and waits. `submit` never blocks.
`Port.propose`, `read`, `change`, `status` and `stop` are shorthands.

| Request | What it asks |
| --- | --- |
| `Propose { data }` | replicate a command and apply it |
| `Change(change)` | a membership change: `AddVoter`, `AddLearner`, `Promote`, `Remove`, `Update` (a new address), `Replace` |
| `Read { query }` | a linearizable read: `Query.query(query)` on the state once this node has applied everything that was committed when the request arrived |
| `Transfer { to }` | hand leadership to voter `to` |
| `Status` | the node's status, the members, the peer table, the counters |
| `Snapshot` | snapshot the state machine now and compact the log |
| `Stop` | end the loop |

### The request contract

Every request gets exactly one of these answers. The third column is what the
caller may conclude.

| Answer | When | The caller knows |
| --- | --- | --- |
| `Applied { index, term, result }` | the command or change is committed and was applied here at `index`; `result` is the state machine's answer | it happened, once |
| `Read { index, result }` | the read was served from the state as of `index` | the result reflects every write acknowledged before the read was sent |
| `Status(..)`, `Done` | status; a transfer, snapshot or stop carried out | it happened |
| `NotLeader { leader, address }` | this node does not lead. Nothing was proposed. `leader` and `address` name the leader it knows; zero and empty if it knows none | it did not happen; go to `address` |
| `Lost` | the proposal was in this node's log and another entry was committed in its place | it did not happen and will not |
| `Refused(why)` | see below | it did not happen |
| `ShuttingDown` | the node is stopping or has stopped; the request was not started | it did not happen |
| `Unknown` | the proposal was in this node's log when the node stopped or failed, or the log was replaced by a snapshot before its fate was seen | **nothing.** It may have been applied, or may still be |
| `TimedOut` | the deadline passed before any of the above | **nothing**, for a write. A read or a transfer that timed out had no effect that matters |

`Answer.may_have_happened` is true for the first three rows and the last two.

`Refused` carries the reason: `Overloaded` (the queue is full; answered by
`submit` itself, at once), `Busy` (the leader takes no proposals right now: a
transfer is under way, or it holds `max_uncommitted_bytes` of commands that
are not committed), `Removed` (this node has
been removed from the cluster), `Invalid` (an empty command, an address that is
not `host:port`, an id that is zero or was removed before, a member that does
not exist, a transfer to a node that is not a voter, more members than
`max_members`), `TooLarge` (a command over `max_command_bytes`),
`ChangeRefused` (the leader would not take the membership change: an earlier
one is not applied yet, or it does not fit the configuration).

What follows from the table for a client:

- **Retry freely** after `NotLeader`, `Lost`, `Refused` and `ShuttingDown`.
- **Do not blindly retry** a write after `Unknown` or `TimedOut`: the first
  attempt may still be applied, and the runtime does not de-duplicate. A client
  that must retry needs commands that are idempotent, or its own request ids
  checked by its state machine. (The live test's clients never repeat such a
  command, and the test checks that it is there at most once.)
- A success is never a guess. `Applied` is only said after the entry was
  applied on this node at the index and term it was proposed with; a leader
  that has lost its quorum cannot say it.

### Deadlines

Every request carries one: `timeout_ms` from the moment of `submit`, on
`std.sys.Clock`. The loop answers `TimedOut` in the first turn after the
deadline. A request whose deadline has passed before the loop takes it is not
started at all. As a net under that, `Ticket.wait` stops waiting two seconds
after the deadline even if the loop has not answered (it may be stuck in a
write to a dead disk) and reads `TimedOut`. So no caller waits for ever, as
long as its clock moves.

A deadline does not withdraw a write. A proposal that timed out stays in the
log and is applied if it commits.

### Followers do not forward

A proposal or a change at a node that does not lead is answered `NotLeader`
with the leader's id and address, and nothing is proposed
(`disable_proposal_forwarding` is set in the core as well). Forwarding would
leave the caller without an answer: a forwarded proposal's fate is only known
to the leader. Reads are different: any member that knows a leader serves
them. It asks the leader for a read index (`MsgReadIndex`), waits until it has
applied that far, and answers from its own state.

A read that has no read index after `read_retry_ticks` asks again, under the
same name: the request is a message like any other and is lost with its
connection or with its leader. The name of a read is the node's id, the number
of this start of the node (see [the identity file](#the-identity-file)) and a
counter, so that an answer to a read of an earlier life of the node cannot
serve one of this life.

## Membership and addresses

The transport needs an address for every peer. A node that restarts, or that
is caught up by a snapshot, must know them without being told again. So the
addresses are replicated state, kept in three places that are always in step:

1. **In the log.** A change that adds or re-addresses a member carries the
   member's address in the context bytes of the configuration change, as etcd's
   servers carry their member records: `PMA1`, then per member its id (8 bytes,
   big-endian), the length of the address (1 byte) and the address
   (`encode_context`). The first members' addresses are in the context of their
   bootstrap entries (`pact.node.Options.contexts`).
2. **In every node's `Book`.** `Machine<M>` wraps the application's state
   machine. The driver tells it of every applied configuration change with the
   change's context and the configuration it left
   (`StateMachine.conf_change`), in log order with everything else, and the
   book follows: addresses in the context are taken for the ids the
   configuration names; an id the configuration no longer names (as voter,
   learner, outgoing voter or learner-to-be) is dropped from the book and
   noted as removed. During a joint change the outgoing voters therefore keep
   their addresses until the joint configuration is left.
3. **In the snapshot.** The state machine snapshot is `PRS1`, the length of the
   encoded book, the book, then the application's snapshot. A snapshot from
   the leader brings the addresses; a node's own snapshot keeps them across
   compaction.

Every node that has applied the same log prefix holds the same book. Context
bytes that are not in this format move no address (a change made by other
software is applied as a configuration change and nothing else).

### The peer table

After a turn that applied a change or installed a snapshot, the runtime brings
the transport's table in step with the book: `add_peer` for a member it had
not told the transport of, `update_peer` for one whose address differs. Both
happen before the turn's messages are sent.

A peer the book has dropped stays in the transport for `linger_ticks` more
ticks and is then removed. `Transport.remove_peer` drops what is queued for the
peer, and the last messages to a removed node are the ones that let it see its
own removal.

Until the book names this node itself, the addresses given at start
(`Start.Join { peers }`) are in the table as well: a node that joins has an
empty log and must be able to answer the leader that is filling it.

**Guests.** The book follows what a node has *applied*. A member that is
behind does not have the members that were added after that point, and one of
those may be its leader: the member hears it and, without an address, cannot
answer; the leader never learns what the member lacks and never sends it, for
as long as it leads. So every runtime tells its transport its own address
(`Transport.advertise`, from the book or, before that, from `Start`), the
transport says it to the peers it connects to, and the receiving side reports
a sender that is not in its table (`Event.Introduced { id, address }`). The
runtime takes such a node as a peer on its word (`Stats.peers_met`): at most
four at a time, never one the book knows as removed, and only until the book
has an address for it, which then wins. etcd does the same by sending the
sender's URLs with every stream. The cluster id must match, as for every
message; like the rest of the transport this trusts the network
(`docs/net.md`, "TLS").

### Changes

| `Change` | Configuration change | Context |
| --- | --- | --- |
| `AddVoter { id, address }` | `ConfChangeAddNode` | the member |
| `AddLearner { id, address }` | `ConfChangeAddLearnerNode` | the member |
| `Promote { id }` | `ConfChangeAddNode` for a learner | none: the address stays |
| `Remove { id }` | `ConfChangeRemoveNode` | none |
| `Update { id, address }` | `ConfChangeUpdateNode` | the member with its new address |
| `Replace { old, id, address }` | `ConfChangeV2`: add `id`, remove `old`, joint, left automatically | the new member |

An id is used once: a change that would add an id the book knows as removed is
refused. A second change while one is not yet applied is refused by the leader
(`ChangeRefused`); ask again.

`Update` is how a node moves: start it on its new address, then make the
change at the leader. Until the change is applied the others dial the old
address; the moved node's own connections work at once, so it keeps hearing
what it needs only if it is a follower that the leader can still reach. Moving
the leader this way costs an election.

## The life of a cluster

### A new cluster

Every first member is started with the same list:

```blood
serve(dir, config, Start.New { members: [m1, m2, m3] }, app, listener, port)
```

The driver writes one committed `ConfChangeAddNode` entry per member, each
with the member's address as context, exactly as etcd's `StartNode` does. The
nodes are identical in what they hold and elect a leader. `Start.New` on a
directory that already holds the node is a restart; the list is then ignored.

### A node joins

1. At the leader: `Change.AddVoter { id, address }` (or `AddLearner`, then
   `Promote` once it has caught up, which does not put the quorum at risk
   while it is behind).
2. Start the new node on an empty directory with
   `Start.Join { peers }`, where `peers` are current members with their
   addresses: at least the leader, best all. The order of 1 and 2 does not
   matter.

The new node has no configuration and does nothing until the leader reaches
it. It then receives the log, or a snapshot if the leader's log no longer
reaches back far enough, and with either the addresses of all members. Once
its book names it, the list given at start is no longer used.

### A restart

```blood
serve(dir, config, Start.Restart, app, listener, port)
```

needs the data directory and the node's own listen address, nothing else. The
book comes from the stored snapshot and the log entries after it. The peer
table is rebuilt from the book before the first message is sent.
`Start.Restart` on a directory that holds no node fails with `Error.NoData`.

### Removal

`Change.Remove { id }` at the leader. When the change is applied:

- **The others** drop the node from their book. They stop hearing it (step 1 of
  the loop) and, `linger_ticks` later, stop keeping a connection for it.
- **The removed node**, if it sees the change applied, knows: `Status.removed`
  is true and it answers every proposal, change, read and transfer with
  `Refused(Removed)`. It keeps running and keeps answering its peers until it
  is stopped. When may it be stopped and its directory deleted? The rule is in
  `docs/node.md`, "Removing a node": once every voter of the new configuration
  has applied the change (`Status.node.applied` at each is at least the index
  the change was `Applied` at; the runtime makes that durable in the same
  turn, step 7 of the loop).
- **A leader that removes itself** commits the change, applies it, and steps
  down (`step_down_on_removal`). The others elect after an election timeout.
  Moving leadership first (`Transfer`) avoids that pause.

A node that was removed while it could not hear the others never learns of it:
after the change is applied nobody sends to it, and the transport carries no
"you are not a member" notice. It goes on standing for election; the members
drop its messages. Its operator has to stop it. `Status.removed` being false is
therefore not proof of membership; the leader's `Status.members` is.

### Guards

- **The wrong cluster.** `Config.cluster_id` is checked three times: the data
  directory carries it (below), the transport's probe refuses a peer of
  another cluster or with another id before any message is sent, and every
  message envelope carries both (`docs/net.md`). The runtime hands its
  cluster id and node id to the transport (`Config.transport`); the refusals
  themselves are the transport's and are tested there, not a second time with
  whole nodes.
- **The wrong directory.** <a id="the-identity-file"></a>`<dir>/identity`
  holds the cluster id, the node id and the number of starts, with a checksum
  (32 bytes: `PID1`, three 8-byte big-endian numbers, CRC-32C). It is written
  (temporary file, sync, rename, directory sync) the first time a directory is
  used and checked before anything else is opened. Another cluster's or another
  node's directory fails with `Error.WrongIdentity`; a damaged file with
  `Error.Identity`. Nothing is guessed.
- **Two processes on one directory.** The store's lock: the second `open`
  fails with `Error.Node(Stopped { phase: Open, cause: Store(Locked) })`. The
  count of starts is only raised once the lock is held, so the loser changes
  nothing.

## Shutdown

The loop ends on a `Stop` request or when the driver fails. A store error is
fatal to the node (`docs/node.md`): the loop ends, and `Runtime.close` and
`serve` answer with `Exit.Failed(failure)`, which names the phase and the
cause. The process must start the node again from its directory.

`Stop` is answered `Done` in the turn that takes it. Then, in `serve`, in this
order:

1. `Runtime.release`: the port is shut, so that `submit` answers
   `ShuttingDown` from now on, and every request without an answer gets one. A
   proposal that is in this node's log is `Unknown`: the others may still
   commit it. Everything else (reads, transfers, requests still in the queue,
   including those that were behind the `Stop`) is `ShuttingDown`.
2. The transport is stopped and its tasks and the pump are joined.
3. `Runtime.close`: the driver makes a held-back commit index durable and
   closes the store, which releases the directory's lock.

When `serve` returns nothing of the node is left but the listener and the
port, which are the caller's to close. A port serves one loop: a node that is
started again gets a new one.

`Port.stage()` says from outside how far this has come: `Serving`, `Answered`
(after 1), `Offline` (after 2), `Closed` (after 3, and when a node failed to
open at all). It only moves forward. A supervisor that has sent `Stop` and
does not see `Closed` after a while knows which step is stuck; the live test
uses it for exactly that.

A node that is to be stopped while it leads should hand leadership over first
(`Transfer`): otherwise the others wait an election timeout.

## Settings

`Config`, with the defaults:

| Field | Default | |
| --- | --- | --- |
| `cluster_id`, `id` | | required; `id` not zero |
| `tick_ms` | 100 | one Raft tick |
| `election_ticks`, `heartbeat_ticks` | 10, 1 | |
| `pre_vote`, `check_quorum` | true, true | |
| `max_batch` | 1024 | requests taken per turn |
| `max_command_bytes` | 1 MiB | at most 4,000,000: an entry must fit one transport message |
| `max_append_bytes` | 1 MiB | the core's `max_size_per_msg`. Not zero in practice: zero means one entry per message |
| `max_inflight` | 256 | the core's `max_inflight_msgs` |
| `max_uncommitted_bytes` | 64 MiB | the core's `max_uncommitted_entries_size`: beyond it a leader answers `Busy`. Zero is no limit |
| `snapshot_every`, `keep_entries` | 10000, 5000 | the driver's snapshot policy |
| `max_members` | 12 | the transport is given room for four more |
| `linger_ticks` | 10 | how long a dropped peer stays in the transport |
| `read_retry_ticks` | 5 | when a read asks again for its index |
| `poll_ms` | 1 | without a pump: the longest sleep between looks at the transport |
| `pump_slice_ms` | 50 | how often the pump looks for the end of the loop |
| `seed` | 0 | election timeouts, reconnection delays |
| `store`, `net` | defaults | passed to `pact.store` and `pact.net` |

The request queue's size is the `capacity` of `Port.new`.

## Limits

What is bounded, and by what:

| What | Bound |
| --- | --- |
| Requests waiting to be taken | the port's `capacity`; beyond it `Refused(Overloaded)`, at once |
| Requests taken in one turn | `max_batch` |
| Commands a leader holds uncommitted, and with them the proposals waiting for an answer | `max_uncommitted_bytes`; beyond it `Refused(Busy)`. The core always lets one proposal through when nothing is uncommitted, so one command of up to `max_command_bytes` can come on top |
| The time any request waits | its deadline, plus one turn; for a blocked caller, plus two seconds at most |
| Reads, transfers and status requests waiting | their deadlines only: there is no count limit. A caller that sends reads without end at a node that has no leader fills memory until the deadlines pass |
| Members | `max_members` (12) |
| A member's address | 255 bytes, `host:port` |
| Peers in the transport | the members, those that linger, and at a joining node the list it was started with: `max_members + 4` |
| Ticks made up after a pause | two per turn |

What is not bounded by the runtime: the size of the state machine's snapshot
(the driver holds it in memory, `docs/node.md`), and the transport's events
between two turns (the transport bounds what it holds per peer, `docs/net.md`;
the pump's channel to the loop is not bounded, and is drained every turn).

Everything the loop does, it does on one task. A write to the store blocks
the loop for as long as the `fsync` takes, and so do `StateMachine.apply` and
`Query.query`: both must be quick. While the loop is blocked, requests wait in
the queue and messages in the transport.

## What a server on top must know

- **An answer of `Unknown` or `TimedOut` to a write decides nothing.** The
  runtime does not de-duplicate. A server that retries for its clients needs
  request ids that its state machine checks.
- **`NotLeader.address` is the leader's transport address**, the one the nodes
  dial each other on. A server whose clients use another port has to keep that
  mapping itself (for example in its own state machine, fed from its
  commands), keyed by `NotLeader.leader`.
- **Followers do not forward writes.** A client goes to the leader. Reads are
  served by every member.
- **One port per life.** After `serve` returns, close the port and make a new
  one for the next start. Callers of the old port read `ShuttingDown`.
- **A store failure ends the node** with `Exit.Failed`. Nothing is retried
  inside. Start the node again from its directory; if that fails as well, the
  failure names the phase and the cause.
- **A removed node does not stop itself.** It refuses requests
  (`Refused(Removed)`) and waits to be stopped; a node removed while it was cut
  off does not even know. Use the leader's `Status.members` to decide, and the
  rule in `docs/node.md` for when the directory may go.
- **An id is used once**, and membership changes go one at a time.
- **No authentication and no encryption**: the transport has neither
  (`docs/net.md`). The cluster id guards against mistakes, not against anyone.
- **The clock** is `std.sys.Clock`: ticks, deadlines and nothing else come from
  it. No safety property depends on it (the core's `check_quorum` and
  read-index reads do not use leases); a clock that jumps costs elections and
  early or late timeouts.
- **Threads.** `serve` runs the loop on the caller's task, and forks the
  transport and the pump on `std.tasks.Tasks`. With `PoolTasks` the pool keeps
  its worker threads after the node has ended; they are not a leak, and the
  live test checks that a second node's life does not add to them.

## The tests

`blood test pkg/pact/runtime/`: 29 tests. Three groups, selected with
`-k "mem:"`, `-k "sim:"` and `-k "live:"`, and two unit tests of the context
bytes and the address book.

### Deterministic (`mem:`), 29 tests

Whole nodes (runtime, driver, core, durable store) on the in-process transport
(`MemNetwork`), the simulated file system and a test clock. No thread, no
socket, no real time: the test turns every node itself, in an order and with
steps of time (1 to 4 ms against a 10 ms tick) drawn from the seed. 24 of the
25 take a seed; the default run uses 8 seeds each, CI runs seeds 0 to 199
(4,800 runs, under a minute), and the same sweep passed here on the final
code.

The state machine of the tests (`Ledger`) keeps every command it applies, in
order, and does not de-duplicate, so that a command applied twice is seen.
After each scenario `Mem.check` compares all nodes (same commands in the same
order, same applied index, same members and addresses) and the clients'
record against the state: every command answered `Applied` is there exactly
once, every command answered with a definite "no" is absent, every
`Unknown`/`TimedOut` at most once, and nothing is there that no client sent.

| Test | What it shows |
| --- | --- |
| three nodes elect | one leader; every node's book and peer table hold all addresses |
| five nodes, clients at every node | 60 proposals at once, 12 at each node: the leader applies its 12 and returns the state machine's answer with each, the followers answer the other 48 `NotLeader` with the leader's id and address |
| linearizable read at any node | right after each acknowledged write, before the followers have had a turn, a read at each of the three nodes sees it, at an index not below the write's: a follower waits rather than answer early |
| leader stops, restarts | the others elect and go on; the old leader comes back with `Start.Restart` and catches up |
| leader cut off | its clients get `TimedOut`, then `NotLeader`, and `Lost` or `Unknown` once the cut ends; never `Applied`; reads likewise never answer |
| leader that cannot commit | with `max_uncommitted_bytes` at 1000, three 308-byte commands are held and three more are `Busy`; after the cut the three commit |
| fourth node by log, by snapshot | started empty with `Start.Join`; in the second case the leader's log has been compacted and the node gets a snapshot, addresses included; restarted alone afterwards it knows its peers |
| removed follower; leader removes itself; removed behind a partition | the removed node refuses requests; the others drop it from the peer table after `linger_ticks`; a removed leader steps down; a node that never saw its removal is not heard (`from_removed` counts) |
| replace in one joint change | add and remove together; the joint configuration is left; the old node is gone from every book |
| re-address | `Update` reaches every book and every transport (`update_peer`) |
| a member that does not know its leader; a removed node's word | a follower is cut off while a fourth node is added and made leader; after the cut it has no address for its leader, takes it as a peer on its word (`peers_met` 1) and catches up; with `Runtime.meet` switched off the test fails ("did not converge"). A node the book knows as removed is not taken, whatever it says |
| the transport is told | a recording transport sees `add`, `update` and, five ticks after the change, `remove`, for exactly the changes made, in order, with the addresses; messages were sent to both new peers |
| leadership transfer | `Transfer` to a voter is `Done` once it leads; to a non-voter `Invalid`; at a follower `NotLeader` |
| group commit, and its control | below |
| stop | `Stop` is `Done`; five proposals in the log are `Unknown`; two reads, a transfer and three requests behind the stop are `ShuttingDown`; a late caller is told at once; the port's stage moves |
| full queue, deadline | of ten proposals sent to a queue of four before the loop's turn, six are `Overloaded` at once and four are applied; a request with no time at all is `TimedOut` and not started |
| refusals | every `Refusal` except `Overloaded` and `Busy`, and that nothing was done |
| no leader | one node of three alone, and a joiner nobody has added: proposals, reads, changes and transfers are `NotLeader` with leader 0 and no address |
| data directory | `Restart` on an empty directory, a second open (lock), another node's and another cluster's directory, a damaged identity file, the count of starts, invalid settings |
| failed write | the disk is cut under a write: the loop ends with `Exit.Failed`, phase `Save`; the three proposals in flight are `Unknown`; after the power cut the node restarts from its directory and goes on |
| two controls | below |

**Group commit, measured.** On three nodes, 200 proposals submitted to the
leader before its turn: the leader's driver makes **1** synced write for all
of them and each follower **1** (`pact.node.Stats.writes`), in one batch
(`Stats.batches`). The same clients one after another, each waiting for its
answer: 50 proposals, 50 writes. And the control: with `max_batch` at 1, 40
proposals that arrive together cost 40 writes, so the saving is the batching
and nothing else.

### Shown to fail

`scripts/planted_runtime.sh` plants one bug at a time in `runtime.blood`, runs
the 24 seeded `mem:` tests on two seeds and restores the file. The last run:

| Planted bug | Tests that fail | Among them |
| --- | --- | --- |
| `unsent`: the turn's messages are not handed to the transport | 21 of 24 | three nodes elect |
| `stale-peers`: the peer table is not brought in step after a change | 10 | a fourth node starts empty |
| `early-ack`: a proposal is answered `Applied` when it is appended | 8 | a leader cut off answers no request as a success |
| `mute-stop`: a stop leaves the waiting requests unanswered | 2 | a stop answers every request |

Two controls stay in the suite: with a transport that drops every message
nobody is elected, and with a peer table that is frozen a new node hears
nothing. The limit test above was run once with the limit out of reach and
failed ("a request was never answered").

### On the network simulator (`sim:`), 1 test

**This group is smaller than planned, and the reason is outside this
repository.** Blood's network simulator runs tasks as fibers, which exist
under the VM engine only, and the VM refuses a test that reaches the durable
store: Blood's `kv` package, on which `pact.store` is built, needs native
execution ("host effects require native execution", toolchain 0.0.24). A whole
node cannot run there, with any state machine. `pact.store` and the core were
not to be changed for this, and a trait method in Blood cannot need a service,
so the driver cannot be swapped for a volatile one behind an interface either.

What does run on the simulator is the runtime's network half: two
`GrpcTransport`s, the pump and a port (`sim_tests.blood`, 8 seeds in the
default run, 32 in a manual sweep; VM engine only, so a `--release` run of
the package refuses it, as it does the transport's simulator tests). Messages
arrive at the port in order and ring the bell; a partition's `Unreachable`
comes through the pump once; the uncut direction keeps delivering; after the
heal the peer is reached again; when the port is shut the pump ends within
one slice; no socket is left.

Not shown on the simulator, therefore: an election and commits over gRPC
under simulated partitions, and a snapshot through the snapshot stream to a
runtime. The first and the last are shown on real sockets below, without
partitions; partitions with whole nodes are shown on the in-process transport
above; the transport's own behaviour under partitions and its snapshot stream
are shown on the simulator in `pkg/pact/net` (`docs/net.md`).

### Live (`live:`), 1 test

Three, then four runtimes in one test process, each with `serve` on its own
task: real sockets on `127.0.0.1` (ports the system hands out), real
temporary directories with the real store, the real clock, a 50 ms tick. The
story:

1. The three elect. If node 3 leads it hands leadership over (`Transfer`). A
   client at a follower is told the leader's address.
2. Six concurrent clients send 50 commands each, starting at different nodes
   and following `NotLeader`.
3. Node 3 is stopped (`Stop`, `Done`, its task ends, a late request reads
   `ShuttingDown`). Four clients send 30 commands each to the two that are
   left.
4. Node 3 is started again with `Start.Restart` on a new port and catches up
   to the leader's last index; its identity file counts two starts.
5. `AddVoter` for node 4, which starts on an empty directory with
   `Start.Join`. The log has been compacted meanwhile (`snapshot_every` 100),
   so it is caught up by a snapshot through the transport's snapshot stream.
   Two clients send 40 commands each to the four.
6. All four have applied the same index and give the same digest of their
   state; each of the 500 commands that was acknowledged is there exactly
   once, an unacknowledged one at most once; node 4 installed a snapshot and
   knows four members and three peers.
7. All four are stopped. Every `serve` returns `Stopped`, nothing listens on
   the four ports, and the [descriptor count](net.md) returns to its
   previous value after excluding the pool's wake handles. A fifth node's whole life afterwards does not raise the
   number of threads (the pool's workers stay; see above).

One run: 500 acknowledged, none open, 507 attempts, 5 redirects, 170 synced
writes at the leader for the 300 commands of step 2 (six clients, each waiting
for its answer: at most six commands can share a write).

Nothing in the test sleeps for a fixed time to let something happen: every
step waits for a condition with a deadline, clients give up after a minute
with the last answer they got, a stage that failed stops the story and reports
the state of every node, and a node that does not reach `Port.stage() ==
Closed` within 30 seconds of its stop is reported on standard error before
its task is joined.

**Repetition.** On the final code the test passed 190 times in a row: 40 in
the tree by itself, and 150 in a copy of the tree while the other checks kept
the machine's four cores busy. The version just before it (the same test,
before `max_uncommitted_bytes` existed) passed 400 times in a row.

**One hang is unexplained.** An earlier version of the test, which had no
give-up in its clients and no watch on the shutdown, ran into its 300-second
limit once in its first 32 runs. Where it hung is not known: that version said
nothing about a wait that never ended, and the hang has not come back in the
835 runs since (245 of the old test with progress marks added, 590 of the
present one). Every wait on a request is bounded, so the candidates are a
client working through fifty commands that each time out, a `serve` that does
not return after its stop, or the task pool. The present test would name the
stage and the state of the nodes. This is an open question, not a fixed bug.

**A race in the test's choice of ports, found later.** At first the test got
its addresses by binding port 0 and closing the socket again. The kernel now
and then gives such a port out twice: in the key-value server's socket tests,
which did the same, one run had a node's peer and client address be the same
port, and one had a read at a stopped node answered, most likely by another
test's node that had been given the port. The socket tests of `pkg/pact/runtime` and `pkg/pact/kv` now each
hold a block of ports below the range the kernel gives out by itself, with
the block's first port bound for as long as the test runs. Whether the hang
above was this race is not known.

## Not covered

- **Whole nodes on the network simulator**, as explained above.
- **Partitions, loss and delay between runtimes on real sockets.** The live
  test stops and starts nodes; it does not cut links.
- **Several processes, a killed process, a machine that loses power.** The
  live test is one process and stops its nodes in order. The store's
  behaviour under power cuts is shown in simulation (`docs/compat.md`); a real
  kill test belongs to the server (`scripts/kill_test.sh`, `docs/kv.md`).
- **Real networks**: latency, loss, more than loopback. And TLS, which does
  not exist.
- **Long runs.** The longest test is a few seconds of real time and a few
  hundred commands.
- **A slow or full disk under the live loop.** A failed write is injected in
  the deterministic tests only.
- **Throughput and latency.** Group commit is counted in writes, not timed.
- **A removed node learning of its removal after the fact.** It does not; see
  [Removal](#removal).
- **Client sessions and exactly-once.** Left to the server.

## What the driver gained

Three additions to `pact.node`, in their own commit, none of which changes
what it did before (`docs/node.md`):

- `StateMachine.conf_change(index, term, change, conf)`, called in place of
  `skip` for an applied configuration change. The default is `skip`.
- `Options.contexts`, the context bytes of the bootstrap entries.
- `Stats.writes`, the `Ready`s that had to be synced.
