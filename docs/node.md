# The node driver and the cluster simulation

Two packages:

- `pkg/pact/node` (package `pact.node`): the driver. A `Node` owns a
  `RawNode` on the durable store and the application's state machine, and
  handles each `Ready` in the order etcd requires.
- `pkg/pact/testkit/cluster` (package `pact.testkit.cluster`): a
  deterministic simulation of a cluster of such nodes, each on its own
  simulated disk, over an in-memory network, with a nemesis, checkers and
  "sometimes" sites, driven from a seed.

This document describes both as built, what the simulation found, and what it
does not cover. There is no transport and no clock yet: a loop calls the node.

The gate passes: `blood test pkg/pact/testkit/ --seeds 0:256` runs 256 seeds
one test each and, at seed 0, the default sweep, which also requires every
site to have been reached; `blood test --release --tag slow
pkg/pact/testkit/cluster/` runs 16,384 more seeds. Numbers are under
[The sweeps in numbers](#the-sweeps-in-numbers).

## The driver

### Shape

```
Node<M: StateMachine>      linear; every method that writes needs std.sys.Fs
  RawNode<pact.store.Mirror>   the core
  pact.store.Store             the durable store
  M                            the application's state machine
```

`StateMachine` is a pure trait:

| | |
|---|---|
| `apply(index, term, data) -> Vec<u8>` | a committed command; the answer goes to whoever proposed it at this node |
| `skip(index, term)` | an entry with nothing for the state machine (a leader's empty entry, a configuration change): only the applied index moves |
| `snapshot() -> Vec<u8>` | the whole state as of the last applied entry |
| `restore(index, term, data) -> bool` | replace the state; `false` stops the node |
| `conf_change(index, term, change, conf)` | a configuration change was applied: the change as it is in the log, context bytes included, and the configuration it left. Optional; the default is `skip` |

Configuration changes are applied by the driver (`RawNode.apply_conf_change`),
not by the state machine. The state machine is told the index through `skip`,
so that its snapshot is the state at that index. A state machine that keeps
something per member implements `conf_change` instead: it then sees every
change in log order with everything else, so its snapshot holds what it
keeps. `pact.runtime` keeps the members' addresses that way
(`docs/runtime.md`).

Inputs: `tick`, `step(msg)`, `propose(data)`, `propose_conf_change(cc)`,
`read_index(ctx)`, `campaign`, `transfer_leader(to)`,
`report_unreachable(id)`, `report_snapshot(id, status)`. None of them writes
to disk or hands anything out. Everything comes out of one call:

### `advance_ready(mut out)`: the order

For every pending `Ready`, one at a time:

1. **Persist.** `Store.save_ready`: hard state, entries and snapshot in one
   synced batch.
2. **Send.** The `Ready`'s messages are appended to `out.messages`. Nothing
   leaves before step 1 has returned: a vote is on disk before the
   `MsgVoteResp` that promises it exists outside the node. etcd, README and
   doc.go: "If async storage writes are not enabled, these messages must be
   sent after Entries are appended to stable storage."
3. **Apply.** If the `Ready` carries a snapshot from the leader, the state
   machine is restored from it; then the committed entries are applied in
   order.
4. **Advance.** `RawNode.advance`. Then the snapshot policy runs.

`async_storage_writes` is not used.

`step` drops what cannot have come from a peer: local message kinds, senders
that are local threads, another node's address. A message the core refuses is
dropped.

### What `out` holds

| Field | |
|---|---|
| `messages` | to send; already durable |
| `applied` | every entry applied: `(index, term, kind, result, conf, local)` |
| `lost` | proposals made here that will never be applied |
| `unknown` | proposals made here whose fate this node will not learn |
| `reads` | reads that may be served now |
| `installed` | snapshots from a leader installed in the state machine |

### Proposal results

`propose` answers `Appended { index, term }` on the leader and
`Forwarded { leader }` elsewhere; `Dropped` if there is no leader, a
leadership transfer is under way or too much is uncommitted.

For a proposal appended here, in this life of the node, exactly one of three
is reported later:

- **applied**: an `Applied` with that index and term and `local: true`,
  carrying the state machine's answer;
- **lost**: its `Position` in `out.lost`. This is definite: an entry of
  another term was applied at its index;
- **unknown**: its `Position` in `out.unknown`. A snapshot from the leader
  covered its index, or a new leader's entries cut it from this node's log.
  Most such proposals are lost; one can still be held by another node and be
  committed by it later (Raft's figure 8), so the driver does not say "lost".

An entry replaced in this node's log by one of another term stays pending
until that index is applied: then it is known. A proposal that was forwarded
gets no report at all. After a restart nothing is pending: entries applied
again are not `local`.

There is no exactly-once guarantee and the driver adds none. A caller needs a
timeout, and a command that must not run twice carries its own identity. The
simulation's state machine does: `(client, seq)`, repeats change nothing.

### Linearizable reads

`read_index(ctx)` asks; a `Read { ctx, index }` in `out.reads` answers, once
this node has applied up to `index`. The state machine may then be read and
the result is linearizable. There is no answer if no leader could be reached,
so the caller needs a timeout. `ctx` must be unique.

Only `ReadOnlySafe` (the default: the leader confirms itself with a quorum
for each request) has been tested. `ReadOnlyLeaseBased` trusts clocks; the
simulation skews them.

A node outside its own configuration refuses reads (`Dropped`), its own and
forwarded ones. The core alone does not: see
[Found by the simulation](#found-by-the-simulation), item 4.

### Snapshots and compaction

After `snapshot_every` applied entries since the last snapshot (default
10,000; 0 turns the policy off) the driver takes `StateMachine.snapshot()`,
stores it with the configuration as of the applied index
(`Store.create_snapshot`), and compacts the log up to `keep_entries` behind
it (default 5,000), for followers that are a little behind.
`Node.snapshot()` does the same at once.

**A `MsgSnap` carries the state machine as it is when the message leaves**,
not the stored snapshot: the applied index, the configuration in force there
and a fresh `snapshot()`. The stored one can be older than the change that
added the receiver, and a node refuses a snapshot whose configuration does
not name it. etcd's server does the same (`createMergedSnapshotMessage`).
See item 1 below.

The transport must call `report_snapshot` for every `MsgSnap` it was handed,
`Finish` or `Failure`. The leader sends that follower nothing more until it
has.

### Restart

`Node.open(dir, options, state machine)`:

- opens the store (which repairs a holed WAL tail if a power cut left one);
- restores the state machine from the stored snapshot, if there is one;
- tells the core that everything up to the snapshot index is applied, so the
  committed entries after it come back through `advance_ready` and are
  applied again. The state machine therefore sees every entry once per life
  of the node, and must be handed over in its initial state.

A restarted node knows of the configuration what its snapshot says, until its
first `advance_ready` has applied the rest.

### A new cluster

When the store is empty and `Options.peers` is not, the node is bootstrapped
as etcd's `StartNode` does (`RawNode.bootstrap`): one committed
`ConfChangeAddNode` entry per peer, at term 1. Every first member is given
the same peers. A node that joins later is opened with no peers and waits to
be added. `Options.contexts` gives each of those entries its context bytes
(etcd's `Peer.Context`), one per peer, the same on every first member.

The other way, an initial snapshot that holds the membership, was not taken:
with `bootstrap` the first members appear as applied configuration changes
like every later one, a store never holds a snapshot nobody took, and a Go
node started with `StartNode` and the same peers has the same log (compared
in `docs/interop.md`: `testdata/vectors/bootstrap_go.txt` is written by etcd's
`RawNode.Bootstrap` and `pkg/pact/runtime` requires the same bytes). A bootstrap that did not reach the disk before a crash
is repeated at the next `open`.

### Failures

Every error of the store is fatal. The node records a
`Failure { phase, cause }` and stops: the failed `Ready`'s messages are not
handed out, and this and every later call fails with `Stopped(failure)`. The
process restarts from `Node.open`. A node never continues after a failed
write.

### Status

`Node.status()`: id, term, vote, role, leader, commit and applied index, the
configuration in force, the snapshot index and the first and last index of
the stored log, the number of unresolved proposals, the failure if any, and
on the leader one `Peer` per node: matched and next index, replication state,
learner, recently active. `Node.durable()` is what the store holds;
`Node.stats()` counts readies, of those the ones that had to be synced
(`writes`: one batch of the store each), applied entries, snapshots,
installs, compactions, refused messages and repaired bytes.

### Removing a node

What a node knows of the configuration is what it has applied, and what it
has applied after a restart is bounded by its durable commit index. The store
holds a commit index back until the next write that must be synced anyway
(`docs/store.md`), so a power cut can take a node back behind a change it had
applied.

So: **a removed node may be destroyed once every voter of the new
configuration has applied the change and `Node.sync()` has returned on each.**
Before that, the removed node can be the only one that knows the change is
committed, and the others still count votes in the old configuration and need
it. `sync` makes the commit index durable. The simulation's operator follows
this rule.

Three states of upstream Raft remain from which a cluster does not recover by
itself. The simulation reaches them, counts them and steps around them (items
5 to 7 below); they are the reasons for three pieces of advice:

- move the leadership away before removing the leader;
- do not demote a voter that is behind;
- run with `pre_vote`.

## The simulation

### What is real and what is simulated

Real: the core, the store, `kv` under it, the driver. Each node is a
`pact.node.Node` with the state machine of `kv.blood`.

Simulated:

- **Disks.** One `std.sim.SimFs` per node (`disks.blood`): a power cut on one
  node loses that node's unsynced writes and nobody else's.
- **The network.** One queue per directed link (`world.blood`). The scheduler
  decides what arrives, when, and whether.
- **Time.** `tick()`; nodes tick at different rates.
- **Clients.** Four, each with one write outstanding, and reads.

Everything a run does is drawn from one generator seeded with the run's seed
(`rng.blood`). The same seed gives the same run, step for step (a test
compares the full event traces of repeated runs).

### A run

A plan is drawn first (`Plan.draw`): 1, 3, 4 or 5 first members; `pre_vote`,
`check_quorum`, `step_down_on_removal` each on or off; heartbeat every 1 to 3
ticks; snapshot every 4, 8, 16, 32 or 64 entries or never, keeping 0 to 16;
message size unlimited, 2048 or 256 bytes; 1, 4 or 256 messages in flight;
`kv`'s defaults or a memtable small enough to make it roll, flush and
compact; commands padded up to 1800 bytes or not at all; and which classes of
fault the run has at all (crashes, partitions, loss, duplication, reordering,
membership changes, transfers, stalls, clock skew, forced campaigns). One run
in eight grows from a single node that took its snapshot while it was alone.

Then 5,000 scheduler steps (`nemesis.blood`). Each step is one of:

| Step | Weight | |
|---|---|---|
| a message arrives | 33 to 150, by backlog | usually the oldest on its link; one in four times any other (reordering); one in 25 lost; one in 25 delivered and kept (duplication) |
| a clock ticks | 22 | the node chosen in proportion to its rate (1 to 4) |
| a node handles its `Ready` | 12 | four times in five a node does so right after an input; otherwise inputs pile up |
| a client acts | 7 | a write (new, or a retry of one without an answer) or a read, at the leader or anywhere |
| the nemesis | 3 | below |

The nemesis:

- **crash**: the power goes now; or a cut is armed to fall on the node's
  `k`th change to its disk from now on, so that it lands inside a write (most
  often one of the first); or the process is killed and the disk keeps what
  it has; or a clean shutdown. One crash in four also cuts the machine off
  the network. A third of the snapshots a node is sent arrive with a cut
  armed, and a sixth of the restarts.
- **restart**: sometimes with a stalled disk.
- **partition**: one node cut off, one node deaf or mute (one-way), the
  cluster in two, one link in one or both directions; and heal.
- **stall**: a node goes on receiving messages and ticks but does not handle
  a `Ready` for 40 to 300 steps: a slow disk.
- **membership**: add a voter, add a learner, promote a learner, remove a
  node (the leader four times in ten), replace a voter by a new node, demote
  a voter to learner; as a v1 change or a v2 change with automatic, implicit
  or explicit transition, so through joint configurations too, and leaving
  an explicit one. A new node starts before or after it is proposed.
- **operator**: transfer leadership, tell a node to campaign, ask for a
  snapshot, retire removed nodes (by the rule above), report a peer
  unreachable.

It mostly keeps a majority of the voters up, unstalled and connected, and
breaks that one time in six.

A lost `MsgSnap` is reported to its sender as failed and a delivered one as
finished, as the driver requires.

**The quiet period** ends every run: the network heals, cuts are disarmed,
every node restarts, a trickle of writes continues, and the cluster must
settle: one leader, every member up, following it, and at the last index any
node ever applied. Then a fresh write must be acknowledged and reach every
member, and all members must hold the same state and configuration. 400
rounds are allowed for each; a round ticks every node once and delivers
everything.

### Checkers

All of them keep their evidence outside the nodes (`check.blood`), so a crash
cannot make a node forget what it did. Each has a test in `check_tests.blood`
that feeds it a history that breaks it.

| Property | What is checked | When |
|---|---|---|
| election safety | at most one leader per term, ever | after every input and every `Ready` |
| one vote per term | a node tells at most one candidate per term it has its vote, across crashes | every `MsgVote` and granted `MsgVoteResp` sent |
| state machine safety, log matching | the first entry applied at an index by any node is the entry at that index: any node that applies something else there (another term, other bytes, another kind), in any life, fails. No index is applied before the one below it was applied by someone. What the driver reports as applied is what the state machine was given | every applied entry |
| state | a node's state machine, at its applied index, has the fingerprint of the model state at that index: catches a snapshot that is not the state it claims and a restart that skipped entries | after every `Ready` and every start |
| durability | a restart finds what the store held when the node last finished a write: term, vote, last index and term, snapshot index, and no higher commit index. If the node went down inside a write, the write may have landed, and only what can never go back is required. A node never restarts in a term below one it sent a message in, or without a vote it told someone about. An acknowledged write is in the log | every start; every acknowledgement |
| membership | every node that applies a configuration change at an index holds the same configuration after it; the configuration a node uses is the one the log gives at its applied index, so it changed only by applying entries | every applied change; after every `Ready` that applied or installed something |
| proposal results | "applied, proposed here" is only said of an entry this node appended as leader in this life; "lost" is only said of one that was not applied | every `Ready` |
| linearizability | below | every acknowledgement and every served read |
| liveness | the quiet period settles and a fresh write goes through | end of run |

**Linearizability: what is checked.** Every finished operation has a
position in the log: for a write, the index where it took effect (a retry is
recognised by its `(client, seq)` and does not take effect again); for a
read, the applied index of the node that served it. The checker requires:

- a write was acknowledged no earlier than it took effect at the
  acknowledging node, and it took effect after everything that had finished
  when the client first sent it;
- a read index is not below anything that had finished when the read was
  asked for, and the value returned is the register's value in the model at
  the position served.

That is a sufficient condition for linearizability with the log as the
witness order. **What is not checked:** this is not a black-box search over
histories (Wing and Gong, Knossos, `verify.linearizable`); it trusts the
applied log as the order, which the state-machine-safety checker defends.
Writes whose client gave up are not required to be either applied or not.
Reads are only served through `read_index`.

### Sometimes sites

Reported to `verify.ReachTracker` as `sometimes` sites. The default sweep
fails if any of the 26 is not reached by some seed (and a test shows that a
sweep of two seeds is refused for that reason).

Required by the brief: a leader crashed and another was elected · a node
restarted and re-applied entries · a follower was caught up by snapshot · a
snapshot was installed after a crash in the middle of the install · a
partitioned leader was deposed · a stale leader's proposal was lost · a
message was duplicated · a message was dropped · a message was delivered out
of order · a power cut lost an unsynced write · the store repaired a holed
WAL tail · a conf change was applied · a joint configuration was entered and
left · a node was removed while leader · a learner was promoted · a read was
served · leadership was transferred · two candidates split a vote.

Added: a node crashed while recovering · a node crashed inside a write · a
read was served by a follower · a retried write was recognised as a repeat ·
an added node caught up and applied entries · a one-way partition was made ·
the store's engine flushed its memtable · a node with a stalled disk timed
out.

Counted, not required (the hazards, items 5 to 7 below): a removed node with
the longest log stranded the cluster · a demoted voter could not catch up and
was removed · the cluster did not settle until pre-vote was switched on.

The tracker lives inside one test, so "reached across the sweep" is one test
that loops over the seeds. It takes a seed parameter and does its work at
seed 0 only, because the runner leaves tests without a seed out of
`--seeds`.

### Replaying a failure

A failing run prints its seed, the step it broke at, the plan, the last 60
events and two commands that run exactly that run again (this one is from a
run with the planted `hup` bug):

```
cluster simulation: seed 109 broke election safety at step 763
  nodes 2 and 1 both led term 3
  plan: nodes 1 stepdown heartbeat 1 snapshot-every 0 ... ; grows from one node
  replay: blood test --replay 'bt1_68_pact.testkit.cluster.cluster: one run per seed holds every invariant_109' --engine native
      or: blood test pkg/pact/testkit/cluster/ -k 'cluster: one run per seed holds every invariant' --seed 109
  last events (step: event):
    ...
```

The first command is the runner's replay token for the seeded test; the
sweeps print the same commands for the seeds they found. A test plants a
fault in the simulated world (a disk that comes back empty), requires the
sweep to fail, the report to name seed and step, and the same seed to fail at
the same step with the same events again.

Where the core asserts one of its own invariants it traps, as etcd panics.
A trap ends a test at once and cannot be caught. In the seeded test the
runner prints the seed and the token. In a sweep the last line printed names
the sixteen seeds it was on and the command to run them one by one.

## The sweeps in numbers

Measured on the tree as committed, native execution, one test process, one
core per sweep. Times include building the test binary. The sweeps are
deterministic: the same seeds give the same counts on every run.

| | default sweep | large sweep (`slow`) |
|---|---|---|
| command | `blood test pkg/pact/testkit/ --seeds 0:256` | `blood test --release --tag slow pkg/pact/testkit/cluster/` |
| build | dev | release |
| seeds | 0 to 255 | 256 to 16,639 |
| runs | 256 | 16,384 |
| nemesis steps per run | 5,000, then the quiet period | the same |
| events | 2,093,507 | 133,404,407 |
| events per run | 8,177 | 8,142 |
| wall time | 18 s for the sweep alone, 32 s for the command | 3 min 2 s (2 min 39 s on an idle machine) |
| runs per second | 14 | 90 (103) |
| events per second | 116,000 | 735,000 (840,000) |
| failed seeds | 0 | 0 |
| sites reached | 26 of 26 | 26 of 26 |

An event is a nemesis step, a tick, a delivered message or a handled `Ready`.
The gate command runs the default sweep twice: once as 256 cases of the
one-run-per-seed test, which is the test a replay token names, and once as
the test that shares one site tracker over the 256 runs.

| count | default sweep | large sweep |
|---|---|---|
| messages delivered | 506,896 | 31,783,092 |
| messages lost | 91,763 | 5,530,548 |
| messages duplicated | 15,714 | 1,045,997 |
| messages out of order | 69,790 | 4,493,520 |
| ticks | 463,713 | 30,192,451 |
| `Ready`s handled | 941,361 | 60,033,663 |
| crashes | 3,377 | 219,529 |
| starts | 5,360 | 349,860 |
| partitions | 3,676 | 220,236 |
| writes sent (acknowledged) | 33,242 (21,562) | 2,179,680 (1,410,641) |
| reads asked (served) | 42,186 (14,186) | 2,771,226 (922,213) |
| conf changes applied | 2,021 | 129,779 |
| snapshots installed | 856 | 58,168 |
| leaders elected | 2,412 | 155,473 |
| entries applied | 31,460 | 2,049,103 |
| runs stranded (hazard 5) | 1 | 53 |
| stuck learners removed (hazard 6) | 0 | 66 |
| runs that needed pre-vote (hazard 7) | 0 | 7 |

Times each site was reached:

| site | default | large |
|---|---|---|
| a leader crashed and another was elected | 589 | 35,219 |
| a node restarted and re-applied entries | 40,829 | 2,587,886 |
| a follower was caught up by snapshot | 856 | 58,168 |
| a snapshot was installed after a crash in the middle of the install | 196 | 12,497 |
| a partitioned leader was deposed | 95 | 5,297 |
| a stale leader's proposal was lost | 183 | 9,170 |
| a message was duplicated | 15,714 | 1,045,997 |
| a message was dropped | 15,529 | 1,006,434 |
| a message was delivered out of order | 69,790 | 4,493,520 |
| a power cut lost an unsynced write | 1,395 | 96,781 |
| the store repaired a holed WAL tail | 1 | 291 |
| a conf change was applied | 2,021 | 129,779 |
| a joint configuration was entered and left | 435 | 27,872 |
| a node was removed while leader | 366 | 24,052 |
| a learner was promoted | 243 | 14,410 |
| a read was served | 14,186 | 922,213 |
| leadership was transferred | 625 | 40,091 |
| two candidates split a vote | 1,228 | 73,438 |
| a node crashed while recovering | 123 | 7,937 |
| a node crashed inside a write | 1,294 | 86,390 |
| a read was served by a follower | 2,529 | 163,622 |
| a retried write was recognised as a repeat | 1,348 | 89,669 |
| an added node caught up and applied entries | 785 | 50,249 |
| a one-way partition was made | 921 | 51,482 |
| the store's engine flushed its memtable | 648 | 46,718 |
| a node with a stalled disk timed out | 142 | 11,294 |

**One site is reached by a thin margin.** "The store repaired a holed WAL
tail" is reached once in the default sweep and about once in 56 runs of the
large one: it needs a power cut that leaves a hole in the last WAL block and
a restart that then reads it. A change to the nemesis can move that one run
out of seeds 0 to 255, and the default sweep will then fail naming the site.
That is the gate working, and the remedy is to make the nemesis produce the
case more often, not to drop the site.

## Planted bugs

`scripts/planted.sh` plants one bug at a time, runs the driver's tests and
the default sweep, and restores the file. If the default sweep passes it runs
the large one. The last full run:

| Planted bug | Where | Driver tests failing | Default sweep (256 seeds) | Caught by |
|---|---|---|---|---|
| (a) messages handed out before the hard state and entries are saved | `node.blood` | 4 | 21 of 32 seeds¹ | the core's own assertion: trap in `RaftLog.commit_to` (a follower is told to commit past its log by a leader that counted an acknowledgement the follower then lost) |
| (b) the store writes its batches without syncing | `store/store.blood` | 3 | 26 of 32 seeds¹ | the same trap |
| (c) a restarted node takes everything up to its commit index for applied | `node.blood` | 4 | 208 of 256 | state machine safety ("node 2 at index 7 does not hold the state the log gives there") |
| (d) `hup` no longer refuses to campaign with unapplied conf changes | `raft.blood` | 1 | 3 of 256 | election safety, 2 ("nodes 2 and 1 both led term 3", seed 109); state machine safety, 1 |
| a read is handed out before the node has applied its index | `node.blood` | 1 | 45 of 256 | linearizability (stale read) |
| a proposal is reported applied when another entry of a later term took its index | `node.blood` | 1 | 16 of 256 | proposal results |
| the stored snapshot is sent as it is (finding 1) | `node.blood` | 1 | 43 of 256 | liveness |
| a removed leader serves reads (finding 4, upstream's behaviour) | `node.blood` | 1 | 3 of 256 | linearizability |
| a vote is granted without comparing logs | `raft.blood` | 0 | 25 of 32 seeds¹ | the core's own assertion: trap in `Raft.maybe_send_snapshot` |
| an entry of an earlier term is committed by counting replicas (Raft's figure 8) | `log.blood` | 0 | **0 of 256** | the large sweep only: 1 of 16,384 seeds, state machine safety (seed 7573, step 1076: "node 4 applied a different entry at index 13: term 4, where term 2 was applied before") |

¹ The bug makes the core trap, as etcd would panic. A trap ends the whole
sweep at its first failing seed, so the script then runs seeds 0 to 31 one
process each and counts those. For (c) the runner cuts its output after 147
of the 208 failures; those 147 are all state machine safety.

All ten are caught, nine by the default sweep. The whole table takes 24
minutes. Read it with these in mind:

- **Figure 8 is at the edge of what this simulation finds**: one seed in
  16,384, none in the default sweep. The model checking (`docs/verification.md`) is the test for
  that rule, not this.
- **(d) is caught by 3 seeds of 256**, and only since one plan in eight is
  built for it (below). Before that the default sweep missed it.
- Two bugs in the core are caught by the core's assertions and not by a
  checker of the simulation. That is a failing run with a replay token all
  the same, but the checker that would say "election safety" or "durability"
  never gets to speak.
- The driver's own tests do not notice the last two.

## Found by the simulation

Seeds are those of the simulation as it stood when the run failed; the
nemesis has changed since, so each finding is pinned by a test of its own
instead.

**No bug was found in the core or in the store.** Every finding is in the
driver, in upstream Raft's behaviour (which the core ports unchanged), or was
a false alarm of the simulation.

1. **Driver: a node added after the leader's last snapshot never caught up**
   (seed 10 of the first sweep; liveness). The core takes a `MsgSnap`'s
   snapshot from storage. The stored one was older than the change that added
   node 9, node 9 refused it ("attempted to restore snapshot but it is not in
   the ConfState"), and was sent the same one for ever. Fixed: the driver
   sends its state as of now (above). Test: `node: a node added after the
   leader's last snapshot is sent one that names it`.
2. **Driver: proposals in limbo** (seed 634 of the large sweep; liveness). A
   deposed leader's proposals beyond the new leader's log were cut from its
   log, and nothing was ever applied at their index to settle them. Fixed:
   they are reported `unknown` when they are cut. Test: `node: a proposal is
   reported lost when another entry takes its index, unknown when cut from
   the log`.
3. **Driver contract: every `MsgSnap` must be reported** (seed 176; liveness).
   The simulated network dropped a `MsgSnap` in a partition without telling
   the sender; the leader waited for ever. A fault of the simulation, and the
   reason the rule is in the contract.
4. **Upstream: a removed leader serves stale reads** (seed 2007 of the large
   sweep; linearizability, 8 of 4,096 seeds). A leader that has applied its
   own removal goes on as leader unless `StepDownOnRemoval` is set. If the
   configuration it leaves has exactly one voter, it takes itself for the
   only voter (`stepLeader`, `MsgReadIndex`: `if r.trk.IsSingleton()`, "only
   one voting member (the leader) in the cluster") and answers a read from
   its own commit index, asking nobody, while the one real voter has been
   elected and has committed more. Reproduced against etcd-io/raft v3.7.0
   itself: `interop/go/findings`. The core is unchanged, as the rules of this
   repository require; the driver refuses reads at a node outside its own
   configuration. Test: `node: a removed leader refuses reads; the core alone
   would answer from its own commit index`.
5. **Upstream hazard: stranded by a removed node** (seed 87; liveness). A
   leader is removed, appends once more, applies its removal, and its last
   messages are lost. The remaining voter does not know the change is
   committed and needs the removed node's vote; the removed node refuses it,
   because its own log is longer, and cannot stand itself. Every node is up
   and the network is whole. Happens where the old configuration's quorum
   needs the removed leader (two voters, or a joint change replacing a single
   one), with or without `StepDownOnRemoval` (a crash does the same). The
   simulation recognises the state and ends the run (`stranded` in
   `run.blood`).
6. **Upstream hazard: a demoted voter that is behind cannot be caught up**
   (seed 100; liveness). The snapshot that would make it a learner is refused
   ("can't become learner when restores snapshot"). The quiet period's
   operator removes such a learner.
7. **Upstream hazard: no settling without pre-vote** (seeds 519 and 12855;
   liveness). Members left in old configurations stand in ever higher terms
   and cannot win; they ignore the lower-term vote requests and appends of
   the members that could make progress, and do not answer, so the lower
   terms never catch up. The quiet period's operator restarts every node with
   `pre_vote` after 200 rounds, and the cluster must then settle.
8. **Upstream behaviour worth knowing**: a leader demoted to learner goes on
   leading (seed 94), and a removed leader cannot propose the automatic leave
   of a joint configuration, which therefore stays until that leader is
   stopped (seed 9713). The simulation's operator handles both.
9. **False alarms fixed in the checkers**: a pre-vote names a term nobody is
   in (seed 0), and the last write need not be the last entry (seeds 181,
   247).

On the planted `hup` bug: with this driver the rule is almost unobservable,
and the simulation at first could not catch it. A node counts its own vote
when the `Ready` that persists it is advanced, and by then the driver has
applied that `Ready`'s committed entries. The one gap is that a `Ready` hands
out at most `max_committed_size_per_ready` of them. One run in eight is built
for that gap (a node on a one-voter snapshot, a log that has grown since,
small messages, a stalled restart), and a test of the driver pins it
directly.

## Not covered

- **No transport, no real time, no real processes.** The network is queues
  and the clock is `tick()`. Those are in `docs/net.md`, `docs/runtime.md` and
  `docs/kv.md`.
- **Disk faults other than power cuts.** No EIO, no full disk, no corruption
  in the cluster simulation; `pkg/pact/store` tests those on one store.
- **Message corruption.** Messages are lost, repeated, delayed and
  reordered, never altered.
- **`ReadOnlyLeaseBased`, `async_storage_writes`, `forget_leader`,
  `max_uncommitted_entries_size`, `disable_proposal_forwarding`**: not
  exercised.
- **Black-box linearizability**: see above. The check uses the log as the
  witness.
- **Liveness during the run.** Only the end is checked; a cluster that makes
  no progress for a while under faults is not flagged.
- **Scale.** At most five members at a time, eleven ids per run, four
  registers, a few hundred entries per run, snapshots of a few hundred bytes.
- **Bugs that need a long chain of exact events.** A few thousand random
  steps rarely produce one: the planted figure 8 bug fails one seed in
  16,384 and none of the default sweep. The model checking (`docs/verification.md`) is the test
  for rules of that kind.
- **Counting seeds for a bug that makes the core trap** takes one process per
  seed; the script samples 32.
