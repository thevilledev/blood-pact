# Membership change: what is proved, and within which bounds

`pkg/pact/confmodel` is a small model of membership change as etcd-io/raft
v3.7.0 does it: simple changes, joint consensus, auto-leave, and changes that
take effect when a node *applies* the committed entry. Blood's `verify`
package explores every state the model can reach within stated bounds and
checks Raft's safety properties in each one.

Three results, in short:

- **Within the bounds below, etcd's rules are safe.** 16 exhaustive
  explorations, from 3,286 to 7,290,207 states, find no violation.
- **Every planted fault is caught**, each at a bound where the unbroken model
  is proved. That includes "a node may campaign with committed, unapplied conf
  changes", which is really unsafe: 12 steps, three nodes.
- **One storage behaviour that etcd allows is not safe.** If a follower
  crashes between writing the entries of a `Ready` and writing its
  `HardState`, two leaders can commit different entries at one index. The
  model found it; the same schedule reproduces on the Blood core and on etcd's
  Go code. See [Torn appends](#torn-appends).

A proof here is a proof about the model, for the bounds stated, and nothing
more. The model is a restatement of the rules of `raft.go`, not the code in
`pkg/pact/raft.blood`; only the configuration algebra is the real code.

## How to run it

```sh
blood test pkg/pact/confmodel/                      # everything: 140 s, about 6 GB
blood test pkg/pact/confmodel/ --skip-tag slow      # 45 s, 2 GB
blood test pkg/pact/confmodel/ -k explore           # the proofs
blood test pkg/pact/confmodel/ -k mutant            # the planted faults
blood test pkg/pact/confmodel/ -k "torn append"     # the storage fault
blood test pkg/pact/confmodel/ -k "real core"       # its replay on pact.RawNode
(cd interop/go && go test ./tornappend/)            # its replay on etcd's Go code
```

Add `--show-output` to see each exploration's state count and each
counterexample trace. That works in a dev build only: the lines are printed
with `dbg`, which `--release` strips.

Times are for a dev build on 4 cores, with `blood test` running four tests at
a time. `--release` is about five times faster: the whole package takes 28 s.

**Tags and CI.** `@tag("slow")` does not keep a test out of the default run:
`blood test` runs tagged tests too, and tags only filter (`--tag`,
`--skip-tag`). CI runs plain `blood test`, so today it runs the seven slow
explorations as well. That fits the time budget (140 s for this package) but
peaks at about 6 GB of memory, because four explorations of 4 to 7 million
states run at once and the explorer keeps every state and edge in memory.
Recommended split:

```sh
blood test --skip-tag slow                               # every push
blood test --release --tag slow pkg/pact/confmodel/      # 32 s, 6 GB; nightly or on a large runner
```

## What is modelled

A state is the whole cluster, in 96 bytes. Per node: log (one byte per entry,
term and kind), term, vote, commit index, applied index, `pendingConfIndex`,
and the configuration the node has applied. Plus history for the invariants:
the entry first committed and first applied at each index, the term of the
leader that committed it, and the first node elected in each term.

Each node votes, counts votes and counts acknowledgements with **its own
applied configuration**. Nodes that have not applied a change yet still act
with the old one. That is the whole point of the model.

The steps are atomic, in the style of the Raft TLA+ specification:

| Step | What it does | etcd rule it follows (`raft.go`) |
|---|---|---|
| `Elect(n, term, voters)` | `n` wins `term` with exactly those votes and appends its empty entry | `hup`: `n` is promotable and has no committed, unapplied conf change. `poll`: the votes are a quorum of `n`'s configuration. `Step`: a voter has not voted in the term and its log is not more up to date; it does not look at its configuration. `becomeLeader`: `pendingConfIndex` is the last index. |
| `Propose(n, kind)` | leader appends a normal entry or a conf change | `stepLeader`, `MsgProp`: dropped if the leader is not in its own progress map; a conf change is refused while `pendingConfIndex > applied`, when it would enter a joint configuration from a joint one, or leave one that is not joint. |
| `Replicate(from, to, upto)` | one append that `to` accepts, with the leader's commit index; with nothing new it is a heartbeat | `maybeSendAppend` (only to tracked nodes), `handleAppendEntries`, `maybeAppend` (truncate at the first conflict, commit `min(leader commit, last new index)`). |
| `Commit(n)` | leader commits the largest index a quorum of its configuration holds | `maybeCommit`: only an entry of the leader's own term. |
| `Apply(n)` | node applies its next committed entry; a conf change takes effect here | `applyConfChange`, `switchToConfig` (a removed leader stays leader unless `StepDownOnRemoval`), `appliedTo` (a leader in an auto-leave configuration proposes the leave once `applied >= pendingConfIndex`). |

**The configuration algebra is the real code.** `Model.new` builds the
initial configuration with `pact.confchange.restore`, then applies every
offered change to every configuration it reaches with the real
`Changer.simple`, `enter_joint` and `leave_joint`, dispatched as
`Raft.apply_conf_change` does with the real `pb.ConfChangeV2.enter_joint` and
`leave_joint`. For each configuration it asks the real
`JointConfig.vote_result` which node sets win. The answers go into tables and
a state holds a configuration id. `tables_tests.blood` checks the tables: a
configuration determines its progress map, every reachable one satisfies
what `check_invariants` promises, and "the largest index whose acknowledging
set wins", which is how the model commits, equals the real
`JointConfig.committed_index` for every configuration and every vector of
acknowledged indexes.

The traces print configurations as etcd does (`voters=(1 4)&&(1 2 3)
autoleave`), entries as `term.kind` (kind 0 is a normal entry), and changes
as `v4` (add voter 4), `l4` (add learner 4), `r3` (remove 3).

## What is not modelled

Each of these is a way the model is simpler than etcd. For the first three
the model loses nothing that matters for safety; the rest are simply absent.

- **Failed elections.** An election is one step that succeeds. A campaign
  that fails only raises terms and uses up votes, which restricts what can
  happen later, so a run with a failed campaign has a run without it that
  reaches the same logs, commit indexes and configurations. That is an
  argument, not something the explorer checked.
- **Messages.** There is no network. A step happens when a message would
  have been delivered, so loss, delay and reordering are covered by the order
  of steps, and a message delivered twice changes nothing the second time.
  `Progress.Match` is not stored: the leader counts a node in its own term
  whose log agrees with its own.
- **A leader stepping down** without a new election (`CheckQuorum`, a
  restart) is a leader that takes no more steps. A leader may campaign again
  for a higher term, which covers "stepped down, then campaigned".
- **Restarts and durability**, except for the one storage fault in
  [Torn appends](#torn-appends). A node never loses its log, term, vote,
  commit index or configuration.
- **Snapshots and log compaction.** Every node starts with the initial
  configuration, as if restored from a snapshot at index 0. A node that is
  not in that configuration (a node added later) cannot campaign until it
  applies a change that adds it.
- **`PreVote`, the `CheckQuorum` lease, leader transfer, `ReadIndex`, flow
  control, asynchronous storage writes.**
- **The gap between `ApplyConfChange` and `Advance`.** Switching the
  configuration and moving `applied` are one step.
- **Forwarded proposals**, and the empty entry etcd appends in place of a
  refused conf change. A refused change is simply not appended.
- **Validation of the change itself.** With `Params.validate` (the default)
  clients propose only changes the leader's configuration accepts. See
  [Raft does not validate a change](#raft-does-not-validate-a-change).

## The invariants

Each has its own failure name, checked in every reached state.

| Name | Meaning |
|---|---|
| `election-safety` | At most one leader per term, across all configurations. |
| `leader-completeness` | An entry committed in a term is in the log of every leader of a later term. |
| `state-machine-safety` | No two nodes apply different entries at one index. |
| `log-matching` | Two logs with the same term at an index are equal up to it. |
| `config-sanity` | Every node's configuration satisfies what the `Changer` promises: no empty incoming half, learners and voters disjoint, `learners_next` only inside a joint configuration, progress map equal to voters plus learners. |
| `conf-change-refused` | No node applies a change its `Changer` refuses. etcd panics there. |
| `commit-safety` | What a node holds below its commit index is what was first committed there. |
| `one-pending-change` | Auxiliary, on request: no log holds two conf changes above its commit index. |

## The proofs

Every row is `Proved`: the explorer visited every reachable state and edge
and no state breaks an invariant. T is the highest term, L the longest log.
"Changes" counts conf changes proposed by clients (an auto-leave is extra),
"normal" counts client entries (a new leader's empty entry is extra). Depth
is the number of steps to the farthest state.

A schedule restriction is part of the bound. "Led" means the run starts
after node 1 won term 1 with every vote. "Campaigners" lists the only nodes
that campaign after that. "Minimal" means an election is won with a quorum
from which no vote can be dropped.

Default run:

| Test (`explore: …`) | Ids | Start | Changes offered | T | L | Changes | Normal | Schedule | States | Edges | Depth | Dev | Release |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| three voters, one term, no conf change | 3 | (1 2 3) | none | 1 | 2 | 0 | 1 | any | 3,286 | 11,034 | 12 | 0.02 s | 0.01 s |
| two simple removals | 3 | (1 2 3) | `r3`, `r2` | 2 | 4 | 2 | 0 | any | 762,473 | 2,831,474 | 24 | 4.2 s | 0.9 s |
| two simple removals and a client entry | 3 | (1 2 3) | `r3`, `r2` | 2 | 4 | 2 | 1 | campaigners 1, 2 | 2,529,132 | 12,009,086 | 26 | 21 s | 3.9 s |
| a joint auto-leave change from three voters to one | 3 | (1 2 3) | `r2 r3` joint, auto-leave | 2 | 4 | 1 | 0 | any | 361,834 | 1,558,218 | 24 | 3.3 s | 0.5 s |
| a voter is demoted to learner | 3 | (1 2 3) | `l3` joint, auto-leave | 2 | 4 | 1 | 0 | any | 304,180 | 1,420,842 | 25 | 2.4 s | 0.5 s |
| a fourth node is added or the leader is removed | 4 | (1 2 3) | `v4`, `r1` | 2 | 3 | 1 | 0 | led | 549,098 | 2,803,143 | 23 | 5.2 s | 0.9 s |
| the leader removes itself | 3 | (1 2 3) | `r1` | 2 | 4 | 1 | 1 | led | 710,846 | 3,528,954 | 24 | 13 s (both) | 2.0 s (both) |
| … with `step_down_on_removal` | 3 | (1 2 3) | `r1` | 2 | 4 | 1 | 1 | led | 710,846 | 3,294,037 | 24 | | |
| a joint change replaces two voters by a new one | 4 | (1 2 3) | `v4 r2 r3` joint, auto-leave | 2 | 4 | 1 | 0 | led, campaigners 1, 2 | 1,099,530 | 6,436,215 | 29 | 12 s | 1.9 s |
| one removal over three terms | 3 | (1 2 3) | `r3` | 3 | 4 | 1 | 0 | campaigners 1, 2 | 1,518,523 | 6,898,304 | 25 | 13 s | 2.2 s |
| no log holds two conf changes above its commit index | 3 | (1 2 3) | as rows 2 and 4, with `one-pending-change` | 2 | 4 | | 0 | any | 762,473 and 361,834 | | | 6.0 s | 1.4 s |

Tagged `slow`:

| Test (`explore slow: …`) | Ids | Start | Changes offered | T | L | Changes | Normal | Schedule | States | Edges | Depth | Dev | Release |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| two simple removals with a client entry | 3 | (1 2 3) | `r3`, `r2` | 2 | 4 | 2 | 1 | any | 5,631,777 | 27,272,348 | 26 | 47 s | 9.2 s |
| an explicit joint change, left by proposal | 4 | (1 2 3) | `v4 r3` joint, leave | 2 | 4 | 2 | 0 | led | 3,881,049 | 24,211,463 | 30 | 41 s | 8.1 s |
| add a fourth node, then remove the leader | 4 | (1 2 3) | `v4`, `r1` | 2 | 4 | 2 | 0 | led, campaigners 1, 2 | 3,834,099 | 24,415,384 | 30 | 44 s | 7.7 s |
| a learner is added and then promoted | 4 | (1 2 3) | `l4`, `v4` | 2 | 4 | 2 | 0 | led, minimal | 6,672,520 | 46,029,448 | 30 | 78 s | 15 s |
| four voters, two removals, three terms | 4 | (1 2 3 4) | `r4`, `r3` | 3 | 3 | 2 | 0 | led, campaigners 1, 2, minimal | 5,608,621 | 31,979,947 | 28 | 53 s | 10 s |
| three voters grow to five, node 3 campaigns | 5 | (1 2 3) | `v4`, `v5` | 2 | 4 | 2 | 0 | led, campaigner 3, minimal | 7,290,207 | 55,650,946 | 36 | 101 s | 19 s |

Times are per test inside a full run of the package, so four explorations
share the machine; alone, each is about a third faster. Every test asserts its
state and edge counts, so these tables cannot drift from the code unnoticed.

### Not proved

- **Five ids with two campaigners.** "Three voters grow to five" with nodes 1
  and 3 campaigning has more than 20 million states: the exploration was
  stopped at that many (164 million edges, 211 s), and a full run does not
  fit in memory here. What the slow
  test `three voters grow to five, every run of at most 17 steps` checks is
  every run of up to 17 steps: 3,031,277 states, 18,048,120 edges, no
  violation. That is a bounded search, **not a proof**. The proved five-id
  row above has one campaigner, and with one campaigner no two elections can
  clash, so that bound does not catch the `CampaignUnapplied` fault. The
  two-campaigner bound catches it in 12 steps.
- **More than three terms, logs longer than four entries, more than two
  client conf changes, more than one client entry.** Not explored.
- **Liveness.** Nothing here shows that a proposed change is eventually
  applied. The explorations do show it is *possible*: see below.

Two larger explorations were run once during development and are not in the
tree, because each needs 4 to 5 GB on its own: the explicit joint row without
"led" (13,320,841 states, 85,613,325 edges, proved, 120 s) and `v4 r2 r3`
joint with auto-leave, one client entry, campaigners 1 and 2, not led
(17,318,217 states, 114,679,780 edges, proved, 146 s).

### The proofs are not vacuous

A proof over a space in which nothing interesting happens says little. Four
tests scan every state of a proved space and assert what it contains
(`reach.blood`):

- joint auto-leave space: nodes in different configurations at once; a node
  in a joint configuration; a node that applied the auto-leave; an election
  won in a changed configuration and one won in a joint configuration; a
  commit in a joint configuration; a vote from a node whose configuration
  differs from the candidate's; two leaders at once; diverged logs; a node
  that `hup` refuses.
- simple removal space: the same without the joint cases, plus a leader that
  refuses a second conf change.
- four-id space: a leader that is no longer a voter of its own configuration,
  and a leader that was not an initial voter.
- demotion space: `learners_next`, a learner, and the leave.

One more test checks the model's own shortcut: `actions` filters before
`step` does, and over 60,000 states of four models every action it leaves out
is one `step` refuses.

## The mutants

`Params.mutant` plants one fault. Each test runs the fault at a bound whose
unbroken version is proved in the tables above and checks the verdict with
`verify.breaks` and `verify.assert_all_break`, which also pin the failure
name. The first five are the ones asked for; the last two were added because
the first five raised the question.

| Mutant | The fault | Caught at (bound of the proof) | Failure | Steps |
|---|---|---|---|---|
| `SimpleMulti` | a change of two voters takes effect at once, no joint phase | joint auto-leave, three voters to one | `election-safety` | 8 |
| `JointIncomingOnly` | a joint quorum needs only the incoming majority | same | `leader-completeness` | 8 |
| `JointOutgoingOnly` | a joint quorum needs only the outgoing majority | joint change replaces two voters, four ids | `election-safety` | 12 |
| `NoPendingCheck` | a leader proposes a second conf change before the first is applied | two simple removals | `election-safety` | 10 |
| `CampaignUnapplied` | a node campaigns with committed, unapplied conf changes | two simple removals (and three-to-five with two campaigners, which is not a proved bound) | `election-safety` | 12 |
| `ApplyOnAppend` | a change takes effect on append, and a second may follow at once | two simple removals | `leader-completeness` | 5 |
| `ConfigOnAppend` | a change takes effect on append, every other rule kept | four voters, two removals, three terms | `election-safety` | 5 |
| `AppendWithoutCommit` | an append does not carry the leader's commit index | two simple removals | `election-safety` | 12 |

Two mutants survive smaller bounds, and the tests keep that on record:

- `CampaignUnapplied` survives **one** simple change (3 ids, T 2, L 4:
  proved, 198,751 states). Consecutive configurations always share a quorum
  member, so being one change behind is harmless. It takes two.
- `ConfigOnAppend` survives three voters and two terms (two removals: proved,
  206,669 states; joint auto-leave: proved, 215,483 states). It takes four
  voters and three terms.

### `CampaignUnapplied` is really unsafe

The brief asked whether campaigning with committed, unapplied conf changes is
unsafe within reach. It is, at the smallest bound with two changes:

```
  1. elect(1 t1 votes{1,2,3})
  2. propose(1 r3)
  3. replicate(1->2 upto 2)
  4. commit(1)
  5. apply(1)
  6. apply(1)    -> 1: voters=(1 2)
  7. propose(1 r2)
  8. replicate(1->2 upto 3)
  9. commit(1)
  10. apply(1)    -> 1: voters=(1)
  11. elect(1 t2 votes{1})
  12. elect(2 t2 votes{2,3})
  ends in:
    1: L t2 vote=1 log=[1.0 1.1 1.2 2.0] commit=3 applied=3 voters=(1)
    2: L t2 vote=2 log=[1.0 1.1 1.2 2.0] commit=2 applied=0 voters=(1 2 3)
    3: f t2 vote=2 log=[] commit=0 applied=0 voters=(1 2 3)
  breaks election-safety
```

Node 2 knows `r3` is committed (commit 2) and has applied nothing. It still
counts votes in (1 2 3), wins with node 3, which was removed two changes ago,
while node 1 is the only voter of the real configuration. Growing shows the
same (three to five, 12 steps): node 3 wins with {2, 3} of (1 2 3) while node
1 wins with {1, 4, 5} of (1 2 3 4 5).

**Why the rule is enough, and what it rests on.** `hup` looks only at entries
between `applied` and `commit`. A conf change above the commit index does not
stop a campaign. That is safe because of an invariant the model proves
(`one-pending-change`): no log holds two conf changes above its commit index.
A leader proposes the second change only after applying the first, and every
append carries the leader's commit index, so whoever receives the second
change learns that the first is committed. A node that passes the `hup` check
is therefore at most one change behind what its log holds.

`AppendWithoutCommit` removes the second half of that argument and the
`hup` rule stops being enough: same trace as above with node 2 at commit 0.
That mutant is not something etcd does. The next section is.

### The other traces

`SimpleMulti`, three voters to one in one step:

```
  1. elect(1 t1 votes{1,2,3})
  2. propose(1 r2 r3 (joint, auto-leave))
  3. replicate(1->2 upto 2)
  4. commit(1)
  5. apply(1)
  6. apply(1)    -> 1: voters=(1)
  7. elect(1 t2 votes{1})
  8. elect(2 t2 votes{2,3})
  breaks election-safety
```

`JointIncomingOnly`: in (1)&&(1 2 3) node 1 commits alone (step 7).

```
  1. elect(1 t1 votes{1,2,3})
  2. propose(1 r2 r3 (joint, auto-leave))
  3. replicate(1->2 upto 2)
  4. commit(1)
  5. apply(1)
  6. apply(1)    -> 1: voters=(1)&&(1 2 3) autoleave
  7. commit(1)
  8. elect(2 t2 votes{2,3})
  ends in:
    1: L t1 vote=1 log=[1.0 1.1 1.2] commit=3 applied=2 voters=(1)&&(1 2 3) autoleave
    2: L t2 vote=2 log=[1.0 1.1 2.0] commit=0 applied=0 voters=(1 2 3)
  breaks leader-completeness
```

`JointOutgoingOnly`: node 2, in the joint configuration, wins with {2, 3}
while node 1 has left it and wins with {1, 4}.

```
  0. (start) elect(1 t1 votes{1,2,3})
  1. propose(1 v4 r2 r3 (joint, auto-leave))
  2. replicate(1->2 upto 2)
  3. commit(1)
  4. apply(1)
  5. apply(1)    -> 1: voters=(1 4)&&(1 2 3) autoleave
  6. replicate(1->2 upto 3)
  7. commit(1)
  8. apply(1)    -> 1: voters=(1 4)
  9. elect(1 t2 votes{1,4})
  10. apply(2)
  11. apply(2)    -> 2: voters=(1 4)&&(1 2 3) autoleave
  12. elect(2 t2 votes{2,3})
  breaks election-safety
```

`NoPendingCheck`:

```
  1. elect(1 t1 votes{1,2,3})
  2. propose(1 r3)
  3. propose(1 r2)
  4. replicate(1->2 upto 3)
  5. commit(1)
  6. apply(1)
  7. apply(1)    -> 1: voters=(1 2)
  8. apply(1)    -> 1: voters=(1)
  9. elect(1 t2 votes{1})
  10. elect(2 t2 votes{2,3})
  breaks election-safety
```

`ApplyOnAppend`:

```
  1. elect(1 t1 votes{1,2,3})
  2. propose(1 r3)    -> 1: voters=(1 2)
  3. propose(1 r2)    -> 1: voters=(1)
  4. commit(1)
  5. elect(2 t2 votes{2,3})
  breaks leader-completeness
```

`ConfigOnAppend`. This is the single-server bug of the Raft thesis (Ongaro,
2015): a new leader changes the configuration before it has committed an
entry of its own term. etcd's `pendingConfIndex` rule does not forbid that; a
new leader with nothing left to apply may propose at once (step 4). What
makes etcd safe is that the change takes effect only when applied, and
applying needs a commit in the leader's own term first.

```
  0. (start) elect(1 t1 votes{1,2,3,4})
  1. propose(1 r4)    -> 1: voters=(1 2 3)
  2. elect(2 t2 votes{2,3,4})
  3. elect(1 t3 votes{1,3})
  4. propose(2 r3)    -> 2: voters=(1 2 4)
  5. elect(2 t3 votes{2,4})
  breaks election-safety
```

## Torn appends

etcd's README, on what to do with a `Ready`:

> Write Entries, HardState and Snapshot to persistent storage in order, i.e.
> Entries first, then HardState and Snapshot if they are not empty. If
> persistent storage supports atomic writes then all of them can be written
> together.

So an application may write the entries, crash, and never write the
`HardState` of the same `Ready`. For Raft without membership change that is
harmless: the commit index is only a hint. With etcd's apply-time changes it
is not, because of the argument above: the `hup` rule relies on a node that
holds a second conf change *knowing* that the first is committed, and that
knowledge is the commit index in the `HardState` that was lost.

`Params.torn_appends` adds one step, `Torn(from, to, upto)`: the follower
keeps the entries, does not learn the commit index, and the leader has no
acknowledgement until a later append gets through. Nothing else changes. The
model then finds this, with three nodes (`torn append: a joint change from
three voters to one splits the cluster`):

```
  1. elect(1 t1 votes{1,2,3})
  2. propose(1 r2 r3 (joint, auto-leave))
  3. replicate(1->2 upto 2)
  4. commit(1)
  5. apply(1)
  6. apply(1)    -> 1: voters=(1)&&(1 2 3) autoleave
  7. replicate(1->2 upto 3)
  8. commit(1)
  9. torn-append(1->3 upto 3)
  10. apply(1)    -> 1: voters=(1)
  11. elect(1 t2 votes{1})
  12. elect(3 t2 votes{2,3})
  ends in:
    1: L t2 vote=1 log=[1.0 1.1 1.2 2.0] commit=3 applied=3 voters=(1)
    2: f t2 vote=3 log=[1.0 1.1 1.2] commit=2 applied=0 voters=(1 2 3)
    3: L t2 vote=3 log=[1.0 1.1 1.2 2.0] commit=0 applied=0 voters=(1 2 3)
  breaks election-safety
```

Node 3 holds the joint change and the leave, believes neither is committed,
and so passes the `hup` check with the configuration (1 2 3). Node 2 votes
for it. Node 1 is the only voter of the real configuration.

It is not particular to joint changes: growing from three voters to five by
two simple additions splits the same way in 13 steps. It is not universal
either: with two simple removals from three voters the model with torn
appends is **proved** safe (1,493,685 states), because there the node that
tears is one whose acknowledgement the second removal needs, and the append
that finally gets through brings the commit index.

**It reproduces on the real code.** Two tests replay the schedule with three
real nodes, a hand-driven network, and one torn write (node 3 persists the
entries of the `Ready` that holds the leave entry, and not its `HardState`,
which would have raised the commit index from 1 to 2):

- `pkg/pact/confmodel/realcode_tests.blood`, on `pact.RawNode`;
- `interop/go/tornappend/tornappend_test.go`, on `go.etcd.io/raft/v3` v3.7.0.

Both end the same way. Node 1 is the leader of term 1 with `voters=(1)` and
has committed a client entry at index 4 on its own. Node 3 restarted with
`voters=(1 2 3)`, won term 2 with node 2's vote, and committed its empty
entry at index 4 with node 2. Index 4 is committed twice with different
entries. From the Go run:

```
newRaft 3 [peers: [1,2,3], term: 1, commit: 1, applied: 0, lastindex: 3, lastterm: 1]
3 is starting a new election at term 1
2 [logterm: 1, index: 3, vote: 0] cast MsgVote for 3 [logterm: 1, index: 3] at term 2
3 became leader at term 2
n1: term=1 state=StateLeader commit=4 config=(1)
n3: term=2 state=StateLeader commit=4 config=(1)
index 4 on node 1: term=1 data="from node 1"
index 4 on node 2: term=2 data=""
index 4 on node 3: term=2 data=""
```

What this does and does not establish:

- The Blood core behaves as etcd does here. This is not a divergence of the
  port, and the core was not changed.
- The crash window is one write: it needs the `Ready` that brings the second
  conf change to be the one that first raises the commit index past the
  first, and the process to die between the two writes. A follower that is
  catching up gets exactly such a `Ready`.
- Whether upstream knows of this was not checked; nothing was looked up
  outside this machine.
- An application avoids it by writing the entries and the `HardState` of a
  `Ready` in one atomic batch. `docs/design.md` plans atomic batches for the
  log store; the `HardState` has to be in the same batch as the entries. The
  doc comment of `pact.Ready` does not say so today.

## Other things the model shows

### Raft does not validate a change

`stepLeader` checks that a conf change is alone and matches the joint state.
It does not check that the configuration can take it. Without validation
(`Params.validate: false`) a client removes the last voter, the entry
commits, and the node that applies it stops, where etcd panics
(`explore: without validation the last voter can be removed`):

```
  1. elect(1 t1 votes{1,2,3})
  2. propose(1 r3)
  3. replicate(1->2 upto 2)
  4. commit(1)
  5. apply(1)
  6. apply(1)    -> 1: voters=(1 2)
  7. propose(1 r2)
  8. replicate(1->2 upto 3)
  9. commit(1)
  10. apply(1)    -> 1: voters=(1)
  11. propose(1 r1)
  12. commit(1)
  13. apply(1)    -> 1: <refused>
  breaks conf-change-refused
```

That is known etcd behaviour: the application must validate. With validation
against the leader's own configuration, `conf-change-refused` is unreachable
in every proof above, although followers apply the change with their own,
older configurations.

### `StepDownOnRemoval` is not needed for safety

The leader-removes-itself bound is proved with the option off and on. With
it off, the removed leader keeps leading and commits with the quorum of the
new configuration, which does not include it.

### No divergence from etcd found in the core

The rules were read from the Go source and from `pkg/pact/raft.blood`
(`applied_to`, `hup`, `has_unapplied_conf_changes`, `step_leader`,
`promotable`, `apply_conf_change`, `switch_to_config`); they agree. The model
does not execute `raft.blood`, so this is a reading, not a test, except for
the two `real core` tests.

## Files

| File | Contents |
|---|---|
| `pkg/pact/confmodel/confmodel.blood` | bounds, changes, mutants, tables built from the real configuration code |
| `pkg/pact/confmodel/step.blood` | state, steps, invariants, trace printing |
| `pkg/pact/confmodel/reach.blood` | what a space contains, for the non-vacuity tests |
| `pkg/pact/confmodel/explore_tests.blood` | `impl verify.Model`, the proofs |
| `pkg/pact/confmodel/mutant_tests.blood` | the planted faults |
| `pkg/pact/confmodel/torn_tests.blood` | the storage fault in the model |
| `pkg/pact/confmodel/realcode_tests.blood` | the storage fault on `pact.RawNode` |
| `pkg/pact/confmodel/tables_tests.blood` | the tables against the real quorum code |
| `interop/go/tornappend/tornappend_test.go` | the storage fault on etcd's Go code |
