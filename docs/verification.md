# Verification: the Raft model and the refinement proof

This document covers the model checking of elections, log replication and
commit (milestone M3). It says what is proved, at which bounds, at what cost,
and what is not covered. The code is in `pkg/pact/model/`; the checker is
Blood's `verify` package.

Membership change (simple changes, joint consensus, changes taking effect on
apply) has its own model in `pkg/pact/confmodel/`, described in
[verification-confchange.md](verification-confchange.md). That document also
records the one hazard model checking found: with etcd's entries-then-HardState
write order, a crash between the two writes during a membership change can end
in two leaders in one term. The store must write both in one batch.

There are four kinds of result here.

- **Exploration.** An abstract model of Raft is explored exhaustively within
  a bound. Every reachable state satisfies four safety invariants.
- **Refinement.** Three real `pact.RawNode`s and the messages between them
  are driven through every state the model can reach in a bound. In each
  one, every input the model allows gives exactly the state the model
  predicts.
- **Liveness.** Some things eventually happen in the model, under stated
  fairness, and some do not.
- **Mutation.** Bugs planted in the model break the invariants, and bugs
  planted in the core break the refinement.

Every `Proved` below holds for its bound and for nothing larger. A verdict of
`Bounded` or `Unknown` is not a proof and none is counted as one.

## The model

`model.blood` is pure Blood (`caps: []`) and does not call the core. Its
rules were written from etcd's `raft.go`, `log.go` and `tracker/progress.go`
at v3.7.0.

The cluster has three voters with ids 1, 2, 3. An action is one input to one
node, followed by everything the node does in response:

| Action | Input to the core |
| --- | --- |
| `Timeout(n)` | node `n`'s election timer fires (`campaign`) |
| `Deliver(m)` | message `m` arrives and leaves the network (`step`) |
| `Propose { n, v }` | a client proposes value `v` at leader `n` (`propose`) |
| `Drop(m)` | message `m` is lost |
| `Duplicate(m)` | message `m` arrives and stays in the network |

The state holds, for each node: term, vote, role, known leader, commit index
and log (each entry a term and a value; value 0 is a new leader's empty
entry); for a candidate the votes it has recorded; for a leader its
`Progress` for each follower (match, next, probe or replicate, the paused
flag, the commit index last sent). It holds the set of messages in flight
(`MsgVote`, `MsgVoteResp`, `MsgApp`, `MsgAppResp`, with every field the core
fills in), the budgets used, and three history variables that the invariants
need: the longest prefix ever committed, the term in which each of its
entries was first committed, and the node elected in each term.

The rules follow the core step by step: `campaign`, the term checks of
`Step`, the vote rule, `poll`, `becomeLeader` and its empty entry,
`maybeSendAppend` with probe and replicate states, `handleAppendEntries`
with `findConflict` and the rejection hint of `findConflictByTerm`,
`MaybeUpdate` and `MaybeDecrTo`, `maybeCommit`, and the commit index sent to
followers.

### What the model leaves out

- Pre-vote and check-quorum (both off in the core's configuration here).
- Heartbeats and ticks. Time does not pass; a timeout is an action.
- Snapshots and log compaction, configuration changes and learners,
  read-index, leader transfer.
- Proposals at a node that is not leader (forwarding).
- Crash and restart. Storage is synchronous: a node's writes are durable
  before it takes its next input.
- Flow-control limits. The in-flight window (256) and the uncommitted-size
  limit are never reached.
- The network is a set. Two identical messages in flight are one;
  `Duplicate` stands for a second copy. Messages may arrive in any order.

### Bounds

A bound is a `Config`: the highest term in which a node may campaign
(`max_term`), the longest log (`max_log`), the number of client values
(`max_values`), how many timeouts may fire and where (`max_timeouts` and
`may_time_out`, or an ordered `schedule`), how many messages may be lost or
duplicated (`max_drops`, `max_dups`), and whether an append carries any
number of entries or one (`entries_per_msg`). `bounds.blood` names the bounds
used below.

## Invariants

Each has its own failure name, reported as `raft custom:<name>`.

| Name | Statement |
| --- | --- |
| `election-safety` | At most one node is ever elected in a term. |
| `log-matching` | If two logs hold an entry with the same index and term, they are identical up to that index. |
| `leader-completeness` | An entry committed in some term is in the log of every leader of a later term. |
| `state-machine-safety` | No two nodes ever commit different entries at the same index, and no node commits past the end of its log. |
| `outside-model` | Not a Raft property: the state left what the model can express (more than 16 messages in flight, or a rule the model lacks). Any proof would fail on it. |

The mutation gate below shows each of the four failing at least once.

## Exploration

Each line is an exhaustive search with no limit on states or depth, verdict
`Proved`. Times are for the search alone on a 4-core Linux machine, in a dev
build and with `--release`. The tests assert the state and edge counts.

| Bound | Timeouts | `max_term` | `max_log` | Values | Network | States | Edges | Depth | Dev | Release |
| --- | --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| `one_timeout` | 1, any node | 1 | 1 | 0 | reliable | 628 | 1,419 | 13 | 2 ms | <1 ms |
| `two_timeouts_short_log` | 2, any nodes | 2 | 1 | 0 | reliable | 27,406 | 99,813 | 20 | 0.15 s | 0.03 s |
| `two_elections` | 2, any nodes | 2 | 2 | 1 | reliable | 2,001,862 | 10,246,707 | 29 | 14.8 s | 3.9 s |
| `one_entry_appends_with_value` | nodes 1, 2 | 2 | 2 | 1 | one entry per append | 380,247 | 1,908,205 | 29 | 2.6 s | 0.6 s |
| `lossy_election` | 1, any node | 1 | 1 | 0 | 1 lost, 1 duplicated | 14,311 | 55,293 | 15 | 0.08 s | 0.02 s |
| `lossy_replication` | 1, node 1 | 1 | 2 | 1 | 1 lost, 1 duplicated | 392,288 | 2,492,927 | 24 | 3.4 s | 0.8 s |
| `duplicates_forever` | 1, node 1 | 1 | 1 | 0 | duplicates without limit | 26,690 | 318,769 | 16 | 0.36 s | 0.07 s |
| `three_timeouts(1)` | 3, any nodes | 2 | 1 | 0 | reliable | 407,710 | 2,003,496 | 23 | 2.7 s | 0.6 s |
| `three_timeouts(2)` (slow) | 3, any nodes | 2 | 2 | 0 | reliable | 4,296,001 | 23,290,800 | 28 | 33 s | 9.7 s |
| `three_elections_by(1, 2, 3)` (slow) | nodes 1, 2, 3 | 3 | 2 | 0 | reliable | 2,548,121 | 14,160,599 | 29 | 19.7 s | 6.0 s |
| `three_elections_by(1, 2, 1)` (slow) | nodes 1, 2, 1 | 3 | 2 | 0 | reliable | 2,049,264 | 11,687,989 | 31 | 16.2 s | 4.3 s |
| `two_elections_one_entry` (slow) | 2, any nodes | 2 | 2 | 1 | one entry per append | 2,279,998 | 11,566,875 | 29 | 16.7 s | 4.6 s |
| `two_elections_lossy` (slow) | 2, any nodes | 2 | 2 | 1 | 1 lost | 6,502,474 | 41,249,637 | 29 | 57 s | 18 s |

Larger bounds were tried and not finished: three timeouts at any nodes with
`max_term` 3 and `max_log` 2, and two timeouts with `max_log` 3 and two
values, each passed 8 million states without ending. Memory is the limit:
the search keeps about 0.5 kB for each state.

## Refinement

### The harness

`harness_tests.blood` holds three `pact.RawNode<pact.MemoryStorage>` and a
set of messages. Each node starts as etcd's interaction tests start one: from
a store with a snapshot at index 2, term 1 naming voters 1, 2, 3, no hard
state, `election_tick` 10, `heartbeat_tick` 1, no size limit on appends
(or one entry, where the bound says so), an in-flight window of 256.

An input goes to one node (`campaign`, `step` or `propose`). The node's
Ready loop then runs until nothing is pending: persist the hard state and
the entries, collect the messages, advance.

The harness reads the real nodes back as a model state, so the projection
given to `Spec.refine` is the identity and the comparison is field for field:

- per node: term, vote, role, leader, commit index, the log's terms and
  payloads, a candidate's recorded votes, a leader's progress for each
  follower;
- the messages in flight. Each message the core sends is translated to the
  model's form and back, and the result must equal the original in every
  field, including which optional fields are present;
- the history variables, derived from the observed states by the function
  the model uses.

It also checks, after every input, that the node is quiescent and coherent:
nothing left to persist, send or apply; applied equals committed; the stored
hard state equals the node's; a leader's own progress follows from its log.
Anything else is a fault that no model state has, so the proof fails.

`Spec.refine` then requires, from every reachable implementation state:

1. every action the model allows there is accepted, and leads to the state
   the model gives;
2. every other action the model offers anywhere is refused and changes
   nothing.

The second half mostly checks the harness, not the core: the harness decides
legality from the bounds (with the predicates the model uses) and from
whether a message is in flight. The first half is the proof about the core.

The harness never calls the model's `step`. It shares with the model the
bound predicates, the message set and packing, and the history function.

### Implementation states

The harness keeps each distinct node state once and a cluster state as three
indexes plus the observation. A node state is identified by what the model
sees of it and by hidden state the model lacks: whether a leader has heard
from each follower, the queue of appends in flight to each, the uncommitted
size, the pending configuration index and the election clock. Two
implementation states that differ only there would be kept apart and both
explored. In every proof below there is exactly one implementation state for
each model state, and the tests assert it.

Left out of a node's identity is state that no input of the harness can
read: the random election timeout and its generator (only a tick consults
them), log lines, and the progress table of a node that is not leader
(`reset` replaces it before it is next used). When a node state is reused,
the harness compares the remaining unkeyed state and fails on a difference.
In `one_timeout` the test also re-observes all three nodes before every
input.

### Results

Verdict `Proved` for every line. "Applies" counts every call the checker
made: the accepted inputs (the model's edges) and the refusals. Times are for
the refinement alone.

| Bound | Model states | Implementation states | Inputs accepted | Applies | Node states | Dev | Release |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `one_timeout` | 628 | 628 | 1,419 | 24,492 | 48 | 0.05 s | 0.01 s |
| `two_timeouts_short_log` | 27,406 | 27,406 | 99,813 | 2,055,450 | 129 | 3.9 s | 0.6 s |
| `lossy_election` | 14,311 | 14,311 | 55,293 | 1,588,521 | 48 | 2.8 s | 0.4 s |
| `duplicates_forever` | 26,690 | 26,690 | 318,769 | 667,250 | 18 | 3.1 s | 0.6 s |
| `one_entry_appends` | 87,795 | 87,795 | 386,359 | 4,653,135 | 98 | 10.2 s | 1.7 s |
| `two_elections_by(1, 1)` | 103,431 | 103,431 | 532,191 | 4,757,826 | 71 | 11.8 s | 2.2 s |
| `two_elections_by(1, 2)` (slow) | 333,891 | 333,891 | 1,688,177 | 26,377,389 | 156 | 55 s | 9.2 s |
| `two_elections_by(a, b)`, `a` ≠ `b`, the other five (slow) | 333,891 each | 333,891 each | 1,688,177 each | 26,377,389 each | 156 | 55 s each | 10 s each |
| `two_elections_by(2, 2)`, `(3, 3)` (slow) | 103,431 each | 103,431 each | 532,191 each | 4,757,826 each | 71 | 12 s each | 2.2 s each |
| `one_entry_appends_with_value` (slow) | 380,247 | 380,247 | 1,908,205 | 30,800,007 | 164 | 64 s | 12 s |
| `three_timeouts(1)` (slow) | 407,710 | 407,710 | 2,003,496 | 30,578,250 | 141 | 63 s | 10.5 s |

**The main bound.** `two_elections` is three nodes, two election timeouts at
any nodes, terms up to 2, logs of at most two entries (a leader's empty entry
and one proposal, or two leaders' empty entries). It is refined as nine
proofs, one for each ordered pair of nodes that time out. Every run of
`two_elections` belongs to at least one of the nine, and the core never sees
the bound, so the nine together prove the whole. One of them is in the
default run and eight are slow. Refining `two_elections` in one piece
(2,001,862 states, about 350 million applies) would take roughly twice as
long as the nine and was not run.

**Cost.** Refusals dominate: for every implementation state the checker
tries every action the model offers anywhere (every distinct message of the
bound). `two_elections_by(1, 2)` makes 26.4 million applies for 1.7 million
accepted inputs.

### Disagreements between the model and the core

Refinement found no behaviour of the core that the model had wrong, at any
bound, and no divergence of the core from etcd's Go source. The model was
written from the core and the Go source side by side, so this was the
expected outcome; the mutation gate below is what shows the comparison is
sensitive.

Three things had to be settled when the model was written:

- **The base of the log.** The real nodes start from a snapshot at index 2,
  term 1, with their own term 0. The model counts indexes from that base and
  gives the base term 1; a vote request therefore carries last term 1 from a
  node whose own term is 0.
- **A fresh follower's match.** The core holds match 0 for a follower it has
  not heard from. That and the base are one value to the model: nothing is
  known to match beyond the base.
- **Dead state.** A node that is not leader keeps a stale progress table and
  a node that is not candidate holds no votes. The model keeps both zero and
  the harness does not observe the stale progress.

One fault was in the harness, not the core: the first check on reused node
states compared a leader's in-flight windows by their raw fields, and two
equal queues can sit differently in the ring buffer. The harness now reads
the queue itself.

## Liveness

`verify` assumes no stuttering: a run continues while any action is enabled.
A bounded model without unlimited duplicates has only finite runs, so it
needs no fairness law; `duplicates_forever` has cycles and does.

Laws used: `Delivery` (some message is eventually delivered and consumed),
and one `Channel` law for each ordered pair of nodes (some message on that
channel is eventually delivered and consumed). WF is weak fairness, SF
strong.

| Bound | Property | Fairness | Verdict |
| --- | --- | --- | --- |
| `single_candidate` (10,344 states) | eventually a leader; eventually the value is in every log; eventually two nodes have committed it; proposed leads to committed by two nodes | none | Proved |
| `single_candidate` | eventually every node has committed the value | none | **Violated**: a run ends after 18 steps with one follower's commit index behind |
| `duplicates_forever` (26,690 states) | eventually a leader | none | Violated: one duplicate repeated forever |
| `duplicates_forever` | eventually a leader | WF(`Delivery`) | Proved |
| `duplicates_forever` | eventually every node has committed the first entry | WF(`Delivery`), then SF(`Delivery`) | Violated: two nodes exchange messages forever while the third waits |
| `duplicates_forever` | eventually every node has committed the first entry | WF(each of the six channels) | Proved |
| three candidates in term 1 | eventually a leader | none | Violated: the vote splits and nothing is left to happen |
| `single_candidate`, one message lost (31,896 states) | eventually a leader | none | Proved |
| `single_candidate`, one message lost | eventually two nodes have committed the value | none | Violated |
| `single_candidate`, two messages lost | eventually a leader | none | Violated: both vote responses are lost |

The second line is the strongest version of "a proposed value is committed on
every node" that could be asked, and it is false in the model. The leader
tells a follower of a new commit index once. If that empty append overtakes
the entry it follows, the follower rejects it; by the time the rejection
arrives the follower has acknowledged the entry, so the leader takes the
rejection for a stale one and sends nothing more. In etcd the next heartbeat
carries the commit index and repairs this. The model has no heartbeats, so
what is proved is the weaker pair: the value reaches every log, and a quorum
commits it. The core behaves the same way (these runs are inside
`two_elections_by(1, 1)`, which is refined).

Without heartbeats or retransmission the model cannot show progress after a
loss, and split votes are final because nothing times out again within the
bound. Liveness over many terms is not covered.

## Mutation gates

### Model mutants

`Config.mutant` selects one planted bug (`Mutant.None` by default). Each is
run at the smallest bound found to catch it and must be reported `Violated`
with the named invariant; `verify.breaks` pins the invariant and
`verify.assert_all_break` requires all of them.

| Mutant | Bug | Bound that catches it | Invariant broken | States searched | Dev time |
| --- | --- | --- | --- | ---: | ---: |
| `DoubleVote` | a node votes twice in a term | `two_timeouts_short_log` | `election-safety` | 1,304 | 3 ms |
| `SkipLogCheck` | a vote is granted without the up-to-date check | two timeouts, `max_log` 2, no value | `leader-completeness` | 6,074 | 18 ms |
| `NoTruncate` | a follower keeps its conflicting entries and acknowledges | `three_elections_by(1, 3, 1)` | `leader-completeness` | 37,702 | 0.16 s |
| `NoTruncate` | the same | `three_elections_by(1, 3, 2)` | `log-matching` | 188,535 | 0.85 s |
| `StaleVote` | a candidate counts a vote from an earlier term | timeouts at 1, 3, 1, `max_term` 2, `max_log` 1 | `election-safety` | 2,008 | 5 ms |
| `CommitAhead` | a follower takes the leader's commit index past the entries it received | `one_entry_appends` | `state-machine-safety` | 10,147 | 40 ms |
| `CommitOldTerm` | the leader commits an entry of an earlier term by counting replicas (Figure 8) | elections at 1, 3, 1, 3, `max_term` 4, `max_log` 2, one entry per append, after two scripted elections (10 steps) | `leader-completeness` | 55,376 | 0.23 s |
| `CommitOldTerm` | the same | the same schedule from the initial state (slow) | `leader-completeness` | 8,467,569 | 55 s (18 s release) |
| `StaleAck` | a leader counts an acknowledgement from an earlier term | elections at 1, 3, 1, 3, 1, 3, `max_term` 6, `max_log` 3, one value, one entry per append, after four scripted elections (33 steps) | `leader-completeness` | 9,669 | 32 ms |

Where they survive, which is why the bounds are what they are:

- `NoTruncate`, `StaleVote` and `CommitOldTerm` are `Proved` safe at two
  timeouts with `max_log` 2 (about 350,000 states each). `NoTruncate` needs a
  third election to expose the entry the follower kept.
- `CommitOldTerm` and `StaleAck` are `Proved` safe at `two_elections`
  (2,001,862 states each, slow test). With appends of any size every append
  carries the leader's own entry, so an entry of an earlier term is never
  replicated alone and Figure 8 cannot happen; it needs one entry per append.
- `StaleAck` was **not** caught by a search from the initial state. The
  shortest violation found is 41 steps and six elections deep; a search of
  the scheduled bound reached depth 15 at 6 million states and was stopped.
  The scripted start is a state reached by 33 legal actions of the unmutated
  model (a test checks this); the search covers everything that can follow.

### Implementation mutants

`scripts/mutants.sh` plants one bug at a time in the core with a one-line
`sed` expression, checks that the file changed, runs the refinement tests
named for that mutant, and restores the file (also when interrupted). The
tests must fail. A mutant that does not compile or does not change the file
is reported as `BROKEN`, not as killed.

Last run: 18 mutants, 16 killed, 2 known survivors, about 3 minutes.

| Mutant | File | Bug | Killed by | How |
| --- | --- | --- | --- | --- |
| `double-vote` | `raft.blood` | a node votes again in a term | `two_timeouts_short_log` | state differs after a delivery |
| `vote-without-log-check` | `raft.blood` | a vote goes to a candidate whose log is behind | `two_timeouts_short_log` | state differs after a delivery |
| `up-to-date-strict` | `log.blood` | an equally long log is not up to date | `one_timeout` | state differs after a delivery |
| `vote-not-recorded` | `raft.blood` | a node forgets its vote | `one_timeout` | state differs after a delivery |
| `election-quorum` | `quorum/majority.blood` | one vote of three wins | `one_timeout` | state differs after a timeout |
| `stale-term-processed` | `raft.blood` | a message of an earlier term is acted on | `two_timeouts_short_log` | state differs after a delivery |
| `no-truncate` | `log.blood` | a follower keeps conflicting entries | `two_timeouts_short_log` | state differs after a delivery |
| `probe-not-paused` | `tracker/progress.blood` | a probing leader does not wait | `one_timeout` | state differs after a delivery |
| `ack-not-recorded` | `tracker/progress.blood` | an acknowledgement does not move `next` | `one_timeout` | state differs after a delivery |
| `stale-reject-accepted` | `tracker/progress.blood` | a replicating leader acts on a stale rejection | `one_entry_appends` | state differs after a delivery |
| `reject-hint-term` | `log.blood` | the rejection hint skips the leader's term | `two_elections_by(1, 1)` | state differs after a delivery |
| `reply-below-commit` | `raft.blood` | an append below the commit index is acknowledged at its own index | `lossy_election` | state differs after a delivery |
| `commit-quorum` | `quorum/majority.blood` | the leader commits what it alone holds | `one_timeout` | state differs after a delivery |
| `commit-earlier-term` | `log.blood` | the leader commits an entry of an earlier term by counting (Figure 8) | `one_entry_appends` | state differs after a delivery |
| `commit-not-capped` | `log.blood` | a follower commits past the entries it received | `one_entry_appends` | the core's own check aborts (`fatal`) |
| `commit-not-sent` | `tracker/progress.blood` | the leader does not announce a new commit index | `one_timeout` | state differs after a delivery |
| `first-vote-overwritten` | `tracker/tracker.blood` | a voter's later answer replaces its first | **survives** | see below |
| `recent-active-not-set` | `raft.blood` | the leader does not note that a follower answered | **survives** | see below |

"State differs" is `verify`'s `conform.drift`: the harness accepted the input
and the observed state is not the model's.

Refinement catches the Figure 8 bug in the core at two elections, where the
model's invariants need four: the unmutated model never commits the entry,
so the first early commit is a difference.

Two mutants are out of this model's reach and pass the refinement:

- `first-vote-overwritten` passes all twelve refinement tests, slow ones
  included. With three voters it is equivalent to the original: a candidate
  that has one grant besides its own is already leader, so no recorded answer
  is ever replaced by a different one. It would need five voters.
- `recent-active-not-set` changes only `Progress.RecentActive`, which
  check-quorum reads. Check-quorum is not modelled, so nothing observed
  depends on it. It stands for a class: bugs in state the model does not have
  (check-quorum, heartbeats, ticks, snapshots, flow-control limits,
  configuration changes) are out of reach of these proofs.

Neither gets past etcd's own tests, and the script checks that: for a mutant
listed as a known survivor it plants the bug again and runs the tracker's unit
tests and the interaction files, which must fail. The first is killed by one
tracker test, the second by 15 of the 28 interaction files. So each of the 18
mutants is caught by some gate: 16 by refinement, 2 by etcd's tests.

The script exits 0 only then. It exits non-zero if a mutant survives every
gate, if a known survivor is killed by the refinement after all (the list
would be stale), or if a mutant does not apply.

## What is not covered

- More than three nodes; more than two elections for refinement (three for
  exploration); logs longer than two entries; more than one client value.
- Everything listed under "What the model leaves out", in particular
  crash and restart, heartbeats, and configuration changes.
- Two identical messages in flight at once, except through `Duplicate`.
- Refinement with message loss or duplication beyond a single election
  (`lossy_election`, `duplicates_forever`).
- Liveness beyond a single candidate.

## How to run

```sh
export PATH="$HOME/.blood/bin:$PATH"

blood test pkg/pact/model/ --skip-tag slow      # the default set, dev build
blood test pkg/pact/model/ --skip-tag slow -k explore
blood test pkg/pact/model/ --skip-tag slow -k refine
blood test pkg/pact/model/ --skip-tag slow -k liveness
blood test pkg/pact/model/ --skip-tag slow -k mutant

blood test --release pkg/pact/model/ --tag slow # the slow set

scripts/mutants.sh                              # mutate the core
scripts/mutants.sh --list                       # what it would plant
scripts/mutants.sh commit-earlier-term          # one mutant
```

Add `--show-output` to see one line for each proof with its counts and
times, and the trace of each violation. Add `BLOOD_NO_VERDICT_CACHE=1` to
time a run that has passed before.

`@tag("slow")` does not exclude a test: a bare `blood test` runs everything.
CI therefore runs `blood test --skip-tag slow` in its `blood` job, on Linux
and macOS, and the slow set in a `models` job, in a release build, one group
after another so that memory stays under 5 GB:

| Step of the `models` job | Tests | Release, two cores | Peak memory |
| --- | ---: | ---: | ---: |
| `blood test --release --tag slow pkg/pact/confmodel/` | 7 | 47 s | 4.2 GB |
| `blood test --release --tag slow pkg/pact/model/ -k explore` | 5 | 28 s | 5.0 GB |
| `blood test --release --tag slow pkg/pact/model/ -k refine` | 6 | about 65 s | 0.6 GB |
| `blood test --release --tag slow pkg/pact/model/ -k mutant` | 2 | 21 s | 4.9 GB |
| `scripts/mutants.sh` | 18 mutants | 1 min 47 s (dev build, four cores) | under 2 GB |

All slow tests at once peak at about 9 GB on four cores, which is why they
are not run in one command.
