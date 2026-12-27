# Spike report: what `pkg/verify` (Blood 0.0.24) can do for a Raft model, and at what scale

## Verdict

`pkg/verify` does everything the plan asks for, and all seven questions worked on a toy 3-node election. The limits that should shape the Raft plan:

- **Exploration is exact, in-memory, single-threaded BFS.** The toy reached 10.7M states in 43 s (dev) / 17.6 s (`--release`). Memory will be the ceiling before time.
- **Symmetry reduction does not help scale.** `Spec.fold()` refuses to certify anything above 32,768 concrete states.
- **`refine` is exhaustive but strict.** One model action is one deterministic `Sut.apply`; the harness must refuse every action the model calls illegal; and at most 64 concrete implementation states may map to one abstract state.
- **Linearizability is fast up to about 16 concurrent calls per key**, and blows up at 32 on a single key.
- **Tape-parameter tests run only in the VM** (about 285 cases/s here), while in-process `verify.simulate` runs native (about 50,000 trials/s).

Everything is in `/tmp/claude-0/s/172404196938/scratchpad/spike-verify`. Full default run:

```
blood test --skip-tag demo_fail --skip-tag scale2 --skip-tag scale3 --skip-tag slow --skip-tag linheavy --timeout 120
ok listed=0 picked=33 executed=33 passed=33 failed=0 skipped=0 refused=0
```

`blood check` prints `ok: check`; `blood lint` gives one advice (`bool_param_flag` on `Cluster.new`).

Not tried: `Spec.walk` (`std.Gen`), `verify.campaign` with a custom `Judge`, `refine_out`, `Spec.format_proof` / `replay_trace` / statecharts, and `verify.property` / `compare`.

## Files

All under `/tmp/claude-0/s/172404196938/scratchpad/spike-verify/`:

- `workspace.blood`, `package.lock`, `pkg/toy/package.blood`
- `pkg/toy/election.blood` — the hand-written implementation (`Node`, `Cluster`); no `verify` reference
- `pkg/toy/election_model_tests.blood` — model, invariant, `Named`, `Symmetric`, Q1 tests
- `pkg/toy/election_liveness_tests.blood` — Q2
- `pkg/toy/election_conform_tests.blood` — Q3
- `pkg/toy/election_mutation_tests.blood` — Q4
- `pkg/toy/register_linear_tests.blood` — Q5
- `pkg/toy/election_sim_tests.blood` — Q6, Q7
- `pkg/toy/election_scale_tests.blood` — scale runs
- `pkg/toy/toy.blood`, `pkg/toy/toy_tests.blood` — smoke test

Tags: `demo_fail` (deliberately red), `scale`, `scale2`, `scale3`, `scalefold`, `linscale`, `linheavy`, `slow`.

## Q1. `spec` + `explore` — works

Command: `blood test -k q1` → `ok listed=0 picked=3 executed=3 passed=3 failed=0 skipped=0 refused=0`

**How a model is declared.** `Model<S, A>` is a trait implemented on a config struct:

```blood
pub trait Model<S, A> {
    fn init(m: Self, mut out: Vec<S>);
    fn actions(m: Self, s: S, mut out: Vec<A>);
    fn step(m: Self, s: S, a: A) -> Option<S> from {};
    fn check(_m: Self, _s: S, mut _broken: Vec<FailureId>) {}   // default: no invariants
}
```

- **Derives:** the state needs `Clone + Eq + Hash` (I used `@derive(Eq, Hash, Copy)`); the action needs `Clone`, plus `Eq` for `refine`. `Copy` is not required. `Clone` is structural; never write it in `@derive`.
- **Determinism:** `step` gives one successor per action. All nondeterminism is the choice of action.
- **Invariants:** `check` pushes `verify.FailureId.invariant("op", verify.FailureKind.Custom("name"))`.
- **Budgets:** `ExploreOptions { name, max_states: Option<u64>, max_depth: Option<u64>, deadlock: bool }`, written `.{ name: "x", max_states: .Some(1000) }`.
- **Result:** `sp.try_explore(opts)` returns `Explored { space, verdict: Proof<A> }`. `sp.explore(opts)` asserts `Proved` and returns the `Space`.
- **`Proof<A>`:** `Proved { stats: ProofStats.Graph { states, edges, depth, folded, sccs, fair } }`, `Bounded { .., reason: MaxStates | MaxDepth }` (never a proof), `Sampled`, `Violated { id, detail, witness, secondary }`, `Unknown { reason, detail }`.
- **Counterexample:** a safety violation carries `Witness.Trace { steps }`, the shortest path.

The planted double-vote bug produced:

```
election breaks election custom:two-leaders-one-term after 8 steps
timeout(0) ; timeout(1) ; deliver_req(0->1 t1) ; deliver_req(1->0 t1) ; deliver_grant(0->1 t1) ; become_leader(1) ; deliver_grant(1->0 t1) ; become_leader(0)
```

**Scale** (3 nodes, all may time out, reliable network unless noted, 4 cores / 15 GB):

| max term | log bound | states | edges | depth | dev (-O0) | `--release` |
|---|---|---|---|---|---|---|
| 1 | 0 | 269 | 642 | 9 | <1 ms | 7 ms test time |
| 2 | 0 | 33,375 | 171,054 | 17 | 79 ms | 57 ms |
| 2 | 0, lossy | 56,469 | 507,990 | 17 | 218 ms | 73 ms |
| 2 | 1 | 80,670 | 401,553 | 19 | 276 ms | 60 ms |
| 2 | 2 | 189,384 | 968,796 | 20 | 545 ms | 141 ms |
| 3 | 0 | 3,861,049 | 30,443,874 | 24 | 15.8 s | 5.2 s |
| 3 | 1 | 10,729,190 | 81,324,102 | 26 | 43.1 s | 17.6 s |

- Throughput is roughly 250–350k states/s dev and 600–750k states/s release, for a small `Copy` state with about 8 edges per state.
- The 10.7M-state dev run peaked near 2.0 GB RSS, sampled every 0.2 s, so treat it as approximate.
- One more term multiplied the state count by about 120; log bound 1 by about 2.5; log bound 2 by about 5.7; message loss by about 1.7 (edges by 3).
- The default per-test timeout is 30 s; the 10.7M dev run needed `--timeout 200`.

**Symmetry and hashing options.**
- `impl verify.Symmetric<S>` plus `sp.fold()` exists, and it verifies your `canonical` while it runs. It caught a real bug in mine: "Symmetric.canonical collapsed states with different transitions after 6 steps".
- It only works up to 32,768 concrete states. T=1 folded 269 states to 54; T=2 (33,375) returned `Unknown`: "symmetry verification exceeded 32768 reachable concrete states; soundness unverified".
- Folded spaces cannot prove liveness and are rejected at compile time by `conform`, `refine` and `linearizable`.
- There are no hashing, disk, parallel or partial-order options. Identity is `std.Map<S, StateId>` over the derived `Hash`.

**Recommended abstract Raft size.** A Raft state (logs, commit index, AppendEntries and replies) will be larger and slower per state than this toy.
- **Per-PR target:** at most 1–3M states per model test.
- **Nightly ceiling:** about 10–20M.
- **Concretely:** 3 nodes × 2 terms × log length ≤ 2 × at most 3–4 distinct in-flight messages (set semantics, no duplicates) × 1–2 client values.
- **Term 3** only with restrictions such as "only two nodes may time out" or a cap on total timeouts.
- **Loss, duplication and resend** are best switched on in separate, smaller configurations.
- **State shape:** keep it fixed-size (arrays and bitsets). `[u8; 3]` fields derive `Eq, Hash, Copy` without trouble.

## Q2. Liveness — works

Command: `blood test -k q2` → `ok listed=0 picked=3 executed=3 passed=3 failed=0 skipped=0 refused=0`

**How fairness is expressed.** Implement `verify.Temporal<S, A, P, K>` on the model, where `P` is your predicate enum and `K` your fairness-law enum:

```blood
fn holds(m: Self, p: P, s: S) -> bool
fn law(m: Self, a: A) -> Option<K>          // which law an action answers to
fn law_bit(m: Self, law: K) -> u8           // a distinct bit 0..63 per law
fn properties(m: Self, mut props: Vec<verify.Property<P>>, mut fair: Vec<verify.Fairness<K>>)
```

- Properties: `Eventually { pred }`, `AlwaysEventually`, `EventuallyAlways`, `LeadsTo { trigger, response }`.
- Fairness: `verify.Fairness.Weak { law }` or `Strong { law }`. A law is enabled in a state if any action mapped to it is enabled.
- Calls: `sp.liveness(space, .{ name })` uses `properties`; `sp.try_liveness_of(space, props, fair, .{})` takes them explicitly. Both need an exhausted, exact `Space`.
- No stuttering is assumed. A run only "lasts forever" on a real cycle or at a deadlock, so an acyclic model needs no fairness at all.

**Results for "eventually some leader":**

| Configuration | Fairness | Verdict |
|---|---|---|
| reliable, one candidate | none | Proved (161 states, 91 SCCs) |
| reliable, three candidates | SF deliver + WF promote | Violated, split-vote deadlock |
| lossy + resend, one candidate | none | Violated, 3-step cycle |
| lossy + resend, one candidate | WF on all laws | Violated, 8-step cycle |
| lossy + resend, one candidate | SF(deliver_req), SF(deliver_grant) | Proved (655 states) |

**What a lasso looks like** (`Witness.Lasso { stem, cycle }`, id `live <> liveness`):

```
live <> breaks: a 3-step cycle entered 7 steps in runs forever
  stem (7): timeout(0) ; timeout(0) ; drop_req(0->1 t1) ; deliver_req(0->1 t2) ; drop_req(0->2 t1) ; deliver_req(0->2 t2) ; deliver_grant(1->0 t2)
  cycle (3): drop_grant(2->0 t2) ; resend(0) ; deliver_req(0->2 t2)
```

A deadlock is a lasso with an empty cycle: "a run deadlocks 14 steps in and stutters forever".

Cost is the same order as exploring: 329 ms on 69,981 states and 458 ms on 189,384 states (dev). Both of those runs ended in `Violated`, so a full `Proved` pass may cost more.

## Q3. Conformance and refinement — both exist, both exhaustive

Command: `blood test -k q3 --skip-tag slow` → `ok listed=0 picked=3 executed=3 passed=3 failed=0 skipped=0 refused=0`

The real names are `Spec.conform` / `try_conform` and `Spec.refine` / `try_refine` / `refine_out` / `try_refine_out`.

**`conform`** needs `impl verify.Sut<S, A>`, where `S` is the model state:

```blood
fn reset(mut sut: Self)
fn apply(mut sut: Self, a: A) fails { verify.Refused }
fn observe(sut: Self) -> S        // the abstraction function lives here
```

- It replays every edge of the explored space, each from a fresh `reset` along the shortest prefix, and checks `observe` after every step.
- No snapshot is needed.
- Cost on the 33,375-state model: 171,055 resets, 1,769,250 applies, 1.2 s.

**`refine`** needs `impl verify.Sut<I, A>` (where `I` is the implementation's own state, `Clone + Eq`), `impl verify.Snapshot<Snap>` (`save` / `restore`), and a projection closure `I -> S`.

- It resets once, then explores every reachable concrete `(snapshot, observe)` pair breadth-first.
- It checks every legal edge, checks that every illegal action is refused without changing the projected state, and checks that `restore` really restores.
- Cost on the same model: 1 reset, 1,001,250 applies, 2.4 s.
- `refine_out` adds a per-step output check `(S, A, Sut) -> bool`.

**Semantics that matter for the Raft harness:**

- **Not sampling.** Both need an exhausted, exact space with one initial state; otherwise the verdict is `Unknown(IncompleteSpace)`.
- **Nondeterminism must be in the action.** A randomized election timeout has to be an input the harness controls. A nondeterministic `apply` shows up as `conform.drift`, or as extra concrete states in `refine`.
- **The harness must refuse what the model calls illegal.** `refine` tries every action the model offers anywhere against every concrete state. That includes the model's own bounds: my harness refuses `Timeout` at `term >= max_term`, which the real code knows nothing about.
- **`max_stutter` is narrow.** It means "retry the same action while the projection has not moved". It does not let the implementation do two abstract steps in one, so the model must be written at the implementation's step granularity (`Step(msg)`, `Tick`, `Ready/Advance`), or `apply` must drive the extra internal steps.
- **Hidden implementation state hits a cap.** `refine` allows 64 concrete states per abstract state and `max(16 × states, 4096)` in total. With the in-flight messages kept in arrival order instead of sorted, the same correct implementation gave, after 11.4M applies: "unknown election: SUT reached more distinct concrete states than the per-state cap (64); refinement not proved". For Raft, either canonicalise what `observe`/`save` return (sorted message bag, no incidental counters) or model the order.

**A buggy implementation** (double vote) is caught with `Witness.Edge`:

```
VIOLATED id=[election deliver_req(0->1 t1) conform.drift] detail=[election and its code disagree on deliver_req(0->1 t1): conform.drift]
  edge witness (3): timeout(0) ; timeout(1) ; deliver_req(0->1 t1)
```

Failure kinds are `conform.refused`, `conform.accepted`, `conform.drift`, `conform.output`, `conform.reset` and `conform.restore`. `mode: verify.SweepMode.HarvestAll` collected 11 secondary ids.

`Named.action_name` becomes `FailureId.op`. I put payloads in the names, so every payload was a distinct failure id; use kind-only names and a separate pretty-printer for traces.

## Q4. Mutation gates — works

Command: `blood test -k q4 --skip-tag demo_fail` → `ok listed=0 picked=2 executed=2 passed=2 failed=0 skipped=0 refused=0`

```blood
let v = verify.breaks("model:double_vote", proof, op: .Some("election"), kind: .Some(verify.FailureKind.Custom("two-leaders-one-term")))
v.assert_caught()
verify.assert_all_break([v1, v2, v3])     // fails on an empty list or the first non-caught
```

`breaks` takes any `Proof<A>`, so one gate covers model mutants (explore), implementation mutants (conform) and simulation mutants. Use `.{}` to accept any violation.

Caught (`BreakVerdict.render()`):

```
CAUGHT model:double_vote -> election election custom:two-leaders-one-term: election breaks election custom:two-leaders-one-term after 8 steps
CAUGHT impl:double_vote -> election deliver_req(0->1 t1) conform.drift: election and its code disagree on deliver_req(0->1 t1): conform.drift
```

Not caught, as values:

```
SURVIVED model:stale_grant@T=1 survived (proved 269 states, 642 edges): a check you have never seen fail proves nothing
SURVIVED model:stale_grant@100 states survived (bounded at 100 states: max states): a check you have never seen fail proves nothing
WRONG_FAILURE model:double_vote tripped election custom:two-leaders-one-term, expected * deadlock
```

Not caught, as test output (`blood test -k "q4 DEMO"`):

```
toy.q4 DEMO uncaught mutant fails the gate (depth 0, Direct) native
  fail cases=1: blood failure: assert failed in verify:verify.assert_all_break (.blood/pkgs/verify/assert.blood:91)
model:stale_grant@T=1 survived (proved 269 states, 642 edges): a check you have never seen fail proves nothing
```

The stale-grant mutant survives at max term 1 and is caught at max term 2. Mutation gates are how you find out a bound is too small.

## Q5. Linearizability — works

Command: `blood test -k q5 --skip-tag linscale --skip-tag linheavy` → `ok listed=0 picked=3 executed=3 passed=3 failed=0 skipped=0 refused=0`

**Representation.** The sequential spec is an ordinary `Model<S, A>` in which the action carries its observed answer (`Get { got }`), and `step` returning `None` means "impossible here". `actions` is unused but still required.

```blood
verify.Call.completed<A>(client: u16, invoke_t: u64, return_t: u64, key: u64, op)
verify.Call.indeterminate<A>(client: u16, invoke_t: u64, key: u64, op)   // timed out
verify.spec<M, S, A>(m).try_linearizable(calls, .{ name, max_configs, replay }) -> Proof<Call<A>>
```

- An indeterminate call may take effect at any time at or after `invoke_t`, or never.
- `Call.key` partitions the history, so a KV store is checked as independent registers; the model is one key.
- Per-client program order is enforced. I gave each timed-out call a fresh client id, Jepsen-style.
- The call moves both the spec and the history. Proved gives `ProofStats.Linear { calls, configs, keys }`.
- `LinearOptions.max_configs` defaults to 1,000,000; past it the verdict is `Unknown(BudgetExceeded)`.

**A violation** comes with a lane diagram and an in-process token (`bt1_2_kv_7_2_1_2`), replayable through `LinearOptions.replay`:

```
kv key 7: no linearization by t=50; 2 calls conflict
c0  |[=== put 1 ====]
c1  |                              [=== put 2 ====]
c2  |                                                            [== get -> 1 ==]
                                                                                ^ impossible at t=50
```

**Scale** (dev build, generated histories with jittered overlap and unique put values):

| calls | concurrent clients | keys | configs | time |
|---|---|---|---|---|
| 10,000 | 4 | 1 | 10,655 | 53 ms |
| 10,000 | 8 | 1 | 20,500 | 97 ms |
| 1,000 | 16 | 1 | 33,057 | 49 ms |
| 10,000 | 16 | 1 | 366,776 | 2.4 s |
| 1,000 | 32 | 1 | 17,434,090 | 56 s |
| 100,000 | 32 | 64 | 101,680 | 234 ms |

- 10,000 calls with 32 clients on one key was killed for memory (I had raised `max_configs` to 20M). With the default budget, 1,000 calls at 32 clients stops as `Unknown` in 2.4 s.
- Indeterminate puts were cheap here, even when they never took effect: 10,000 calls, 8 clients, one key, every 10th put lost → 24,915 configs, 285 ms. Unique values make this the easy case; duplicate values or CAS-heavy workloads will be harder.
- Practical rule: keep at most 8–16 concurrent clients per key, or spread the load over keys.

## Q6. `ReachTracker` — works, but scoped to one test

Command: `blood test -k q6 --skip-tag demo_fail` → `ok listed=0 picked=2 executed=2 passed=2 failed=0 skipped=0 refused=0`

```blood
let reach = verify.ReachTracker.new()
reach.expect(.Sometimes, "leader_elected")          // predeclare: catches sites never even evaluated
let proof = verify.simulate_with("election_sim", .{ seed: 1, trials: 300 }, mut reach, body)
// inside body(mut t: std.Tape, mut rt: verify.ReachTracker) -> verify.Check:
rt.always("one_leader_per_term", ok)                // false → trial fails at once, tape is shrunk
rt.sometimes("leader_elected", cond)                // must be true at least once in the campaign
rt.reachable("message_dropped")
```

Other calls: `unreachable`, `always_or_unreachable`, `maximize` / `minimize`, `merge`, `check_all`, `summary`, `site(name)`, `assert_all`.

**The catch:** there is no ambient state. Each runner seed of a `(seed: u64)` test is a separate case with its own tracker. "Reached at least once across a sweep" therefore has to live inside one test: one `simulate_with` whose `trials` is the sweep, or a manual loop that `merge`s per-trial trackers.

How an unreached site fails (`blood test -k "q6 DEMO"`):

```
expected proved or sampled, got violated election_sim reach sometimes.term_reaches_9: election_sim: sometimes 'term_reaches_9' was never true across 6044 evaluation(s) (seed=1, 300 trials) (campaign_seed 1, 300 attempted)
[reachable.snapshot_sent] reachable 'snapshot_sent' was never reached across the campaign; [sometimes.term_reaches_9] sometimes 'term_reaches_9' was never true across 1021 evaluation(s)
```

A campaign-end failure has no replay token (`WitnessOrigin.CampaignEnd`); re-run with the reported seed and trial count.

## Q7. Seeds, `--seeds`, `--fuzz`, `--replay` — works; two kinds of token

Command: `blood test -k q7 --skip-tag demo_fail` → `ok listed=0 picked=4 executed=4 passed=4 failed=0 skipped=0 refused=0`

**Runner-owned seeds and tapes.**
- `test "x" (seed: u64)` runs seeds 0–7 by default (`pass cases=8`), native. `--seed N` runs one; `--seeds START:COUNT` sweeps and stops at the first failing seed.
- `test "x" (seed: u64, mut t: std.Tape)` draws from `t` (`t.pick(n)`, `t.uint_span(lo, hi)`), runs only in the VM, and is shrunk by the runner.
- `--fuzz N` or `--fuzz Ns` is coverage-guided: `pass cases=1052 corpus=67 edges=443 milestones=3`.

The deliberately failing tape test (`blood test 'toy.q7 DEMO buggy cluster breaks under some schedule' --seeds 0:300`) passed seeds 0–7 and failed at seed 67:

```
  fail cases=68 seed=67: assertion_failed
  original: bt1_52_toy.q7 DEMO buggy cluster breaks under some schedule_67_28_1_3_3_z2_4_2_1_1_...
  shrink: 192/192 probes
  reduced: bt1_52_toy.q7 DEMO buggy cluster breaks under some schedule_67_15_z2_1_0_1_z2_2_1_1_0_1_1_0_3_z2_2_z2_1_1_1_0_1_1_1_1_4
  rerun: blood test --replay 'bt1_52_toy.q7 DEMO buggy cluster breaks under some schedule_67_15_z2_1_0_1_z2_2_1_1_0_1_1_0_3_z2_2_z2_1_1_1_0_1_1_1_1_4' --engine vm
```

Replaying that exact command reproduced it: `fail cases=1 seed=67: assertion_failed`, exit code 1. `--seed 67` also fails; `--seed 66` passes.

- A runner token is `bt1_<name length>_<test root name>_<seed>_<draw count>_<draws>`. It embeds the test title, so titles with spaces need shell quoting.
- For a plain `(seed: u64)` test the token is just the seed: `bt1_45_toy.q7 DEMO in-process campaign finds the bug_0`.
- `--fuzz 5s` on the failing test reported seed 67 straight away with the same token. I did not establish whether that is a saved regression or the fuzzer's own ordering.

**In-process campaigns.** `verify.simulate(name, .{ seed, trials, max_steps, shrink_replays }, body)` returns a `Proof`; it asserts nothing, so call `.assert_ok()`.
- On failure it shrinks the tape itself ("shrunk 57 -> 40 draws in 256 replays") and prints its own token:
  ```
  expected proved or sampled, got violated election_sim reach always.one_leader_per_term: always 'one_leader_per_term' failed (true=13, false=1) (trial_seed 10241033088150448431, campaign_seed 0)
    replay token: bt1_12_election_sim_10241033088150448431_13_z2_1_0_1_0_1_0_1_z2_2_1_0_3_0_1_z2_1_1_z3_1_3_4
  ```
- That token is not accepted by `blood test --replay`. Replay it with `verify.replay_simulate(token, mut rt, body) -> Result<Check, str>`.
- Replay is strict. After the fix, the same token came back as "refused: witness draw 39 does not fit width 3", not a pass. Saved tokens are brittle regression artefacts whenever a fix changes how the tape is consumed.
- `sp.campaign(.{ seed, trials, max_steps, name })` random-walks the model itself and asserts `Proved` or `Sampled`.

**Throughput.** VM tape test: 2,000 seeds in about 7 s. Native `verify.simulate`: 100,000 trials in 2.0 s (dev), for a schedule of at most 40 steps. Put the heavy sweeps in `(seed: u64)` tests that call `verify.simulate`, and keep tape-parameter tests for `--fuzz`.

## Cheat-sheet of signatures as used

```blood
verify.spec<M, S, A>(move m: M) -> Spec<M, S, A, Exact<M, S>>
Spec.fold(move s) -> Spec<M, S, A, Folded<M, S>>                       // needs impl verify.Symmetric<S>
Spec.try_explore(s, options: ExploreOptions) -> Explored<S, A, C>       // .space, .verdict
Spec.explore(s, options: ExploreOptions) -> Space<S, A, C> needs { std.test.Asserts }
Space.states_len() / is_exhausted() / generated_edges() / get_cloned(idx) / trace(id)

Spec.try_liveness(s, g: Space, options: LivenessOptions) -> Proof<A>
Spec.try_liveness_of(s, g: Space, props: Vec<Property<P>>, fair: Vec<Fairness<K>>, options) -> Proof<A>
Spec.liveness / Spec.liveness_of                                        // asserting, exact spaces only

Spec.try_conform(s, g: Space, mut sut: T, options: ConformOptions) -> Proof<A>          // T: Sut<S, A>
Spec.try_refine(s, g: Space, mut sut: T, options: RefineOptions, project: |I| -> S) -> Proof<A>
                                                                        // T: Sut<I, A> + Snapshot<Snap>
Spec.try_refine_out(.., project, check_out: |S, A, T| -> bool) -> Proof<A>
ConformOptions { name, mode: SweepMode }     RefineOptions { name, max_stutter: u64 = 0, mode }
trait Sut<S, A>      { fn reset(mut sut: Self); fn apply(mut sut: Self, a: A) fails { Refused }; fn observe(sut: Self) -> S }
trait Snapshot<Snap> { fn save(sut: Self) -> Snap; fn restore(mut sut: Self, move snap: Snap) }

Spec.try_linearizable(move s, move calls: Vec<Call<A>>, options: LinearOptions) -> Proof<Call<A>>
LinearOptions { max_configs: u64 = 1_000_000, shrink_replays: u64 = 512, name, replay }
Call.completed<A>(client: u16, invoke_t: u64, return_t: u64, key: u64, move op: A)
Call.indeterminate<A>(client: u16, invoke_t: u64, key: u64, move op: A)

verify.breaks<A>(mutant: str, proof: Proof<A>, options: BreakOptions) -> BreakVerdict   // { op, kind }
verify.all_break(checks) -> Result<u64, str>      verify.assert_all_break(checks)
BreakVerdict.render() -> str                      BreakVerdict.assert_caught()

verify.simulate(name, options: CampaignOptions, body: |mut std.Tape, mut ReachTracker| -> Check) -> Proof<StepFrame>
verify.simulate_with(name, options, mut reach: ReachTracker, body) -> Proof<StepFrame>
verify.replay_simulate(token: str, mut reach, body) -> Result<Check, str>
CampaignOptions { seed: u64 = 1, trials: u64 = 128, max_steps: u64 = 64, shrink_replays: u64 = 256, name }
Check.Pass | Check.Reject | Check.fail(op, kind, detail)
Spec.try_campaign(move s, options: CampaignOptions) -> Proof<StepFrame>      Spec.campaign(..)   // asserting

ReachTracker.new(); .expect(kind, name); .always(name, cond) -> bool; .sometimes(name, cond) -> bool
.reachable(name); .unreachable(name); .merge(src); .check_all() -> Vec<ReachFailure>; .site(name) -> Option<ReachSite>
.summary() -> str; .assert_all()

Proof.assert_proved() / assert_ok() / assert_violated();  Proof.token() -> Option<str>
verify.FailureId.invariant(op: str, move kind: FailureKind);  FailureId.text();  id.op;  id.kind
```

## Gotchas that cost time (error → fix)

1. **Manifest on one line.** `Workspace { members: ["pkg/*"] toolchain: "0.0.24" }` → `workspace.blood: 1:32: expected comma, newline or }`. Put fields on separate lines or add commas.
2. **Test titles share the namespace with functions.** `test "add"` beside `fn add` → `duplicate_definition: toy.add is declared in ... and ...`.
3. **Sealed struct patterns.** Matching `verify.FailureId { kind: .., .. }` or `verify.TapeWitness { origin: .., .. }` → `privacy_violation: priv struct pattern is sealed to its own package and namespace`. Bind the value and read fields: `id.kind == verify.FailureKind.ConformDrift`, `w.origin is ...`.
4. **Helpers that assert.** A helper calling `sp.explore` or any `assert_*` → `service_wiring: this call needs std.test.Asserts`. Add `needs { std.test.Asserts }` after the return type, or use the `try_*` form.
5. **`dbg` returns its argument.**
   - As the last statement of a test → `type_mismatch: expected (), found str`; write `let _ = dbg(..)`.
   - It moves an owned `str` (`use_after_move`) and rejects a value borrowed from a pattern (`view_escapes`); pass `.clone()`.
   - It is stripped under `--release` (`warning[dbg_in_release]`), so in release the only timing I had was `--slowest N`.
6. **30 s default timeout per case.** "case timed out after 30000 ms". Use `--timeout SEC`, `--timeout 'NAME=SEC'`, `BLOOD_TEST_TIMEOUT_MS`, or `@timeout(ms: ..)`.
7. **`--tag a --tag b` means both** ("no matching tests"). Either-or is `--tag a,b`.
8. **`--seeds` / `--fuzz` need the full test root.** A bare title → `refused ...: unknown test target`. Use `toy.<title>` or `-k`.
9. **`blood test` builds at -O0.** `--release` was about 3× faster for exploration.
10. **Verdict cache.** I set `BLOOD_NO_VERDICT_CACHE=1` for all timing runs.
11. **Shifts only trap when the count reaches the width.** My canonical key silently shifted bytes out of a `u64`; the fold soundness check caught it, the compiler did not.
12. **Exit status and summary.** A failing run exits 1 and its summary line has no `ok` prefix. Zero matching tests exits 2.
13. **Memory.** A linearizability run with `max_configs` at 20M was killed by the kernel (signal 9).
14. **`verify` is a `test_dep`.** I kept every `impl verify.*` in `*_tests.blood` files and the implementation in a plain file. I did not test what happens otherwise.

Things that worked first time: struct field defaults (`pub max_term: u8 = 2`), `.{ .. }` option literals, trailing labelled arguments (`op: .Some(..)`), trailing closures (`{ c: Cluster => el_abstract(c) }`), passing a named `fn` as a closure, fixed arrays in derived structs, and `for .. else` with `break value`. The edit–test cycle for the whole package is about 3 s.

## Appendix A — `pkg/toy/election.blood` (implementation the conformance test drives)

```blood
namespace toy

/// The hand-written "implementation" of the toy election protocol: one `Node` per member, driven
/// by `timeout`, `step(msg)` and `try_promote`. It knows nothing about `pkg/verify`.
@derive(Eq, Copy)
pub enum Role { Follower, Candidate, Leader }

@derive(Eq, Ord, Copy)
pub enum MsgKind { RequestVote, Grant }

@derive(Eq, Ord, Copy)
pub struct Msg {
    pub kind: MsgKind,
    pub from: u8,
    pub to: u8,
    pub term: u8,
}

@derive(Eq, Copy)
pub struct Node {
    pub id: u8,
    pub term: u8,
    pub role: Role,
    pub voted_for: Option<u8>,
    /// Bitmask of members that granted this node a vote in `term`.
    pub granted: u8,
    /// Planted bug: grant a vote even when already voted for someone else this term.
    pub bug_double_vote: bool,
}

pub fn Node.new(id: u8) -> Node {
    Node { id, term: 0, role: Role.Follower, voted_for: .None, granted: 0, bug_double_vote: false }
}

/// Election timeout: start a new term as candidate and ask both peers for a vote.
pub fn Node.timeout(mut n: Node, members: u8, mut out: Vec<Msg>) {
    n.term += 1
    n.role = Role.Candidate
    n.voted_for = .Some(n.id)
    n.granted = 1u8 << n.id
    for p in 0..members.to_u64() {
        let peer: u8 = p.to_u8()
        if peer != n.id {
            out.push(Msg { kind: MsgKind.RequestVote, from: n.id, to: peer, term: n.term })
        }
    }
}

/// Handles one delivered message, appending any replies to `out`.
pub fn Node.step(mut n: Node, m: Msg, mut out: Vec<Msg>) {
    match m.kind {
        MsgKind.RequestVote => {
            if m.term > n.term {
                n.term = m.term
                n.role = Role.Follower
                n.voted_for = .None
                n.granted = 0
            }
            if m.term == n.term {
                let free: bool = match n.voted_for {
                    .None => true,
                    .Some(v) => v == m.from || n.bug_double_vote,
                }
                if free {
                    n.voted_for = .Some(m.from)
                    out.push(Msg { kind: MsgKind.Grant, from: n.id, to: m.from, term: m.term })
                }
            }
        },
        MsgKind.Grant => {
            if n.role == Role.Candidate && n.term == m.term {
                n.granted = n.granted | (1u8 << m.from)
            }
        },
    }
}

/// Candidate with a majority becomes leader. Answers whether it did.
pub fn Node.try_promote(mut n: Node, members: u8) -> bool {
    if n.role == Role.Candidate && n.granted.popcount() * 2 > members {
        n.role = Role.Leader
        true
    } else {
        false
    }
}

/// Three nodes plus the bag of in-flight messages: the "real system" a test harness drives.
/// `sorted` keeps `net` in canonical order so two clusters holding the same messages compare equal.
@derive(Eq)
pub struct Cluster {
    pub nodes: Vec<Node>,
    pub net: Vec<Msg>,
    pub sorted: bool,
}

pub fn Cluster.new(sorted: bool, bug_double_vote: bool) -> Cluster {
    let nodes: Vec<Node> = []
    for i in 0..3u64 {
        let n: Node = Node.new(i.to_u8())
        n.bug_double_vote = bug_double_vote
        nodes.push(n)
    }
    Cluster { nodes, net: [], sorted }
}

priv fn Cluster.send(mut c: Cluster, out: Vec<Msg>) {
    for m in out { c.net.push(m) }
    if c.sorted { c.net.sort() }
}

pub fn Cluster.timeout(mut c: Cluster, who: u8) {
    let out: Vec<Msg> = []
    c.nodes[who.to_u64()].timeout(3, mut out)
    c.send(out)
}

/// Delivers `m` if it is in flight; answers whether it was.
pub fn Cluster.deliver(mut c: Cluster, m: Msg) -> bool {
    let at: u64 = for i in 0..c.net.len() {
        if c.net[i] == m { break i }
    } else {
        return false
    }
    let _gone = try c.net.remove(at)
    let out: Vec<Msg> = []
    c.nodes[m.to_u64_index()].step(m, mut out)
    c.send(out)
    true
}

priv fn Msg.to_u64_index(m: Msg) -> u64 { m.to.to_u64() }

pub fn Cluster.promote(mut c: Cluster, who: u8) -> bool {
    c.nodes[who.to_u64()].try_promote(3)
}
```

## Appendix B — `pkg/toy/election_model_tests.blood` (model + Q1)

```blood
namespace toy

// ---------------------------------------------------------------------------------------------
// Abstract model of a 3-node leader election (+ optional tiny log), for `pkg/verify`.
// ---------------------------------------------------------------------------------------------

pub const EL_N: u64 = 3
/// Stride of the message bitsets: terms 1..=4 fit.
pub const EL_TSTRIDE: u64 = 4
pub const EL_FOLLOWER: u8 = 0
pub const EL_CANDIDATE: u8 = 1
pub const EL_LEADER: u8 = 2
pub const EL_NOBODY: u8 = 255

/// Whole-cluster state. Everything is fixed-size so the state is `Copy` and hashes cheaply.
/// In-flight messages are two bitsets indexed by `(from, to, term)`.
@derive(Eq, Hash, Copy)
pub struct ElState {
    pub term: [u8; 3],
    pub role: [u8; 3],
    pub voted: [u8; 3],
    pub votes: [u8; 3],
    pub log: [u8; 3],
    pub reqs: u64,
    pub grants: u64,
}

@derive(Eq, Hash, Copy)
pub enum ElAct {
    Timeout { n: u8 },
    DeliverReq { from: u8, to: u8, term: u8 },
    DeliverGrant { from: u8, to: u8, term: u8 },
    BecomeLeader { n: u8 },
    DropReq { from: u8, to: u8, term: u8 },
    DropGrant { from: u8, to: u8, term: u8 },
    Resend { n: u8 },
    Append { n: u8 },
    Replicate { from: u8, to: u8 },
}

/// Model configuration only (never mutable state).
@derive(Copy)
pub struct ElModel {
    pub max_term: u8 = 2,
    pub max_log: u8 = 0,
    /// Bitmask of nodes allowed to time out.
    pub timeout_mask: u8 = 7,
    pub lossy: bool = false,
    pub resend: bool = false,
    /// Planted bug: a node grants a vote even if it already voted for someone else this term.
    pub bug_double_vote: bool = false,
    /// Planted bug that the invariant cannot see: a stale grant still counts.
    pub bug_stale_grant: bool = false,
}

pub fn el_bit(from: u8, to: u8, term: u8) -> u64 {
    1u64 << ((from.to_u64() * EL_N + to.to_u64()) * EL_TSTRIDE + (term.to_u64() - 1))
}

pub fn el_init() -> ElState {
    ElState {
        term: [0u8; 3],
        role: [EL_FOLLOWER; 3],
        voted: [EL_NOBODY; 3],
        votes: [0u8; 3],
        log: [0u8; 3],
        reqs: 0,
        grants: 0,
    }
}

/// The request bits `Resend { n }` would add: one per peer that has not granted and has neither a
/// request nor a grant in flight.
pub fn el_resend_bits(s: ElState, n: u8) -> u64 {
    let i: u64 = n.to_u64()
    let add: u64 = 0
    for p in 0..EL_N {
        let peer: u8 = p.to_u8()
        if peer != n && (s.votes[i] & (1u8 << peer)) == 0 {
            let rq: u64 = el_bit(n, peer, s.term[i])
            let gr: u64 = el_bit(peer, n, s.term[i])
            if (s.reqs & rq) == 0 && (s.grants & gr) == 0 { add = add | rq }
        }
    }
    add
}

pub fn el_step(m: ElModel, s: ElState, a: ElAct) -> Option<ElState> {
    let n: ElState = s
    match a {
        ElAct.Timeout { n: who } => {
            let i: u64 = who.to_u64()
            if (m.timeout_mask & (1u8 << who)) == 0 || s.role[i] == EL_LEADER || s.term[i] >= m.max_term {
                return .None
            }
            n.term[i] = s.term[i] + 1
            n.role[i] = EL_CANDIDATE
            n.voted[i] = who
            n.votes[i] = 1u8 << who
            for p in 0..EL_N {
                if p != i { n.reqs = n.reqs | el_bit(who, p.to_u8(), n.term[i]) }
            }
            .Some(n)
        },
        ElAct.DeliverReq { from, to, term } => {
            let bit: u64 = el_bit(from, to, term)
            if (s.reqs & bit) == 0 { return .None }
            let t: u64 = to.to_u64()
            n.reqs = s.reqs & ~bit
            if term > n.term[t] {
                n.term[t] = term
                n.role[t] = EL_FOLLOWER
                n.voted[t] = EL_NOBODY
                n.votes[t] = 0
            }
            if term == n.term[t] && (n.voted[t] == EL_NOBODY || n.voted[t] == from || m.bug_double_vote) {
                n.voted[t] = from
                n.grants = n.grants | el_bit(to, from, term)
            }
            .Some(n)
        },
        ElAct.DeliverGrant { from, to, term } => {
            let bit: u64 = el_bit(from, to, term)
            if (s.grants & bit) == 0 { return .None }
            let t: u64 = to.to_u64()
            n.grants = s.grants & ~bit
            if n.role[t] == EL_CANDIDATE && (n.term[t] == term || m.bug_stale_grant) {
                n.votes[t] = n.votes[t] | (1u8 << from)
            }
            .Some(n)
        },
        ElAct.BecomeLeader { n: who } => {
            let i: u64 = who.to_u64()
            if s.role[i] != EL_CANDIDATE || s.votes[i].popcount() < 2 { return .None }
            n.role[i] = EL_LEADER
            .Some(n)
        },
        ElAct.DropReq { from, to, term } => {
            let bit: u64 = el_bit(from, to, term)
            if !m.lossy || (s.reqs & bit) == 0 { return .None }
            n.reqs = s.reqs & ~bit
            .Some(n)
        },
        ElAct.DropGrant { from, to, term } => {
            let bit: u64 = el_bit(from, to, term)
            if !m.lossy || (s.grants & bit) == 0 { return .None }
            n.grants = s.grants & ~bit
            .Some(n)
        },
        ElAct.Resend { n: who } => {
            let i: u64 = who.to_u64()
            if !m.resend || s.role[i] != EL_CANDIDATE { return .None }
            let add: u64 = el_resend_bits(s, who)
            if add == 0 { return .None }
            n.reqs = s.reqs | add
            .Some(n)
        },
        ElAct.Append { n: who } => {
            let i: u64 = who.to_u64()
            if s.role[i] != EL_LEADER || s.log[i] >= m.max_log { return .None }
            n.log[i] = s.log[i] + 1
            .Some(n)
        },
        ElAct.Replicate { from, to } => {
            let f: u64 = from.to_u64()
            let t: u64 = to.to_u64()
            if from == to || s.role[f] != EL_LEADER || s.term[t] > s.term[f] || s.log[t] >= s.log[f] { return .None }
            if s.term[t] < s.term[f] {
                n.term[t] = s.term[f]
                n.role[t] = EL_FOLLOWER
                n.voted[t] = EL_NOBODY
                n.votes[t] = 0
            }
            n.log[t] = s.log[f]
            .Some(n)
        },
    }
}

pub fn el_actions(m: ElModel, s: ElState, mut out: Vec<ElAct>) {
    for i in 0..EL_N {
        let who: u8 = i.to_u8()
        if (m.timeout_mask & (1u8 << who)) != 0 && s.role[i] != EL_LEADER && s.term[i] < m.max_term {
            out.push(ElAct.Timeout { n: who })
        }
        if s.role[i] == EL_CANDIDATE && s.votes[i].popcount() >= 2 { out.push(ElAct.BecomeLeader { n: who }) }
        if m.resend && s.role[i] == EL_CANDIDATE && el_resend_bits(s, who) != 0 { out.push(ElAct.Resend { n: who }) }
        if s.role[i] == EL_LEADER {
            if s.log[i] < m.max_log { out.push(ElAct.Append { n: who }) }
            for j in 0..EL_N {
                if j != i && s.term[j] <= s.term[i] && s.log[j] < s.log[i] {
                    out.push(ElAct.Replicate { from: who, to: j.to_u8() })
                }
            }
        }
    }
    if s.reqs != 0 || s.grants != 0 {
        for f in 0..EL_N {
            for t in 0..EL_N {
                if f != t {
                    for k in 1..=m.max_term.to_u64() {
                        let from: u8 = f.to_u8()
                        let to: u8 = t.to_u8()
                        let term: u8 = k.to_u8()
                        let bit: u64 = el_bit(from, to, term)
                        if (s.reqs & bit) != 0 {
                            out.push(ElAct.DeliverReq { from, to, term })
                            if m.lossy { out.push(ElAct.DropReq { from, to, term }) }
                        }
                        if (s.grants & bit) != 0 {
                            out.push(ElAct.DeliverGrant { from, to, term })
                            if m.lossy { out.push(ElAct.DropGrant { from, to, term }) }
                        }
                    }
                }
            }
        }
    }
}

/// Safety: at most one leader per term.
pub fn el_check(s: ElState, mut broken: Vec<verify.FailureId>) {
    for i in 0..EL_N {
        for j in (i + 1)..EL_N {
            if s.role[i] == EL_LEADER && s.role[j] == EL_LEADER && s.term[i] == s.term[j] {
                broken.push(verify.FailureId.invariant("election", verify.FailureKind.Custom("two-leaders-one-term")))
            }
        }
    }
}

impl verify.Model<ElState, ElAct> for ElModel {
    fn init(_m: Self, mut out: Vec<ElState>) { out.push(el_init()) }
    fn actions(m: Self, s: ElState, mut out: Vec<ElAct>) { el_actions(m, s, mut out) }
    fn step(m: Self, s: ElState, a: ElAct) -> Option<ElState> { el_step(m, s, a) }
    fn check(_m: Self, s: ElState, mut broken: Vec<verify.FailureId>) { el_check(s, mut broken) }
}

/// Stable action names: used in `FailureId.op` for conformance faults and in printed traces.
impl verify.Named<ElAct> for ElModel {
    fn action_name(_m: Self, a: ElAct) -> str {
        match a {
            ElAct.Timeout { n } => "timeout(${n})",
            ElAct.DeliverReq { from, to, term } => "deliver_req(${from}->${to} t${term})",
            ElAct.DeliverGrant { from, to, term } => "deliver_grant(${from}->${to} t${term})",
            ElAct.BecomeLeader { n } => "become_leader(${n})",
            ElAct.DropReq { from, to, term } => "drop_req(${from}->${to} t${term})",
            ElAct.DropGrant { from, to, term } => "drop_grant(${from}->${to} t${term})",
            ElAct.Resend { n } => "resend(${n})",
            ElAct.Append { n } => "append(${n})",
            ElAct.Replicate { from, to } => "replicate(${from}->${to})",
        }
    }
}

/// Node ids are interchangeable: sorting nodes would be a symmetry, but messages are keyed by
/// node id, so a correct `canonical` must permute the bitsets too. This one tries all 6
/// permutations and keeps the lexicographically smallest state.
pub fn el_permute(s: ElState, p: [u8; 3]) -> ElState {
    let out: ElState = el_init()
    for i in 0..EL_N {
        let pi: u64 = p[i].to_u64()
        out.term[pi] = s.term[i]
        out.role[pi] = s.role[i]
        out.log[pi] = s.log[i]
        out.voted[pi] = if s.voted[i] == EL_NOBODY { EL_NOBODY } else { p[s.voted[i].to_u64()] }
        let v: u8 = 0
        for j in 0..EL_N {
            if (s.votes[i] & (1u8 << j.to_u8())) != 0 { v = v | (1u8 << p[j]) }
        }
        out.votes[pi] = v
    }
    for f in 0..EL_N {
        for t in 0..EL_N {
            if f != t {
                for k in 1..=EL_TSTRIDE {
                    let bit: u64 = el_bit(f.to_u8(), t.to_u8(), k.to_u8())
                    let nb: u64 = el_bit(p[f], p[t], k.to_u8())
                    if (s.reqs & bit) != 0 { out.reqs = out.reqs | nb }
                    if (s.grants & bit) != 0 { out.grants = out.grants | nb }
                }
            }
        }
    }
    out
}

pub fn el_key(s: ElState) -> [u64; 5] {
    let a: u64 = 0
    let b: u64 = 0
    let c: u64 = 0
    for i in 0..EL_N {
        a = (a << 8) | s.term[i].to_u64()
        a = (a << 8) | s.role[i].to_u64()
        b = (b << 8) | s.voted[i].to_u64()
        b = (b << 8) | s.votes[i].to_u64()
        c = (c << 8) | s.log[i].to_u64()
    }
    [a, b, c, s.reqs, s.grants]
}

pub fn el_key_less(x: [u64; 5], y: [u64; 5]) -> bool {
    for i in 0..5u64 {
        if x[i] < y[i] { return true }
        if x[i] > y[i] { return false }
    }
    false
}

pub fn el_canonical(s: ElState) -> ElState {
    let perms: [[u8; 3]; 6] = [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]]
    let best: ElState = s
    let best_key: [u64; 5] = el_key(s)
    for i in 1..6u64 {
        let c: ElState = el_permute(s, perms[i])
        let k: [u64; 5] = el_key(c)
        if el_key_less(k, best_key) {
            best = c
            best_key = k
        }
    }
    best
}

impl verify.Symmetric<ElState> for ElModel {
    fn canonical(_m: Self, s: ElState) -> ElState { el_canonical(s) }
}

// ---------------------------------------------------------------------------------------------
// Question 1: explore + invariant, and what comes back.
// ---------------------------------------------------------------------------------------------

test "q1 explore proves one leader per term" {
    let sp = verify.spec<ElModel, ElState, ElAct>(ElModel { max_term: 2 })
    // Asserting shell: fails the test unless the verdict is `Proved`; returns the `Space`.
    let space = sp.explore(.{ name: "election" })
    assert space.is_exhausted()
    assert space.states_len() > 100
    // Pure core: returns `Explored { space, verdict }` to inspect stats.
    let found = sp.try_explore(.{ name: "election" })
    if found.verdict is verify.Proof.Proved { stats: verify.ProofStats.Graph { states, edges, depth, .. } } {
        dbg(states)
        dbg(edges)
        dbg(depth)
        assert states == space.states_len()
    } else {
        assert false
    }
}

test "q1 a budget stops the walk and is never a proof" {
    let sp = verify.spec<ElModel, ElState, ElAct>(ElModel { max_term: 2 })
    let found = sp.try_explore(.{ name: "election", max_states: .Some(1000) })
    assert found.verdict is verify.Proof.Bounded { reason: verify.StopReason.MaxStates, .. }
    let shallow = sp.try_explore(.{ name: "election", max_depth: .Some(4) })
    assert shallow.verdict is verify.Proof.Bounded { reason: verify.StopReason.MaxDepth, .. }
}

test "q1 a broken model yields the shortest trace to the violation" {
    let sp = verify.spec<ElModel, ElState, ElAct>(ElModel { max_term: 1, bug_double_vote: true })
    let found = sp.try_explore(.{ name: "election" })
    if found.verdict is verify.Proof.Violated { id, detail, witness, .. } {
        dbg(id.text())
        dbg(detail)
        if witness is verify.Witness.Trace { steps, .. } {
            let line: str = ""
            for a in steps {
                line.push(verify.Named.action_name(sp.model, a))
                line.push(" ; ")
            }
            dbg(line)
            assert steps.len() > 0
        } else {
            assert false
        }
    } else {
        assert false
    }
}
```

## Appendix C — `pkg/toy/election_conform_tests.blood` (Q3)

`show_trace` is a small private helper defined in `election_liveness_tests.blood` (joins `Named.action_name` over a `Vec<ElAct>`).

```blood
namespace toy

// Question 3: does the hand-written implementation (`Node` / `Cluster` in election.blood) conform
// to / refine the abstract `ElModel`?

/// Abstraction function: implementation state -> model state.
pub fn el_abstract(c: Cluster) -> ElState {
    let s: ElState = el_init()
    for i in 0..EL_N {
        let n: Node = c.nodes[i]
        s.term[i] = n.term
        s.role[i] = match n.role {
            Role.Follower => EL_FOLLOWER,
            Role.Candidate => EL_CANDIDATE,
            Role.Leader => EL_LEADER,
        }
        s.voted[i] = n.voted_for ?? EL_NOBODY
        s.votes[i] = n.granted
    }
    for m in c.net {
        let bit: u64 = el_bit(m.from, m.to, m.term)
        match m.kind {
            MsgKind.RequestVote => { s.reqs = s.reqs | bit },
            MsgKind.Grant => { s.grants = s.grants | bit },
        }
    }
    s
}

/// Drives one model action on the implementation. The harness must refuse exactly what the model
/// calls illegal, including the model's own bounds (`max_term`), which the real code knows
/// nothing about.
pub fn el_drive(mut c: Cluster, max_term: u8, a: ElAct) -> bool {
    match a {
        ElAct.Timeout { n } => {
            let node: Node = c.nodes[n.to_u64()]
            if node.role == Role.Leader || node.term >= max_term { return false }
            c.timeout(n)
            true
        },
        ElAct.DeliverReq { from, to, term } => c.deliver(Msg { kind: MsgKind.RequestVote, from, to, term }),
        ElAct.DeliverGrant { from, to, term } => c.deliver(Msg { kind: MsgKind.Grant, from, to, term }),
        ElAct.BecomeLeader { n } => c.promote(n),
        _ => false,
    }
}

// --- `conform`: the SUT observes *model* states; needs only reset/apply/observe. -----------------

pub struct ConformSut {
    pub c: Cluster,
    pub max_term: u8,
    pub bug: bool,
    pub resets: u64,
    pub applies: u64,
}

impl verify.Sut<ElState, ElAct> for ConformSut {
    fn reset(mut sut: Self) {
        sut.c = Cluster.new(true, sut.bug)
        sut.resets += 1
    }
    fn apply(mut sut: Self, a: ElAct) fails { verify.Refused } {
        sut.applies += 1
        if !el_drive(mut sut.c, sut.max_term, a) { fail verify.Refused {} }
    }
    fn observe(sut: Self) -> ElState { el_abstract(sut.c) }
}

// --- `refine`: the SUT observes its *own* state `I`, a projection maps it to the model, and
// --- `Snapshot` lets the driver save/restore instead of replaying from reset. --------------------

pub struct RefineSut {
    pub c: Cluster,
    pub max_term: u8,
    pub sorted: bool,
    pub bug: bool,
    pub resets: u64,
    pub applies: u64,
}

impl verify.Sut<Cluster, ElAct> for RefineSut {
    fn reset(mut sut: Self) {
        sut.c = Cluster.new(sut.sorted, sut.bug)
        sut.resets += 1
    }
    fn apply(mut sut: Self, a: ElAct) fails { verify.Refused } {
        sut.applies += 1
        if !el_drive(mut sut.c, sut.max_term, a) { fail verify.Refused {} }
    }
    fn observe(sut: Self) -> Cluster { sut.c.clone() }
}

impl verify.Snapshot<Cluster> for RefineSut {
    fn save(sut: Self) -> Cluster { sut.c.clone() }
    fn restore(mut sut: Self, move snap: Cluster) { sut.c = snap }
}

priv fn show_conf(label: str, m: ElModel, proof: verify.Proof<ElAct>) -> bool {
    match proof {
        verify.Proof.Proved { stats: verify.ProofStats.Graph { states, edges, depth, .. } } => {
            let line: str = "CONF ${label}: proved states=${states} edges=${edges} depth=${depth}"
            dbg(line)
            true
        },
        verify.Proof.Violated { id, detail, witness, secondary } => {
            let head: str = "CONF ${label}: VIOLATED id=[${id.text()}] detail=[${detail}] secondary=${secondary.len()}"
            dbg(head)
            if witness is verify.Witness.Edge { steps, .. } {
                let line: str = "  edge witness (${steps.len()}): ${show_trace(m, steps)}"
                dbg(line)
            }
            false
        },
        verify.Proof.Unknown { detail, .. } => {
            let line: str = "CONF ${label}: unknown ${detail}"
            dbg(line)
            false
        },
        _ => false,
    }
}

test "q3 conform: every model edge replayed on the implementation from a fresh reset" {
    let m: ElModel = ElModel { max_term: 2 }
    let sp = verify.spec<ElModel, ElState, ElAct>(m)
    let space = sp.explore(.{ name: "election" })
    let sut: ConformSut = ConformSut { c: Cluster.new(true, false), max_term: 2, bug: false, resets: 0, applies: 0 }
    let t0: u64 = std.perf.now_ns()
    let proof: verify.Proof<ElAct> = sp.try_conform(space, mut sut, .{ name: "election" })
    let ms: u64 = (std.perf.now_ns() - t0) / 1_000_000
    assert show_conf("conform", m, proof)
    let cost: str = "CONF conform cost: resets=${sut.resets} applies=${sut.applies} ms=${ms}"
    dbg(cost)
    // The asserting shell.
    sp.conform(space, mut sut, .{ name: "election" })
}

test "q3 refine: snapshot-backed refinement through a projection" {
    let m: ElModel = ElModel { max_term: 2 }
    let sp = verify.spec<ElModel, ElState, ElAct>(m)
    let space = sp.explore(.{ name: "election" })
    let sut: RefineSut = RefineSut { c: Cluster.new(true, false), max_term: 2, sorted: true, bug: false, resets: 0, applies: 0 }
    let t0: u64 = std.perf.now_ns()
    let proof: verify.Proof<ElAct> = sp.try_refine(space, mut sut, .{ name: "election" }) { c: Cluster => el_abstract(c) }
    let ms: u64 = (std.perf.now_ns() - t0) / 1_000_000
    assert show_conf("refine", m, proof)
    let cost: str = "CONF refine cost: resets=${sut.resets} applies=${sut.applies} ms=${ms}"
    dbg(cost)
    sp.refine(space, mut sut, .{ name: "election" }) { c: Cluster => el_abstract(c) }
}

test "q3 a buggy implementation is caught by conform and by refine, with an edge witness" {
    let m: ElModel = ElModel { max_term: 2 }
    let sp = verify.spec<ElModel, ElState, ElAct>(m)
    let space = sp.explore(.{ name: "election" })
    let bad: ConformSut = ConformSut { c: Cluster.new(true, true), max_term: 2, bug: true, resets: 0, applies: 0 }
    let p1: verify.Proof<ElAct> = sp.try_conform(space, mut bad, .{ name: "election" })
    assert !show_conf("conform/buggy impl", m, p1)
    if p1 is verify.Proof.Violated { id, .. } {
        assert id.kind == verify.FailureKind.ConformDrift
    } else {
        assert false
    }
    let bad2: RefineSut = RefineSut { c: Cluster.new(true, true), max_term: 2, sorted: true, bug: true, resets: 0, applies: 0 }
    let p2: verify.Proof<ElAct> = sp.try_refine(space, mut bad2, .{ name: "election", mode: verify.SweepMode.HarvestAll }) { c: Cluster => el_abstract(c) }
    assert !show_conf("refine/buggy impl/harvest", m, p2)
}

@tag("slow")
test "q3 refine: hidden implementation state (message order) multiplies concrete states" {
    let m: ElModel = ElModel { max_term: 2 }
    let sp = verify.spec<ElModel, ElState, ElAct>(m)
    let space = sp.explore(.{ name: "election" })
    // Same implementation, but the in-flight bag keeps arrival order: many concrete clusters now
    // project onto one abstract state.
    let sut: RefineSut = RefineSut { c: Cluster.new(false, false), max_term: 2, sorted: false, bug: false, resets: 0, applies: 0 }
    let proof: verify.Proof<ElAct> = sp.try_refine(space, mut sut, .{ name: "election" }) { c: Cluster => el_abstract(c) }
    let ok: bool = show_conf("refine/unsorted net", m, proof)
    let cost: str = "CONF refine/unsorted cost: resets=${sut.resets} applies=${sut.applies} proved=${ok}"
    dbg(cost)
    assert proof is verify.Proof.Proved { .. } | verify.Proof.Unknown { .. }
}
```

## Appendix D — `pkg/toy/register_linear_tests.blood` (Q5)

```blood
namespace toy

// Question 5: linearizability of client histories against a sequential model.
//
// The sequential spec is an ordinary `verify.Model`: the *action carries its observed answer*, and
// `step` returning `None` means "that answer is impossible here". One model instance is one key;
// `Call.key` partitions the history, so a KV store is checked as independent registers.

@derive(Eq, Hash, Copy)
pub enum KvOp {
    Put { v: u64 },
    /// A read that answered `got` (0 = key absent).
    Get { got: u64 },
    /// Compare-and-swap that answered `ok`.
    Cas { old: u64, new: u64, ok: bool },
}

@derive(Copy)
pub struct KvReg {}

impl verify.Model<u64, KvOp> for KvReg {
    fn init(_m: Self, mut out: Vec<u64>) { out.push(0) }
    /// Not used by the linearizability search, but `actions` is a required method.
    fn actions(_m: Self, s: u64, mut out: Vec<KvOp>) { out.push(KvOp.Get { got: s }) }
    fn step(_m: Self, s: u64, a: KvOp) -> Option<u64> {
        match a {
            KvOp.Put { v } => .Some(v),
            KvOp.Get { got } => if got == s { .Some(s) } else { .None },
            KvOp.Cas { old, new, ok } => if ok == (s == old) { .Some(if ok { new } else { s }) } else { .None },
        }
    }
}

impl verify.Named<KvOp> for KvReg {
    fn action_name(_m: Self, a: KvOp) -> str {
        match a {
            KvOp.Put { v } => "put ${v}",
            KvOp.Get { got } => "get -> ${got}",
            KvOp.Cas { old, new, ok } => "cas ${old}->${new} = ${ok}",
        }
    }
}

test "q5 concurrent puts and gets with one timed-out put linearize" {
    // Call.completed(client, invoke_t, return_t, key, op); Call.indeterminate(client, invoke_t, key, op)
    let h: Vec<verify.Call<KvOp>> = [
        verify.Call.completed<KvOp>(0, 0, 10, 7, KvOp.Put { v: 1 }),
        verify.Call.completed<KvOp>(1, 5, 15, 7, KvOp.Get { got: 1 }),
        // Client 2's put timed out: it may have taken effect at any time >= 12, or never.
        verify.Call.indeterminate<KvOp>(2, 12, 7, KvOp.Put { v: 2 }),
        verify.Call.completed<KvOp>(0, 20, 30, 7, KvOp.Get { got: 1 }),
        verify.Call.completed<KvOp>(1, 40, 50, 7, KvOp.Get { got: 2 }),
        verify.Call.completed<KvOp>(0, 60, 70, 7, KvOp.Cas { old: 2, new: 3, ok: true }),
        // A second key is checked independently.
        verify.Call.completed<KvOp>(3, 0, 100, 8, KvOp.Put { v: 9 }),
        verify.Call.completed<KvOp>(4, 1, 2, 8, KvOp.Get { got: 0 }),
    ]
    let proof = verify.spec<KvReg, u64, KvOp>(KvReg {}).try_linearizable(h.clone(), .{ name: "kv" })
    if proof is verify.Proof.Proved { stats: verify.ProofStats.Linear { calls, configs, keys } } {
        let line: str = "LIN ok: calls=${calls} configs=${configs} keys=${keys}"
        dbg(line)
    } else {
        assert false
    }
    // Asserting shell (moves the spec and the history).
    verify.spec<KvReg, u64, KvOp>(KvReg {}).linearizable(h, .{ name: "kv" })
}

test "q5 a stale read is a violation with a shrunk history and a replay token" {
    let h: Vec<verify.Call<KvOp>> = [
        verify.Call.completed<KvOp>(0, 0, 10, 7, KvOp.Put { v: 1 }),
        verify.Call.completed<KvOp>(1, 20, 30, 7, KvOp.Put { v: 2 }),
        // Stale: put 2 returned at t=30, this read starts at t=40 and still sees 1.
        verify.Call.completed<KvOp>(2, 40, 50, 7, KvOp.Get { got: 1 }),
        verify.Call.completed<KvOp>(0, 60, 70, 7, KvOp.Get { got: 2 }),
    ]
    let proof = verify.spec<KvReg, u64, KvOp>(KvReg {}).try_linearizable(h.clone(), .{ name: "kv" })
    if proof is verify.Proof.Violated { id, detail, .. } {
        dbg(id.text())
        dbg(detail.clone())
    } else {
        assert false
    }
    let token: str = proof.token() ?? ""
    dbg(token.clone())
    assert token.len() > 0
    // Strict replay of the saved witness against the same history.
    let again = verify.spec<KvReg, u64, KvOp>(KvReg {}).try_linearizable(h, .{ name: "kv", replay: token })
    assert again is verify.Proof.Violated { .. }
}

test "q5 an indeterminate call cannot explain an effect seen before it was invoked" {
    let h: Vec<verify.Call<KvOp>> = [
        verify.Call.completed<KvOp>(0, 0, 5, 7, KvOp.Get { got: 1 }),
        verify.Call.indeterminate<KvOp>(1, 10, 7, KvOp.Put { v: 1 }),
    ]
    let proof = verify.spec<KvReg, u64, KvOp>(KvReg {}).try_linearizable(h, .{ name: "kv" })
    assert proof is verify.Proof.Violated { .. }
}

/// xorshift64 step: a tiny deterministic PRNG so histories are reproducible.
priv fn xs(x: u64) -> u64 {
    let a: u64 = x ^ (x << 13)
    let b: u64 = a ^ (a >> 7)
    b ^ (b << 17)
}

/// A linearizable-by-construction history: `n` calls from `clients` clients on `keys` keys. Call
/// `i` takes effect at `lp = 10 * i + C`, was invoked up to `5 * clients - 1` ticks earlier and
/// returned up to that much later (jittered), so about `clients` calls are in flight at any time
/// and invocation order differs from the true order. Every `info_every`-th put (0 = none) is
/// recorded as indeterminate under a fresh client id; it took effect unless `lost`.
priv fn gen_history(n: u64, clients: u64, keys: u64, info_every: u64, lost: bool) -> Vec<verify.Call<KvOp>> {
    let vals: Vec<u64> = []
    for _k in 0..keys { vals.push(0) }
    let out: Vec<verify.Call<KvOp>> = []
    let span: u64 = 5 * clients - 1
    let puts: u64 = 0
    let rng: u64 = 0x9e3779b97f4a7c15
    for i in 0..n {
        rng = xs(rng)
        let key: u64 = (rng >> 20) % keys
        let client: u64 = i % clients
        let lp: u64 = 10 * i + 5 + span
        let before: u64 = 1 + (rng >> 8) % span
        let after: u64 = 1 + (rng >> 40) % span
        if (rng >> 3) % 3 == 0 {
            let v: u64 = i + 1
            puts += 1
            let info: bool = info_every > 0 && puts % info_every == 0
            // `lost`: the timed-out put never took effect, so nobody ever observes it.
            if !(info && lost) { vals[key] = v }
            if info {
                out.push(verify.Call.indeterminate<KvOp>((1000 + i).to_u16(), lp - before, key, KvOp.Put { v }))
            } else {
                out.push(verify.Call.completed<KvOp>(client.to_u16(), lp - before, lp + after, key, KvOp.Put { v }))
            }
        } else {
            out.push(verify.Call.completed<KvOp>(client.to_u16(), lp - before, lp + after, key, KvOp.Get { got: vals[key] }))
        }
    }
    out
}

priv fn lin_run(n: u64, clients: u64, keys: u64, info_every: u64) -> bool { lin_run_with(n, clients, keys, info_every, false, 20_000_000) }

priv fn lin_run_with(n: u64, clients: u64, keys: u64, info_every: u64, lost: bool, max_configs: u64) -> bool {
    let h: Vec<verify.Call<KvOp>> = gen_history(n, clients, keys, info_every, lost)
    let t0: u64 = std.perf.now_ns()
    let proof = verify.spec<KvReg, u64, KvOp>(KvReg {}).try_linearizable(h, .{ name: "kv", max_configs })
    let ms: u64 = (std.perf.now_ns() - t0) / 1_000_000
    let verdict: str = match proof {
        verify.Proof.Proved { stats: verify.ProofStats.Linear { calls, configs, keys: ks } } => "proved calls=${calls} configs=${configs} keys=${ks}",
        verify.Proof.Unknown { detail, .. } => "unknown: ${detail}",
        verify.Proof.Violated { detail, .. } => "VIOLATED: ${detail}",
        _ => "other",
    }
    let line: str = "LINSCALE n=${n} clients=${clients} keys=${keys} info_every=${info_every} lost=${lost} ms=${ms} ${verdict}"
    dbg(line)
    proof is verify.Proof.Proved { .. }
}

@tag("linscale")
test "q5 scale: one key" {
    assert lin_run(1000, 4, 1, 0)
    assert lin_run(10000, 4, 1, 0)
    assert lin_run(1000, 8, 1, 0)
    assert lin_run(10000, 8, 1, 0)
    assert lin_run(1000, 16, 1, 0)
    assert lin_run(10000, 16, 1, 0)
}

/// 32 calls in flight on ONE key: 17.4M configs / 56 s for 1000 calls (measured once; the 10k-call
/// variant was OOM-killed). With the default `max_configs` (1M) it stops as `Unknown`.
@tag("linheavy")
test "q5 scale: 32 concurrent on one key hits the default budget" {
    assert !lin_run_with(1000, 32, 1, 0, false, 1_000_000)
}

@tag("linscale")
test "q5 scale: many keys" {
    assert lin_run(10000, 8, 16, 0)
    assert lin_run(100000, 16, 64, 0)
    let _x = lin_run(100000, 32, 64, 0)
}

@tag("linscale")
test "q5 scale: indeterminate calls" {
    let _a = lin_run(300, 4, 1, 50)
    let _b = lin_run(300, 4, 1, 10)
    let _c = lin_run(300, 4, 1, 5)
    let _d = lin_run(300, 4, 1, 2)
    let _e = lin_run(1000, 4, 1, 10)
    let _f = lin_run(1000, 4, 1, 5)
    let _g = lin_run(10000, 8, 16, 10)
    let _h = lin_run(10000, 8, 1, 50)
    let _i = lin_run_with(1000, 4, 1, 5, true, 5_000_000)
    let _j = lin_run_with(1000, 4, 1, 2, true, 5_000_000)
    let _k = lin_run_with(10000, 8, 1, 10, true, 5_000_000)
    let _l = lin_run_with(10000, 8, 16, 10, true, 5_000_000)
    assert true
}
```