---
type: Architecture
title: provider-runtime — credential-use model, a sound state-space reduction
description: Spec, under soundness review and not implemented, for a partial-order reduction in pkg/credentialuse/internal/apimodel's scheduler, so that the two-process scenario of the credential-use model can be searched exhaustively in CI.
resource: github.com/krateo-platformops/provider-runtime
tags: [spec, model-checking, credential-use, tests]
timestamp: 2026-11-09T00:00:00Z
---

# Credential-use model: a sound state-space reduction

**Status: spec, under soundness review, not implemented** (revision 2). It
is item 2 of the user's decision on #59: make TwoProcessesAcquireOneHolder
exhaustive in CI, with no cut in scope.
- The user has decided the base semantics (§3): event-driven time with up to
  two jumps to deadlines, and crashes that lose only units that have made a
  call.
- The new base multiplies every search by 70 to 110, so the user decided on
  a stateful search with a time-abstract state hash (§10). §10 is under
  review, before any code.
- Run 3's differential found the quiet-segment reduction losing terminal
  states, where a Wait's condition wrote an actor's local. §4 and §5 now
  require every condition to be a guard that writes nothing (C-park), and
  the scheduler checks it. Run A (stateful against reduced) and run B
  (stateless) re-ran that scenario's differential on the new model.
- Rule R is now on by default in the model tests and in CI (§7, "What ran,
  and the gap").
- The implementation goes in this order:
  1. the new base and the stateful search;
  2. the gate (§3.3, adjusted as §10.4 proposes);
  3. the quiet-segment reduction, if it's still needed (§4);
  4. the two-process scenario, exhaustive in CI.

A throwaway measurement prototype ran in a scratch copy, outside the
repository (§9). It is how two of the obligations below were found. The
spec sits under PR 2 of
[the implementation plan](./plan-credential-use-implementation.md), and the
scheduler it changes is `pkg/credentialuse/internal/apimodel/sched.go`.

## 1. The scheduler today

- A schedule is a sequence of **steps**. A step picks one enabled actor and
  resumes it. If the actor was parked at a `Call`, the step first runs the
  call's op atomically, or injects a fault (error, lost response, crash).
  Then the actor runs its own Go code until its next park.
- An actor parks in one of three places:
  - at a `Call`, which is always enabled, and faultable if the actor is
    `Faulty`;
  - at a `Wait(cond, notBefore)`, which is enabled when cond holds and the
    clock has reached notBefore, and is never faultable;
  - at "start", before its first line runs, which is always enabled.
- The logical clock ticks 1ms on every step, and jumps to the earliest
  notBefore when nothing is enabled.
- A **preemption** is a step that picks an actor other than the last one
  while the last one is still enabled. A schedule has at most P preemptions
  and F faults. `Explore` is a DFS over every choice within (P, F). (On the
  new base, only visible steps count, §5.)
- **A crash** is FaultCrash on a call of an actor in process Π. It marks
  every actor of Π crashed, and replaces Π's memory (`*process`) with a fresh
  one. A crashed actor's calls return ErrCrashed until it calls Restart (each
  holder pass and each batch starts with one) or Wait (which clears the mark
  before and after parking).

A step that resumes an actor from a Wait or from start is a **resume step**.
The code it runs, up to the next park, is its **segment**.

## 2. Where the schedules go

In TwoProcessesAcquireOneHolder (2,625,480 schedules with one fault), many
choice points are resume steps whose segment does nothing visible:
- an actor starting, then parking at its first Wait or call;
- a holder's or releaser's Wait being satisfied, then the actor building its
  protocol and parking at its first call.

Each is its own step, so the DFS orders it against every other step. Those
orders differ in nothing observable.

## 3. The new base semantics (decided by the user)

Both searches, reduced and unreduced, run on this base. It replaces §1's
clock and crash rules. Each change is needed to make §5's reduction exact.
The user decided the choices below.

### 3.1 Event-driven time

- **Only calls move time.** Each call step ticks the clock, by at most 1s
  (§10.2), and no other step does: not resumes, not informer deliveries, not relists. A delivery
  carries the time of the last call before it. Equal times can only stop a
  skip, since `canSkip` needs `t_obs < t_issue` strictly.
- **Up to T = 2 jumps per schedule.** Any pending deadline later than the
  clock can be chosen at any step, as an explicit step of the environment.
  The clock jumps to it, and no actor runs. The pending deadlines are:
  - every actor's notBefore;
  - every grace end, for each P being deleted and each process: the later of
    P's deletionTimestamp and that process's first sight, plus the grace;
  - the thresholds each scenario declares (its "into the grace" moments).

  A jump isn't a preemption, since no actor is switched away from. T counts
  jumps.
- **When nothing is enabled**, the clock still jumps to the earliest
  notBefore, as today. That jump is forced, and doesn't count against T.

**Ticks must be negligible next to every deadline** (the reviewer's
Medium). The argument below fails if call ticks can cross a deadline. With
today's 5ms test grace and 1ms per call, any five calls end the grace with
no jump, so "many calls, still inside the grace" can't be represented, and
time would move through uncounted ticks as well as through the jumps the
user decided. So:
- **The test grace is 1000h**, against at most 1s per call (§10.2 sets the
  time unit to 1h). A schedule makes at most a few hundred calls, so ticks
  never come near a deadline.
- **Every "into the grace" moment a scenario needs is a declared
  deadline**, reached by a jump, not by counting calls.
- **A call's tick never reaches a pending deadline.** Deadlines built from
  event times lie only a few ticks apart: a deletion and its first sight, or
  two processes' first sights. So after a jump to one, a fixed tick would
  cross the next within a few calls. The tick is therefore at most 1/1024
  of the time left to the next pending deadline, and at most 1s, which
  leaves room for hundreds of calls (§10.2's capacity condition). **A run-time check panics if a tick can't fit**, that
  is, if a call would have to cross a deadline. Only jumps (and the forced
  jump when nothing is enabled) cross deadlines.

Decoupled time reaches everything today's base reaches: each place where a
tick crossed a deadline becomes a jump at the same point. The reach
counters then show whether T = 2 is enough. The case to watch is Teardown
interleaving A's 8 U5 schedules at one preemption. If T = 2 loses any of
them, the work stops and is reported; T is not raised to make it pass.

**Why deadlines are enough.** Every time-dependent decision compares the
clock with a deadline:
- GraceOver is "now ≥ grace end";
- a requeue or a timer is "now ≥ notBefore";
- a scenario threshold.

The remaining time comparisons (t_obs, t_issue, delivery times,
deletionTimestamps) compare step times with each other, and only their order
matters, which calls already fix. So any assignment of real times to a
schedule's steps is equivalent, for every check, to one where time moves a
tick per call and jumps only to deadlines. Each jump crosses one deadline the
schedule needs crossed early. T = 2 covers the scenarios' needs, one grace
and one timer. A scenario that needs more raises T, and the vacuity counters
show which.

### 3.2 Crashes lose only work that has made a call

- **(i) A restart resets process memory in place.** The same `*verified`,
  `*firstSight` and cache objects are cleared and relisted, not replaced.
  Code that read the process pointer before the crash sees the new process's
  memory, just as code that read it after the crash does.
- **(ii) A unit loses its work only if it has made a call.** Each actor
  records the process generation at the first call of its unit of work: a
  holder pass, a release batch, a deleter call. A call returns ErrCrashed if
  and only if the process has restarted since then. Restart and Wait end the
  unit. A unit with no call yet is unaffected: it becomes the new process's
  work, as in a real restart, where the reconcile runs again.
- **The obligation (the reviewer's): a unit whose generation is stale
  doesn't touch process memory, neither mutating nor reading it.** Reads
  matter too: a stale unit's acquire could take the skip path, which makes
  no call, read the new process's memory, and report Held.
  - In tests, `verified` and `firstSight` get an unexported access hook,
    called on every read and every mutation, and nil in production. The
    harness's cache gets the same hook.
  - The harness sets it to panic if the running actor's unit generation is
    stale.
  - Today's protocol code reads and mutates process memory only in the same
    step as a successful call, or before the unit's first call. A stale
    unit's calls all fail, and acquire and release return at the first
    failure. So the hook should never fire, and it makes that a checked
    property.
- **The pass budget changes.** Under the old base, a crash between a pass's
  segment and its first call lost the pass, and the lost pass counted
  against the holder's live or deletion passes. Under (ii), the pass goes on
  in the new process. So in those schedules a holder has one more pass that
  does work than under the old base. The gate in §3.3 compares the two bases
  with this difference in place.
- **A stale R0 view is legitimate.** A releaser with caches whose unit began
  before a crash, and has made no call yet, may decide R0 on the old cache's
  view, read before the in-place reset. Caches may lag by any amount, and R0
  can only keep. So this is a stale cache, which the design already allows
  (§6.4, "What the proof assumes").

### 3.3 The gate before the reduction goes in (M-b, the user's)

In this order:
1. **The old base, first.** Rerun the revert check on the old base to
   establish its result: 45 killed and 1 equivalent, with mutant 2
   replaced. The run also produces a **per-mutant matrix**: for each mutant,
   every test and model scenario it is killed in, found without `-failfast`
   so that every scenario runs. Its output replaces the stale one from
   6f22bd6.
2. **Then the new base, unreduced, with the same two runs.** The results go
   side by side:
   - **the revert check must kill the same mutants**, and the matrix shows,
     per mutant, the scenarios that kill it on each base;
   - **the reach counters may not drop:** for each scenario and each
     exhaustive profile, the number of schedules reaching U5, L6, H1's state
     and a deleting read must be no lower than the old base's.

If any count is lower, the work stops and is reported. It is not adjusted
to pass.

**Superseded by the user's decision (§10.4).** With the stateful search,
counts from the two bases aren't comparable. The gate is inclusion of
terminal states, S_old ⊆ S_new, together with the per-mutant matrix and
equal violation messages under each killed mutant.

**What the gate does not show.**
- Schedule counts aren't a behaviour-inclusion check: the two bases'
  schedules aren't comparable one to one.
- The reach counters cover only U5, L6, H1's state and deleting reads.
  Other states are compared only through the mutants each base kills.

## 4. The reduction

**Quiet segments.** A segment is **quiet** if it meets three conditions:
- (a) it reads only actor-local variables, immutable values, and the process
  pointer;
- (b) it writes only actor-local variables: its own crash state, through
  Restart, and the protocol value it builds;
- (c) it ends at a park (a Call, a Wait, or the actor's end) without making
  a call.

The harness **declares** quietness at the park that precedes the segment:
`WaitQuiet(...)` instead of `Wait(...)`, and a `QuietStart` flag on `Go`.

**Rule R.** Before computing each step's options, the scheduler resumes, at
once, every actor parked at a quiet park whose Wait is ready. It does so in
the order the actors were added, and repeats until none is left. This is a
**silent transition**: no choice point, no clock change, no preemption, no
change to `last`, and no trace entry. With rule R off, each quiet resume is
a step of its own, and it is still never a preemption and never `last`
(§5: only visible steps count). The segment runs to the actor's next
park. If that park is a Call, the Call is an ordinary step later, with all
its fault options.

**Unchanged:** every Call stays a step, with its faults, and so does every
time jump. So does every resume from a park that isn't quiet, including the
informer's watch and the relister's relist, whose segments are visible.

**Conditions are guards (C-park).** Rule R moves a quiet segment earlier,
and with it the park the segment ends at. That is harmless only if being
parked does nothing. But a Wait's condition is the actor's own code, and the
scheduler runs it whenever it looks at the actor: at every choice, for every
parked actor. So **every Wait's condition is a guard**: it may read
anything, and it writes nothing, not even the actor's own locals. Whatever
the actor learns from the state, it reads in the segment after the Wait.
This holds for every Wait, quiet or not, since the park a quiet segment ends
at is usually not quiet. It is checked in every search (§5, C-park).

**(a) is checked, not trusted (M-a).** In tests, the scheduler marks the
running actor as inside a quiet segment, and these panic there:
- the clock's `Now()`, and `Sched.Now` (passing the clock along, as
  `newProtocol` does, is allowed);
- every accessor of the model and of the harness's caches;
- the world's counters and records.

The guard also panics on (b)'s side: any mutation of the model, the process
memory or the world inside a quiet segment.

## 5. Why it is sound

**Claim, forward.** For every schedule σ of the unreduced search within
(P, F, T), there is a schedule σ' of the reduced search within (P, F, T),
with:
- the same calls in the same order, with the same faults and results;
- the same jumps and the same informer deliveries, at the same points
  between calls;
- the same terminal state and the same checked observations, and so the
  same violations.

**The forward mapping.** σ' is σ with each quiet resume step removed. Its
segment runs silently at the point R runs it: right after the step that made
its Wait ready, or at the start.

**Claim, converse.** For every schedule ρ of the reduced search within
(P, F, T), there is an unreduced schedule within (P, F, T) with the same
calls, jumps, deliveries, terminal state and observations. So the reduced
search adds no behaviour.

**The converse mapping.** Put each quiet resume into the unreduced
schedule as a step at the point where R ran it in ρ: right after the step
that made its Wait ready (a call, a visible resume, or a jump, chosen or
forced), or at the start, in the order R ran them. The unreduced search
offers each of them there: a ready quiet park is enabled, and the
preemption bound never filters out a quiet resume (below). The two
schedules then pass through the same state at every visible step: every
actor at the same park, with the same memory.

**Preemptions count visible steps only (the user's decision).** As in
CHESS, a preemption is a **visible step** (a call, or a resume from a park
that isn't quiet) whose actor isn't the last visible step's, while that
actor is still enabled. A quiet resume is never a preemption and never
becomes the last actor, in every search: with rule R, where it isn't a step
at all, and without it, where it is a step of its own.

**The conditions** (partial-order reduction terms: a singleton ample set made
of an invisible transition, independent of every other, with no cycle to
ignore):

- **C-park. A park is a state, not a process.** Both mappings say that the
  two schedules pass through the same state at every visible step, and
  C-independent moves a quiet resume across other steps. Both take for
  granted that an actor changes nothing between two of its steps. In the
  scheduler, an actor parked at a Wait runs its condition at every choice.
  - If the condition writes, the actor takes a hidden step after every step
    while it waits. That hidden step reads shared state, so it depends on
    every step that changes what it reads.
  - Rule R starts those hidden steps earlier: at the point where R runs the
    quiet segment that ends at the Wait. So σ' takes hidden steps that σ
    doesn't, on states that σ's actor never saw, and the two end in
    different states.

  *Obligation:* every Wait's condition is a guard, and writes nothing (§4).
  Then a parked actor's state is constant until its next step, and the
  conditions below hold as stated.

  *Checked, not trusted, twice.* A runtime check sees only the conditions
  a search evaluates, in the states it reaches, and only what is declared.
  The first independent review showed three writes it missed: through a
  local that is a pointer, into a local that is a map, and to a variable
  nobody declared. The second showed a static check that matched by name
  evaded: a condition held in a local and passed by name, a block that
  shadowed a variable, any method named Get. So C-park has a static half,
  structural and typed, which covers code, and a runtime half, which covers
  what the code calls.
  - **Statically** (`apimodel.CheckConditions`, run by
    TestModelConditionsWriteNothing over every package under
    pkg/credentialuse, tests included, loaded with their types; in CI's
    coverage step and its model step). Every package, not only those that
    import apimodel: one could call `Wait` on an `*Actor` it got from
    elsewhere.
    The rule is structural. `Actor.Wait` and `Actor.WaitQuiet` may be used
    only in direct calls, `a.Wait(label, notBefore, cond)`, whose condition
    is nil or a function literal written at the call site (the API's own
    `WaitQuiet`, which hands its condition on to `Wait`, aside). The check
    refuses:
    - a condition that is a variable, a parameter, a method value or a
      call's result;
    - any other use of either method: a method value (`wt := a.Wait`, a
      struct field holding `a.WaitQuiet`) or a method expression
      (`(*Actor).Wait(a, …)`);
    - any expression, type expressions included, whose type is an interface
      or a type parameter with a `Wait` or a `WaitQuiet` method of
      `Actor`'s signature (a string, a time, a `func() bool`, no result),
      whichever package declares it: through one, `*Actor` could be called
      unseen (a generic wrapper, a conversion of `*Actor` to such an
      interface). An unrelated `Wait`, such as `Wait() error`, isn't one;
    - any import of reflect or unsafe in a test file, or in a file that
      imports apimodel, in every package but apimodel (whose `deepString`
      uses reflect): reflect could call `Wait` by name or as a function
      value, and unsafe could write a parked actor's condition, past both
      halves. Production files that don't import apimodel can't drive the
      model, and stay free to use either.

    So every condition the model can pass to `Actor`'s waits is a literal
    the check has read. The holder's and the releaser's waits take their
    predicate as data (`waitFor`) and pass a literal that reads it. Inside
    the literal, and inside every function on the check's pure list (the
    key constructors, `ID.GroupKind`, `waitFor.met`), whose bodies the same
    rules check:
    - an assignment or `++` may target only a variable declared inside,
      resolved by type and scoped block by block as Go scopes it;
    - a channel receive or send, a select, a go and a defer are refused;
    - a call must resolve, by type, to a builtin that doesn't write, a
      conversion, a literal inside the condition, `Model.Get`,
      `Cache.Pending` or a function on the pure list.

    For the packages it checks, this catches, in every state a condition
    could be evaluated in, a write that the condition's own code, or a pure
    function's, makes to anything but its own variables: to a variable
    nobody declared, to a world field or a counter, or through a pointer or
    a map. A write behind the two trusted reads is the runtime half's.
  - **At run time:** the scheduler compares the actor's declared locals,
    rendered deeply through pointers, maps and slices, and its inputs,
    before and after every evaluation of its condition. The harness panics
    on every write path to shared state that goes through code while a
    condition runs (`Sched.InCond`): a change to the model or to a cache,
    any access to the protocol's memory (the verified set, first sights),
    a write to a scenario counter, and a monitor's record. This is what
    catches a read-only-looking call that writes.
  - **What neither covers:** the two trusted reads, `Model.Get` and
    `Cache.Pending`, are trusted, not checked: their bodies call the
    harness's hooks, which the static rule can't follow. Both only read,
    and a write behind them would go through the model's or a cache's write
    path, which the runtime half guards. Nor does either half see a
    condition the files checked don't contain. And one route is left open
    on purpose, since closing it would bind every production file: a
    production file that doesn't import apimodel may use reflect, so it
    could call `Wait` by name on an `any` that a test hands it, with an
    `*Actor` and a writing `func() bool` literal. Nothing does this today,
    and it takes intent.
  - **The merge audit is not a check on this.** Run 3's reduced search
    audited every prune (25,885 and 25,395) with 0 divergences while it
    missed 15 and 119 terminal states: an audit compares two paths to a
    state the search reached, and can't see a state it never reached.

  *Why this covers every case:*
  - The only code of an actor that runs while it is parked is its
    condition, and the static half covers all of its code: the literal,
    the pure functions it calls, and the two trusted reads. A crash's
    restart runs inside a call step, and resets
    process memory in place (§3.2); the scheduler's own reads (Deadlines,
    Terms, Key, Locals) write nothing.
  - So once no condition writes, nothing about a parked actor changes
    between its steps. That holds whatever steps run around it, whatever
    jumps are taken, and wherever R ran the segment that parked it.

  **What run 3 found.** In DeletionsAroundTheGrace, the late deletions'
  start is quiet. Its segment ends at a Wait for "the Secret is deleting or
  gone".
  - That Wait's condition stored the Secret's deletionTimestamp in `dt`
    whenever it saw one. The segment after the Wait set `dt` to now if it
    was still zero.
  - Reviews 12 (D7) and 12b (R5) judged this harmless: `dt` is
    actor-local, and the value it stores is stable. Stable isn't enough.
    What matters is whether the condition runs at all while the Secret is
    deleting, and that depends on when the actor reached the Wait.
  - Unreduced, the actor can stay at its start, where no condition runs,
    while three things happen: the Secret is deleted, the clock jumps to
    the grace end, and the releaser's requeued batch removes the
    finalizer. The actor then reaches the Wait with the Secret gone, so
    `dt` is now, 1000h or more after the deletion.
  - Reduced, R runs the start segment before the first choice. The actor
    waits from the first step, its condition runs at the step after the
    deletion, and `dt` is always the deletionTimestamp.

  So the reduced search lost those terminal states: {1,0} 920 against
  935, and {0,1} 4,212 against 4,331. A jump and a requeue are in every
  dropped schedule for a reason. The Secret goes from deleting to gone only
  by a release after the grace. While a quiet start is still pending, a
  chosen jump is the only way past the grace: a forced jump needs nothing
  enabled, and a ready quiet start is enabled. Replayed with rule R on, the
  four schedules in testdata/reduced-drops.txt each end with `dt` at the
  deletionTimestamp; with rule R off, with `dt` at now.

  *The fix:* the condition only tests "deleting or gone". The segment after
  the Wait reads the deletionTimestamp, or takes now if the Secret is gone.
  That segment is a visible step in both searches, so both reach both
  outcomes. This changes the scenario in both searches, not only in the
  reduced one: `dt` is now what the actor reads when it runs, not what its
  condition last saw. Run B re-ran the small variant's differential on the
  new harness: stateless, stateful and reduced agree, and the terminal sets
  equal run 3's on the old harness key for key, though the schedules
  changed (hack/differential-credential-use-2/rulefix-266b29f). The CI form
  of the scenario (TestModelDeletionsAroundTheGrace: 3 deletion passes and
  3 release batches, against the small variant's 2 and 2) was never
  compared old against new. The evidence on schedules, with rule R off on
  both harnesses:
  - The four pinned schedules end at the same terminal states on the old
    harness and the new one.
  - The same four with the late deletions' start moved to the first step
    end at different ones. The actor then waits from the first step and
    resumes after the release, so `dt` is the deletionTimestamp on the old
    harness and now on the new one.
  - The pinned state keys (testdata/statekeys.golden) change on 23 lines,
    all of them this scenario's and none of them terminal. Those are states
    in which the actor waits while the Secret is deleting: the old key
    holds the captured `dt`. Every other scenario's lines are unchanged.
  - The late deletions are an environment actor: a person or a controller
    that deletes the namespace and the holder. What it learns of the
    Secret, it learns when it acts, in a step, as the model's own rule for
    every read of shared state has it (§10.1). The old condition learned it
    between steps, by being evaluated, which no actor of the system does.

- **C-invisible.** By (b), checked by M-a's guard, a quiet segment changes
  nothing that any of these read:
  - any check: the safety invariant, checkHeld, the grace check, the
    deletion-phase check, convergence, the vacuity counters;
  - any other actor's step;
  - any Wait condition.

  *Harness obligations:*
  - The counters scenario Waits read (`started`, `batchesStarted`) move into
    the op of the unit's first call (a "began" hook on modelServer). The
    measurement prototype (§9) left them in segments, and lost every
    schedule in H1's state.
  - A releaser with caches is never quiet: its segment can run a whole R0
    batch against the cache without a call. The prototype marked one quiet,
    and lost every release in Teardown.
- **C-independent.** By (a), checked by M-a's guard, no other step changes
  what a quiet segment does, with two exceptions, both closed by §3:
  - **the clock:** resumes never move time on the new base, so removing or
    moving one shifts no time. Nor may a quiet segment add a deadline. A
    segment that ended at a timed park would add its notBefore as a
    pending deadline, and moving it, as R does, would change which
    deadlines bound the ticks of the calls in between (§10.2). The term the
    actor's own park held does go away when it resumes, in both searches
    but at different points; that changes only tick sizes, and by §10.2's
    invariant the abstract state doesn't depend on them. *Checked:* the
    scheduler panics if a quiet segment, with R or without, ends at a park
    whose notBefore is in the future, or changes the pending deadlines;
  - **crashes:** with §3.2's (i) and (ii), resume→crash→call and
    crash→resume→call reach the same state.
- **C-enabledness.** A quiet segment enables or disables nothing, by
  C-invisible. A ready quiet park can't be disabled before R runs it, since R
  runs it before the next step.
- **C-stable.** A quiet Wait's condition must stay true once it is true.
  *Obligation:* every quiet condition is either:
  - a monotone counter threshold (`started`, `batchesStarted`,
    `livePasses`, `batches` ≥ k);
  - or a model fact no later step undoes in that scenario: "the Secret is
    deleting or gone", "the holder is deleting or gone", "the Secret's UID
    changed".

  The rotation actor's "gone" wait is undone only by that actor's own later
  recreate, so it holds while the actor waits on it. Any other Wait stays
  non-quiet. (The two-process scenario's releaser trigger, a counter
  threshold, was meant to be quiet, but its marker never took effect, and
  the trigger has always been a plain Wait. The user decided to keep it
  one: making it quiet would change that scenario's bounded search, since
  a quiet resume costs no preemption.)

  *What exactly must hold, and for how long.* R resumes a quiet park at
  the first moment it is ready. The unreduced search can leave it parked
  until just before the actor's next visible step: a quiet resume costs no
  preemption and is never the last actor, so deferring it changes no
  step's cost, and every step of the other actors in between can come
  before it. It can't defer it past that step, which needs the resume
  first. So C-stable is: from the moment the condition first holds to the
  actor's next visible step (or the end of the run), no step of another
  actor makes it false. The actor's own visible step may, since the
  unreduced resume precedes it; and its quiet segment can't, by
  C-invisible. If another actor's step did, the unreduced search would
  have a schedule in which the actor is disabled at a point where R has
  already resumed it, and C-enabledness would fail. A schedule that, at
  that point, takes another step instead of the actor's visible step is
  not a different case: it is the other branch of the same choice, which
  the reduced search explores too, with the watch still running until the
  actor's visible step is taken on that branch.

  *Checked, with R and without:* while an actor waits at a quiet park, a
  condition that has held and is later false panics. When it resumes from
  one, with R silently or without R as a step of its own, the park's
  condition is watched: it is evaluated after every step until the
  actor's next visible step, which ends the watch before it runs, or the
  end of the run, and a false panics. So the scenarios that run only
  reduced in CI get the check too.

  *The watch and the stateful search.* The watch is scheduler state that
  the abstract state's key (§10.1) leaves out, so it decides, at a visited
  state, between pruning and exploring, and is never a reason to fail. A
  visit covers an arrival when its budget dominates the arrival's and its
  watch contains the arrival's: its continuation evaluated every condition
  the arrival's would have, after the same steps, and perhaps more. A
  covered arrival is pruned. An arrival no visit covers, such as one with
  a wider watch, is explored and recorded: that costs search time, never
  soundness, and never fires on a correct model. A new visit evicts an
  old one only if it covers it the same way, budget and watch, so that an
  arrival only the old visit covered keeps its cover. Widening the key
  instead would change every recorded key and state count.

  *What names a watched condition.* A watch entry is the actor and the
  condition's code, the function literal it is (its code pointer, taken
  when the actor resumes from a quiet park with a condition), not the
  park's label, which two waits could share. One literal can still build
  different conditions from what its closure captures: the holder's
  "await" is one literal for every live pass, each with its pass's
  `waitFor`. What a condition captures is fixed by the actor's state,
  which is in the key: the holder's pass number is a declared local, and
  selects the pass's `waitFor`; every other quiet condition in the model
  captures only the world and values fixed when the scenario is built. So
  at equal keys, equal actor and code mean the same condition, and the
  containment test compares conditions.
- **C-progress.** Every quiet segment reaches a park, and no cycle of quiet
  parks runs without a call. So R terminates.

**C-bounds.** Faults and jumps are the same steps in both schedules:
- *Faults:* σ' has every call of σ, with the same fault.
- *Jumps:* σ' has the same jumps, at the same points between calls. Each is
  offered in σ' too:
  - an actor's notBefore can differ between the two only while σ still has
    it at a ready quiet park, whose notBefore has passed, so every deadline
    pending in σ is pending in σ';
  - a jump is offered only while some non-daemon actor has more to do than
    a quiet segment that is due: an actor at a ready quiet park doesn't
    count, in either search. Without that rule, σ could jump while the last
    live actor sits at a ready quiet park whose segment ends it. σ' can't
    make that jump: R has run the segment, and only daemons are left. With
    the rule, every actor that counts in σ counts in σ'. Nothing is lost:
    by C-independent, moving a quiet resume ahead of a jump reaches the
    same state.

A visible step's cost depends on three things: its own actor, the last
visible actor L, and whether L is enabled.
- *Converse:* at every visible step the two schedules are in the same
  state, so the same actors are enabled, and every step costs the same.
  Quiet resumes cost nothing. The bounds hold exactly.
- *Forward:* σ' is σ without its quiet resumes. The visible steps are the
  same, in the same order, so each has the same actor and the same L. And
  every actor enabled at a visible step of σ' is enabled at the same step
  of σ: either it is at the same park in both, or σ hasn't yet taken a
  quiet resume that R has taken in σ', and the ready quiet park it still
  sits at in σ is enabled. So no visible step costs more in σ' than in σ.

**Why the old counting failed.** Under §1's counting, a quiet resume taken
as a step was a switch like any other: it cost a preemption if the last
actor was enabled, and it became the last actor. So the cost of switching
to X was paid at X's resume, and it depended on the time then. Take Y's
call, after which Y waits for a deadline; then X's quiet resume, free,
since Y is disabled; then a jump to Y's deadline, which wakes Y; then X's
call, free, since X is the last actor. Reduced, R runs X's segment
silently, X's call comes after the jump with Y last and enabled, and it
costs a preemption. Revision 2's argument said the switch into X's call
"has the same predecessor in both schedules, and X is enabled in both".
That held for X, but not for the last actor: a jump between X's quiet
resume and X's call can wake the last actor, so the switch's cost depends
on time. The differential test found it. On Teardown interleaving A at
{1,0}, the old counting gave 240 terminal states reduced against 246
unreduced; visible-only counting gives 240 = 240.

Visible-only counting is the new base's, so it changes what a bound p
reaches against the old base: an old schedule within p can cost more than
p on the new base. The gate maps that difference explicitly (§10.4,
preemption reclassification).

**Faults still apply at every original point.** Faults apply only at calls,
and every call is still a step. A crash that, unreduced, fell between a
segment and its call is reached in σ' with the crash before the silent
segment. §3.2 makes the two equivalent.

## 6. What it does not do

- It doesn't reduce calls or jumps: every call, every fault, every jump,
  and every order of calls between actors is still enumerated.
- It doesn't reduce informer deliveries, which are visible. Their timing
  against calls is searched in full, and they are likely the largest factor
  left. Reducing them needs a dependence relation (DPOR), which is out of
  scope.

## 7. Tests

- **The guards.** These run in every model test, both searches:
  - M-a's quiet-segment guard;
  - §3.2's stale-generation guard;
  - C-park's check that a Wait's condition writes nothing (§5).
- **TestConditionIsAGuard** (apimodel, milliseconds): run 3's dropped
  schedules in small. A Secret is deleted, then gone after a jump and a
  requeue, and an observer with a quiet start waits for "deleting or gone".
  - With a condition that captures the deletion, and the check off, the
    reduced search misses the "gone" outcome.
  - With the check on, that condition panics in both searches.
  - With the read after the Wait, both searches reach both outcomes.
- **The gate** (§3.3), on the new base, before the reduction.
- **The differential test.** Compare the reduced and unreduced searches on
  the new base, for scenarios small enough to search both ways: Teardown ×3,
  AcquireAgainstRelease, AwayAndBack with 3 and 4 live passes,
  TwoReleasers, DeletionsAroundTheGrace, Recreate, and a shrunk two-process
  scenario. Two comparisons:
  - with bounds high enough that neither search is cut by them: the sets of
    terminal states must be equal, and so must the sets of violation
    messages. A terminal state is hashed canonically from the model's
    objects, the process memories, and the world's recorded observations
    (reads, releases, holds, deletion phases);
  - at CI's bounds, (1,0), (0,1) and (1,1) with T = 2: the two sets must be
    equal too, by §5's two mappings, and any difference is reported.

  **What ran, and the gap.** Rule R is on by default in the model tests and
  in CI (the user's decision, after run C), because without it AwayAndBack
  with 3 live passes and TwoReleasers ran past their CI caps on the new
  base. With it they finish inside them. What the reduced search has been
  compared against, exactly:
  - **Teardown ×3 and AcquireAgainstRelease, in their CI form,** at (0,1)
    and (1,0) with T = 2, stateless, stateful and reduced (run 3). CI's
    model-differential job re-runs this part on every push (§11.3, the CI
    plan): Teardown with the stateless leg, AcquireAgainstRelease stateful
    against reduced.
  - **Recreate, only in its small form** (2 release batches) at T = 1
    (run 3). CI runs it with 3 batches at T = 2.
  - **DeletionsAroundTheGrace, only in its small form** (2 deletion passes,
    2 release batches) at T = 2 (runs A and B). CI runs 3 and 3.
  - **No scenario at (1,1).** CI runs (1,1) for AcquireAgainstRelease and
    AwayAndBack with 3 and 4 live passes, and the two comparisons above
    list it as required.
  - **AwayAndBack and TwoReleasers: nothing.** The stateful search without
    R doesn't finish on them (run 3's size tests ran out their 8h cap), so
    there is no unreduced terminal set to compare with.
  - **And everything else CI runs, reduced, with no comparison:** the
    400-schedule random walks of every scenario, and the two-process
    scenario's walks.

  Where nothing was compared, R rests on §5's argument and on the checks
  that run in every search: M-a, C-park (static and at run time), C-stable
  and the clock's.
- **Mutants.** The same comparison on revert-check mutants the model kills:
  - H1's skip without the exact version;
  - M4's late clock;
  - a deletion pass that may skip;
  - R3 without the array test.

  Both searches must find violations, with the same set of messages.
- **Then:** the two-process scenario exhaustive at (0,1), (1,0) and (1,1)
  in CI, and the revert check with it included.

## 8. What changes for the existing results

The new base changes every published schedule count. The gate (§3.3) is
what keeps the change honest. The mutants killed and the reach counters are
compared with the old base, side by side, and any drop stops the work.

## 9. Measurement (the throwaway prototype)

The prototype, in a scratch copy outside the repository, has R and quiet
declarations, but none of §3's base changes, and it still breaks
C-invisible as described in §5. Its counts, with one fault:

| Scenario | Today | Prototype |
|---|---|---|
| Teardown | 1,314 | 567 |
| AwayAndBack, 3 live passes | 19,555 | 7,270 |
| TwoReleasers | 20,060 | 7,438 |
| DeletionsAroundTheGrace | 36,135 | 4,113 |
| Recreate | 43,788 | 7,260 |
| TwoProcessesAcquireOneHolder | 2,625,480 | 46,284 |

So R cuts the searches by about 3 to 57 times. But these counts **aren't
evidence of soundness**: the prototype lost behaviours (U5 in interleaving A,
releases in Teardown, H1's state in the two-process scenario), each traced
to an obligation above. The real numbers come after the base changes, with
the differential test passing.

## 10. Stateful search with a time-abstract state hash (the user's decision, under review)

*Revision 3: answers the soundness reviews of 87f333b and 5bb4446, and records
the user's decision on the gate. Revision 4 records the user's two decisions
after the reduction's first build: preemptions count visible steps only
(§5, and §10.4's third mapping), and the time unit is 1h (§10.2's capacity
condition).*

**Why.** The new base (§3) is what the user decided, but T = 2 jumps multiply
every search by 70 to 110. AwayAndBack with 3 live passes goes from 19,555
to 1,538,761 schedules with one fault, and from 29,833 to 3,307,693 with one
preemption. Its search with one preemption and one fault would be about 100
million. Each step offers a jump to each pending deadline, and two jumps can
sit at any two positions, most of them equivalent. The user chose the
timed-model-checking answer: region equivalence (Alur and Dill; UPPAAL's
zones) and a stateful search that remembers visited states (SPIN, TLC). Two
paths that reach the same abstract state are searched once.

### 10.1 What a state is

An abstract state has seven parts. Each is hashed canonically.

1. **Every actor's control point and local memory.** A Go coroutine's stack
   can't be inspected. So an actor's state is made of three things:
   - **Its declared persistent locals:** the variables it keeps across units
     of work, registered explicitly. Examples: a holder's pass number, a
     releaser's batch number, a deleter's next key. **Names captured in a
     closure count as locals.** Recreate's wait condition captures the
     first Secret's UID, so that UID is declared and renamed like any other
     name (point 2).
   - **A digest of its inputs in the current unit:** every call's label,
     fault and result, and every value its own code reads from shared state
     through a hooked accessor (views, the verified set, first sights, the
     clock, the world's counters). The digest resets when a unit ends
     (Restart, Wait).
   - **The time values it holds, as live time terms** (§10.2), not frozen
     ranks. R2's now is held across the Namespace GET and the list. An A2's
     issue time is held across the call. Their relation to the clock and to
     deadlines changes while they are held, so they take part in the time
     abstraction like any stored time. The digest refers to them by term.

   An actor is deterministic given its code and its inputs. So two actors
   with equal locals, equal digests and equal held terms have stacks that
   behave alike, and merging them is sound. The representation is finer
   than the stack, so it can miss merges, which costs search time and never
   soundness. *Obligation:* every read of shared state goes through a hooked
   accessor. The merge audit (§10.5) is the check on this.
2. **The API model:** every object's metadata, and the event log after the
   oldest cache's position, since the older part can no longer be delivered.
   **Names are renamed canonically:** UIDs, resourceVersions and epochs are
   compared only for equality, so each is replaced by its index of first
   occurrence in a canonical traversal of the state.
   - The traversal orders objects by key (kind, namespace, name, which the
     scenario fixes), and actors by registration. It never sorts by raw
     UIDs, resourceVersions or epochs.
   - Every place a name lives is renamed together: objects, caches, the
     verified set, monitors, and actors' locals and held values.
   - The model's counters only need to allocate fresh names, which renaming
     keeps.
   - Log positions (cache sequence numbers) are stored relative to the
     retained suffix.
3. **The caches:** their objects, and where each stands in the retained log.
4. **Process memory:** the verified sets and first sights, with their times
   as terms (§10.2), and, for each actor, whether its unit is stale or not
   begun. That is relative to the process's generation, not the counter.
5. **The scheduler:** each actor's park (its label and whether it's done, its
   notBefore as a term; a Wait's condition is a function of the state, and
   writes nothing, §5, C-park), and
   the last actor, because whether a switch costs a preemption depends on
   it.
6. **The checks, as monitors with small state.** Checking over the whole
   history of reads and releases at the end would make almost every state
   distinct. So each check runs **on the fly, at the event it is about**, and
   records a violation then, with the path that reached it.
   - **The hold monitor** updates on every model event of each holder, made
     by any actor, through the model's event hook. A version whose record
     drops P ends that holder's hold on P. It keeps the earliest unbroken
     hold per holder and P, as a term. It no longer replays the log from an
     old position (today's `namedSince`).
   - **The read monitor** keeps the latest allowed U5 release's
     `NamespaceReadAt`, `GraceEnd` and `at`, as terms, and the namespace
     deletion's time. With them it checks each deleting holder's read as it
     happens.
   - **The other parts:** the deletion-phase flags, the scenario's counters,
     and **flags for event-type reach**. A U5 release, an L6 pass, an H1
     pass and a deleting read are events, so each sets a monitor flag
     that becomes part of the state.
   - Convergence is checked at terminal states, as now.
7. **Time,** as §10.2 says.

### 10.2 Time: region equivalence for a discrete clock

**Order alone is not enough.** Code compares a term built as t + c (a grace
end, a requeue) with another term u, which amounts to comparing u − t with c.
Order keeps neither the integer parts nor the differences. Today's code has
four such cases:
- (a) R2's WaitForGrace requeue becomes a wait until `at + RequeueAfter` in
  the harness. That is the grace end plus the ticks between R2's now and
  `at`, not the grace end itself.
- (b) `requeueAt` falls back to 1ms when the grace end is already past.
- (c) a restored epoch's requeue at now + `restoredEpochRequeue`, which can
  fall either side of a pending grace end;
- (d) the late deletions' threshold, dt + grace/2, created after dt.

**The representation: values relative to the earliest live term, with tick
parts reduced to their order.**
- **Every constant the code adds to a time is an integer multiple of a unit
  U = 1h:** the model's grace is 1000h, grace/2 is 500h, and the model's
  restored-epoch requeue is 1h.
  - `restoredEpochRequeue` is a protocol field for this. Production leaves
    it unset and keeps 1s, the constant and its doc unchanged; a test pins
    that. The model sets one U.
  - U was 1s until the capacity condition below showed that the clock's 1ns
    resolution can't hold two nested jumps at that size.
- **A call's tick is at most B = 1s**, and less near deadlines and live
  terms' fine parts (the invariant below). A schedule makes at most K = 512
  calls between two jumps (below), so its level-0 ticks add up to at most
  512s, below U/2 = 30min.
- Every time value is then a jump-built coarse part plus a fine part: an
  earlier term plus constants, from jumps to deadlines, plus a sum of ticks.
  Written relative to the earliest live term, a value is n·U + f with
  |f| < U/2.
- **A term is represented by the pair (n, the rank of f among all live
  terms' fine parts).** The ranking is global, across whole levels, and the
  terms include every registered deadline, passed or pending (grace ends,
  notBefores, thresholds). Then t + c against u is decided
  lexicographically: n_t + c/U against n_u, then f_t against f_u. Both are
  kept, so every comparison the code can make has the same answer in two
  states with equal representations.
- **The invariant the representation relies on: a tick never moves now's
  fine part past any live term's fine part.** The tick is
  min(B, a D-th of the gap to the next pending deadline, a D-th of the gap
  from now's fine part to the next larger fine part of any live term), with
  D = 1024, and at least the clock's 1ns resolution. A tick that can't fit
  panics. Then:
  - fixed terms keep a static global order of fine parts, and that order
    changes only when a term is added;
  - now's place in it doesn't depend on tick sizes;
  - cross-level facts are kept. A deadline built later from an old base can
    land at the same level as one built from a recent base, and their order
    is then f_old against f_recent, which the global order holds.

  The only thing the invariant gives up is a tick passing an unregistered
  t + c, which the design excludes: the code compares now only with
  registered deadlines.
- **The capacity condition, and why U = 1h and B = 1s.** Fine parts of
  events after a jump sit between fine parts already there, so each jump
  shrinks the room ticks have, by about e·D. The condition that 1ns still
  holds the deepest level's ticks, for T nested jumps and at most K calls
  between any two jumps (chosen or forced):
  - K ≤ D calls shrink a gap by at most a factor (1 − 1/D)^K ≥ 1/e, so
    every tick of a level is at least the level's starting gap over e·D;
  - a jump lands on a term, and the next larger fine part, made at the
    level before, is at least one of that level's ticks away: so a level's
    gap is at least the level before's smallest tick;
  - level 0's gap is U/2 (fine parts start at 0, at a whole U), and its
    ticks are also at most B, so its smallest tick is at least
    min(B, U/2/(e·D));
  - so the deepest level's smallest tick is at least
    min(B, U/2/(e·D))/(e·D)^T, and that must be at least 1ns:

  **room = min(e·D·B, U/2) ≥ (e·D)^(T+1) ns.**

  With U = 1h, B = 1s, D = 1024 and T = 2: room = min(2,784s, 1,800s) =
  1,800s, against (e·D)^3 ≈ 21.6s, a margin of about 83. With revision 3's
  U = 1s and B = 1ms, room = min(2.78s, 0.5s) = 0.5s, 43 times too small:
  DeletionsAroundTheGrace's small variant at {1,0} panicked with "a call's
  tick would pass a live term's fine part". A third nested jump doesn't fit
  either way: (e·D)^4 ≈ 16.7h.
  - The scheduler checks the condition at the start of every search, for
    the search's T (`CheckCapacity`), and K is declared,
    `MaxCallsBetweenJumps` = 512: a schedule that makes more calls between
    two jumps panics, since the condition no longer covers it.
  - A test runs the tick's own arithmetic in the worst case the condition
    is derived for (K calls per level, each jump landing one smallest tick
    below the next fine part). The deepest level's smallest tick is 351ns.
  - The tick's run-time panic stays as it was, the backstop for anything
    the derivation doesn't model.
- The shift to the earliest live term is sound because every comparison is
  a difference.
- **Why not zones (DBMs).** Zones represent symbolic clocks and constraints
  between them. Here the clock is concrete and discrete, the only
  constraints are u − t ≷ c with c a multiple of U, and fine parts are
  bounded below U/2. The integer part with fine-part order is the region
  construction, and it is exact for this case. Zones would be needed only
  if ticks could add up to U, which the assertion below rules out.

**The assertion, a run-time check.** It panics if any of these happens:
- a tick crosses a pending deadline, or brings now from outside U of a
  deadline to inside it, which would mean the coarse part moved by ticks;
- a schedule's total ticks reach U/2;
- **(L1) a tick changes now's fine rank against a live term t with
  n_now = n_t + c/U, for a constant c in use.** That would change the
  answer to "now ≥ t + c" without a deadline for t + c being registered.
  Today every such t + c is registered as a deadline, so this can't happen,
  but the representation's exactness claim is general, so the check is
  too.

Only jumps move coarse parts, and only jumps cross deadlines.

**(L2) Further obligations, each checked:**
- **A deadline is registered with its base term, and the registration
  panics unless it differs from that term by a multiple of U.**
- **`Clock.Since` panics in the model.** Every duration the code needs is a
  constant, or a difference that the absolute requeues remove.
- **The schedule's start sits on a whole U** (16:00:00), so that coarse
  parts are whole multiples from the start.

**Two code changes make every requeue a term** (they land with the
implementation):
- **Requeues become absolute.** `ReleaseResult` returns `RequeueAt`, the
  grace end itself or now + `restoredEpochRequeue`, instead of a duration,
  and the harness waits until exactly that time. That removes (a).
- **The 1ms fallback becomes "now".** A grace end already past requeues at
  once. That removes (b).
- (c) and (d) are deadlines built as a term plus a constant, which the
  representation handles.

**Every reader of time, and what it does with the value:**

| Reader | Use | How it's handled |
|---|---|---|
| `acquire.go` A1, `at := clock.Now()` | stored as `observed` | a term, compared only |
| `acquire.go` A2, `issued := clock.Now()` (×2) | held across the call, then stored as `written` | a held term (§10.1), then a stored term |
| `release.go` R1, `now` | stored as a first sight; `GraceEnd` = max(dt, first sight) + grace; `now.Before(graceEnd)`; the requeue | the first sight is a term, the grace end a deadline; the requeue is absolute (`RequeueAt = graceEnd`) |
| `release.go` R1, a restored epoch | `RequeueAt = now + epochRequeue()` | case (c): a deadline, term plus one U in the model (1s in production) |
| `release.go` R2, `now` before the reads | held across the Namespace GET and the list; GraceOver is now ≥ grace end | a held term, compared with a deadline |
| `release.go` R2, `nsReadAt = clock.Now()` | stored in the decision, read by the read monitor | a term |
| `release.go` `requeueAt` | the earliest requeue | an absolute minimum of terms; a past grace end gives now (case (b), removed) |
| `decide.go` `GraceEnd` | max(dt, first sight) + grace, through a clamped `Sub` | a deadline, term plus constant |
| the model: Create and Delete | creation and deletion timestamps | terms; `Patch` keeps them from the stored object, so no truncation |
| the harness: deliveries (`holderEvent`, `listCompleted`) | `recordSince`, `lastList` | terms |
| the harness: holds, `nsDeleted`, a release's `at` | the monitors | terms |
| the harness: requeue waits | until `RequeueAt` | case (a), removed: exactly the grace end |
| the harness: late deletions | until dt + grace/2 | case (d): a deadline, term plus constant |
| the harness: `converge` | its clock at now + 3 × grace, after the search | outside the search |
| the scheduler: `tick` | at most 1s, and a 1024th of the gap to the next deadline or larger fine part | a fine part; only its order is kept, and the assertion bounds the total |

**What enforces "time is used only by comparison, storage, or adding a
constant":**
- **M-a's guard (§4):** a quiet segment can't read the clock at all.
- **The run-time assertion above.**
- **The merge audit (§10.5).** It catches what a perturbation check can't:
  behaviour that depends on differences in history between two merged
  states.
- **Review:** the table above is the list of readers. A new reader must be
  added to it, and the audit catches one that isn't.

### 10.3 The bounds stay exact under caching

A visited state is stored with the **budgets it was reached with**: the
preemptions, faults and jumps it had left. A state reached again is pruned
only if a stored budget dominates the new one, meaning at least as large in
all three. Every future the new path could take within its budget has then
been searched from that state already. Otherwise the state is searched
again, and the new budget joins the stored set, which keeps only budgets no
other dominates. The review confirmed this dominance rule as sound.

The last actor is part of the state, so the preemption accounting is the
same on both paths. The search stays a replay DFS: a pruned path ends at the
visited state, and the search backtracks as at a terminal state.

### 10.4 What is reported, and the gate (the user's decision)

**Reporting.**
- **Counts are of distinct abstract states, not schedules:** states visited,
  distinct terminal states, and, for each reach flag (U5, L6, H1's state, a
  deleting read), the distinct states in which it is set. Paths merge, so
  the number of schedules is no longer known, and none is reported.
- **A violation** is reported once per distinct violating state, with the
  first path found to it as its witness.
- **The vacuity checks** stay, on distinct-state counts.

**The gate (§3.3), as the user decided: inclusion of terminal states, through
a projection both bases share.**
- **Why a projection.** The old base's constants (a 5ms grace, 1ms ticks, a
  threshold at start + grace − 1ms) aren't multiples of U, and its ticks
  carry time. So an old state mapped through §10.2's relative representation
  would never land in S_new.
- **The projection.** Both bases' terminal states are compared on a coarser
  abstraction:
  - names renamed canonically;
  - monitors as §10.1 defines them;
  - every time term, deadlines included (grace ends per P and process,
    notBefores, thresholds), kept **only by its order, ties included**.
- **The requirement is proj(S_old) ⊆ proj(S_new),** per scenario and
  profile. The old base is enumerated statelessly, offline; the new base's
  terminal states come from the stateful search.
- **Why order alone is fine as a projection, but wasn't for merging (M1).**
  - Merging needs equal *futures*. A future can compare t + c with u, and
    order alone doesn't decide that.
  - A terminal state has no future. What the checks are about there are
    order facts: GraceOver (now against a grace end), the namespace deleted
    before or after the Namespace GET and the grace end, a hold before the
    holder's deletion. So the projection keeps what the gate compares, and
    drops only values no check reads at the end.
- **The three intended differences go through a declared mapping, or are
  reported for triage, never silently dropped:**
  - crash rule (ii)'s extra pass (§3.2);
  - the redefined thresholds: the late deletions' "into the grace" moves
    from start + grace − 1ms to dt + grace/2;
  - **preemption reclassification** (the user's decision, §5): the new base
    counts only visible steps as preemptions, so an old schedule within
    bound p can cost p′ ≠ p on the new base. For each old-base terminal
    state found at bound p, its labelled old schedule
    (`actor:label!fault`, with jumps where the old base's ticks crossed a
    deadline) is replayed on the new base with `ReplayLabels`, its
    visible-only preemption count p′ is computed, and the state must be in
    proj(S_new) at p′. Where p′ is above the gate's bound, the state is
    checked with a reduced new-base search at p′. On Teardown interleaving
    A at {1,0}, 6 terminal states need p′ = 2. They are checked with a
    reduced new-base search at {2,0}, and the gate's output lists them as
    mapped, each with its p′.

  All three are path-based, so they are implemented by **replaying the old
  schedule's labelled trace** (each step's actor, label and fault) on the
  new base, not its choice indices, which mean nothing on the other base.
  A trace that doesn't replay, or that replays to a terminal state outside
  proj(S_new), goes to triage.
- **The per-mutant matrix is equal or larger**: every scenario that kills a
  mutant on the old base kills it on the new.
- **Under each killed mutant, the old and new bases report equal sets of
  violation messages.**

### 10.5 Tests of the stateful search

- **The differential test.** On scenarios small enough to search both ways,
  stateful against stateless: the same set of terminal abstract states, and
  the same set of violation messages. The scenarios are Teardown ×3,
  AcquireAgainstRelease, the smaller AwayAndBack, and **the two-process
  scenario, shrunk** (one live pass for B, one deletion pass each), at
  (0,1) and (1,0) with T = 2. The same comparison runs on the revert-check
  mutants the model kills: H1's skip without the exact version, M4's late
  clock, a deletion pass that may skip, and R3 without the array test. Both
  searches must find violations, with the same messages.
- **The merge audit.** In a test mode, at every prune (or a sample of prunes,
  on the big scenarios), keep the pruned path, a concrete state as a replay
  prefix, and the stored witness path. Run both under the same sequences of
  choices. The abstract traces and the violations must be identical.
  - This is the check that the abstraction loses nothing the futures depend
    on: a read that bypasses a hook, a time used as a value, a name the
    renaming misses.
  - It runs on every prune in the differential test's scenarios.
  - **On the big scenarios (L3):**
    - audited pairs run to the end; k is only a cap, and a pair that hits it
      is reported;
    - several continuations are tried per audited prune: the first, and
      seeded random ones;
    - the sample is seeded, and the seed logged;
    - the sample favours prunes whose two concrete states differ the most,
      so it doesn't spend itself on identical ones.
  - **One full offline audit** checks every prune of the two-process
    scenario at {0,1}, about 2.6 million stateless schedules' worth.

### 10.6 Risks and traps, stated before the code

- **How much merges is an empirical question.** Swapping two steps that both
  store times can change the state, and often should: an A2's issue time
  against a delivery time is exactly what t_obs < t_issue compares. The
  gain is expected from jump positions and from steps that store no time. A
  measurement after the review will show it. If it isn't enough for the
  two-process scenario in CI, that will be reported, not worked around.
- **Traps the audit must catch, and the review named:**
  - **time:** a duration computed as a difference and used later (cases (a)
    to (d), removed or made terms); ticks adding up toward U;
  - **actor representation:**
    - a held time frozen as a rank instead of a live term;
    - a name in a closure that the renaming misses;
    - a monitor that reads from an old log position instead of updating on
      events;
    - a canonical traversal that sorts by raw names.
- **The per-actor digest is only as good as its hooks.** A missed read is a
  soundness bug, and the merge audit is the guard against it.

**What the merge audit found while the search was built**:
- **Fine parts ranked globally, with no tick invariant.** On Teardown at
  {0,1}, 71 of 2,907 audited prunes diverged, and the terminal states
  didn't match (537 stateful against 554 stateless). Tick sizes, which are
  values, decided the order of fine parts across levels.
- **Fine parts ranked per level, with deadlines as terms.** 0 of 2,670
  diverged, and terminal states matched (404 = 404). But the reviewer
  showed it isn't sound in general: two deadlines landing at one level from
  bases at different levels are ordered by a cross-level fact that per-level
  ranks drop.
- **Adopted: the reviewer's (A).** A global rank with the tick invariant
  above. One more harness fault came out first: a forced jump (nothing
  enabled) revisited the loop top with the same number of choices, so a
  choice prefix named two states. The audit's replays then started from the
  wrong one. The state is now checked once per choice, after any forced
  jump. Teardown at {1,0}: 0 of 2,577 audited prunes diverged, and terminal
  states matched (246 = 246). The results across every scenario and both
  bounds are reported with the code.

## 11. The stateless reference: measured, then split (the user's decision)

*Pre-registered before the measurement runs.*

**Why.** The differential test's first leg, the stateless unreduced search at
T = 2, is its whole cost. On Teardown it is 0.62 to 1.95 million schedules per
subtest, 100 to 200 times the stateful search's runs. On every other small
scenario it didn't finish: 16.9h on a c3-standard-22, 10h for
DeletionsAroundTheGrace on an n2-standard-32, one core per subtest
(hack/differential-credential-use-2/). The user chose to keep the check as it
is and make it parallel: measure each scenario's size first, then split the
depth-first search by choice prefix across cores.

### 11.1 The measurement, and how it is extrapolated

For each small scenario of §10.5 at {0,1} and {1,0}, with T = 2 (the
differential test's 18 subtests), `TestModelStatelessSize` (behind
`CREDENTIALUSE_MODEL_SIZE`) reports three things, streamed as it goes:

- **Knuth's estimate of the schedule count** (Knuth, "Estimating the
  efficiency of backtrack programs", 1975). A probe is one schedule with every
  choice drawn uniformly from the options the search would offer there, under
  the same bounds. The product of the option counts along it is an unbiased
  estimate of the number of schedules, which are the leaves of the choice
  tree. The estimate is the mean over N probes, with its relative standard
  error, computed in the log domain. N = 20,000 per subtest, from one logged
  seed.
- **A capped depth-first search**, the serial search itself, stopped at
  300,000 schedules: the count reached, the time, the rate (schedules per
  second on one core), and its position in the tree. Position is the fraction
  of leaves before the current one if every subtree at a choice were the same
  size, Σ_k (c_k/n_k)·∏_{j<k}(1/n_j), and runs/position is a second estimate
  of the total. A subtest that finishes under the cap reports its exact
  count.
- **The rate**, from the capped search.

**How it is read, fixed now:**
- **Calibration first.** The serial search finishes on the six Teardown
  subtests, so their counts are known (0.62 to 1.95 million). Both estimates
  are reported against them, as ratios. Knuth's estimator is unbiased but
  heavy-tailed: with too few probes it usually comes out low. If its Teardown
  ratios fall outside [1/3, 3], the other estimates are reported as
  unreliable, not adjusted.
- **The projected total** for a subtest is Knuth's mean. The DFS-position
  estimate is reported beside it and not mixed in.
- **The projected time** is total/rate on one core, and total/(rate·C) on C
  cores, for C = 22, 64 and 128. The split's load imbalance is unknown before
  §11.2 is built, so the parallel times are lower bounds, labelled as such.
- **A subtest is reported infeasible** if its projected time on 128 cores is
  above 24h. That is reported to the user. Nothing is cut or reshaped here.

The schedule count is the stateless search's leaf count exactly: a probe
draws from the options that `Run` computes, and it computes them the same way
for a probe as for the search.

### 11.2 The split: the depth-first search by choice prefix

`apimodel.ExploreParallel(b, workers, scenario)` runs the stateless search's
schedules across workers. Only the stateless search is split; the stateful
searches are 100 to 200 times smaller, and their visited set orders them.

- **A worker owns a subtree:** a choice prefix and a floor, the depth above
  which it doesn't backtrack. It searches the subtree depth first, exactly
  as `Explore` does: replay the prefix, run to a leaf, then take the deepest
  owned choice with an untried option.
- **Splitting.** After each schedule, if the queue of subtrees is shorter
  than the number of workers, the worker hands off every untried option at
  the shallowest depth it owns that has one, each as a subtree of its own,
  and raises its floor past that depth. The first subtree is the whole tree.
  No schedule runs only to learn the tree's shape.
- **Why it runs exactly the serial search's schedules.** A schedule is a
  leaf of the choice tree, named by its choices, and replaying a prefix
  gives the same options, since a scenario is deterministic (the scheduler
  panics when a replay offers fewer). A hand-off splits a subtree into the
  part the worker keeps (the subtree under its current choice at that depth)
  and the parts it gives away (the subtrees under the untried choices), which
  are disjoint and together the whole. So every leaf is in exactly one
  subtree, and is run once. The stateless search has no memory between
  schedules, so what it reports is a function of the set of leaves: the run
  count, the usage, the terminal states and the violations are the serial
  search's.
- **What differs:** the order of schedules; which ten failures are kept when
  there are more (the differential test turns violations into records, so
  only harness errors are failures); and `MaxRuns`, which stops the split
  search within a worker's run of the cap.
- **Callbacks run concurrently.** The differential test's records take a
  lock. Each schedule builds its own world, model and scheduler, and shares
  nothing with another; a short split search on Teardown runs under CI's
  race detector (`TestModelParallelSearchShares`).

**The tests.**
- `TestExploreParallelIsExplore`, in apimodel: on a scenario with calls, a
  wait, a deadline to jump to, faults and preemptions, the multiset of
  schedules, the run count and the usage equal `Explore`'s with 1, 2, 3 and
  8 workers, at three bounds (562, 228 and 4,200 schedules), under the race
  detector.
- `TestModelParallelStatelessIsSerial`, behind
  `CREDENTIALUSE_MODEL_PARALLEL_PROOF`: on every Teardown order at {0,1} and
  {1,0}, where the serial search finishes, the serial and split searches
  must report the same schedule count, the same terminal abstract states and
  the same violations. It takes hours, because its serial half is the
  serial search (0.62 to 1.95 million schedules per subtest).
- The differential test's stateless leg splits across
  `CREDENTIALUSE_MODEL_DIFF_WORKERS` workers; by default it is serial.

### 11.3 What runs, and the pass rules (the user's decision, pre-registered)

The measurement (hack/differential-credential-use-2/size-487543c/RESULTS.md)
found 8 of the 18 subtests infeasible at T = 2, even on 128 cores. The user
decided (2026-11-12): **the feasible set at T = 2, and a T = 1 reference for
the rest.** In this order, each step only if the one before passes:

1. **The split's proof on Teardown** (`TestModelParallelStatelessIsSerial`):
   on the six Teardown subtests, the serial and split stateless searches run
   side by side. **Pass:** for every subtest, both finish, with equal
   schedule counts, equal usage, equal sets of terminal abstract states,
   equal sets of violations, and no harness failure. Anything else stops the
   work, and the parallel runs don't start.
2. **The full reference at T = 2, split,** on the 10 feasible subtests:
   Teardown ×3, acquire against release and deletions around the grace
   (small), each at {0,1} and {1,0}. The differential test's three searches,
   with the stateless one split (`CREDENTIALUSE_MODEL_DIFF_WORKERS`).
   **Pass:** every search finishes; stateless against stateful and stateful
   against reduced have equal sets of terminal abstract states and of
   violations; every prune is audited, with 0 divergences; no harness
   failure.
3. **The four infeasible scenarios** (recreate, away and back, two
   releasers, two processes, each small or shrunk), **reduced coverage:**
   - **First, their size at T = 1,** measured as §11.1 does (Knuth's mean
     from 20,000 probes, a 300,000-schedule capped search for the rate),
     read by the same rules: calibrated on Teardown at T = 1, whose capped
     searches finish; above 24h on 128 cores is infeasible. **If any is
     infeasible at T = 1, it is reported before anything runs.**
   - **Then the three-way comparison at T = 1,** stateless split. **Pass:**
     as in step 2, at T = 1.
   - **And the stateful against reduced comparison at T = 2**, with no
     stateless leg (`CREDENTIALUSE_MODEL_DIFF_STATELESS=off`). **Pass:** both
     finish; equal sets of terminal abstract states and of violations; every
     prune audited, with 0 divergences; no harness failure.
   - **What reduced coverage leaves unchecked, said in the results:** at
     T = 2 these scenarios' stateful search is checked against a stateless
     reference only through the merge audit, not exhaustively; the stateless
     reference covers them at T = 1, so schedules that need a second jump
     are compared stateful against reduced, not against the stateless
     search.

A failed rule is reported with its witness, as the differential test logs
it. Nothing is rerun to pass.

**It runs only under a plan; CI's has its own job.** TestModelStatefulAgreesWithStateless
used to run every small scenario at T = 2 with a stateless leg by default,
which `-run '^TestModel'` matched: CI's model step started it from 1c3ff46
on, and it can't finish there (run 3 took 1,953 CPU-hours on 96 vCPU). It
was still running when the step hit its 90m timeout, in CI and in run C's
replica of the step (hack/differential-credential-use-2/rulefix-266b29f).
The CI plan alone, beside the step's exhaustive searches, ran past 90m too
(about 100m, at 6b1e67c). Now:
- With CREDENTIALUSE_MODEL_DIFF_PLAN, DIFF_ONLY or DIFF_JUMPS set, it runs
  that plan: the VM measurements of this section, whose record is the
  RESULTS files under hack/differential-credential-use-2/.
- With CREDENTIALUSE_MODEL_DIFF_CI=1, it runs the CI plan (`ciPlan`), at
  T = 2, (0,1) and (1,0): the three Teardown scenarios with the stateless
  leg (the largest is 1,951,942 schedules), and AcquireAgainstRelease
  stateful against reduced only (its stateless leg is 460 to 900 million).
  CI runs it in its own job, `model-differential`, on its own runner, in
  parallel with the other jobs, the `model` job among them (the user's decision). It is the one
  comparison of rule R against no R that CI finishes.
- With none of them, it skips: the `model` job, and a local
  `-run '^TestModel'`, don't start it.
- With another CREDENTIALUSE_MODEL_DIFF_* variable set and no plan, it
  fails: a run whose plan is missing or misspelled must not skip and exit 0
  on a VM.

## 12. Sleep sets under the bounds (the user's decision; spec revision 3, not implemented)

*For away and back and two releasers, whose stateless reference at T = 1 is
1.25 to 3.2 times too large for §11.3's rule. The two-process scenario is out
of scope: it needs 150 to 570 times, and the user ruled out full DPOR.*

*Revision 2 answers the independent review of revision 1
([credential-use-model-reduction-review-12.md](./credential-use-model-reduction-review-12.md)).
That review found revision 1 unsound, with two counterexamples at P = 0, F = 0,
T = 0 (CE1 and CE2). Each fix below is checked against both, and against the
lemma.*

*Revision 3a adds the re-review of revision 3's spec items
([credential-use-model-reduction-review-12c.md](./credential-use-model-reduction-review-12c.md)),
which found the rule unchanged and stage B ready: the recording context as a
stack, three clock reads, the analyzer's five rules, the recorder API, the
CE tests' fixtures, the detector's cost, stage B's bookkeeping, and
corrections to the MSR-TR reading.*

*Revision 3 answers the re-review of revision 2
([credential-use-model-reduction-review-12b.md](./credential-use-model-reduction-review-12b.md)):
sound up to its assumptions as far as a hand search goes, not yet a proof. It
adds R1 to R6 (two of them would have made the factor about 1), the read side
by construction, the proof's outline, and the staged order the user decided,
gated on the measured factor (§12.5).*

### 12.1 Why plain sleep sets are not sound here

Sleep sets (Godefroid) skip a transition t at a state once an earlier sibling
subtree has explored t, until a transition dependent with t runs. Under a
preemption bound, the schedule that would cover a pruned one can cost more.
In Coons, Musuvathi and McKinley's terms (Bounded Partial-Order Reduction,
OOPSLA 2013, Def. 4.3 and 4.4), the preemption bound is neither *stable*
(equivalent sequences can cost different preemptions) nor *extensible* (an
independent transition can change another's cost).

**A state lost by plain sleep sets at P = 0** (the review's D8):
- a has two steps: a1 writes U, then a2 writes V. b has two steps: b1 writes
  W, then b2 reads V.
- In b's subtree, a1 stays asleep, because it is independent of b1 and b2.
  So the state in which b reads V = 0 and a runs afterwards is never reached
  there.
- In a's subtree, putting b between a1 and a2 needs a preemption.

**What the paper proves, and what it doesn't:**
- BPOR is DPOR with conservative backtrack points. Besides the point before
  the most recent dependent transition, it adds one at the most recent
  context switch before that transition (Def. 5.2(2), Algorithm 3).
- It is proven to reach every *local* state reachable within the bound
  (Theorems 1, 4 and 8; Theorem 8 assumes an acyclic state space).
- Sleep sets are applied in every run it reports (§5.4), in a limited form:
  none are added at a conservative backtrack point. "Our proofs explicitly
  cover only the unoptimized algorithms" refers to DPOR's backtracking
  optimisations and the all-reachable-within-the-bound optimisation, not to
  sleep sets. Still, no proof in the paper or the dissertation covers sleep
  sets. So no sleep-set theorem is imported.
- The paper's preemption-bound persistent sets need two conditions that
  revision 1 split apart:
  - the segment run until it blocks, ext(s, t) (Def. 4.5);
  - its companion: independence from the *next transition of the last
    actor, even if that transition is disabled* (Def. 4.6, Lemma 2
    condition 4, §4.3.1).

  Revision 1 dropped the companion, which is CE1.
- **Musuvathi and Qadeer, "Partial-Order Reduction for Context-Bounded State
  Exploration" (MSR-TR-2007-12), read.**
  - Their Figure 1 is the same phenomenon as §12.1's example, not the same
    program (their T1 is disabled rather than still enabled). Sleep sets
    with context bound 0 lose an execution that has context bound 0. They
    "believe that a similar issue would arise even with other partial-order
    reduction algorithms".
  - Their bound is ours. A context switch counts when the previous thread
    is still enabled: CB(α·t) adds 1 iff t ≠ last(α) and last(α) ∈ E(final(α)).
  - Their remedy is a different mechanism, not a sleep-set rule:
    - a stateful search whose states are happens-before graphs (traces);
    - each graph carries the least context bound over its linearizations;
    - Algorithm 1 visits each partial order with bound ≤ c, and every prefix
      of it, exactly once, by caching graphs;
    - Algorithm 2 visits each terminal partial order exactly once.
    - Theorem 2's "state" is a happens-before graph, a trace, not a program
      state: s is visited iff some execution reaches it with CB(s) ≤ c. It
      maps to our terminal global states because a global state is
      reachable within the bound iff one of its traces is, and every
      linearization of a trace ends in the same global state.
  - It needs the same dependence relation as §12.2, plus a happens-before
    graph per state. Deciding a state's bound is NP-complete (Theorem 5);
    they compute it by dynamic programming, incrementally.
  - It is an alternative, not adopted here. The user chose sleep sets, and
    §12.3's rule needs only entries on the replay stack. It is recorded as
    the fallback if §12.3 fails its proof or its gate. As a fallback it
    would need three things the report doesn't have:
    - **§12.2's tick relation.** Their edges are reads and writes per
      variable, with no commuting-write class. Our ticks as plain writes to
      the clock would order every call after every other.
    - **The last visible actor carried through jumps.** Their model has no
      jumps and no quiet steps, so last(α) is always the previous step's
      thread. With ours, the CB(s, t) recursion over the frontier must carry
      the last visible actor through jumps, or CE2's mechanism comes back in
      the bound's computation.
    - **Per-state bounds for P only.** F and T are the same in every
      linearization of a trace.

    It is stateful and keyed on traces, independent of §10's abstract key,
    which would make it a useful cross-check. It shares §12.2's footprints,
    so the footprint work is a prerequisite either way.
- We need more than local states: the differential test compares *global*
  terminal states and violations, so §12.3's lemma is about global states.

### 12.2 Transitions, footprints and dependence

- **A transition** is one scheduler step:
  - an actor's call, with its fault;
  - an actor's resume from a Wait or from start;
  - a quiet resume (rule R off, as in the reference);
  - a jump, chosen or forced.
- **A footprint** is the set of (object, mode) a transition reads and
  writes. Every item below must be recorded, by a hook, a diff or the
  scheduler; the review's D3 is folded in.
- **The recording context (R1).** The same accessors serve the protocol and
  the instrumentation. `Terms()` reads the clock and walks the model, the
  caches and the log; `deadlines()` lists the model; and both run inside
  every tick. Recorded, they would make every call read the clock and every
  key, so no two calls would ever be independent, and the factor would be
  about 1.
  - So recording happens only inside an explicit context that the
    scheduler sets.
  - It is **on** for a transition's body. It is on for a crash's restart,
    attributed to the crashing call, and for a guard's evaluation,
    attributed to the guarded actor at that state.
  - It is **off** for `Key`, `Terms`, `Deadlines`, the term and deadline
    diffs and the write detector.
  - "Record only while an actor is running" would be wrong: the restart and
    the guards run with no running actor, and that is D3 again.
  - This is sound because the instrumentation's effect on the run, the
    ticks, is caught by the term and deadline diff.
  - **The context is a stack** (the third review's Q2). Off scopes run
    inside on scopes: a call's step is on, and its tick calls `pending()`,
    `Deadlines()` and `Terms()`, which are off. Guard evaluation, which is
    on, runs inside the scheduler's option loop. So every scope pushes and
    pops, and the innermost decides. The stack must be empty between steps,
    and an assertion checks it.
  - **It lives on each `Sched`,** reached through the world, never in a
    package variable. `ExploreParallel` runs Scheds concurrently, and a
    global context would race and charge reads to another worker's
    transition.
  - **Guard reads are recorded at two points only:** the option loop's
    evaluation of each actor's Wait, charged to that actor at that state,
    and F1's evaluation of the last actor's guard. `liveActors` evaluates
    guards too; that is off. So no guard read is charged to the previous
    transition.
- **One recorder API, in apimodel:** `Sched.Read(obj)`, `Sched.Write(obj)`
  and `Sched.Tick()`, with one scheme for naming objects (model key, the
  log, a process's cache, verified set, first sights and generation, a
  world field, the clock). The harness's tracked accessors, the CE tests,
  the generated differential's declared read and write sets, and the write
  detector's snapshot components all use it.
- **The model:**
  - each key, read or write;
  - every write also writes **the log**: it appends an event and takes the
    next resourceVersion and, on Create, the next UID;
  - the log is read by every informer's `Pending` and `Next`, and by
    `Snapshot`. `Snapshot` has no hook today and gets one: it reads every
    key and the log position;
  - `List(kind, namespace)` reads every key in that range; `Cache.List`, the
    relist, reads every key;
  - `FinalizeNamespace` gets the guard it lacks.
- **Each process:**
  - its cache, verified set and first sights, read or write, per process;
  - its **generation**: every call of an actor of the process reads it,
    through `Stale`;
  - **a crash** writes the generation, the memory, the caches and every
    actor's unit state in the process. It also *reads*: its restart runs with
    no running actor, reads the clock and relists. That restart is attributed
    to the crashing transition explicitly, not through `Sched.running`.
- **The clock:**
  - every reading is a read: `Clock.Now` from an actor's code, the model's
    own timestamps on Create and Delete, the read monitor and the
    deliveries. **The model gets its own clock function (R6),** recorded in
    the context. **Three actor-body reads that use `Sched.Now` today move to
    it** (the third review's Q1), since each feeds a safety verdict: the
    hold's time (`holds[id] = hold{at: …}`), the read monitor's time
    (`w.onRead(…, w.s.Now(), …)`), and the release's `at` before
    `onRelease`. The analyzer forbids `Sched.Now` anywhere but `Key`,
    `Terms` and setup. `Sched.Now` stays what its doc says: an unrecorded read for
    the state hash;
  - a call's tick is a *tick*. Ticks commute with ticks and conflict with
    reads.
  - **A change of the live terms or of the pending deadlines is found by
    diffing**, not declared: `Terms()` and `pending()` before and after each
    transition, outside the recording context. A transition that changes
    either conflicts with every tick. **The term set is diffed without now
    (R2).** `Terms()` includes now, which every tick moves, so diffed with
    it, every call would conflict with every tick. The tick itself only
    looks at terms whose fine part is above now's.
    This covers `deadlines()`'s direct reads of every process's first sights
    and of Secrets' deletionTimestamps: a delivery, a relist, a crash's reset
    of first sights, and a Secret's Delete all change it.
- **The world's monitors and counters,** each field apart:
  - `nsDeleted`, `lastAllowed`, `deletingRead`, `u5Any`, `releasedAny`, `l6`,
    `h1`;
  - `holds` per holder, `deletionPhase` per actor, each counter per key;
  - `errs`, whose appends are ordered writes.

  They are plain fields today and get explicit hooks. The monitors' peeks
  (`peekCache`, `peekWritten`) are reads of their process's cache and
  verified set.
- **Guards:**
  - the scheduler evaluates a Wait's condition with no running actor, so it
    records the reads itself, per actor and state, by evaluating the
    condition with read-recording on;
  - **a guard must not read the clock.** A guard that calls `Clock.Now` or
    `Sched.Now` panics. That assertion is new, and F2 rests on it;
  - **a guard writes nothing** (§5, C-park), not even its actor's own
    variables. This revision allowed own-variable writes, as the late
    deletions' `dt` capture, if they were idempotent (R5). Run 3 showed
    that idempotence isn't enough: rule R changes whether such a guard runs
    at all on a given state, so the late deletions' capture made the
    reduced search lose terminal states. The capture now runs after the
    Wait, and the scheduler checks every guard. F1's extra evaluations are
    then harmless, and the write detector (§12.4) has no guard writes to
    allow.
- **Shared state lives only in the world and process structs (R5, R6).** A
  variable shared between actors through a closure would be invisible to F1,
  to the write detector and to the footprints. Today the harness has none
  (the scenarios' captured names, like recreate's first UID, are immutable
  after setup). §12.4's analyzer forbids new ones.
- **Dependence:** t and u are dependent if
  - they are the same actor's;
  - either is a jump;
  - their footprints conflict: the same object with at least one write, a
    tick against a clock read, or a tick against a term or deadline change;
  - or one writes what the other's guard reads.

### 12.3 The rule

- **A firm free point** is a state where the last actor is unset, or done,
  or blocked at a Wait *by its guard only*, its notBefore already passed.
  Every option there costs no preemption, and neither a jump nor a quiet
  resume can change that (F2).
- **a's segment from a state s** is ext(s, a) as in the paper: a's steps
  from s until a is no longer enabled, with whatever faults the schedule
  chooses on its calls. A quiet resume belongs to its actor's segment. One
  that ends at a Call continues through it. A jump ends every segment.
- **Entries.**
  - At a firm free point s, once a's subtree from s has been searched, a gets
    a *sleep entry* in each later sibling's subtree.
  - The entry carries the union footprint, reads and writes, of every
    *uninterrupted* variant of a's segment searched in that subtree (R3).
    Those are a's runs from s with no other actor's step, no quiet resume and
    no jump in between, ending blocked or done, each with its faults. Runs
    interrupted by a preemption or a jump are not variants. Counting them
    would leave no multi-step actor with an entry at P ≥ 1 or T ≥ 1.
  - **The union includes the reads of A's final blocking guard (R4):** the
    Wait at which each variant blocks. That guard belongs to a's next
    transition, but if π wrote what it reads, a at s' would run past where it
    blocked at s. Adding it is conservative, and it is the simplest of the
    review's two fixes.
  - **No entry is made** for a daemon, nor for an actor with an
    uninterrupted run from s that never blocks, such as an always-ready loop
    (D7, as R3 restates it).
- **Removal.** Along a later subtree, an entry is removed:
  - by every transition *of another actor* dependent with its union
    footprint (a jump removes every entry). a's own steps, in the deferred
    run below, don't remove a's entry (R5);
  - **(F1)** at every state of the branch, s' included, if the entry's writes
    meet the *current last actor's guard reads*. The scheduler evaluates that
    guard with read-recording even when the last actor's next transition is
    never taken. Only the last actor's guard is needed: the preemption cost
    reads only its enabledness, and the other actors' guards are covered by
    their own transitions.
- **Application, deferred (F3).** At a firm free point s' with a's entry
  present:
  - a's option is *still offered and taken*, and nothing is filtered, jumps
    included (D5);
  - if a then runs uninterrupted until it blocks or ends, with no other
    actor's step, no quiet resume and no jump in between, the run ends there
    as pruned. That's neither terminal nor a deadlock, and no forced jump
    follows. **There the run asserts that the deferred run's realized
    footprint lies within the entry's union (R5).** It is cheap, and it
    catches non-deterministic footprints;
  - if anything else comes first, the entry is dropped, and the search goes
    on as usual.

  So no state ever has all its options asleep. Every interrupted variant of
  a's segment is explored, and what is pruned is the continuation after a
  complete, uninterrupted A.
- **ExploreParallel (D6).**
  - A subtree handed off carries only the entries already on its path when
    it is handed off.
  - So the split reduced search explores a superset of the serial reduced
    one. For it, terminal states and violations are compared, not schedule
    counts.

**The lemma, revision 2.**

*Setting:*
- s is a firm free point where a's subtree was searched.
- π is a path from s to a firm free point s' that contains no jump. Every
  transition of π is independent of A's union footprint.
- By F1, A's writes miss the last actor's guard reads at every state of π,
  s' included.
- At s', a runs its complete segment A uninterrupted, then ρ follows.

*Claim:* A · π · ρ is a schedule of the unreduced search from s, explored in
a's subtree. It uses the same faults and jumps, costs no more preemptions
than π · A · ρ, and ends in the same global state, monitors included.

*Proof sketch* (the review's, checked here step by step):
1. **A from s' is a variant of a's segment from s.** By induction over π: π
   writes nothing that A reads, guards included, *A's final blocking guard
   too* (R4, which revision 2 lacked; without it, a could run past where it
   blocked at s).
   - A's ticks commute with π's.
   - A's term or deadline changes conflict with π's ticks, so if π made a
     call, the entry would be gone.
   - Its timed waits behave the same, because a tick never reaches a
     pending deadline (§3.1).
2. **π's costs are unchanged in A · π:**
   - **The first step is free:** a is not enabled after A.
   - **Each later step:** the last actor is the same, and its enabledness
     is unchanged, by F1 for its guard. For time: π reads no clock, or it
     would conflict with A's ticks. π's timed waits are ready, or not, as
     before: A's ticks reach no pending deadline.
   - **No forced jump appears:** π's next step is always enabled.
3. **After both orders the global states are equal,** the clock included
   (ticks commute), except the last actor: a after π · A, and L, π's last
   visible actor, after A · π.
4. **ρ costs no more in A · π · ρ:**
   - **L stays disabled:** it is unset, done, or blocked by its guard alone
     (s' is firm). ρ's invisible prefix can't wake it: a jump only moves the
     clock, which guards don't read, and a quiet resume writes only its
     actor's variables.
   - **So ρ's first visible step is free in A · π · ρ.** In π · A · ρ it is
     free, or costs one if a jump woke a.
   - **From then on the last actor coincides.** So cost(A · π · ρ) ≤
     cost(π · A · ρ), and the faults and jumps are the same.
5. **The variants F3 doesn't prune are explored.** The pruned set is
   exactly π · A · ρ for complete, uninterrupted A, and every one has an
   explored cover. By induction on the DFS order, a's subtree comes first.

*Checked against the counterexamples:*
- **CE1** (c's guard reads `started`, which a writes; the state is
  R = (1, 0)). After c0, c is the last actor and is blocked by that guard.
  F1 sees A's write to `started`, removes a's entry, and the branch
  c c0 a a1 b b1 is explored, reaching R = (1, 0). F2 alone wouldn't catch
  it: that point is firm.
- **CE2** (L time-blocked at T1 as the last actor; the state is Q = "L").
  After l1, L is blocked by its notBefore, so the point isn't firm. Nothing
  is applied there, and σ is explored. F1 alone wouldn't catch it: L's guard
  reads nothing.
- **§12.1's lost-state example:** a's segment is a1 a2. Its union writes U
  and V, and b2 reads V, so the entry is removed at b2.

*Assumptions the proof rests on, each checked in §12.4:*
- guards don't read the clock;
- the footprints are complete;
- jump options at s' are computed unfiltered;
- the run's tick invariant holds (§3.1).

### 12.4 Checks

The re-review's section 3: a write detector can't see a missing read. The
read side is closed by construction, and the audit is the backstop.

1. **The read side, by construction.**
   - Every shared field is behind a *tracked accessor type* that records
     its reads and writes in the recording context of §12.2. That covers
     the world's monitors and counters, each process's memory and caches,
     and the model.
   - A small `go/analysis` check enforces five rules over the model
     packages (the third review's Q3), in CI with the model's tests:
     1. **No direct access, and no aliases.** Tracked fields are reached
        only through their accessors, and accessors return values or
        immutable copies, never an inner map, slice or pointer. A local that
        stores a tracked container is flagged. Today's
        `holds := w.holds[spec.name]`, kept for a holder's whole life, is
        why.
     2. **No package-level state written during a run.** `epochSeq`, the
        package-global epoch counter, becomes a tracked per-world counter.
        As it stands, two replays of one schedule get different epoch names,
        so the read audit's concrete comparison would fail on every pair.
     3. **A hook with a mode in every method of a tracked type.** A
        single-object method calls the recorder with read or write on entry.
        `verified`'s and `firstSight`'s methods call `onAccess` today, but
        without a mode. **A multi-object method records per object, inside
        the method,** with each object's own mode, because one mode on entry
        can't describe it:
        - `Model.Create` reads the namespace's key and the UID counter, and
          writes its key and the log;
        - `Cache.List` reads every model key and the log position, and
          writes the cache;
        - `Cache.Next` reads the log and writes the cache;
        - `Cache.Pending` reads the log and the cache's position.

        The analyzer can't check that such a method names the right objects.
        Stage A adds one deterministic unit test per `Model` and `Cache`
        method, asserting that the recorded footprint equals a hand-written
        expected set.
     4. **No `reflect`, `unsafe`, or `fmt` verbs on tracked types,** except
        in the write detector and the state encoder.
     5. **No closure-shared state.** A variable captured by more than one
        actor's code, including through helpers (specs passed to `w.holder`,
        guard closures built in scenario code), is flagged unless it is
        never written after `s.Run` begins.

     6. **The in-place accessors are on the instrumentation allowlist.**
        `Model.Each`, `EachIn` and `EachEventAfter`, and `Cache.Each` and
        `Seq` (81f15f9) hand out inner pointers and take no hook. Like
        `Sched.Now`, they may be called only from `Key`, `Terms`,
        `Deadlines` and the write detector, and the analyzer forbids them
        everywhere else. They are not exempt wholesale: that would let
        actor code read the model unrecorded.

     With these, the read side is closed by construction within the model
     packages. What remains is that each accessor names the right object,
     which the audit checks.
2. **A deterministic write detector.** It runs on every transition in the
   unit tests, the generated differential and the Teardown factor run. On
   the large differentials it runs on a seeded sample of schedules (1 in
   100, logged), because it costs two deep snapshots per transition, on top
   of a schedule's 270 KB of allocation. **The sample is accepted on one
   condition:** the full-detector runs (the unit tests, the generated
   differential and the Teardown factor run) must reach every tracked
   accessor method and every object kind. Those runs log a per-method count
   of detector-checked transitions, and fail if any method or kind has
   zero. Each check:
   - before and after each transition, outside the recording context, a
     deep snapshot of the model (objects, log, resourceVersion and UID
     counters), every process's memory and caches, every `apimodel.Proc`
     (`gen`, `crashes`; R6), the world's fields, and the scheduler's actor
     fields;
   - every object that changed must be in the transition's recorded write
     set. A change outside it fails the run.
3. **CE1, CE2 and §12.1's example as exhaustive unit tests** in
   sched_test.go, written with the recorder API's declared read and write
   sets. Stage A records their unreduced terminal sets as fixtures, and
   checks that the unreduced search reproduces them. Stage B adds the
   reduced search, whose terminal sets must equal the fixtures.
4. **A generated differential** (the re-review's item 5):
   - thousands of tiny random scenarios, with at most 4 actors and about 4
     steps each;
   - built from the scheduler's primitives: calls with declared read and
     write sets, guards on counters, timed waits and thresholds, quiet
     starts, faults, crashes and daemons;
   - each searched both ways, exhaustively, at P ∈ {0, 1} and T ∈ {0, 1},
     with equal terminal sets required.

   It would have found CE1 and CE2 mechanically. It is the rule's evidence,
   apart from the footprints.
5. **The read audit, the backstop:**
   - it is stratified by *pair*: reader kind × writer kind × same process
     or not. The kinds are crash, restart, delivery, Create or Delete,
     timed park, guard-only and plain call;
   - both orders of each sampled pair, judged independent, run to a
     terminal state with the same continuation (by label, with
     `ReplayLabels`). The terminal concrete states must be equal. A read
     whose value goes only into a Go local is invisible right after the
     pair;
   - a stratum gets n ≥ ln(1/δ)/p samples: about 3,000 for δ = 0.05 and
     p = 10⁻³. Each stratum's n is reported, with the p it bounds;
   - it runs exhaustively, every adjacent independent pair of every
     schedule, on the CE tests and on the guards-and-timers scenario below.
6. **The soundness differential,** reduced against unreduced. Identical
   terminal states and violations are required, with 0 detector failures and
   0 audit mismatches:
   - the 10 feasible subtests at T = 2, against step 2's saved sets;
   - recreate at T = 1, against step 2's saved set;
   - **a guards-and-timers scenario**, new and small enough to search
     unreduced at T = 2. It is built from the harness's patterns: the
     holders' `before` guards on `started` and `batchesStarted`, and a
     cacheless releaser's timed requeue as the last actor. It is sized
     before it's used;
   - the four mutants, each against an unreduced run of the same mutant.

   A failure stops the work.
7. **The proof,** the re-review's items 1 to 4, written out in this spec:
   - a precise model of a step;
   - a diamond lemma for each pair of transition kinds, including the tick
     lemma;
   - the swap lemma by induction on |π|, with the quiet-A case and R4;
   - the search theorem as an invariant of the DFS with entries, including
     inherited entries and any subset of them, as the parallel search has.

### 12.5 The order, the gate, and the cost (the user's decision)

The user decided to proceed in stages, gated on the measured factor, so that
no proof effort is spent if the factor fails.

1. **Before stage A:** the re-review's acceptance of this revision.
   MSR-TR-2007-12 is read (§12.1).
2. **Stage A:**
   - the footprints of §12.2, with the recording context (R1), the term diff
     without now (R2) and the model's own clock (R6);
   - the tracked accessor types and the analyzer (§12.4 item 1);
   - the write detector (item 2);
   - the recorder API, the context stack on each `Sched`, the model's own
     clock with the three call sites moved, the per-world epoch counter;
   - CE1, CE2 and the lost-state example as unit tests, with their
     unreduced terminal sets as fixtures (item 3).

   **The gate's rule, pre-registered here in stage A's first commit,
   before any factor is measured** (§12.6).
3. **Stage B:** the rule of §12.3 with R3 to R5, in `Explore` and
   `ExploreParallel`, with these points of bookkeeping:
   - a's options at s are contiguous (its fault variants), so "a's subtree
     is searched" is the moment the DFS backtracks past a's last option at
     that depth;
   - the union is accumulated per depth from every run whose first steps
     from s are a's uninterrupted complete segment. Its slot is per
     (depth, actor), and it resets when the DFS backtracks above that depth,
     so an entry carries the union of the current state's subtree only;
   - in `ExploreParallel`, a worker makes an entry for a at depth d only if
     it searched all of a's subtree there itself. If any of a's options, or
     any choice inside A's runs, was handed off to another worker, it makes
     none. Otherwise a union that is missing the handed-off variants could
     stop a correct run on the realized ⊆ union assertion. Fewer entries
     are always sound;
   - a deferred prune returns a status of its own, which `Explore` and
     `ExploreParallel` count as neither a failure nor a terminal state;
   - because F3 filters nothing, the options at every state, and so the
     choice indices, are the same with and without the rule. Replay depends
     on that, so it is stated and tested: a replay of any reduced schedule's
     choices without the rule must offer the same options at every step.
4. **Stage C:** the factor, measured on the six Teardown subtests at T = 2,
   reduced run counts against the known 616,721 to 1,951,942, and terminal
   sets against step 2's saved sets.
5. **The gate.** If the factor clearly can't reach what the two scenarios
   need, by the pre-registered rule, the work stops and is reported to the
   user before anything below.
6. **Only past the gate:**
   - the proof, written out (§12.4 item 7);
   - the generated differential (item 4);
   - the read audit (item 5);
   - the soundness differential (item 6);
   - then away and back and two releasers exhaustively at T = 1.

### 12.6 The gate's rule (pre-registered with stage A's first commit)

**What each target needs.** A target is one subtest of away and back or two
releasers (small) at {0,1} or {1,0}, T = 1. Its need is the factor that
brings its unreduced cost under §11.3's rule (24h on 128 cores, 3,072
core-hours), from the T = 1 measurement (proof-749ccb4/RESULTS.md):

| target | unreduced core-hours | need |
|---|---|---|
| away and back {0,1} | 9,700 | 3.16 |
| away and back {1,0} | 3,820 | 1.24 |
| two releasers {0,1} | 3,800 | 1.24 |
| two releasers {1,0} | 7,880 | 2.57 |

**The overhead correction.** The reduced search pays for its footprints,
F1's extra guard evaluations and its entries, so a reduced schedule costs
more than an unreduced one. Stage C measures that ratio, c ≥ 1, on
Teardown: reduced CPU per schedule over unreduced CPU per schedule, on the
same machine and layout. Every need is multiplied by c.

**The two measurements:**
1. **Teardown's whole-tree factors.** f_i is the unreduced schedule count
   over the reduced one (deferred prunes counted as schedules, since they
   run a partial schedule), on the six Teardown subtests at T = 2. They are
   exact, because both searches finish. F_max is the largest.
2. **The targets' subtree factors.** For each target, 20 seeded random
   subtrees, chosen as follows:
   - draw a uniform random schedule (the seed is logged);
   - take its shortest prefix whose unreduced subtree finishes within
     200,000 schedules;
   - search that subtree both ways. The reduced search's entries come only
     from inside the subtree;
   - f_j is the subtree's unreduced count over its reduced count.

   The estimate is the geometric mean of the 20 f_j. U is its one-sided 95%
   upper confidence bound: exp(mean + t(0.95, 19) · sd / √20), over log f_j.
   - This estimate is biased low: an entry made outside a subtree, which
     the whole search would have, is missing inside it. That is why it is
     paired with Teardown's whole-tree factors and not used alone.

**The rule.** For each target:
- **clearly can't reach** its need if *both* U < c · need *and* F_max <
  c · need. The gate fails for that target;
- otherwise the gate passes for it.

If the gate fails for all four targets, the work stops and is reported to
the user before the proof, the generated differential, the read audit, the
soundness differential or any T = 1 run. If it fails for some, the report
says which, and the user decides whether to go on for the rest. If it passes
for all four, the work goes on as §12.5 orders.

**What the gate does not decide.** It is about cost only. The factor is
measured with an unproven rule, so passing it says nothing about soundness,
which only the steps after it establish. A target that passes still runs
only after the soundness differential, and its run is re-sized from the
measured factor first.

**Cost:**

| stage | work | days |
|---|---|---|
| A | footprints with R1, R2 and R6; the recorder API and the context stack; the tracked accessors and the analyzer's five rules, which refactor the harness's world and process fields and the epoch counter; the write detector; the CE tests with fixtures | 3.5 to 4 |
| B | the rule with F1 to F3 and R3 to R5; entries on the replay stack; the parallel hand-off | 1.5 |
| C | the factor on Teardown | 0.25, plus about 2 to 4h of VM |
| | the write detector's VM cost: two deep snapshots per transition, on every transition of the Teardown factor run (about 2 to 3 times that run's time) and on 1 in 100 schedules elsewhere | in the VM times |
| | **to the gate** | **about 5.5** |
| past the gate | the proof, written out | 1.5 to 2 |
| | the generated differential | 1.5 |
| | the stratified read audit | 1 |
| | the soundness differential and the T = 1 runs (VM time scales as the unreduced runs divided by the factor) | 0.5, plus VM |
| | re-review cycles | 1 |
| | **past the gate** | **about 5.5 to 6** |
| | **total** | **about 11 to 11.5** |

Every VM run here also pays the checker's allocation cost: about 450 KB per
schedule, mostly the model's deep copies in instrumentation paths. In step 2
that kept a 96-vCPU machine at half its CPU until the GC was set off. It's a
separate follow-up, and fixing it first would cut the VM time of every stage.

**Risks, stated before the code:**
- F1, F2 and F3 each give up reduction:
  - F1 drops an entry whenever the last actor's guard reads what it writes;
  - F2 excludes the free points where the last actor waits on a timer,
    which is common, since releasers wait on requeues;
  - F3 runs A itself before pruning.

  The factor may stay below what the two scenarios need. That is what the
  gate is for.
- With the footprints complete by construction, soundness rests on the rule
  and on the proof. The generated differential and the proof are both after
  the gate. So the factor measured at stage C is measured with a rule that
  isn't yet proven. The factor counts, but nothing reduced is used as
  evidence before them.
