---
type: Architecture
title: provider-runtime — a lowering-only signal for downstreams that slow down quietly
description: Design, not built, for a per-key limit that can only lower the concurrency of calls to an endpoint whose latency rises without a 429, Retry-After or other rate-limit signal, recovering when the endpoint heals, and never raising anything the capacity model or the rate-limit input allows.
resource: github.com/krateo-platformops/provider-runtime
tags: [design, rate-limiting, saturation, latency, aimd]
timestamp: 2026-12-01T00:00:00Z
---

# A lowering-only signal for downstreams that slow down quietly

**Status:** design of record, not built; parked until the reopen condition in
§9. It answers
[issue #50](https://github.com/krateo-platformops/provider-runtime/issues/50);
the maintainer approved the design work on 2026-12-01 and decided the same day
to wait (§9, question 1). Code references are
provider-runtime at `177ae2d` (main), and use the signature
`Sink.Observe(ctx, Signal)` that issue #63 introduces (v1.26.0), although main
still has `Observe(Signal)` (`pkg/ratelimit/signal.go:116`).

**What the issue's text assumes, and what is true.** Issue #50 was written
against the per-reconcile cost model. That design was stopped on 2026-11-13 and
never merged ([design-saturation-cost-model](./design-saturation-cost-model.md),
status line; `docs/log.md`, v1.19.0). What shipped instead is the capacity
model of v1.20.0 ([design-capacity-model](./design-capacity-model.md)), opt-in.
The problem the issue names applies to the capacity model in the same way
(§1), and this note is written against it.

## 0. What is shipped, and what this builds on

| Mechanism | On main? | Where |
|---|---|---|
| Per-key gate: `Acquire` / `AcquireAll`, a capacity per key, a hold per key | yes (v1.9.0, v1.10.0) | `pkg/ratelimit/governor.go:538-618`, `keyState` at `:169` |
| Per-key signals: `Observe` lowers a key (Throttled: capacity 1 and a hold; Advisory: capacity halves) | yes | `governor.go:632-683`, `signal.go:67-111` |
| Recovery: +1 per `RecoveryInterval` (30s) once the key is clean | yes | `governor.go:503-524` |
| `MaxHold` caps a server's deadline (default 1h) | yes (v1.9.0) | `governor.go:23-27`, `:146-156`, `:655-660` |
| `httpsignal`: a `RoundTripper` that reports signals from response headers | yes | `pkg/ratelimit/httpsignal/httpsignal.go:136-157` |
| The reconciler gates `Connect` and each `ExternalClient` call and installs the Governor as the sink | yes | `pkg/reconciler/ratelimit.go:72-148`, `reconciler.go:1014`, gate sites `:1180`, `:1226`, `:1404`, `:1527`, `:1731` |
| Local capacity: one slot per reconcile, taken before the pop | yes (v1.12.0) | `governor.go:396-480` |
| Share per controller (`G = max(1, floor(local ÷ queues))`), owed then lent, round-robin | yes (v1.20.0) | `governor.go:432-480` |
| The CPU pressure step: halves, once per 10s window; may only lower | yes (v1.19.0) | `saturation.go:487-520` |
| The capacity model: `M`, `wanted = N × r`, six rules; `local = min(P, floor(M))` | yes, **opt-in** (v1.20.0) | `capacitymodel.go:89-144`, `saturation.go:392-419` |
| The per-reconcile cost model | **no**: stopped 2026-11-13 | `design-saturation-cost-model.md`, status line |
| A latency or in-flight-time measure of gated calls | **no** | nothing times `Acquire` to its release |
| `Observe(ctx, Signal)` | **no**, in review (#63) | `signal.go:116` still `Observe(Signal)` |

Two facts matter for everything below.

- **The governor sits around every keyed external call already.** `gate`
  returns a `release` that the reconciler calls the moment `Connect` or an
  `ExternalClient` method returns (`reconciler.go:1180-1189`). The time between
  `AcquireAll` returning and `release` is the call's latency as the runtime
  sees it, and today it is thrown away.
- **Gating is per key, and only for providers that implement `RateLimitKeyer`
  or `RateLimitKeysProvider`.** With no keyer the call is ungated
  (`pkg/reconciler/ratelimit.go:157-159`); only the local capacity applies. A downstream
  without a key is therefore invisible to a per-key mechanism (§9, question 3).

## 1. The problem, with the shipped model's formula

The capacity model (`design-capacity-model.md` §3; `capacitymodel.go:99-144`)
picks the concurrency at which CPU use reaches `target`:

`r = (target − B) ÷ (U − B)`, `wanted = N × r`

`N` is the reconciles in flight, `U` the CPU used, `B` the background. `U − B`
is the CPU the reconciles use, so `wanted` is `N` scaled by how far they are
from the target. The design says so itself: *"A reconcile that waits on a slow
external API uses little CPU, so the law allows more of them. That is correct
for the container's CPU and wrong for the API"* (§3, "What it does not see").
Per-key capacity answers it only for an API that sends signals.

**A worked case.** 1 CPU, `CPUTarget` 0.9, `B` = 0.05, ceiling 32. Each call
costs 20ms of CPU and a 400ms wait, so its latency is 0.42s. The downstream is
healthy and takes anything we send.

- Knee: `(0.9 − 0.05) ÷ (0.02 ÷ 0.42)` = 17.85. `M` settles at 17.85, `local`
  17, throughput 17 ÷ 0.42 = 40.5/s, `U` = 0.05 + 40.5 × 0.02 = 0.86. This is
  the model working as designed.

Now the downstream degrades: it serves 16 requests a second at most (a database
or a rate-limited-in-practice service), and answers no 429. Latency becomes
`max(0.42, N ÷ 16)` seconds.

- At `N` = 17: latency 1.06s, throughput 16/s, `U` = 0.05 + 16 × 0.02 = 0.37.
  `r` = 0.85 ÷ 0.32 = 2.66, `wanted` = 17 × 2.66 = 45.
- Rule 2 holds (the slots are in use, with a backlog), rule 3 holds (`r` is far
  from 1), rule 4 holds (`U` under target). Rule 5 caps the rise at `2 × M`
  and rule 6 at the ceiling: **`M` goes to 32.**
- At `N` = 32: latency 2.0s, throughput still 16/s, `U` unchanged at 0.37, so
  `wanted` = 32 × 2.66 = 85 and `M` stays at the ceiling.

The model nearly doubled the load on the slow endpoint (17 to 32 in flight),
gained no throughput (16/s before and after), and doubled every call's latency
(1.06s to 2.0s), which is where timeouts and retries come from. The more the
downstream slows, the more CPU per slot-second falls, and the higher `wanted`
goes. The step cannot help either: CPU pressure is low.

The same holds with the capacity model off. Local capacity is then the step
alone, at 1 and rising by one per 2s up to the ceiling (`saturation.go:487-520`),
so a quiet downstream gets the ceiling after a minute.

## 2. Candidate signals

All four are measured per key, from the calls the gate already wraps unless
noted.

| Signal | Measures | How it is supplied | False positives | Cost |
|---|---|---|---|---|
| **Call latency against a baseline** | Time from `AcquireAll` to `release`, per key; the window's median against a baseline | The Governor stamps the time in `AcquireAll` and reads it in `release`. No provider change. Alternative, for HTTP providers: `httpsignal.Transport` times each round trip, which excludes provider CPU, and reports it through a new field on `Signal` (see below) | One slow object (a large repository) skews a mean but not a median. Mixed call kinds: `Create` is slower than `Observe`, and a burst of creates looks slow. A cold cache or a first call after idle. A call that is slow by nature on every request (§4.1) | Two clock reads and one append per call; one evaluation per key per interval |
| **Success or error rate** | Errors over calls in the window | The reconciler knows the outcome at the gate site; `release` would take it | An error is often the object's (a 404, a validation 4xx), not the endpoint's. Rate has a delay: a failing endpoint often fails fast, which makes calls look quick | Same as latency, plus a classification the provider must supply: which errors count |
| **Timeouts** | Calls that ended with a deadline or a network timeout (`context.DeadlineExceeded`, `net.Error.Timeout()`) | Same: an outcome at `release`, or a `Signal` from `httpsignal` | Few: a timeout is nearly always the endpoint's or the path's. The reconciler's own context cancelled at shutdown is not one | Low; rare and strong. It is a latency sample equal to the timeout, censored: the true latency is longer |
| **In-flight time** | The key's in-flight count over time (a Little's-law view: `N = X × latency`) | The key's `inFlight` is already kept (`governor.go:170`). Integrate it as the Governor already does for the local slots (`advanceSlotTimeLocked`, `:422`) | It says how much of the capacity is used, not how slow the calls are. Alone it cannot tell a slow endpoint from a busy controller | Nearly free |

**Which to use.** Latency is the signal that exists in every case where the
issue's problem arises, needs nothing from the provider, and carries the
strongest evidence. Timeouts are its limit case and count as a latency sample.
In-flight time is not a signal of slowness, but it is the guard that stops
lowering when concurrency isn't what makes calls slow (§3.1, "App-limited").
Error rate is left out of the first version: it needs the provider's help
(which errors are the endpoint's), is the weakest in false positives, and the
per-key advisory path of `Signal` already covers a server that says it is
failing.

**A shared type.** `Signal` is duplicated in unstructured-runtime
(`signal.go:6-9`) and must stay identical. A latency field on it would be a
change there too. The first version doesn't need it: the Governor times calls
itself. A `httpsignal` round-trip time is a refinement for later, with the same
control law on a better measure (§9, question 2).

## 3. Candidate control laws

Every candidate is held to two rules, from the issue and from the shipped
design's own wording ("the step may only lower", `design-capacity-model.md` §4):

1. **It can only lower.** The limit it contributes is a cap `D_k` per key, in
   `[floor, ceiling]`, and is *combined by `min`* with every other limit. It is
   never an input to a `max`, a sum, or a raise of anything else (§5).
2. **It recovers on its own.** When the downstream heals, `D_k` returns to the
   ceiling without help from the model.

### 3.1 The laws

**AIMD, lowering side only.** Multiplicative decrease when a window is bad,
additive increase when it is good. Chiu and Jain showed that additive
increase with multiplicative decrease converges to a fair and efficient
operating point ([Chiu and Jain, 1989](https://www.cse.wustl.edu/~jain/papers/ftp/cong_av.pdf));
Jacobson put it in TCP ([Congestion Avoidance and Control, SIGCOMM 1988](https://ee.lbl.gov/papers/congavoid.pdf)).
Here "bad" must be a latency test. The rate-limit input already uses the
same shape: halve on an advisory signal, +1 per `RecoveryInterval`
(`governor.go:503-509`, `:665`). *Restricted:* `D_k` is lowered by a factor and
raised by 1, and never above the ceiling. *Recovers:* +1 per interval of good
windows. *Weakness:* a threshold ("bad") is needed, and AIMD alone has no view of
how much to cut: it cuts by half whether the latency is 1.1x or 10x the baseline.

**Gradient, as in Netflix concurrency-limits' `Gradient2Limit`.** From the
source ([Gradient2Limit.java](https://github.com/Netflix/concurrency-limits/blob/master/concurrency-limits-core/src/main/java/com/netflix/concurrency/limits/limit/Gradient2Limit.java), read on 2026-12-01):

- `gradient = max(0.5, min(1.0, tolerance × longRtt ÷ shortRtt))`, with
  `rttTolerance` 1.5 by default;
- `newLimit = limit × gradient + queueSize`, smoothed: `limit × 0.8 + newLimit × 0.2`;
- `longRtt` is an exponential average over 600 samples, and is cut by 5% when
  `longRtt ÷ shortRtt > 2`, so the baseline comes back down after a bad period;
- the limit is left alone when `inflight < limit ÷ 2` ("Don't grow the limit if
  we are app limited").

*Restricted:* drop the `+ queueSize` growth term and apply only `limit ×
min(1, gradient)`, so the limit can never rise; recovery is separate (below).
The ratio and the clamp at 0.5 (a fall of at most half per evaluation, "to
avoid aggressive load-shedding due to outliers", in the source's own comment)
are taken as they are. *Recovers:* the gradient is 1 as soon as latency is
within the tolerance of the baseline, and then +1 per interval raises `D_k`.
*Weakness:* with a baseline that follows the latest samples, a downstream that
stays slow becomes the baseline, and the limit stops falling. In Gradient2 that
is a feature (it adapts); here it means the lowering has an end (§4.1).

**Vegas-like queueing estimation.** TCP Vegas estimates the data queued in the
network as `window × (1 − baseRTT ÷ RTT)` and keeps it between two bounds
([Brakmo, O'Malley and Peterson, SIGCOMM 1994](https://doi.org/10.1145/190314.190317)).
Netflix's `VegasLimit` uses the same estimate, `ceil(limit × (1 − rtt_noload ÷
rtt))`, and moves the limit by alpha when it is below `alpha` and by beta above
`beta`, with `alpha` 3 × log10(limit) and `beta` 6 × log10(limit) by default
([VegasLimit.java](https://github.com/Netflix/concurrency-limits/blob/master/concurrency-limits-core/src/main/java/com/netflix/concurrency/limits/limit/VegasLimit.java)).
The baseline there is the lowest RTT ever seen. *Restricted:* use only the
decrease branch (queue estimate above `beta`: lower by the estimated queue, or
by 1). *Recovers:* by +1 when the estimate is under `alpha`. *Weakness:* the
absolute minimum RTT is an unforgiving baseline when the endpoint's normal
latency moves; it needs ageing out, which brings the window of §3.2 back. It
has the clearest meaning of the four: the queue estimate is "how many of my
in-flight calls are waiting at the endpoint".

**Envoy's adaptive concurrency filter.** A gradient controller with a periodic
`minRTT` measurement ([Envoy docs](https://www.envoyproxy.io/docs/envoy/latest/configuration/http/http_filters/adaptive_concurrency_filter),
read on 2026-12-01): `gradient = (minRTT + B) ÷ sampleRTT`, `B = minRTT ×
buffer_pct`, `limit_new = gradient × limit_old + headroom`, headroom pinned to
`sqrt(limit)`. The `minRTT` is re-measured by pinning the limit to a small
value (3 by default) for a window, with jitter so the hosts don't all do it
together. *Restricted:* the same as Gradient2, without the headroom. *Not
used for the minRTT:* pinning the limit to 3 on a schedule costs a healthy
endpoint throughput, and the issue's bar is that a healthy one costs nothing.
Envoy accepts it ("a noticeable increase in request 503s during the minRTT
measurement window", same page) because a proxy can retry elsewhere; a
controller cannot. The minRTT comes instead from a window of passive samples
(§3.2).

### 3.2 What this design takes: gradient decrease, additive recovery, a windowed baseline

**Per key `k`, every `DownstreamInterval` (10s, the model's `ModelInterval`):**

- `short` = the **median** latency of the calls that completed in the interval.
  Median, not mean: one slow object does not move it.
- `base` = the lowest interval median over the last `DownstreamBaselineWindow`
  (10 minutes). It is the same shape as the capacity model's background `B`, the
  lowest idle `U` over `backgroundWindow` (`capacitymodel.go:50-52`, `:349-361`),
  and ages out in the same way.
- Nothing is judged without evidence: `minSamples` (20, the model's
  `minCompletions`, `capacitymodel.go:29`) completions in the interval, and a
  baseline that has at least `DownstreamBaselineWindow ÷ 4` of history.
- `g = clamp(tolerance × base ÷ short, 0.5, 1)`, `tolerance` 1.5 (Gradient2's
  default).
- **App-limited guard:** if the key's mean in-flight over the interval is under
  half of `D_k`, nothing changes. Lowering the limit cannot make calls faster
  when the limit isn't what holds them back. (The same guard as Gradient2's
  `inflight < limit ÷ 2`, and the rule 2 of the capacity model for a rise.)
- **Two bad intervals in a row** before the first cut: one interval above
  tolerance is a cold cache or a hiccup, two are a trend.
- A bad interval: `D_k = max(floor, floor(D_k × g))`.
- A good interval (`g = 1`) with the key not held: `D_k` rises by 1 once per
  `RecoveryInterval`, up to the ceiling, the rule of `maybeRaiseLocked`.

**Worked, continuing §1** (downstream at 16 requests a second, base latency
0.42s, ceiling 32):

| Interval | `D_k` | In flight | Latency `max(0.42, N÷16)` | `g` | Next `D_k` |
|---|---|---|---|---|---|
| 1 | 32 | 32 | 2.00s | 1.5 × 0.42 ÷ 2.00 = 0.32, clamped 0.5 | 32 (first bad interval: no cut) |
| 2 | 32 | 32 | 2.00s | 0.5 | 16 |
| 3 | 16 | 16 | 1.00s | 0.63 | 10 |
| 4 | 10 | 10 | 0.625s | 1.0 (0.63 ≥ 0.625) | 10 |

Throughput is 16/s in every row: the cap costs none. In-flight calls at the
endpoint fall from 32 to 10 and each call's latency from 2.0s to 0.63s. When
the downstream recovers, latency falls to 0.42s, `g` stays 1, and `D_k` rises
by 1 per `RecoveryInterval`: 22 steps, 11 minutes, from 10 to 32. That slow
return is the price of an additive increase, and it is the same pace as a key
after an advisory signal.

**What the law cannot know.** Latency alone cannot tell a downstream that is
slow *because of the load we send* from one that is slow whatever we send.
In the first case lowering costs no throughput (table above). In the second,
latency is flat in concurrency, `g` stays below 1, and lowering takes
throughput away: with a fixed 2s latency, a cap of 10 gives 5 calls a second
where 32 gave 16. Three things bound that: the baseline ages out after 10
minutes, so the law stops lowering when the slowness has lasted the window
(it was not a queue, it was the new normal); the floor stops it (`floor`
below); and the metrics of §6 show a key held under its ceiling with a flat
latency, which is the signature of this case.

**The floor.** `D_k` never goes under `floor`, `max(1, ceil(ceiling × 0.25))` is proposed as the default; §9 question 4 asks
the maintainer to fix it. A floor of 1 is the safe one
for the downstream and the dangerous one for throughput; a floor at a quarter
of the ceiling bounds the cost of the case above to 4× at most.

## 4. How it combines with what is shipped

### 4.1 The rule: the final limit is a minimum

For a call on key `k`, the number allowed in flight is

`allowed_k = min(capacity_k, D_k)`

and, for the controller as a whole, the number of reconciles in flight is
`local = min(P, floor(M))` as today. The gate checks, in order and unchanged:
the hold (`governor.go:602`), then `inFlight >= allowed_k` (`:610`, where
`st.capacity` becomes `min(st.capacity, st.downstreamCap)`), then the local
slot, which the queue took before the reconcile began. Every term is at most
the ceiling `MaxConcurrentReconciles × reconcilers` (`governor.go:330`), and
`D_k` is initialised to it. Nothing ever sets a limit to `max` of anything
that includes `D_k`, so it cannot raise one.

| Shipped mechanism | What the new cap does to it | Why |
|---|---|---|
| **Per-key holds** (`holdUntil`) | Nothing. A hold closes the gate before capacity is read; `D_k` is not consulted while the key is held, and **never creates a hold**. The governor "never invents a deadline" (`governor.go:70`): a hold needs the server's own. | Lowering to the floor still lets `floor` calls through. A key cannot be closed by a latency measure |
| **`MaxHold`** | None: it caps the server's deadline, and a latency cap has none. After a cut to `MaxHold` one call goes through; its latency is one sample, under `minSamples`, so it neither lowers nor raises `D_k` | The probe after a clamped hold is not read as evidence |
| **Throttled and advisory signals** | They keep acting on `capacity_k`. A throttled signal sets `capacity_k` to 1 and a hold; `D_k` is left as it is. The key's clean time (`lastReduce`) is only moved by signals | Two reasons stay two reasons, and each recovers on its own clock. If the server says 429, the 429 path decides |
| **Per-controller shares** (`G`) | None, by construction: `G` shares `local`, and `D_k` is below it. A reconcile whose key is at `D_k` is deferred (`DeferAtCapacity`, requeue after a jittered 1s..30s, `governor.go:611`) and gives its local slot back at once, so a slow key does not hold a slot a healthy controller could use | A deferred pass costs a slot for the pass's length, not for a slow call's |
| **Capacity model `M`** | None on `M`. The model never sees `D_k`. A deferred pass is short and uses little CPU, so `N` tends to fall under 0.9 × the capacity in force, and rule 2 (`capacitymodel.go:121`) then stops `M` rising while keys are deferring. Not tested; the unit tests of §7.1 are to check it. `M` is a measure of CPU headroom, and stays one | The two limits answer two questions: CPU headroom, and how much the endpoint takes |
| **`MaxConcurrentReconciles`** | The ceiling of `D_k` and of every term | `ceilingLocked`, `governor.go:330` |
| **The CPU slow-down (step)** | None; `local = min(P, floor(M))` is the step's and model's and is untouched | |

So `allowed = min(MaxConcurrentReconciles × reconcilers, capacity_k, D_k)` per
key, with the controller-wide `min(P, floor(M))` outside it.

### 4.2 It cannot starve a healthy key or controller

- **Per key.** `D_k` is per key and lowers only on `k`'s own latency. A healthy
  key `j` has `D_j` at the ceiling. A reconcile using only `j` is never blocked
  by `D_k`.
- **A call using several keys** (`AcquireAll`, `governor.go:554`) needs a slot
  in each, all or nothing, and holds none while deferred. It is limited by the
  slow key, which is correct: the call goes there. It holds `j`'s slot only for
  the call's own time.
- **Per controller.** The slow key's reconciles are deferred and return their
  slot at once (above), so the others see more free slots, not fewer. The
  shares are on `local`, which `D_k` does not touch.
- **The floor** is at least 1: a key always lets one call through, so its
  latency is always measured and `D_k` can recover. A key at `D_k = 1` is
  deferring most calls, which costs a requeue each. At-capacity deferrals skip
  the status write when the object would not change (`pkg/reconciler/ratelimit.go`,
  `deferReconcile`: "Deferral changes nothing on the object; skipping the
  status update"), so the API server is not loaded for it.
- **A keyless provider** has no keys, so no `D_k` and no effect on it (§9,
  question 3).

### 4.3 Concurrency

`release` takes the governor's lock today (`governor.go:568-575`). It would
also append one duration to the key's interval sample, under that lock. The
evaluation runs on the sampler's tick (`Governor.sample`, `governor.go:756`)
or its own ticker, never on the call path. The construction is the model's: a
pure function of an interval's values (`modelCapacity`), tested without a
clock. It needs an independent review for concurrency, as the shares did.

## 5. Where it is off

- With the rate-limit input off (no keys gated), `D_k` has nothing to act on.
- `DownstreamLowering` is a new option, off by default, in
  `controller.Options.RateLimit` beside `Saturation`. It needs a keyer and
  `RateLimit.Enabled` (not `IgnoreSignals`: see §9, question 5, for the case of
  saturation on and the rate-limit input off).
- With the option off nothing is timed and nothing changes: `release` is
  today's `release`.

## 6. Observability

Each channel, and why:

| Channel | What it shows | Why this one |
|---|---|---|
| Gauge `provider_runtime.ratelimit.capacity{key}` | **Becomes `allowed_k`**, the minimum, as the operator reads it today | Already the number operators used to tune by hand (`configuration.md`). A lowering shows where they already look |
| New gauge `provider_runtime.ratelimit.downstream.limit{key}` | `D_k` alone | Tells a lowering by latency apart from one by a signal: `capacity` below the ceiling with `downstream.limit` at it is a signal; the reverse is latency |
| New gauge `provider_runtime.ratelimit.downstream.latency{key, quantile}` | `short` and `base` (`quantile` is `current` or `baseline`) | The evidence. A key held under its ceiling with `current` flat near `baseline × tolerance` is the second case of §3.2: lowering is costing throughput |
| New counter `provider_runtime.ratelimit.downstream.cuts{key}` | Intervals in which `D_k` fell | An event count for alerts; the gauges are samples |
| Existing counter `provider_runtime.ratelimit.deferrals{key,cause=capacity}` | Calls turned away at the lowered limit | Already counts at-capacity deferrals; no change |
| Log, Info, once per fall, not per interval (`governor.go:772` is the model for the wording): "Downstream is slow: lowering the key's limit", with `key`, `from`, `to`, `short`, `baseline` | When and by how much | The Info line the CPU slow-down and the model already write when they lower |
| Log, Info, once, when `D_k` is back at the ceiling | Recovery | So a lowering has an end in the log |
| Condition `Synced=False`, reason `ReconcileDeferred`, from the existing at-capacity deferral | A reconcile deferred at the lowered limit; the message names the key and the capacity (`Deferral.Message`, `governor.go:86`) | The object's own status says why. **Unchanged**: no new condition or reason, and `Ready` is left alone, as for every deferral. The event (Normal, `ReconcileDeferred`) goes through the throttled recorder as it does today |

There is no new API symbol on the objects, and the reason set of
`prv1.ReasonReconcileDeferred` (fixed, shared with unstructured-runtime) is
unchanged. `Snapshot` gains a per-key `DownstreamLimit` and the two latencies;
`KeySnapshot` is the type that carries `Capacity` (`governor.go:779`).

## 7. Tests and measurement

### 7.1 Unit and model tests (small; fit on this machine)

- **The law as a pure function**, like `modelCapacity`: for each rule of §3.2,
  removing it fails a test. Cases: `g` at 1 and at the tolerance's edge; the
  clamp at 0.5; fewer than `minSamples`; a short baseline history; the
  app-limited guard; one bad interval (no cut) and two (cut); the floor; a good
  interval with the key held (no rise); a rise at +1 per `RecoveryInterval`;
  never above the ceiling; the ceiling moving when a reconciler registers
  (`RegisterReconciler`, `governor.go:341`).
- **The table of §3.2 as a test**, with a downstream simulated as latency =
  `max(base, N ÷ μ)`: it converges to 10 in 5 intervals and holds throughput at μ.
  A second simulation with a fixed latency (flat in `N`) checks the cost is
  bounded by the floor and ends when the baseline ages out.
- **A healthy downstream:** latency at the baseline with noise, one slow object
  in twenty, and a cold start: `D_k` never moves from the ceiling in 1,000
  simulated intervals. The test that backs "costs nothing for a healthy one".
- **The minimum:** with a throttle hold, an advisory halving and `D_k` all
  active, `allowed = min(...)` and none of them changes another's recovery.
- **Interplay:** a keyed controller at `D_k` and an unkeyed healthy one: the
  healthy one's throughput and its guaranteed share are unchanged; deferred
  reconciles return their slot within a pass.
- **Stress and race:** the existing governor stress tests with latencies
  recorded concurrently from many goroutines, under the race detector
  (`go test -race`); drain and shutdown, as for the shares.
- **Each log and metric of §6**, once each, with the wording asserted.

CPU for 7.1: well under 10 CPU-minutes on a quiet host, so it can run locally,
under the load gate, one package at a time.

### 7.2 Measurement (a disposable VM or cluster, never the developer machine)

Extend `hack/rlgov-measure`'s harness (20ms CPU and a 400ms wait per `Observe`,
32 workers; `design-capacity-model.md` §10) with a downstream that has a
configurable service rate μ and queueing, so that latency is `max(0.42, N ÷ μ)`.
Arms, at 1 CPU: (a) governor off; (b) the capacity model alone (v1.20.0);
(c) the capacity model with the lowering.

Phases per run: 5 minutes healthy, 10 minutes with μ at 16/s, 10 minutes healthy.
Bars, to be written down before the first run, and to be set by the maintainer:

- **Slow phase:** in-flight calls at the endpoint at most 1.5× the knee `μ × 0.42`;
  p95 call latency at least 50% below arm (b); throughput at least 95% of (b).
- **Healthy phases:** throughput and p95 latency within 2% of (b), and
  `downstream.cuts` is 0. This is the "costs nothing" bar.
- **Recovery:** `D_k` back at the ceiling within `(ceiling − D_k) × RecoveryInterval`
  plus one interval of the endpoint healing.
- No restarts, no cycle of cut and recover under a stable μ (at most one cut per
  step down the table of §3.2).

Estimate: 3 arms × 3 runs × 25 minutes is 225 minutes of wall time. At a 1 CPU
limit the controller can use at most 225 CPU-minutes over the whole set (about
3.75 CPU-hours), plus the fake downstream, which is small. That is far past the
10 CPU-minute line, so it runs on a disposable VM or cluster, never
the developer machine, and the VM is deleted in the turn that copies the results back. The
estimate is a ceiling from the CPU limit, not a measurement: the CPU figure is
to be reported as measured. The plan for the harness change (the fake
downstream) is for the implementation PR, if there is one.

## 8. Alternatives left out

- **Lowering the controller-wide `local` on a latency measure.** It would also
  protect a keyless provider, but one slow endpoint would slow every key, which
  is the global slow-down the per-key design exists to avoid
  (`design-rate-limit-governor.md` §5, §7). It is the way to starve a healthy key.
- **Raising `D_k` on good latency (a real Gradient2).** It breaks the rule that
  the signal only lowers, and would compete with the model's `M` for the same
  headroom.
- **Envoy's minRTT probe.** Costs a healthy downstream throughput on a schedule (§3.1).
- **A latency field on `Signal` now.** A change to a type duplicated in
  unstructured-runtime, for a measure the Governor can take itself.
- **Error-rate lowering.** Needs the provider to say which errors are the
  endpoint's.

## 9. Recommendation, and questions for the maintainer

**Recommendation.** If it is built: a per-key cap `D_k`, lowered by a gradient
(`g = clamp(1.5 × base ÷ short, 0.5, 1)` on the interval median, two bad
intervals in a row, with an app-limited guard), recovered by +1 per
`RecoveryInterval`, combined with everything else by `min`, and timed by the
Governor itself between `AcquireAll` and `release`. It is off by default. The
measure is in the runtime and the law is a pure function. It cannot raise
anything, creates no hold, and a keyless provider is unaffected.

**What is true today.** No consumer has enabled the capacity model, and none
enables saturation at all, as far as I can verify: the repository's docs record
the model as opt-in and measured on a test harness, and not as in use by a
provider (`docs/log.md`, v1.20.0, and `configuration.md`). The only census of
the consumers is dated 2026-11-14, from the charts' defaults (core-provider,
git-provider and oasgen-provider have no CPU limit, so the model would not apply
to them; alert-provider has 500m, which the model supports, and incident-provider
200m, under its 500m minimum). It is more than two weeks old and was not
re-checked for this note, so it is not verified for today. A keyless provider
would be covered by neither the model nor this signal.

Questions, each with options and my recommendation. Question 1 is **decided
2026-12-01: wait.** **Reopen condition:** a consumer enables saturation or the
capacity model and shows a downstream whose latency rises without rate-limit
signals. Questions 2 to 6 are open until reopened.

1. **Implement now, or wait for a consumer to enable the capacity model?**
   **Decided 2026-12-01: wait.**
   - *Now.* The mechanism is per key and does not depend on the model: it would
     help a keyed provider with saturation on, off, or with the model off, since
     the problem of §1 exists at the step's ceiling too. Cost: new code on the
     gate's hot path (an estimate, a few hundred lines) and a concurrency review,
     for a feature no one has asked for.
   - *Wait,* until a consumer enables saturation or the model, or reports a
     slow downstream, and then measure on that consumer's own workload.
     Cost: none now; the design stays.
   - **Recommend: wait.** No consumer has enabled the model, none has reported
     the problem, and the credential-use work was parked on 2026-11-30 for the
     same reason (`docs/log.md`, "no adopter needs it"). Keep this note, with the
     reopen condition: *a consumer enables saturation or the model and shows a
     downstream whose latency rises without signals.*
2. **The measure: the Governor's timing, or `httpsignal`'s round trip?** *(Open
   until reopened.)*
   Governor timing includes provider CPU and every call kind of a reconcile;
   `httpsignal` is exact per request but HTTP only and changes `Signal`, shared
   with unstructured-runtime. **Recommend: the Governor's timing first**, one
   baseline per key and call kind if mixed kinds turn out to matter in the
   measurement.
3. **A keyless provider, with a slow downstream** *(open until reopened)* (for example the Kubernetes API
   server, which the runtime does not gate)? Options: (a) per-key only, so a
   keyless provider is not covered; (b) a synthetic key per controller, which
   covers it and makes each controller its own scope; (c) a controller-wide cap on
   reconcile time, which can starve. **Recommend (a)**, and say so in the docs;
   (b) if a consumer needs it.
4. **The floor** *(open until reopened)*. 1, or a share of the ceiling (a quarter)? A floor of 1 is
   safest for the downstream and can cut a key's throughput by 32× when the
   slowness is not load-related; a quarter bounds that to 4×, and may not be
   enough for a downstream that is truly overloaded. **Recommend a quarter of
   the ceiling,** and an option for the maintainer.
5. **With saturation on and the rate-limit input off** *(open until reopened)* (`IgnoreSignals`, which
   `SetupRateLimitGovernor` sets in that case): does `D_k` run? Options: yes,
   it is its own option and needs only a keyer; or no, it follows the rate-limit
   input. **Recommend: its own option** (`DownstreamLowering`), off by default.
6. **The defaults** *(open until reopened)* (`tolerance` 1.5, two bad intervals, 10s interval, 10 minute
   baseline, `minSamples` 20) are Gradient2's and the model's, not measured here.
   They are provisional until the measurement of §7.2, as the CPU step's 50% was
   (`configuration.md`).

## 10. Sources

- Chiu and Jain, "Analysis of the increase and decrease algorithms for
  congestion avoidance in computer networks", *Computer Networks and ISDN
  Systems* 17(1), 1989.
- Jacobson, "Congestion avoidance and control", SIGCOMM 1988.
- Brakmo, O'Malley and Peterson, "TCP Vegas: New techniques for congestion
  detection and avoidance", SIGCOMM 1994 (DOI 10.1145/190314.190317; the
  publisher's page refused an automated fetch, so the DOI was not opened).
- Netflix, [concurrency-limits](https://github.com/Netflix/concurrency-limits):
  `Gradient2Limit.java` and `VegasLimit.java`, read on 2026-12-01.
- Envoy, [Adaptive Concurrency](https://www.envoyproxy.io/docs/envoy/latest/configuration/http/http_filters/adaptive_concurrency_filter),
  read on 2026-12-01.
