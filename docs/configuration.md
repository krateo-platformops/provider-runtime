---
type: Configuration
title: provider-runtime — configuration
description: Everything provider-runtime reads — build tags, environment consumed via the OTel SDK, option structs and their defaults (including the rate-limit governor), and the annotation switches honored at runtime.
resource: github.com/krateo-platformops/provider-runtime
tags: [library, configuration, otel, annotations]
timestamp: 2026-11-14T00:00:00Z
---

# Configuration

provider-runtime is a library: it has no config files, no flags and no values.
Its configuration surface is (a) one build tag, (b) the environment the OTel
SDK reads inside `telemetry.Setup`, (c) option structs with defaults, and
(d) the `krateo.io/*` annotations it honors on managed resources at runtime.

## Build tags

| Tag | Where | Effect |
|---|---|---|
| `generate` | `apis/apis.go` | Guards the `go:generate` directive that runs `controller-gen` to regenerate `apis/common/v1/zz_generated.deepcopy.go` (`make generate`). Never needed by consumers. |

## Environment (read indirectly, only when metrics or tracing are enabled)

The library itself reads no environment variables. `telemetry.Setup` with
`Config.Enabled=true` constructs `otlpmetrichttp.New(ctx)` and
`resource.Default()`, which honor the standard OTel SDK environment:

| Variable | Effect |
|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` / `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | Where the OTLP-HTTP metric exporter sends (default `https://localhost:4318`). |
| `OTEL_EXPORTER_OTLP_HEADERS`, `_TIMEOUT`, `_COMPRESSION`, `_CERTIFICATE`, … | Standard exporter tuning, per the OTel spec. |
| `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES` | The exported resource attributes, via `resource.Default()`. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG`, `OTEL_BSP_*`, `OTEL_SPAN_*_LIMIT` | Since v1.14.0, with `Config.TracingEnabled`: the trace exporter, the sampler (default `parentbased_always_on`), the batcher and span limits, read by the SDK. |
| `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL`, else `OTEL_EXPORTER_OTLP_PROTOCOL` | Since v1.14.0: with tracing on, `Setup` fails unless the traces protocol is unset or `http/protobuf`. The signal-specific variable decides when it's set, as OTel specifies. Traces go over OTLP/HTTP only. |

`telemetry.ConfigFromEnv()` (since v1.14.0) is the one place the library reads
Krateo's own variables, and only when main calls it:

| Variable | `Config` field | Default |
|---|---|---|
| `OTEL_ENABLED` | `Enabled` | `false` |
| `OTEL_TRACING_ENABLED` | `TracingEnabled` | `false`, whatever `OTEL_ENABLED` says |
| `OTEL_EXPORT_INTERVAL` | `ExportInterval` (a Go duration) | `0`, which means `30s` |
| `DEPLOYMENT_NAME` | `DeploymentName` | empty |
| `SERVICE_VERSION` | `ServiceVersion` | empty |

The exported `service.name` comes, in order, from `OTEL_SERVICE_NAME`,
`OTEL_RESOURCE_ATTRIBUTES`, `telemetry.Config.ServiceName`, and the SDK default
`unknown_service:<binary>`. There is no library-wide default: every provider
would then export the same `service.name`. Before v1.9.1 the struct field had
no effect.

## `telemetry.Config`

| Field | Default | Effect |
|---|---|---|
| `Enabled` | `false` | When false, `Setup` returns a nil `Metrics` handle and a no-op shutdown — every `Metrics` method is nil-safe, so wiring it unconditionally is fine. |
| `ServiceName` | empty | Sets `service.name` when the environment doesn't. See the order above. |
| `TracingEnabled` | `false` | Since v1.14.0: OTLP trace export, independent of `Enabled`. |
| `ServiceVersion` | empty | Since v1.14.0: `service.version`, when `OTEL_RESOURCE_ATTRIBUTES` doesn't set it. |
| `DeploymentName` | empty | Since v1.14.0: `k8s.deployment.name` and `service.instance.id`, each when `OTEL_RESOURCE_ATTRIBUTES` doesn't set it. |
| `ExportInterval` | `30s` | Periodic-reader export interval for the OTLP metrics pipeline. |

## `controller.Options` (defaults from `DefaultOptions()`)

| Field | Default | Effect |
|---|---|---|
| `Logger` | nop logger | Logger the controllers use. |
| `GlobalRateLimiter` | token bucket, 1 rps | Cross-controller reconcile rate cap (use with `ratelimiter.New`). Asked for every pass, also successful ones: a total limit, not the wait after an error. |
| `MinErrorRetryInterval` | `0` (= `1s`) | First wait of a controller's queue before it tries an object again (since v1.38.0). See [usage](./usage.md#the-wait-after-an-error-and-the-total-rate). |
| `MaxErrorRetryInterval` | `0` (= `60s`) | Longest such wait. |
| `PollInterval` | `1m` | Speculative poll interval controllers should pass to the reconciler. |
| `MaxConcurrentReconciles` | `1` | Per-controller worker count. |
| `UsePriorityQueue` | `nil` (→ `true`) | Whether the instrumented queue uses controller-runtime's priority queue, with item priorities kept; only consulted when `QueueWaitRecorder` is set. |
| `QueueWaitRecorder` | `nil` | When set (e.g. `*telemetry.Metrics`), `ForControllerRuntime()` swaps in the wait-instrumented workqueue (depth, wait duration, oldest-item age, work duration, requeues). |
| `RateLimit` | zero value (off) | Configures the rate-limit governor. See [Rate-limit governor](#rate-limit-governor-controlleroptionsratelimit). |
| `RateLimitGovernor` | `nil` | The governor `SetupRateLimitGovernor` built, or `nil` when `RateLimit` enables nothing. Pass it to `reconciler.WithRateLimitGovernor`. `ForControllerRuntime()` does not read it. |

`ForControllerRuntime()` always sets a per-item exponential rate limiter,
from `MinErrorRetryInterval` to `MaxErrorRetryInterval` (1s to 60s when unset).
A negative value, or a minimum above the maximum (an unset one counts with its
default, so a minimum of `2m` alone is invalid), makes it log an error and use
1s and 60s.

## `reconciler.NewReconciler` defaults (overridable via options)

| Knob | Default | Option |
|---|---|---|
| External-call timeout | `1m` (+30s reconcile grace) | `WithTimeout` |
| Poll interval | `1m` | `WithPollInterval`, `WithPollIntervalHook`, `WithPollJitterHook` |
| Creation grace period (wait for a create that **succeeded** to become observable) | `30s` | `WithCreationGracePeriod` |
| Create recovery grace period (how long an **unresolved** create keeps refusing before it is retried) | `2m` | `WithCreateRecoveryGracePeriod` |
| Create recovery re-observe interval (inside that window) | `15s` | `WithCreateRecoveryReobserveInterval` |
| Finalizer | `managedresource.krateo.io/finalizer` since v1.28.0, swapped in for `finalizer.managedresource.krateo.io` on live objects; both are recognised and removed since v1.27.0 (`MultiNameAPIFinalizer`; [the migration](./design-qualified-finalizer.md); [going back to an earlier release](./usage.md#going-back-to-an-earlier-release-the-managed-finalizer); [cleaning up when an object is deleted](./usage.md#cleaning-up-when-an-object-is-deleted)) | `WithFinalizer` |
| Logger / events / metrics | nop logger, nop recorder, no metrics | `WithLogger`, `WithRecorder`, `WithThrottledRecorder`, `WithMetrics` |
| Critical-annotation updater | retrying updater | `WithCriticalAnnotationUpdater` |
| External connecter | nop (must be set) | `WithExternalConnecter`, `WithExternalConnectDisconnecter` |
| Texts of errors | the public text only; no policy text, no full text | `WithErrorTexts` |
| Rate-limit governor | `nil`: nothing is gated, `ratelimit.Report` is a no-op | `WithRateLimitGovernor` (a `nil` governor is a no-op) |

## Texts of errors

`reconciler.WithErrorTexts(reconciler.ErrorTextOptions{...})`. Everything is
off by default; there are no environment variables. See
[usage](./usage.md#what-an-externalclient-error-may-contain) for what the
runtime shows by default.

| Field | Meaning |
|---|---|
| `Policies []errortext.Policy` | Admission policies whose own refusal text may be shown. A policy not listed shows its name and that its text is not shown here. |
| `PolicyHint string` | Words added after the name of a policy that is not listed. |
| `FullText bool` | Adds the field `error_full` to the runtime's log line for an error it did not recognise: once per fault and object, with bounded memory (1024 faults), and never to the condition, event, span or hook. A warning is logged at every start while it is on. |

The field is written to the program's own log stream only; `NewOTelHandler`
doesn't export it over OTLP. It is for diagnosing. Anyone who may read the
pod's log can read it: turn it on only where that is wanted. A log collector that stores pod logs must remove the field `error_full` first.
Where the logs pass through the Krateo collector, that needs
`otel-collector-daemonset` 0.1.61 or newer.

An error that was not recognised also has, per pass, a log line with
`diagnosis` (Go types, step, length of its text), and a count in the
`provider_runtime.reconcile.error.unrecognised` metric by Go type. The metric
is recorded when the `WithMetrics` recorder has an
`IncUnrecognisedError(ctx, errType string)` method (`*telemetry.Metrics` does).
An error of `RateLimitKey` or `RateLimitKeys` is diagnosed and counted once
per object, when it is logged, until the keyer works again; an error of
`CredentialRefs` once per pass, however often the library asks for the
references in it.

## Rate-limit governor (`controller.Options.RateLimit`)

The governor slows reconciles down by itself when an external API signals a
rate limit, per endpoint key, or when the controller's own container is
CPU-saturated. It is not memory protection: see
[the experimental memory input](#the-pressure-thresholds-are-provisional).
The design is in [design-rate-limit-governor](./design-rate-limit-governor.md).

It is off by default. With nothing set, behaviour is the same as before the
governor existed. A provider turns it on in its chart with one flag; no other
setting is needed. Every option below is safe to leave unset: unset means off,
or a working default.

The library reads no flags or environment itself. The flag and env names
below are the suggested convention: each provider declares its own, following
the `<NAME>_PROVIDER_<SETTING>` env pattern providers already use. The
example provider declares `--rate-limit-governor` /
`GREETING_PROVIDER_RATE_LIMIT_GOVERNOR`, `--rate-limit-max-hold` /
`GREETING_PROVIDER_RATE_LIMIT_MAX_HOLD`, `--saturation-governor` /
`GREETING_PROVIDER_SATURATION_GOVERNOR` and
`--saturation-experimental-memory` /
`GREETING_PROVIDER_SATURATION_EXPERIMENTAL_MEMORY`
([greeting-controller](../examples/greeting-controller/README.md)).

| Flag / env (suggested) | Option | Default | Safe unset | What it does |
|---|---|---|---|---|
| `--rate-limit-governor` / `<NAME>_PROVIDER_RATE_LIMIT_GOVERNOR` | `controller.Options.RateLimit.Enabled` | `false` | yes (off) | Turns on the rate-limit input: calls are gated per key, and the signals the provider reports slow that key down. |
| `--rate-limit-recovery-interval` / `<NAME>_PROVIDER_RATE_LIMIT_RECOVERY_INTERVAL` | `RateLimit.RecoveryInterval` | `30s` | yes | How long a key must go clean before its capacity rises by one, and the same for the local capacity after any cut. Also the upper bound of the "waiting for capacity" requeue delay (1s to this value). |
| `--rate-limit-max-hold` / `<NAME>_PROVIDER_RATE_LIMIT_MAX_HOLD` | `RateLimit.MaxHold` (`*time.Duration`) | `1h` (`nil`) | yes | The longest a server's refusal holds its key. A `Retry-After` or reset time past it is cut to it; after the cut hold one call goes through, and if the server still refuses, the key is held again. `0` means no cap: the server's deadline holds in full. Negative is an error. A pointer, so that unset (`1h`) and `0` (no cap) differ. The first cut for a key is logged at Info with the key, the deadline the server asked for and the cap; not again until the key has gone a whole `RecoveryInterval` clean. Every cut is counted in `ratelimit.hold_clamped`. |
| `--saturation-governor` / `<NAME>_PROVIDER_SATURATION_GOVERNOR` | `RateLimit.Saturation.Enabled` | `false` | yes (off) | Turns on the local input: the controller's own CPU saturation, read from its container's cgroup v2 files. CPU only: memory is the separate experimental row below. Independent of `RateLimit.Enabled`. With it on, each controller's queue takes a local slot before every reconcile and gives it back when the reconcile returns, so low capacity behaves like fewer workers ([design](./design-local-slot-before-pop.md)). Needs the controller built with `ForControllerRuntime`, and `UsePriorityQueue` left unset or true. |
| `--saturation-experimental-memory` / `<NAME>_PROVIDER_SATURATION_EXPERIMENTAL_MEMORY` | `RateLimit.Saturation.ExperimentalMemoryWorkingSet` | `false` | yes (off) | **Experimental, and not OOM protection.** Adds the memory working set to the local input. It [did not prevent OOMKills](#re-measurement-of-the-memory-input): 0 of 19 runs clean on an overcommitted workload. |
| `--saturation-sample-period` / `<NAME>_PROVIDER_SATURATION_SAMPLE_PERIOD` | `RateLimit.Saturation.SamplePeriod` | `1s` | yes | How often the sampler reads the cgroup files. A shorter period only matters to the experimental memory input: CPU pressure is measured over a 10s window (`CPUPressureWindow`), so sampling it faster gains little and costs CPU in the container it protects. |
| `--saturation-startup-ramp-interval` / `<NAME>_PROVIDER_SATURATION_STARTUP_RAMP_INTERVAL` | `RateLimit.Saturation.StartupRampInterval` | `2s` | yes | Local capacity starts at 1 and rises by one per this interval, from the start and after a CPU cut, so 16 workers are all admitted after about 30s. Not tied to the sample period. After a cut by the experimental memory input, `RecoveryInterval` applies instead. A call deferred on the ramp requeues in 1s to the time the ramp still needs, capped at `RecoveryInterval`. |
| `--saturation-cpu-pressure-threshold` / `<NAME>_PROVIDER_SATURATION_CPU_PRESSURE_THRESHOLD` | `RateLimit.Saturation.CPUPressureThreshold` | `50` (**provisional**) | yes | CPU pressure percentage above which the controller counts as saturated: the share of the last 10s (`CPUPressureWindow`) in which some task of the container waited for CPU, from the change of `cpu.pressure`'s `some total`. Over the threshold for a whole window, local capacity halves, at most once per window. |
| `--saturation-working-set-soft-ratio` / `<NAME>_PROVIDER_SATURATION_WORKING_SET_SOFT_RATIO` | `RateLimit.Saturation.WorkingSetSoftRatio` | `0.80` (**provisional**) | yes | Experimental memory input only. Working set (`memory.current` minus `inactive_file`) as a share of `memory.max` at which local capacity halves. |
| `--saturation-working-set-hard-ratio` / `<NAME>_PROVIDER_SATURATION_WORKING_SET_HARD_RATIO` | `RateLimit.Saturation.WorkingSetHardRatio` | `0.90` (**provisional**) | yes | Experimental memory input only. Working-set share at which local capacity drops straight to 1. |
| `--saturation-capacity-model` / `<NAME>_PROVIDER_SATURATION_CAPACITY_MODEL` | `RateLimit.Saturation.CapacityModel` | `false` | yes (off) | **A trade of throughput for latency, [measured on 2026-11-13 and 14](#capacity-model-measured-2026-11-13-and-14).** Turns on the capacity model ([design](./design-capacity-model.md)): local capacity is sized from the CPU the container used (`cpu.stat`) and the reconciles in flight, over a window of `ModelInterval`s, so CPU use settles at `CPUTarget` of the limit. The CPU pressure step stays and may only lower it: local capacity is the lower of the two. Needs `Saturation.Enabled`, and is ignored without it. It runs only while `cpu.max` gives a limit of at least `MinCPULimit` and `cpu.stat` is readable; otherwise the step alone governs, exactly as with the option off. Which of the two holds is logged at Info, once per change. |
| `--saturation-cpu-target` / `<NAME>_PROVIDER_SATURATION_CPU_TARGET` | `RateLimit.Saturation.CPUTarget` | `0.9` | yes | Capacity model only. The share of the CPU limit the model aims at, in (0, 1]. |
| `--saturation-min-cpu-limit` / `<NAME>_PROVIDER_SATURATION_MIN_CPU_LIMIT` | `RateLimit.Saturation.MinCPULimit` | `0.5` | yes | Capacity model only. Cores. Under this CPU limit the model doesn't run: one reconcile's CPU is then a large part of a scheduler period's quota, and CPU use is not proportional to concurrency. |
| `--saturation-model-interval` / `<NAME>_PROVIDER_SATURATION_MODEL_INTERVAL` | `RateLimit.Saturation.ModelInterval` | `10s` | yes | Capacity model only. The length of one interval of the window the model's capacity is recomputed over. The window ends, and the capacity is recomputed over all of it, at the end of the first interval by which 20 reconciles have completed in it, and at 30 intervals whatever it completed; intervals with nothing in flight are not part of it. So a controller with slow reconciles is measured over a longer window, and after a cut its capacity rises by at most one doubling per window. |
| none | `RateLimit.Saturation.CgroupDir` | the process's own cgroup (`/sys/fs/cgroup` joined with the path in `/proc/self/cgroup`, else `/sys/fs/cgroup`) | yes | The cgroup v2 directory to read. Tests point it at fixtures. |
| none | `RateLimit.Metrics` | `nil` | yes | Records the governor's metrics, for example `*telemetry.Metrics`. |
| `--max-reconcile-rate` / `<NAME>_PROVIDER_MAX_RECONCILE_RATE` (existing) | `controller.Options.MaxConcurrentReconciles` | the provider's existing default | yes | Each controller's worker count. The governor's ceiling is this times the number of reconcilers registered with it, so enabling the governor never holds a healthy endpoint below today's total workers. Unset counts as 1. |
| none | `controller.Options.RateLimitGovernor` | `nil` (off) | yes | Set by `SetupRateLimitGovernor`. `nil` when neither input is enabled. |
| none | `reconciler.WithRateLimitGovernor(g)` | not set (off) | yes | Gates the reconciler's external calls per key through `g`. A `nil` `g` is a no-op, so passing `o.RateLimitGovernor` unconditionally is safe. |
| none | `controller.Options.ForControllerRuntime()` | — | — | With saturation on, gates the controller's queue on the local capacity. Call it once per controller: the governor logs an error at start when fewer controllers were gated than reconcilers registered. |

Setting the flag is the only configuration. The saturation input needs
nothing more from the provider's code than building its controllers with
`ForControllerRuntime`, which every Krateo provider already does: it bounds
whole reconciles, keyer or not. The rate-limit input, which is per endpoint, also needs the provider to
implement `reconciler.RateLimitKeyer` on its connecter or client (or
`reconciler.RateLimitKeysProvider`, for objects on several endpoints) and to report
signals with `ratelimit.Report` or the `pkg/ratelimit/httpsignal` transport.
See [usage](./usage.md#the-pieces-you-opt-into).

### Management policy

`krateo.io/management-policy` and `krateo.io/deletion-policy` are read by
plumbing's `managementpolicy` package, which unstructured-runtime reads too,
so the two runtimes give every value the same meaning
(unstructured-runtime#110). The reconciler consults `meta.ManagementDecision`.

- **A set of verbs.** `observe,create` creates the external resource when it
  is absent and never updates or deletes it. Order doesn't matter, and
  `observe` is always implied: `create` is `observe,create`. The four presets
  are aliases: `default` is all four verbs, `observe-create-update`,
  `observe-delete` and `observe` are what they name. Unset or empty is
  `default`.
- **A value that doesn't parse acts on nothing.** An unknown verb or an empty
  entry (`observe-create`, `observe,,create`) is observe-only: nothing is
  created, updated or deleted, and Synced reads
  `False/ManagementPolicyInvalid`, naming the bad token. A typo meant to
  restrict never widens into full management.
- **`orphan` always wins.** The external resource is deleted only when the
  set allows `delete` and `krateo.io/deletion-policy` is unset or `delete`.
  `orphan` keeps it under every policy, `observe-delete` included, and any
  other value (`orphaned`, `Orphan`, `keep`) keeps it too.
- **Whitespace is ignored** around either annotation and around a set's
  entries: `" observe , create "` is `observe,create`, and a deletion policy
  of `"delete\n"` (a Helm block scalar's trailing newline) is `delete`.
  Before, a padded value matched no preset: a padded management policy acted
  on nothing, and a padded deletion policy kept the external resource (except
  under `observe-delete`, which deleted whatever the deletion policy said). It
  now does what its trimmed value says, which for `"delete\n"` means the
  external resource is deleted with the object (the
  user's decision, 2026-11-21; unstructured-runtime has done the same since
  v1.30.0).
- **A withheld verb is reported on Ready** (D4). The reconciler writes it,
  for every provider, after `Observe`:
  - An absent resource whose create is withheld reads
    `Ready=False/CreateWithheldByPolicy`: only a human changes it, either by
    editing the `krateo.io/management-policy` annotation to allow Create or by
    creating the external resource outside Krateo, which the next `Observe`
    finds (the expected route under an observe-only policy). Synced is
    `True`, except under an observe-only policy, where the pass is a
    `ReconcileError` with an `ExternalResourceAbsentUnderPolicy` Warning event.
    That error wraps `reconciler.ErrCreateWithheldByPolicy` (v1.25.0; test it
    with `IsCreateWithheldByPolicy`).
  - A drifted resource whose update is withheld reads
    `Ready=True/UpdateWithheldByPolicy` when `Observe` reported it healthy.
    An unhealthy `Ready` keeps the provider's status and reason, with
    "updates are withheld by policy" added to its message. Synced is `True`.
- **The Ready reasons, as data.** [`docs/ready-reasons.json`](./ready-reasons.json)
  is the machine-readable list of every Ready reason this library writes (reason,
  status, and, for a status other than `True`, `clearsBy`; the file and each row
  name `provider-runtime` as `writer`). Read it at a
  release tag; a test fails when a Ready constructor and the file disagree.
  `clearsBy` says what ends the state: `controller`, the controller clears it
  on a later pass; `outside`, something other than the object's spec changes:
  the external resource itself or another system; `metadata`, an edit of a
  judged annotation on the object, such as `krateo.io/management-policy`
  (since v1.31.0); `spec`, the object's own spec must change; `deliberate`, an
  owner-chosen resting state; `undetermined`, more than one route clears it,
  and the file's top-level `_undetermined` object lists them, keyed
  `<Type>/<Reason>`, with a `why`. `CreateWithheldByPolicy` is `undetermined`:
  `metadata` or `outside`.
- **An annotation that doesn't parse is reported on Synced** (D2), over the
  pass's own outcome: `Synced=False/ManagementPolicyInvalid` first, and else
  `Synced=False/DeletionPolicyInvalid`, on every pass while the deletion
  policy is unrecognised, not only on deletion. When both are invalid,
  ManagementPolicyInvalid's message names the deletion policy too. The pass's
  error and events are unchanged, and a paused or deferred pass keeps its own
  reason. Every status write goes through one place, so no path skips it.
- **The reasons are both runtimes'.** The literals are plumbing's, the ones
  unstructured-runtime reports. On the truth table's shared inputs, Synced's
  reason equals unstructured-runtime's on every row outside a deletion.
- **When an edit takes effect** is the controller's choice: provider-runtime
  adds no event filter, so a controller set up with a plain `For(&T{})`
  (git-provider, for one) reconciles a policy edit at once, while one whose
  predicates drop annotation-only updates sees it at its next resync.

**Delete on an absent resource: this runtime's contract.** When an object is
being deleted and `Observe` reports `ResourceExists: false`, the reconciler
removes the finalizer **without** calling `Delete`. So `Observe` must report
`false` during a deletion only when the resource is really gone (or, as
core-provider's CompositionDefinition controller does once its Kind is
handed over, when nothing is left for this object to delete). An `Observe`
that cannot tell should return an error, which keeps the finalizer and
retries. unstructured-runtime's contract differs: it calls `Delete` there
too. The truth table (`pkg/reconciler/testdata/management-policy-table.tsv`,
160 cases) pins it, and its test asserts it on every `deleting-absent` row.

A refused key is held for as long as the server asks, up to `MaxHold` (1h by
default). A hold longer than `MaxHold` is retried at `MaxHold` intervals, so a
server asking for 6h receives 6 requests instead of 1. Set it to 0 to honour
any hold in full. The hold includes deleted objects: removing the finalizer needs
`Connect` and `Observe`, which are gated, so a deletion on a held key waits for
the hold too. An object annotated `krateo.io/deletion-policy: orphan` skips the
gate when it is deleted: its finalizer comes off without calling the external
system.

`SetupRateLimitGovernor` rejects contradictory values: a soft ratio above the
hard ratio, a ratio above 1, a CPU pressure threshold outside (0, 100], a
`CPUTarget` outside (0, 1], a negative `MinCPULimit`, a
negative interval or `MaxHold`, or saturation with `UsePriorityQueue` set to false. Leaving a
field unset never errors.

With saturation on, each controller's queue has a guaranteed share of the local
capacity: the capacity divided equally among the gated queues, at least 1. A
freed slot goes first to a queue that holds less than its share and has an item
to run, round-robin among those; with none, to any queue with work, round-robin.
So a controller lends the slots it doesn't use, and one with a deep backlog of
long reconciles can't hold every slot while another has work. Nothing is
preempted: a lent slot comes back when its reconcile ends. This needs no option
([design §6](./design-capacity-model.md#6-a-share-per-controller)).

### The pressure thresholds are provisional

**This release ships rate-limit and CPU slow-down. It does not ship memory
protection.** The user decided what follows from the kind measurements below
(design open question 5, and §11):

- Saturation reads CPU pressure only, on a 1s sample. The threshold, 50%, stays
  provisional: core-provider is validating it.
- **Since the 2026-11-13 change (the user), CPU pressure is measured over a 10s
  window and cuts at most once per window.** The tables below were measured
  with the step before it, which read the kernel's `some avg10` and halved on
  every 1s sample over the threshold. On GKE that step took `local` from 16 to
  1 on one stall and settled at about 70% of the CPU limit, because `avg10`
  still holds most of a stall 10s after it ended.
  [The new step was measured on 2026-11-13](#cpu-step-re-measured-2026-11-13)
  and met the user's bars.
- The memory working set is a separate, experimental input, off by default. It
  [did not prevent OOMKills](#re-measurement-of-the-memory-input) in 0 of 19
  runs on an overcommitted workload, so turning it on does not protect a
  controller from them. 0.80 and 0.90 are its provisional ratios.
- `local` starts at 1 and rises by 1 per clean `StartupRampInterval` (2s),
  from the start and after a CPU cut. After a cut by the experimental memory
  input, it rises by 1 per clean `RecoveryInterval` (30s), the same as API
  limits.
- `local` never goes below 1: one reconcile always keeps going.
- `local` is taken before the pop and covers the whole reconcile, so nothing is
  written on the object for it: the item waits in the queue. This replaced the
  first implementation's local deferrals and its quiet startup ramp (design
  §11 item 18).
- `memory.pressure` is no longer an input. It read 0.00 up to every OOMKill.
- Saturation bounds every reconcile, with or without a keyer.

Keep workers times the largest call well under the memory limit. The governor
can't rescue a controller whose workers can overrun it.

#### CPU step, re-measured 2026-11-13

The step of the 2026-11-13 change against the one before it, on GKE
(e2-standard-4, Kubernetes 1.36): 250m limit, 64 Greetings polled every 1s, 16
workers, each Observe spending 20ms of CPU and then waiting 400ms. Five 360s
runs per arm, order rotating, none discarded; figures from 40s on. The settings
and the bars were committed before the first run
(`hack/rlgov-measure/results/s1-settings.txt`), and
`hack/rlgov-measure/step_report.py s1` prints every run.

| Arm | CPU used (of 250ms/s) | CPU pressure (`some avg10`) | Observes/s | Mean `local` | Wall time of a call's 20ms of CPU | Restarts |
|---|---|---|---|---|---|---|
| governor off | 99.9% | 59.1 | 11.31 | — | 526ms | 0 |
| the step before (threshold 50) | 72.2% | 17.0 | 7.86 | 3.9 | 59ms | 0 |
| the new step (threshold 50) | 93.4% | 41.7 | 10.29 | 6.3 | 144ms | 0 |

The user's bars of 2026-11-08, for the new step:

| Bar | Measured | Met |
|---|---|---|
| CPU used at least 90% of the limit | 93.4% (median of 5) | yes |
| Pressure about 50 (read as 40 to 60) | 41.7 (mean of 5) | yes |
| Throughput at least 90% of governor off | 91.0% | yes |
| No restarts | 0 | yes |

- The five runs of the new step agree closely: 93% of the limit, 10.2 to 10.3
  Observes a second, pressure 41 to 42. The margins on pressure and throughput
  are thin.
- The step before it reproduces 2026-11-08: about 72% of the limit and 31% less
  throughput.
- Running nearer the limit costs latency: a call's CPU takes 144ms of wall time
  under the new step against 59ms under the old one, and 526ms with the
  governor off.
- The threshold stays provisional.

**At a 100m limit** (block `s2`, three runs per arm, the same workload; the
user set no bar there, so this is information). One call's 20ms of CPU is two
periods of quota at 100m.

| Arm | CPU used (of 100ms/s) | CPU pressure (`some avg10`) | Observes/s | Mean `local` | Wall time of a call's 20ms of CPU | Failed probes |
|---|---|---|---|---|---|---|
| governor off | 99.7% | 62.9 | 4.34 | — | 2204ms | 2 |
| the step before (threshold 50) | 72.8% | 34.8 | 2.95 | 2.0 | 187ms | 0 |
| the new step (threshold 50) | 88.5% | 48.2 | 3.67 | 2.9 | 293ms | 0 |

- The new step is better than the one before it here too, 84.4% of the
  ungoverned throughput against 68%, but it is under two of the 250m bars: CPU
  used (88.5% against 90%) and throughput (84.4% against 90%).
- No arm restarted. Only the ungoverned arm had failed liveness probes, one in
  each of two runs.

#### Capacity model, measured 2026-11-13 and 14

The CPU pressure step with the capacity model against the step alone, on GKE
(e2-standard-4, Kubernetes 1.36), on the workload above with 32 workers: 64
Greetings polled every 1s, each Observe spending 20ms of CPU and then waiting
400ms. 360s runs, order rotating, none discarded; figures from 40s on, medians
over the runs. Settings and bars were committed before each block's first run
(`hack/rlgov-measure/results/m5-settings.txt`, `m5b-`, `m10b-`), and
`hack/rlgov-measure/model_report.py` prints every run.

**At a 500m limit, where the workload saturates** (five runs per arm):

| Arm | CPU used (of 500ms/s) | CPU pressure (`some avg10`) | Observes/s | Mean `local` | Wall time of a call's 20ms of CPU | Cuts |
|---|---|---|---|---|---|---|
| governor off | 99.7% | 47.1 | 23.22 | — | 428ms | — |
| the step alone | 99.3% | 43.8 | 23.06 | 26.9 | 366ms | 19 |
| the step with the model, `CPUTarget` 0.9 | 91.0% | 3.8 | 20.02 | 8.9 | 23ms | 0 |
| the step with the model, `CPUTarget` 0.95 | 92.9% | 14.7 | 20.75 | 10.1 | 24ms | 4 |

- **It is a trade.** At the default target the model gives 86.8% of the step
  alone's throughput for calls 16 times faster, with `local` at 8.7 to 9.0 in
  all five runs against a computed knee of 8.8, and no cut.
- **It did not meet the bar set before the run** of at least 95% of the step
  alone's throughput, at 0.9 (86.8%) or at 0.95 (89.6%); the other four bars
  were met at both (wall time at least 20% lower, at least 85% of the limit
  used, `local` within 20% of the knee, no restarts). The user decided on
  2026-11-13 to ship it as this trade, opt-in.
- **The step alone hardly acts at 500m:** pressure stays under its threshold of
  50, so it runs at the limit like the ungoverned arm.
- **Slots are coarse here.** One reconcile in flight uses about 53m, a tenth of
  the limit: 9 slots use 91%, 10 use 96%, 11 saturate. With `CPUTarget` 0.95
  both 9 and 10 are within the model's 5% tolerance, and the five runs settled
  on one or the other (20.0 or 21.3 Observes a second, 23 or 40ms). At 0.9 only
  9 is.
- CPU per Observe is about 5% higher with the model (22.7ms against 21.6ms);
  the cause is not known.

**At a 1 CPU limit, where it does not** (three runs per arm): the ungoverned
arm uses 84% of the limit, so this block says nothing about saturation; it is
reported for what it shows.

| Arm | CPU used (of 1000ms/s) | CPU pressure | Observes/s | Mean `local` | Wall time of a call's 20ms of CPU |
|---|---|---|---|---|---|
| governor off | 84.2% | 18.8 | 39.21 | — | 76ms |
| the step alone | 84.9% | 15.3 | 39.35 | 31.1 | 70ms |
| the step with the model, `CPUTarget` 0.9 | 88.8% | 2.7 | 40.47 | 18.5 | 22ms |

- In two of the three runs the model settled at about 18 slots (knee 17.6):
  calls three times faster and no less throughput.
- **In the third it never moved** (`local` 31, 73ms, as the step alone): CPU
  use stayed under the target for the whole run, and under the target the
  model has no reason to lower anything. It settled lower in the other two
  only because the startup backlog took CPU use over the target once.

Not measured on a cluster: the share per controller with several controllers
(unit and stress tests, and an independent review, cover it), a workload of
slow reconciles, and any provider other than this harness.

#### CPU at the final code

Threshold 50, 1s sample, the CPU workload of the
[first measurement](#before-first-measurement-1s--090--095-local-starting-at-the-ceiling):
250m limit, 64 Greetings polled every 1s, 16 workers, about 100ms of CPU per
`Observe`. Each run lasted 180s, one at a time, in the order 50, off, 50, 50.
Means are from 40s on, after the startup ramp.

| Run | `cpu.pressure` some avg10 | Observes/s | Mean `local` | CPU used (of 250ms/s) | Liveness failures | Restarts |
|---|---|---|---|---|---|---|
| threshold 50 (3 runs) | 47%, 45%, 40% | 1.4, 1.7, 2.1 | 1.1, 1.1, 1.3 | 218, 217, 228ms | 1, 0, 0 | 0, 0, 0 |
| governor off (1 run) | 78% | 2.6 | — | 250ms | 3 | 0 |

- No run restarted, and the governor cut CPU pressure by about 30 points.
- **It costs throughput here:** 20 to 47% below the one governor-off run, with
  about 1,300 deferred calls per run. With a CPU limit below one core, one busy
  call already reads about 40 to 45%, so a second call goes over 50 and is cut,
  and at +1 per 30s `local` stays near 1 for as long as there is work.
  This is the behaviour CPU 50 was first measured with (2.0 Observes/s, 42%).
- The host was shared and busy, and the governor-off control is a single run,
  so read the throughput as a direction.
- With a 1s sample, each 2s step lands on a tick, and these runs stepped about
  every 2.5s, so the ramp to 16 takes closer to 37s than 30s.
- These runs did not retune the threshold.

**The CPU threshold stays 50, decided by the user.** Under a CPU limit below one
core, a single busy call reads about 40 to 45%, so a controller there runs
close to one call at a time. In the runs above that was 1.4 to 2.1 Observes/s
against 2.6 with the governor off, from one control on a busy host. If that's
too slow, raise the threshold or the CPU limit.

The sampler's own cost is below, with [the re-measurement](#re-measurement-of-the-memory-input).


#### Re-measurement of the memory input

These runs measured 250ms, 0.80/0.90, a slow start and +1 per clean sample, the
settings before the user's final decision. They are why the memory input is
experimental. The startup and recovery rules above came after them, and the
memory input has not been measured with those rules.

**The memory input did not prevent OOMKills on this workload.** It ran clean in
0 of 19 runs. The workload is harsh on purpose: 16 workers each holding 16 MiB
is 100% of the 256Mi limit before the controller's own memory, so it is
overcommitted by construction. These numbers come from the example provider
under that synthetic load, not from a real provider.

The setup and the memory workload are those of the first measurement below.
A run is clean with 0 restarts in 240s. CrashLoopBackOff caps restarts at about
5 in that time, so 4 or 5 means it crash-looped for the whole run. The host was
shared: other workloads were using several of its 8 CPUs, and host load
changed during the day. So only runs alternated in one block are comparable.

| Code and settings | How it ran | Runs | Clean | Restarts per run |
|---|---|---|---|---|
| New defaults | 5 at a time | 10 | 0 | 4, 4, 4, 3, 3, 4, 4, 4, 4, 2 |
| New code, old settings (1s, 0.90/0.95), the requested control | 5 at a time | 10 | 0 | 4 in every run |
| New defaults | alternating with the old code | 3 | 0 | 3, 4, 3 |
| Old code (1s, 0.90/0.95, starts at the ceiling, +1 per 30s) | alternating with the new defaults | 3 | 1 | 5, 0, 5 |
| New defaults | alternating with the diagnostic | 3 | 0 | 4, 4, 4 |
| Diagnostic: new defaults, but +1 per 30s after the first cut (a scratch build, not in the code) | alternating with the new defaults | 3 | 1 | 3, 1, 0 |
| New defaults | one at a time, CPU-contended host | 3 | 0 | 2, 2, 1 |
| New code, old settings | one at a time, CPU-contended host | 3 | 0 | 4, 4, 1 |
| Old code | one at a time, quieter host | 3 | 2 | 0, 5, 0 |
| New defaults with `GOMEMLIMIT=200MiB` | 5 at a time | 5 | 1 | 2, 2, 2, 0, 2 |
| Governor off with `GOMEMLIMIT=200MiB` | 5 at a time | 2 | 0 | 5, 5 |

The "CPU-contended" runs also had liveness kills, with CPU pressure of 24 to
39% on a workload that barely uses CPU; every other run's restarts were
OOMKills, apart from one liveness kill each in the `GOMEMLIMIT` off runs and one
in the block alternating with the diagnostic. So the comparison that counts
is the two alternating blocks.

The requested control reproduced the OOMs, but it is not the old behaviour: it
has the slow start and the per-sample ramp. That's why the old code is listed
separately.

- **`local` reached 1 in time, and the floor call still killed the container.**
  In 18 of the 19 runs the last sample before the first death captured read
  `local=1`, at 96 to 100% of the limit. Go keeps freed heap for a while,
  so one 16 MiB call lands on top of memory that is no longer in use but is
  still charged to the container. "One call always keeps going" (§7) can't hold
  there.
- **The ramp rebuilds the heap.** At +1 per 250ms, `local` is back at the
  ceiling 4 seconds after a cut, before the heap has shrunk. With +1 per 30s
  after the first cut, restarts fell from 4, 4, 4 to 3, 1, 0 on the same host.
  Three runs each: a direction, not a proof. That build's own OOMs came at
  `local=16`, before any cut.
- **The working set doesn't track load smoothly.** It sits on plateaus set by
  the Go GC's heap goal, then the next goal can pass the limit in one step, so
  the last sample before an OOM can read 66 to 79% with all 16 slots open. That
  happened under both old and new settings.
- **`GOMEMLIMIT` helped more than any governor setting.** With the new defaults,
  throughput rose from 2.1-2.6 to 6.3-7.2 Observes/s and restarts fell to 2 or
  fewer, but only 1 of 5 runs was clean. Without saturation it didn't help
  (5, 5), so the two work together. It is a chart setting, out of this library's
  scope (§7).

**Cold start.** 64 Greetings exist before the controller starts; each `Observe`
holds 16 MiB for 300ms.

| Code and settings | Runs | Clean | Restarts per run |
|---|---|---|---|
| New defaults (slow start) | 5 | 0 | 4, 4, 4, 4, 4 |
| New code, old settings | 2 | 0 | 4, 4 |
| Old code (starts at the ceiling) | 2 | 0 | 5, 4 |
| Governor off | 1 | 0 | 5 |
| New defaults with `GOMEMLIMIT=200MiB` | 3 | 0 | 3, 2, 3 |

**The crash loop was not gone.** At +1 per 250ms, `local` was 5 after one second
and 9 after two, and in one run the working set was at 91% by the third second.
That ramp was faster than the working set reacts. The user replaced it with +1
per 2s, which has not been measured against this workload.

**CPU at 250ms.** The first measurement's CPU workload, with the threshold at
50.

| Run | `cpu.pressure` some avg10 | Observes/s | Mean `local` | CPU used (of 250ms/s) | Liveness failures | Restarts |
|---|---|---|---|---|---|---|
| threshold 50 (3 runs) | 53% in each | 2.7, 2.6, 2.7 | 1.5 to 1.7 | 218 to 223ms | 1, 0, 0 | 0, 0, 0 |
| governor off (1 run) | 72% | 3.0 | — | 250ms | 1 | 0 |

No restarts, and 50 stays. Throughput was about 10% below the one governor-off
run, which is inside the spread the first measurement saw between off runs (1.6
and 2.7), and 11 to 13% of the CPU quota went unused, because `local` sits near
1. Remember that `avg10`
is a 10-second average: the 250ms period lets the working-set input react
faster, but CPU pressure reacts no faster than before.

**The sampler's own cost.** Process CPU over 60s against an idle baseline, in a
container reading real cgroup files, as a share of one core:

| Period | Inputs | Quieter host | Busier host |
|---|---|---|---|
| 1s (default) | CPU | 0.06 to 0.07% (3 runs) | not measured |
| 1s | CPU and memory | 0.04 to 0.10% (2 runs) | 0.8% (1 run) |
| 250ms | CPU | 0.13% (1 run) | not measured |
| 250ms | CPU and memory | 0.18 to 0.19% (2 runs) | 1.5 to 1.8% (2 runs) |

The same code differed about tenfold between the two sessions, and the cause is
not known. So 250ms with memory cost between 0.7 and 7% of a 250m CPU limit. The
default, 1s with CPU only, costs about 0.3% of that limit.

What the user decided from these results, and the follow-up work on the memory
input, are in §11 of the [design](./design-rate-limit-governor.md).

#### Before (first measurement, 1s / 0.90 / 0.95, local starting at the ceiling)

**Setup.** A kind cluster (node `kindest/node:v1.36.4`, Docker Desktop's
LinuxKit 7.0.12 kernel, cgroup v2 with PSI, 8 CPUs) ran one replica of a
measurement build of [greeting-controller](../examples/greeting-controller/README.md).
It had the same wiring, governor and keyer, with a synthetic-load `Observe`
and a per-second log of its own cgroup files. It ran 16 workers, so the
ceiling was 16, with a liveness probe on `/healthz` (period 2s, timeout 1s,
3 failures to restart). Each run lasted 120 to 240s.

**CPU.** Limit 250m. 64 Greetings polled every 1s. Each `Observe` does a fixed
amount of CPU work (3000 sha256 rounds over 64 KiB, about 100ms of CPU).

| Run | `cpu.pressure` some avg10 | Observes/s | Mean `local` | Liveness failures | Restarts |
|---|---|---|---|---|---|
| governor off (2 runs) | 74%, 80% | 1.6, 2.7 | — | 3, 1 | 0, 0 |
| threshold 25 | 42% | 1.8 | 1.0 | 1 | 0 |
| threshold 50 (default) | 42% | 2.0 | 1.1 | 0 | 0 |
| threshold 75 | 55% | 2.4 | 2.4 | 0 | 0 |

- With a CPU limit below one core, a single busy call already puts
  `some avg10` at about 40 to 45%. A threshold below that pins `local` at 1 for
  as long as there is work.
- 50 and 75 both removed the probe failures without lowering throughput.
  Throughput is CPU-bound here and varied between runs (1.6 and 2.7 Observes/s
  with the governor off).
- No run restarted, so this workload doesn't bound the threshold from above.
  50 stayed the default.

**Memory.** Limit 256Mi. Each `Observe` holds 16 MiB (6% of the limit) for 1s.
The poll interval is 500ms. Greetings are added 2 every 5s, so the memory in
flight grows over minutes.

| Run | Restarts (OOMKilled) in 240s | Observes/s |
|---|---|---|
| governor off | 5 (first OOMKill at about 31s, working set 85%, 5 to 8 calls in flight; then a crash loop) | — |
| soft 0.90, hard 0.95 (5 runs) | 0, 0, 1, 5, 5 | 2.1 to 2.8 in the clean runs |
| soft ratio 0.80, hard 0.95 (2 runs) | 0, 0 | 2.1, 2.2 |

- **`memory.pressure` `full avg10` stayed at 0.00 in every run, up to the
  OOMKill.** Anonymous memory with no swap gives the kernel nothing to
  reclaim, so there is no stall to measure before the OOM killer acts. This is
  why it was dropped as an input.
- **The working-set ratios did all the work, and 90% was too close.** The OOMs
  came between two 1s samples. The last sample before each one showed 85% with
  all 16 slots open, and the calls admitted in the next second crossed the
  limit. At 6% of the limit per call, 10% of headroom is less than two calls.
  A soft ratio of 80% was clean in both runs, which the "After" runs did not
  repeat.
- **A crash restarted at full capacity.** `local` started at the ceiling, so
  after an OOMKill the restarted controller met its whole backlog at once and
  could crash-loop. This is why `local` now starts at 1.
- **The working set lags.** Go keeps freed heap for a while, so after a cut the
  working set stays high for several samples and halves `local` again, down to
  1. Recovery was then +1 per 30s, so the controller ran at 1 to 4 calls while
  16 would have fit at the working set it settled at (30 to 55%). `local` now
  recovers by +1 per clean sample.

### Metrics

Recorded when `RateLimit.Metrics` is set (meter
`github.com/krateo-platformops/provider-runtime`):

| Instrument | Kind | Attributes | Meaning |
|---|---|---|---|
| `provider_runtime.ratelimit.deferrals` | counter | `key`, `cause` (`throttled`, `capacity`) | External calls the governor deferred on a rate-limit key: `throttled` while a key is held after a refusal, `capacity` when a key's capacity is full. `key` is the key that stopped the call. The local saturation capacity defers nothing since it moved into the queue; it shows as `ratelimit.local.capacity`. |
| `provider_runtime.ratelimit.signals` | counter | `key`, `kind` (`throttled`, `advisory`) | Signals providers reported that changed a key's state. Healthy quota reports are not counted. |
| `provider_runtime.ratelimit.hold_clamped` | counter | `key` | Throttled signals whose deadline was past `MaxHold` and was cut to it. Every cut counts, including the ones not logged. A key that keeps rising here has a server asking for holds longer than the cap. |
| `provider_runtime.ratelimit.capacity` | observable gauge | `key` | Current concurrency the governor allows for the key: the number operators used to tune by hand. |
| `provider_runtime.ratelimit.seconds_to_reset` | observable gauge | `key` | Seconds until a throttled key's hold lifts; 0 when it isn't held. |
| `provider_runtime.ratelimit.local.capacity` | observable gauge | none | Current process-wide capacity the controller's own saturation allows. With saturation on it starts at 1 and ramps up per clean sample. With saturation off it reports nothing: no local capacity is enforced then. |
| `provider_runtime.ratelimit.saturation.input` | observable gauge (`%`) | `input` (`cpu_pressure`, `memory_working_set`) | Each enabled input's last value: the share of the last 10s in which some task waited for CPU for `cpu_pressure` (from `cpu.pressure`'s `some total`; over a shorter span in a governor's first 10s), the share of `memory.max` for `memory_working_set`. A disabled input has no data point: 0 would read as healthy. |
| `provider_runtime.ratelimit.saturation.input.enabled` | observable gauge | `input` | 1 when the input is read, 0 when it is disabled (no cgroup v2, no PSI, `memory.max` is `max`, saturation off, or, for `memory_working_set`, the experimental option unset). |
| `provider_runtime.ratelimit.local.in_flight` | observable gauge | `controller` | Local slots the controller's queue holds now. `controller` is the gated queue's name. Reported with saturation on, like the next four. |
| `provider_runtime.ratelimit.local.guaranteed` | observable gauge | `controller` | The share of the local capacity the controller's queue is guaranteed: the capacity divided equally among the gated queues, at least 1. |
| `provider_runtime.ratelimit.local.waiting` | observable gauge | `controller` | Items ready to run and waiting for a slot: the demand the local capacity holds back. |
| `provider_runtime.ratelimit.local.arrivals` | observable counter | `controller` | Items that became ready to run. An item added again while it waits counts once; one added while it is being reconciled counts when that reconcile ends. |
| `provider_runtime.ratelimit.local.cuts` | observable counter | `input` (`cpu_pressure`, `memory_working_set`) | Times the input's step lowered the local capacity. A lowering by the capacity model is not a cut. |
| `provider_runtime.ratelimit.cpu.limit` | observable gauge (`{cpu}`, cores) | none | The CPU limit read from `cpu.max` at the last sample. Reported with saturation on; no data point with no limit. |
| `provider_runtime.ratelimit.local.model_capacity` | observable gauge | none | The capacity model's capacity `M`; local capacity is the lower of its floor and the step's. No data point while the model doesn't apply (option off, no CPU limit, a limit under `MinCPULimit`, or `cpu.stat` unreadable); the same holds for the four below. |
| `provider_runtime.ratelimit.cpu.used` | observable gauge (`{cpu}`, cores) | none | CPU the container used over the model's last window. No data point until a window has ended. |
| `provider_runtime.ratelimit.cpu.background` | observable gauge (`{cpu}`, cores) | none | CPU the container uses with no reconcile in flight: the lowest use among the intervals of the last 10 minutes in which none was, and 0 while there is none. |
| `provider_runtime.ratelimit.cpu.per_reconcile` | observable gauge (`s`) | none | CPU time one reconcile used, over the last window with completions: the CPU above the background divided by the reconciles completed. No data point until there was one. |
| `provider_runtime.ratelimit.cpu.required` | observable gauge (`{cpu}`, cores) | none | The CPU limit at which the work arriving now would run at `CPUTarget`: the background plus `cpu.per_reconcile` times the arrivals per second of the last window, divided by `CPUTarget`. An estimate from the same proportionality as the model, not a measurement. Above `cpu.limit` it says the controller would use more CPU if it had it, which CPU use alone can't: a controller that limits itself sits at the target whether ten items are waiting or ten thousand. **With a standing backlog it is a lower bound:** an item that is requeued arrives again only after its reconcile ends, so the arrivals follow the completions, and the measured value sat just above the limit (about 517m at 500m) while 34 items waited. Read it with `local.waiting`, which is the unmet demand itself. |

A missing input disables that input only. It is logged once at Info, and the
other inputs still apply.

Recorded by `*telemetry.Metrics` for every reconciler that has it
(`WithMetrics`), next to the other `provider_runtime.reconcile.*` instruments:

| Instrument | Kind | Attributes | Meaning |
|---|---|---|---|
| `provider_runtime.reconcile.error.unrecognised` | counter | `type` | Errors of the provider's code whose text the runtime did not recognise, by the Go type of the innermost error. At most 50 different types have a label; later ones count as `other`. An error that was recognised (an API error, a deadline, a fixed text) is not counted. See [texts of errors](#texts-of-errors). |

## Opt in to status.observedGeneration

Since v1.30.0 the reconciler can record, in `status.observedGeneration`, the
`metadata.generation` a pass observed, so a reader can tell that a `Ready=True`
describes the current spec and not an older one. Krateo's composition rollup and
the Helm 4 wait in krateo plumbing read it. It is opt-in, per kind; a kind that
does nothing behaves exactly as before.

1. **Declare the field in the kind's own status**, at the top level, beside the
   inlined `ConditionedStatus` (a status that already has such a field, with the
   same meaning, skips this):

   ```go
   type GreetingStatus struct {
       prv1.ConditionedStatus `json:",inline"`
       ObservedGeneration int64 `json:"observedGeneration,omitempty"`
   }
   ```

   The field is per kind, not on `ConditionedStatus`, because kinds that already
   declare it would shadow an embedded one and it would never be serialized.

2. **Implement `resource.GenerationObserver`** on the managed type over it:

   ```go
   func (g *Greeting) GetObservedGeneration() int64  { return g.Status.ObservedGeneration }
   func (g *Greeting) SetObservedGeneration(n int64) { g.Status.ObservedGeneration = n }
   ```

3. **Regenerate the CRD** so `status` carries `observedGeneration` (integer,
   format int64); a hand-written CRD needs it added (see
   [greeting-controller](../examples/greeting-controller/crd.yaml)). Without
   it the API server prunes the value: harmless, with no extra write (every
   pass already ends in one `Status().Update`), but it never reads back.

When it is written: on every status write of a pass whose external `Observe`
returned without error or with a `ReadyAssessed` error (since v1.34.0), with the
generation that pass read at its start, if
`Ready`, as it stands at the write, is not `True`, or `Observe` reported the
resource up to date, or `Ready` is `UpdateWithheldByPolicy` (the runtime's own
verdict on this spec). The rule: never record a generation beside a `Ready=True`
that `Observe` itself reported as not matching that generation's spec. So an
error from `Create` or `Delete` still advances it (`Ready` there is `Creating`
or `Deleting`), a refusal (`Observe` sets `Ready=False`) advances it whether
`Update` runs or is withheld, and a create withheld by policy advances it.
When it is not written: a deferral (also one after `Observe`), a pause, a
`Connect` error or an `Observe` error that isn't wrapped with `ReadyAssessed`
(since v1.34.0 a wrapped one is judged, see below), any pass that returns
before `Observe`, and a pass with `Ready=True` and an out-of-date `Observe` (the
external resource works, at
the old spec): whether `Update` succeeds or fails, or the finalizer can't be
added. The value then stays at the last completed pass, behind the generation,
never ahead, and the next pass, whose `Observe` reports up to date, advances it.
After a successful `Update` the pass requeues after the poll interval (`1m` by
default), unless the status write's own watch event brings the next pass sooner,
so the field lags by up to one poll interval.

Since v1.33.0 a pass can opt out of the record. A kind whose `Observe` can judge
something other than the current spec (its clients are connected to a target the
spec no longer names, the object is being deleted and the kind promises not to
advance the generation while deleting, a drift path sets a not-`True` `Ready`
without judging the spec) sets `ExternalObservation.GenerationNotObserved`. The
runtime then records `observedGeneration` on no write of that pass: not the
immediate status write, nor a write after `Create`, `Update` or `Delete`, nor a
deferral or error path after `Observe`; the value stays where the last pass left
it. The annotations digest is still stamped by its own rules. The default,
false, is the rule above, and the field has no effect on a kind that doesn't
implement `resource.GenerationObserver`.

Since v1.34.0 an `Observe` error wrapped with `reconciler.ReadyAssessed` is a
judged pass for the record: the provider set `Ready` itself, so the verdict is
about the current spec even though `Observe` also returned an error. The runtime
reads `ResourceUpToDate` and `GenerationNotObserved` from the observation
returned with the error (its other fields are ignored) and applies the rule
above: the generation is recorded when `Ready` isn't `True`, when `Ready` is
`True` and `ResourceUpToDate` is set, or when `Ready` is
`UpdateWithheldByPolicy`, and never when `GenerationNotObserved` is set. An
empty observation therefore records it only when `Ready` isn't `True`. No
`Create`, `Update` or `Delete` runs, `Synced` is `ReconcileError` and the error
is returned, as before. A `Connect` error, wrapped or not, and an `Observe`
error that isn't wrapped stay unjudged and record nothing. A provider that
refuses a spec sets a real verdict and returns `ReadyAssessed(err)`, so
`observedGeneration` no longer lags behind a current refusal.

Wrap only when `Ready` was set on that call. Wrapping without setting it now
also records the generation and stamps the digest beside a `Ready` that may be
stale. On a deleting path, an empty observation with a `ReadyAssessed` error
records the generation too (`Ready` isn't `True`); a kind that promises not to
advance its generation while deleting must set `GenerationNotObserved` on that
observation.

`Observe` must not change the managed object's `metadata.resourceVersion` or
`metadata.generation` (decided 2026-12-07). It may read the live object, but
copying a fresh read over `managed` (`fresh.DeepCopyInto(managed)`) replaces
both. The status write carries `managed`'s `resourceVersion` as its
optimistic-concurrency precondition, and the runtime records the generation it
read at the start of the pass. With the metadata kept, a stale cache makes the
write a Conflict: nothing is persisted, the pass ends and the item is requeued,
and the next pass records the right generation. With the metadata replaced by a
live read, the write succeeds against the live `resourceVersion` beside the
pass-start generation, so a `Ready` about a newer spec is persisted next to an
older `observedGeneration`. A provider that wants a fresher view than the cache
reads live to judge, leaves `managed`'s metadata alone, and lets the
conflict-and-requeue handle the lag. Late-initializing spec fields
(`ResourceLateInitialized`) and setting conditions stay allowed.

## Opt in to status.observedAnnotationsDigest

Since v1.31.0 the reconciler can also record, in
`status.observedAnnotationsDigest`, the digest of the judged annotations the
`Ready` condition was decided with. An edit of `krateo.io/paused`,
`krateo.io/management-policy` or another judged annotation doesn't bump
`metadata.generation`, so `observedGeneration` can't tell a reader that a
`Ready` postdates it. A reader (the Helm 4 wait in krateo plumbing, Krateo's
composition rollup) compares the stamp with the digest of the live annotations
(`conditions.JudgedAnnotationsDigest`, over `conditions.JudgedAnnotations()`,
both in krateo plumbing): different means the verdict is still to come, absent
means the rules from before. It is opt-in, per kind, and builds on the opt-in
above.

1. **Declare the field in the kind's own status**, beside `ObservedGeneration`
   (never on `ConditionedStatus`, for the shadowing reason above):

   ```go
   ObservedAnnotationsDigest string `json:"observedAnnotationsDigest,omitempty"`
   ```

2. **Implement `resource.AnnotationsDigestObserver`**, which embeds
   `GenerationObserver`: a kind can't opt into one without the other.

   ```go
   func (g *Greeting) GetObservedAnnotationsDigest() string  { return g.Status.ObservedAnnotationsDigest }
   func (g *Greeting) SetObservedAnnotationsDigest(d string) { g.Status.ObservedAnnotationsDigest = d }
   ```

   Make sure the type's `DeepCopyObject` copies both status fields: the cache
   hands the reconciler a copy.

3. **Regenerate the CRD** so `status` carries `observedAnnotationsDigest`
   (string); a hand-written CRD needs it added (see
   [greeting-controller](../examples/greeting-controller/crd.yaml)). Without it
   the API server prunes the stamp.

4. **OR `reconciler.JudgedAnnotationsChangedPredicate` into the kind's `For`
   predicate** if it filters annotation-only updates (for example
   `predicate.GenerationChangedPredicate`):
   `For(&Greeting{}, builder.WithPredicates(predicate.Or(existing, reconciler.JudgedAnnotationsChangedPredicate)))`.
   It passes an Update when any judged annotation was added, removed or changed,
   and filters the rest; without it an edit never reaches the reconciler and the
   stamp stays stale, so readers wait on it until their timeout.

**What is stamped.** Per status write, by what the write means. The digest is
stamped when the pass reached a verdict with the annotations in view: `Observe`
returned without error (also when `Ready` equals the one read, so a re-judged
`Ready` gets a fresh digest, and also when the pass then defers before `Create`,
`Update` or `Delete`; `observedGeneration`'s exclusions don't apply to it), a
paused pass, or a pass that reported an invalid policy. Since v1.34.0 an
`Observe` error wrapped with `reconciler.ReadyAssessed` counts too: the provider
set `Ready` itself, so the digest is stamped beside it. It is computed from the
object in memory, the one the pass read plus the runtime's own annotation writes
of that pass, never from a re-fetch. It is cleared (omitted) when `Ready`
changed without a verdict, such as the `NotObserved` a `Connect` error or an
`Observe` error that isn't `ReadyAssessed` writes. It is left as it is when
`Ready` is byte-identical to the one read and nothing was judged, such as a
governor deferral before `Observe`.

**New `Ready` writes, for a kind that opted in only.** A paused pass whose spec
changed since `Ready` was decided (`metadata.generation` above
`GetObservedGeneration`) writes `Ready=Unknown`/`ReconcilePaused` and records
`observedGeneration` in the same write; with no spec change pending it keeps
`Ready`. `Synced` stays `ReconcilePaused` either way. A pass whose
`krateo.io/management-policy` or `krateo.io/deletion-policy` doesn't parse writes
`Ready=False` with the reason of its `Synced` report (`ManagementPolicyInvalid`,
`DeletionPolicyInvalid`). The invalid deletion policy fails fast (decided
2026-12-06): `Ready=False`/`DeletionPolicyInvalid` on every pass, live healthy
objects included, even though create and update still work. The declared
deletion behaviour can't be honoured, and the only time a person can fix it
cheaply is before the delete: at delete time the external resource has already
been kept. So the verdict is "misconfigured, fix the annotation", and it
surfaces at install. It also overwrites `Ready=Deleting` on a deleting object,
which is fine, because a Helm delete waits for the object to disappear, not for
`Ready`. The runtime retracts its own Ready reasons when their cause is gone
(unpaused, policy fixed): `Ready` resets to `NotObserved` until `Observe` sets
it. That applies to every kind, and only `Ready`'s reason is checked. A kind
that didn't opt in writes exactly what it wrote before.

**Before opting a kind in,** make sure every cluster it runs on has a Krateo
composition controller that classifies `Ready=Unknown`/`ReconcilePaused` as
healthy and `Ready=False`/`ManagementPolicyInvalid` and `DeletionPolicyInvalid`
as failed: core-provider 2.13.162 or later.

## Runtime switches: annotations on managed resources

Set by users/operators on each managed CR, honored by the reconcile loop
(`pkg/meta`):

| Annotation | Values | Effect |
|---|---|---|
| `krateo.io/paused` | `"true"` | Skips reconciliation and sets the `ReconcilePaused` condition. |
| `krateo.io/management-policy` | a comma-separated set of `observe`, `create`, `update`, `delete` (e.g. `observe,create`), or one of the presets `default` \| `observe-create-update` \| `observe-delete` \| `observe` | Restricts which external actions the provider may take. See [management policy](#management-policy). |
| `krateo.io/deletion-policy` | `delete` (default) \| `orphan` | Whether external-resource deletion follows CR deletion. `orphan` always keeps the resource; any other value keeps it too. Whitespace around the value is ignored: `"delete\n"` is `delete`. |
| `krateo.io/connector-verbose` | `"true"` | Signals the external client to enable verbose behavior (`meta.IsVerbose`). |
| `krateo.io/external-name` | string | The resource's identity in the external system; set by `Create` implementations, readable via `meta.GetExternalName`. |
| `krateo.io/external-create-pending` / `-succeeded` / `-failed` | RFC3339Nano, in UTC | Managed by the reconciler's create-tracking guard — not for hand-editing. They are **history, not state**: each is the time of the last attempt of its kind, so a `failed` marker doesn't mean the create is failing now. Judge an object by its `Ready` and `Synced` conditions, not by these. Compare them as parsed times, never as strings: trailing zeros of the fraction are dropped, so string order isn't time order. Other writers of the same annotation names may use second precision or a zone offset, so a reader should parse with a layout that accepts both. Markers aren't rewritten on upgrade, so one object can carry a marker written with an offset by an earlier release and its clearer written in UTC by a later one. |

## Credential use (`credentialuse.KindOptions`, `SharedOptions`)

For a connecter that implements `reconciler.CredentialRefsProvider`; see
[usage](./usage.md#credential-use) and
[the design](./design-credential-use-finalizer.md). A zero field takes the default.

| Setting | Default | Meaning |
|---|---|---|
| `KindOptions.Protected` | `Secret`, `LabelScoped` | The kinds the refs may name, each with a watch mode: `LabelScoped`, `PerName` (`resourceNames` RBAC, needs `SharedOptions.IndexNamespace`). `PerNamePoll` is refused by `Track`. |
| `ProtectedKind.Content` | off | For refs with a `Next`; this release refuses chains, so leave it off. |
| `KindOptions.MaxDepth` | 3 | Levels of `Next` followed; none in this release. |
| `KindOptions.DeletionGrace` | 60s | How long a protected object that is being deleted, in a live namespace, is kept for its users before only those being deleted keep it (§5). |
| `KindOptions.ProbeInterval` | 15s | The missing-ref prober's tick (§10.3). |
| `KindOptions.DisownInterval` | derived: `max(60s, ⌈span / (DisownPasses − 1)⌉)`, where span = `max(2 × TimeoutBound, TimeoutBound + LandingMargin)`, `TimeoutBound` is the kind's largest reconcile or request timeout and `LandingMargin` is 60s (`shared.go:1237-1238`, `:1296-1310`) | Disown's pass interval; published on the holder CRD, validated against the provider's reconcile timeout when set. |
| `KindOptions.DisownPasses` | 5 | Consecutive zero passes before Disown settles. |
| `SharedOptions.IndexNamespace` | none | Where PerName indexes live (installer's `krateo-credential-use`). |
| `SharedOptions.IndexMaxLines` | 2000 | Cap of each index, in lines. |

Switches and labels, all under `credential-use.krateo.io/`:

| Key | On | Meaning |
|---|---|---|
| `allow-holders-from` | a Secret or a Namespace | The namespaces whose holders may hold it, comma-separated; `*` on a Secret only. |
| `disown` | a holder CRD | `all`, or a comma-separated list of protected kinds: stop protecting. |
| `config`, `index` | a holder CRD | Written by the runtime, don't edit: the settings every process of the kind shares (written once; a process that disagrees refuses to start), and the pointer to the kind's index (`names.go:50-68`). |
| `rebuilt` | an index ConfigMap | Written by the runtime, don't edit: `<uid>/<kinds>`, set when a rebuild from the records completed. |
| `held-count`, `disown-settled` | a holder CRD | Written by the runtime. Disown has settled when `disown` is set and not empty, `disown-settled` equals it and `held-count` is `"0"`. |
| `vouched`, `vouched-index` | an index ConfigMap | An operator's vouch for what Disown can't read: `<ns>/<Kind[.group]>/<name>` or `<ns>/<Kind[.group]>/*`, and `<uid>/<kinds>`. |
| `refs.v1`, `unheld` | a holder | The runtime's record and its list of refs not held. Don't edit. |
| `held`, `k-<hash>` (labels) | a protected object | The marker labels the informers select by. |

The defaults are `credentialuse.DefaultDeletionGrace`, `DefaultProbeInterval`,
`DefaultDisownInterval`, `DefaultDisownPasses` and `DefaultMaxDepth`.
