---
type: Log
title: provider-runtime — log
description: Curated chronological history of provider-runtime — notable changes and decisions, newest first.
resource: github.com/krateo-platformops/provider-runtime
tags: [library, history]
timestamp: 2026-11-28T00:00:00Z
---

# Log

Curated history — notable changes and decisions, newest first. Full release
notes live in GitHub Releases; the mechanics are in [release](./release.md).

## 2027-01-01 — clearer texts for an unresolved create and for finalizers (ships with the next release)
- "cannot determine creation result" no longer asks anyone to remove
  `krateo.io/external-create-pending`: the runtime looks the external resource
  up again and tries a create again only after the recovery grace period
  ([overview](./overview.md)).
- A finalizer that can't be added or removed now says so. It used to read
  "cannot determine creation result" or "cannot update managed resource
  status". **A search or an alert on those texts needs the new ones**:
  "cannot add finalizer" and "cannot remove finalizer".

## 2026-12-31 — v1.38.2: OpenTelemetry 1.48.0
- The OpenTelemetry modules and the OTLP exporters move from 1.47.0 to 1.48.0,
  and `golang.org/x/tools` to the version they need. No source change.

## 2026-12-31 — v1.38.1: a provider's own cleanup with credential use
- It has the fix in the entry below and nothing else in the code. Its tag
  message also names OpenTelemetry 1.48.0; that update is in v1.38.2.

## 2026-12-27 — cleaning up when an object is deleted (in v1.38.1)
- With credential use, a deleted object that still carried the record but no
  longer the runtime's finalizer had the record removed without a call of
  `RemoveFinalizer`. It is now called after that write; the library's own
  finalizers write nothing then.
- A provider releases state of its own in the `RemoveFinalizer` of a finalizer
  that embeds the runtime's: the orphan path calls no `Connect`, `Observe` or
  `Delete`
  ([usage](./usage.md#cleaning-up-when-an-object-is-deleted)). Tests in
  `pkg/reconciler` run the recipe against an API server.

## 2026-12-26 — usage guide: numbers and own error types in error messages (no release)
- The guide says which numbers go into the text and which into a log field, and
  how an error type of your own gets a public text: `Unwrap` returns a sentinel
  made with `errortext.New`
  ([usage](./usage.md#the-public-text-of-an-error)). Examples in `pkg/resource`
  run these.
- Nothing in the code changed.

## 2026-12-26 — v1.38.0: the wait after an error is an option
- `controller.Options.MinErrorRetryInterval` and `MaxErrorRetryInterval` set
  the wait of each controller's queue; unset, it is 1s to 60s as before.
- **Check your `GlobalRateLimiter`.** It is asked on every pass.
  `NewGlobalExponential` there makes objects that change often wait although
  nothing failed; its comment and the guide now say so, and its behaviour is
  unchanged ([usage](./usage.md#the-wait-after-an-error-and-the-total-rate)).

## 2026-12-26 — usage guide: naming objects in error messages (no release)
- plumbing v1.150.0 -> v1.153.0: `errortext` has `Newf`, `Withf` and the
  method `Withf` on a sentinel, with arguments made by `Of`.
- The guide says how to use them, how to order `Wrap` and `With`, what becomes
  of a step name and of an error type without `Unwrap`
  ([usage](./usage.md#the-public-text-of-an-error)). Examples in `pkg/resource`
  run these.

## 2026-12-26 — usage guide: declare a provider's own errors before v1.37.0 (no release)
- **The guide was misleading.** It said to avoid `errors.New` "with a text that
  has values in it". An `errors.New` with a fixed text is shown as its type too.
- It now has the steps for a provider that moves to v1.37.0: find its own
  sentences, declare them with `errortext`, test the texts, look at the metric.
  It also says that a test can't count status updates that change nothing,
  since v1.36.0 ([usage](./usage.md#the-public-text-of-an-error)).
- Nothing in the code changed.

## 2026-12-25 — usage guide: the fake client's resourceVersion (no release)
- controller-runtime's fake client raises `resourceVersion` on an `Update` that
  changes nothing, client-go's object tracker never sets it, and a real API
  server keeps it. The guide says how to test for "nothing written" and "nothing
  changed" instead ([usage](./usage.md#testing-with-controller-runtimes-fake-client)).

## 2026-12-25 — v1.37.0: error messages are shorter and uniform
- **Error messages are shorter and uniform: for people who read conditions,
  events and logs.** Every error from the provider's code, and every request of
  the runtime's own about the managed resource, is made into one public text
  where it comes in, and the condition, the event, the log, the span, the error
  hook and the returned error show that text. The API's errors show their code
  and reason; others show the Go type of the innermost error. The runtime's own
  requests say what they did (`get`, `update`, `update-status`, `annotate`).
  `ExternalObservation.Diff` is logged as its length. The logs, events and
  texts of `pkg/credentialuse` show the public text, and the library's
  sentinels (`ErrHolderConflict`, `ErrNotHeld`, `ErrCreateWithheldByPolicy`,
  ...) are fixed-word errors. Texts of tests and of consumers that compare
  error messages change.
- **For authors of providers.** `errors.Is`, `errors.As` and the Kubernetes
  predicates still work through the public text. Write your own words with
  `errortext.New` and `errortext.With` instead of `fmt.Errorf`
  ([usage](./usage.md#what-an-externalclient-error-may-contain)). New option
  `WithErrorTexts`, a log line and a metric for an error that was not
  recognised ([configuration](./configuration.md#texts-of-errors)). A status
  conflict's `Status()` is the public status.
- **Behaviour changes.** `resource.IsAPIError` and `IsMissingReference` use
  `errors.As`, so they now see through wrappers, which changes what they return
  for a wrapped error (an API error under `fmt.Errorf("...: %w")` is now one).
- **Where an error is diagnosed and counted.** The library's own finalizers
  and critical annotation updater (`NewAPIFinalizer`, `NewMultiNameAPIFinalizer`,
  `NewMigratingAPIFinalizer`, `NewRetryingCriticalAnnotationUpdater`) are the
  runtime's own requests, given with an option or not; a type of the provider's,
  even one that embeds them, is the provider's code. A failing `RateLimitKey` is
  counted once per object, and a failing `CredentialRefs` once per pass. A
  credential-use setup error shows its public text, with the words that say what
  to grant or do. A metrics recorder without `IncUnrecognisedError` is said once
  at the start (embed `*telemetry.Metrics`).

## 2026-12-24 — test helper for controller-runtime's fake client: typed status writes (no release)
- **What was wrong in the v1.36.0 entry.** It says a controller-runtime fake
  client needs no change. That holds for the writes of the object, not for the
  status write in one case. Measured with controller-runtime v0.25.2, with
  its default tracker and with client-go's: after a status write of the
  runtime, which is unstructured, a typed `List` fails with `can't assign or
  convert unstructured.Unstructured into <Kind>` when the stored object has no
  TypeMeta. That is so when it was given as a struct literal (`WithObjects`; with
  client-go's tracker also `Create`, with the default one a typed `Create` does
  not lead to it) and nothing of the runtime wrote it before, or when the last write
  of the object was a typed `Update`, whatever the fixture had. A write of the
  object by the runtime (a finalizer) gives it the TypeMeta until the next
  typed `Update`; a typed status write or a typed `Patch` changes nothing. So
  setting the TypeMeta of the fixtures is not enough. The cause is in the fake
  client, which on a status update rebuilds the object from the stored one and
  loses apiVersion and kind; a plain unstructured `Status().Update` does the
  same. A real API server is not affected as far as the code shows (read, not
  measured).
- **The remedy: `test.TypedStatusWrites(fakeClient)`** in `pkg/test`. It hands
  the fake client the Go type for a status write of an unstructured object and
  puts the answer back, so nothing changes for the caller. Everything else goes
  through. The comment says how to put it together with your own
  `interceptor.Funcs`. Its tests keep the red control: when controller-runtime
  fixes this, they say the helper is no longer needed.
- Nothing else in the code changed.

## 2026-12-24 — usage guide: going back to an earlier release, the managed finalizer (no release)
- **docs/usage.md** has a new section with what was measured: a provider moved
  between v1.8.2, v1.27.0 and v1.36.0 on an API server 1.36.2, in six ways. Going
  back from v1.36.0 to v1.8.2 leaves every deletion hanging, with no error and
  with the external resource already gone; going back to v1.27.0 is clean. The
  section has the check and the manual patch, and a recipe for one release
  (`NewMultiNameAPIFinalizer` with the old name) that makes going back clean.
  It also says what was not measured: several replicas or a change of leader
  during the update, and the versions between the three.
- **Two sentences were wrong and are corrected**, in the design note and in the
  v1.27.0 and v1.28.0 entries below: an old release does not repair a live
  object by adding the old name. The object then carries both names, and the old
  release's remove strips only its own, so the deletion hangs all the same.
- Nothing in the code changed.

## 2026-12-24 — v1.36.0: writes keep the fields the Go type doesn't know (#218)
- **Before you upgrade: the role needs `get`, `list`, `watch` and `update` on
  every kind** (`patch` is not needed). A write now reads the stored object
  first. Without `get`, a pass fails with `Forbidden` at its first write, also
  when the status turns out to be unchanged. Nothing is written, and there is no
  fallback to the old write, which would bring the silent loss back.
- **What was wrong.** A controller whose Go type is older than the stored CRD
  sent the whole typed object whenever only metadata changed: a spec field it
  didn't know was deleted, or the API server refused the write, which for the
  finalizer's removal left the object in deletion for good.
- **What changed.** `resource.UpdateKeepingUnknownFields` reads the stored
  object and sends only what the caller changed, on top of it. The finalizers
  (`APIFinalizer`, `MultiNameAPIFinalizer`) and the reconciler's writes of the
  object (create-pending and its removal, late initialization, the
  credential-use record's removal) use it. A write that changes nothing sends
  no `update`.
  The status write does the same (`UpdateStatusKeepingUnknownFields`) and keeps
  unknown status fields. If its read fails, the pass fails with `cannot update
  managed resource status: <the read's error as a public text>` and sends
  nothing.
- **What isn't kept.** A list the caller changed (finalizers, a slice of
  structs) is replaced as a whole, so unknown fields inside its items are lost.
- **Where the extra read goes.** With `WithAPIReader(mgr.GetAPIReader())` to
  the API server; the reconciler hands that reader to a finalizer and a
  critical-annotation updater that implement `resource.ReaderAware`. Without
  it, through the write's own client: live with a manager's default client,
  cached (and possibly stale) only with `Cache.Unstructured=true`. It costs one
  more read per write against the client's own rate limit (QPS and Burst).
- **A conflict stays a conflict.** The read is only compared with the caller's
  object (`resourceVersion`, UID); nothing is resolved by reading again. The
  error is the API server's conflict (`IsConflict` is true); test it with
  `IsConflict` or `errors.As`, not a type assertion. The exception is
  `UpdateCriticalAnnotations`, which writes on top of the current version as
  before (with the UID check of v1.35.0).
- **What breaks in tests.** These writes now use an `*unstructured.Unstructured`.
  `pkg/test.MockClient` with `MockScheme` set hands its mocks the unstructured
  object (without `MockScheme`, the typed one as before). An `interceptor.Funcs`
  that casts the argument of `Get`, `Update` or `SubResourceUpdate` to the typed
  object panics; a `Get` double must fill an unstructured object too:

      if u, ok := obj.(*unstructured.Unstructured); ok {
          m, _ := runtime.DefaultUnstructuredConverter.ToUnstructured(stored)
          u.SetUnstructuredContent(m)
          return nil
      }

  A test that counts `Update` calls no longer sees one for a write that changes
  nothing; a late-initialization test must change a field. A controller-runtime
  fake client needs no change for the writes of the object, but see the entry
  of 2026-12-24 above (test helper for the fake client) for the status write.

## 2026-12-24 — usage guide: two traps in a provider's own writes (no release)
- **docs/usage.md** now says what to avoid when a status field changes on every
  pass (each change is a watch event that overtakes the back-off) and when
  `Delete` sends its request again on every pass while the external resource is
  being deleted. Nothing in the code changed.

## 2026-12-24 — Go 1.26.12 and golang.org/x/net v0.64.0 (no release)
- **Two published flaws in Go are closed**: GO-2026-7051 (IDNA processing in
  `net/http` and `x/net/idna`) and GO-2026-7052 (`httputil.ReverseProxy` with
  many trailers). Both cost CPU. The `toolchain` line moves from go1.26.10 to
  go1.26.12, `golang.org/x/net` from v0.62.0 to v0.64.0, and the other
  `golang.org/x` modules follow. The `go` line stays at 1.26.0.
- **What it means for a program that uses this library.** The next release
  brings `x/net` v0.64.0 with it. The standard library doesn't come from a
  dependency: build with Go 1.26.12 or 1.27.5, or newer, and check the binary
  with `go version -m`.
- **It ships with the next release.** No tag is cut for it.

## 2026-12-24 — plumbing v1.149.0 (no release)
- **The plumbing dependency moves from v1.134.0 to v1.149.0.** Of the packages
  this library imports only `conditions` changed, and there only the terminal
  table: `DispatchedButNotObserved` is no longer terminal (v1.135.0),
  `ChartDigestNotEnforceable` (v1.136.0) and `CompositionCRDTooLarge`
  (v1.141.0) are. provider-runtime writes none of the three.
- **It changes no runtime behaviour.** No condition, event, requeue, log level
  or API changes, and the Kubernetes and controller-runtime versions stay
  where they are.
- **It ships with the next release.** No tag is cut for it.

## 2026-12-24 — v1.35.0: SecretKeySelector and ConfigMapKeySelector describe what to fill in; critical annotations stay on their own object
- **#215: how to have an object reconciled again at a given time** is
  documented: `WithPollIntervalHook`, with an example and what to watch.
  Nothing in the code changed but the option's comment.
- **`docs/configuration.md`** no longer calls the tracing settings
  "unreleased": they shipped in v1.14.0.
- **#213: `UpdateCriticalAnnotations` never writes onto another object of the
  same name.** If the object read again has a different, non-empty UID than the
  supplied one, nothing is written, the supplied object is left as it was, and
  the error says so (not retried). An empty UID on either side behaves as
  before. Only reachable if a finalizer is removed by hand while `Create` runs
  and a new object takes the name.
- **The credential-use re-read after the record write does the same.** If the
  object read again has a different, non-empty UID, the pass ends as it does on
  a NotFound there (no Connect, no write, no error, no requeue); the new object
  has its own event.
- **#211: both selectors now declare `Name` and `Namespace` themselves
  instead of embedding `Reference`.** Forms built from a CRD show a field's
  description as its help text, and the embedded `Reference` could only say
  "Name of the referenced object." The generated descriptions are now
  `Name of the Secret.`, `Namespace of the Secret.`, `The key inside the
  Secret.`, and the same three with ConfigMap. `Reference` is unchanged, and so
  is every other type that uses it.
- **Nothing changes on the wire.** The JSON names, their order (`name`,
  `namespace`, `key`) and the validation (all three required) are the same, so
  stored objects and what the API server accepts do not change; only the
  `description` strings in regenerated CRDs differ.
- **Source change for consumers.** `ref.Name` and `ref.Namespace` keep
  compiling. A composite literal that names `Reference`, and any code that
  reads `.Reference`, stops compiling:
  ```go
  // before
  commonv1.SecretKeySelector{Reference: commonv1.Reference{Name: n, Namespace: ns}, Key: k}
  // after
  commonv1.SecretKeySelector{Name: n, Namespace: ns, Key: k}
  ```
  The same holds for `ConfigMapKeySelector`. A `Reference` value can no longer
  be assigned to or read from `sel.Reference`; copy the two fields instead.
- **Deepcopy:** `zz_generated.deepcopy.go` loses the `out.Reference =
  in.Reference` lines of both selectors (both are now plain `*out = *in`). The
  file was first edited by hand; the new CI job below confirms it against
  `controller-gen`.
- **CI: new job `generated`** runs `go generate ./...` and fails
  with the diff when the tree changes (fix: `make generate` and commit); it is
  in the `needs` of `tests`. It was shown to fail with a wrong line in a
  generated file, and at once found the file's outdated licence header
  (2023, where `hack/boilerplate.go.txt` says 2025), now corrected.
- **Tests** (`apis/common/v1/selector_schema_test.go`): the JSON of both
  types against fixed strings, the required fields by reflection, and the six
  descriptions plus `Reference`'s two, read from the source comments.

## 2026-12-22 — hack: the measurement harness runs from macOS or Linux (no release)
- **#209: the driver scripts called `pmset`, which exists only on macOS.** On
  Linux `prun.sh` printed `pmset: command not found`, found no sleeps and said
  nothing in the run log; the block scripts wrote an empty `driver power:`.
- **`hack/rlgov-measure/driver.sh`** holds the driver-machine checks, sourced
  by `prun.sh` and the block scripts. Where `pmset` is missing, fails or prints
  nothing, a function says in words that the check was not made and why. On
  macOS the output is as before.
- **Every run log gets a `# driver_sleep_check=` line** (made, with the
  window and the sleeps found, or not made, with the reason). A check that
  could not run does not discard the run: the wall-clock jump check works on
  every system and stays the guard. The report scripts read only `STAT`, `LOG`,
  `# restarts=` and `# DISCARDED` lines, so the new line changes none of them.
- **`powerwatch.sh`** reads a laptop battery, so it now stops at once with a
  message on a machine without `pmset` or a battery.
- **`release-notes.yaml`:** only stale comments corrected. The shared
  workflow writes notes with OVHcloud AI Endpoints when its token arrives and
  otherwise with a Claude credential; a run that publishes the fallback body
  ends red, a missing credential stays green with a warning.

## 2026-12-22 — ci: the credentialuse tests run as shards (no release)
- **#207: the tests of `pkg/credentialuse` run as 4 shards in CI.** One run of
  the package took 1400 to 1600 s against the 1800 s limit of `-timeout 30m`:
  669 top-level tests, only 7 with `t.Parallel`, one shared API server. Each
  shard is a job of its own with its own runner and API server. No test is
  changed or skipped.
- **`hack/test-shard.sh`** deals the names from `go test -list` out
  round-robin and runs one shard. It fails if the list is empty, if the tests
  that ran are not the ones the shard was given, or if `go test` fails.
  `--check` proves that the shards together are exactly the list; CI runs it.
  `make test-shard PKG=… SHARD=… SHARDS=…` runs one locally.
- **Jobs.** `build` keeps every other package and the 1.36 premise tests.
  The exhaustive model search moved to its own job, `model`. A last job,
  `tests`, fails unless every test and lint job succeeded: one stable name
  for "all tests passed".
- **`remote-verify.sh`** still runs the package whole, in one process, which
  took 1281 s on 8 vCPU. CI's 30 minutes now apply to a quarter of it, so the
  script has its own limit, `-timeout 60m`.

## 2026-12-22 — hack: VM test scripts no longer cut a healthy suite, drop a memory limit or hide failed runs (no release)
- **Found by running the three scripts whole on a VM (#205); a second run on a
  VM found the last two fixes below.**
- **`remote-verify.sh` gets `-timeout 30m`,** CI's value. Without it, go test's
  default of 10 minutes a package stopped `pkg/credentialuse` mid-suite, and
  the revert check never ran.
- **`throughput.sh` keeps its memory limit and reports every test process.**
  `run()` assigned its variables without `local`, so the first layout's `off`
  replaced the script's limit and the two `GOGC=off` layouts ran with
  `GOMEMLIMIT=off`. The variables are local, and the script-level limit has its
  own name. The exit code of every test process (a signal gives 128+n) is
  written to `layouts.txt` next to the layout's name. A failure does not stop
  the other layouts, and the script ends with exit 1. The CPU mean no longer
  divides by zero when there are no samples, and no sampler `sleep` outlives
  the run.
- **`knuth-seeds.sh` records the replicates' CPU time, and only theirs.**
  `times` ran in a `$(...)` subshell, which has no children, so the header said
  zero. It now runs in the script's own shell. Its children also include `tar`
  and the test build, so it is read just before the first replicate starts and
  again after the last wait, and the header gives the difference
  (`replicates user/sys`, in seconds).
- **The `throughput.sh` sampler reads the user CPU at full load.** `top` prints
  `%Cpu(s):100.0 us` with no space after the colon, so the second field was
  `us,` and those samples entered the mean as 0 (39.6% reported, about 99%
  real). The sampler now takes the number before `us` whatever the spacing. A
  sample it cannot parse is written as `unparsed` in the `.cpu` file and left
  out of both the sum and the count of the mean, which says how many.
- The other two scripts were read for the same three classes; no defect found.

## 2026-12-21 — hack: VM test scripts leave the machine up and mark completion (no release)
- **The five scripts in `hack/credentialuse-model-vm/` no longer power the VM
  off.** A stopped VM can still be billed or may not be restartable by the tool
  that created it, which could strand `~/out.tar.gz`. The machine now stays up;
  whoever created it deletes it after copying the results.
- **Completion is safe to poll and always arrives.** The `EXIT` trap writes
  `~/out/DONE` (in the archive), packs `~/out.tar.gz` under a temporary name,
  renames it into place, and only then writes `~/DONE` with the same exit line.
  If the archive cannot be made, `~/DONE` still comes, with `; archive failed`,
  and there is no `~/out.tar.gz`. A run ended by a signal or an early shell
  exit is reported as `exit 1 ...; interrupted`, not as success; the trap
  ignores further signals, and ends background test processes itself (TERM,
  about 5 s, then KILL) in `knuth-seeds.sh` and `throughput.sh`. The script
  exits with its own status, or 1 if that was 0 and the run did not finish
  or the archive failed. Missing arguments now also produce `~/DONE`. After
  "; interrupted", use a new machine: a test process may still be running.
- **A run discards the previous run's results.** It starts by removing `~/DONE`,
  `~/out.tar.gz`, `~/out` and the source directory, so a reused machine can't
  report an earlier run's result or mix its files into the archive. The headers say to copy results
  first.
- **No cloud metadata call.** The scripts no longer ask a provider's metadata
  server for the machine type. The header records what any Linux machine can
  report: `uname -m`, the CPU model from `lscpu` (`unknown` when unavailable)
  and the vCPUs. An optional `MACHINE` env var is a free-form label for the
  caller's own name of the machine size, recorded when set. Two comments that
  named a provider's image now say a minimal Debian or Ubuntu image.
- **Housekeeping.** `remote-verify.sh` no longer waits `GRACE` seconds;
  `throughput.sh`'s usage text now says the default duration is 10m, as coded.
- **It changes no library API or behaviour** (#203).

## 2026-12-21 — hack: measurement and VM tooling follows the target architecture (no release)
- **The measurement harness builds for the architecture it runs on.**
  `hack/rlgov-measure/build.sh` no longer hard-codes `linux/amd64`. The optional
  `RLGOV_ARCH` (a GOARCH value) wins; unset, a pushing build reads the distinct
  `kubernetes.io/arch` labels of the nodes of `RLGOV_CONTEXT` and uses the one
  value, and exits 1 asking for `RLGOV_ARCH` when the nodes mix architectures,
  have none, or cannot be read. `--local` uses the host's `go env GOHOSTARCH`.
  The architecture drives `GOARCH` and every `--platform`, and is recorded as a
  trailing `arch=<arch>` in `results/image-<tag>.txt`; no reader of that file
  is affected (`push.sh` finds the digest by its `sha256:` field, the block
  scripts read field 2 or print the line).
- **The VM scripts in `hack/credentialuse-model-vm/` choose the Go tarball from
  `uname -m`** on the VM (`x86_64` is amd64, `aarch64` or `arm64` is arm64,
  anything else exits 1). The caller passes the sha256 of the tarball for that
  architecture; the check is as strict as before, and the poweroff trap still
  runs on a failure.
- **It changes no library API or behaviour** (#199).

## 2026-12-21 — hack: the measurement harness builds again, and CI checks it (no release)
- **`hack/rlgov-measure` stopped building when the root moved to
  plumbing v1.134.0.** It is a nested module that uses this one through a
  `replace`, and its `go.mod` still named v1.102.0 (#115, 2026-11-21), so
  `go build` stopped with "updates to go.mod needed". The nested `go.mod` and
  `go.sum` are tidied. No library change. `ctrl/` keeps its own pins.
- **A `hack-module` CI job on pull requests** runs `go mod tidy -diff`,
  `go build` and `go vet` in the nested module, and `make check-hack` runs the
  same locally, so a root dependency bump can't break it silently again (#201).

## 2026-12-21 — hack: cloud-neutral registry and cluster auth in the measurement harness (no release)
- **The measurement harness works with any registry and any cluster.**
  `hack/rlgov-measure/build.sh` and `push.sh` no longer require
  `docker-credential-gcloud`. They use the caller's own Docker config, or the
  directory in the optional `RLGOV_DOCKER_CONFIG`, or, when the optional
  `RLGOV_CRED_HELPER` (no default) names a credential helper, a temporary config
  that maps the registry host to it (a clear error if the helper is not on
  `PATH`). The last two are mutually exclusive: setting both exits 1. The four scripts that exported `USE_GKE_GCLOUD_AUTH_PLUGIN` no longer
  do; cluster auth comes from the supplied kubeconfig and the exec plugin it
  names. The `.gitignore` rule for a token cache next to the kubeconfig is
  generic and still matches the old GKE file name.
- **One design note is reworded.** `design-downstream-lowering.md` §7.2 says a
  disposable VM or cluster, never the developer machine. Recorded measurements
  ("on GKE") and `hack/rlgov-measure/results/` are history and are unchanged.
- **It changes no library API or behaviour** (#197).

## 2026-12-13 — docs: internal names replaced with neutral labels (no release)
- **Internal infrastructure names are gone from the tree.** The repo is public,
  and it is a rule (decided 2026-12-13) that public repos carry no internal
  cluster names. The production cluster's name, two GCP project IDs, the node
  names of disposable GKE measurement clusters and the local account name in
  recorded paths are replaced in `docs/`, test comments and names, and the
  recorded results under `hack/`. [`hack/REDACTIONS.md`](../hack/REDACTIONS.md)
  lists the placeholders. Provenance stays: who found what, when, and every
  measurement are unchanged (#195).
- **One test case is renamed:** the credential-use model's teardown case is now
  `teardown, namespace first`, and its golden file `statekeys.golden` was
  regenerated. Only the case key changed; every hash is identical.
- **It changes no library API or behaviour.** Earlier module versions and the
  git history keep the old text.

## 2026-12-07 — test: envtest reaper, no orphaned kube-apiserver or etcd (no release)
- **A killed or timed-out `go test` run of an envtest package now leaves no
  kube-apiserver or etcd behind.** Every envtest site (`cutest`, which serves
  `pkg/credentialuse` and its e2e, `pkg/scaletozero`, `pkg/reconciler` tracing,
  and `hack/envtest-up`) starts and stops its environment through
  `internal/envtestreap`. Its reaper is a re-exec of the test binary that
  terminates the environment's own control-plane processes when the test
  process dies, by SIGKILL or by `-timeout`, which no deferred cleanup covers.
  New envtest sites must use `envtestreap.Start` and `envtestreap.Stop`; a
  test fails on a direct `Start` or `Stop` of an `envtest.Environment`.
- **Why:** orphaned kube-apiserver and etcd processes were found on 2026-12-07
  (#191).
- **Source:** copied from `core-provider` `internal/envtestreap` at
  `1a52a40d` (core-provider#866 and its follow-up), as that package is designed to be copied per
  module; only the header and a developer paragraph in the package doc differ.
- **It changes no library API or behaviour.** The package is
  `internal/`, test and `hack` code only.

## 2026-12-07 — docs: Observe must not change managed's resourceVersion or generation (no release)
- **`ExternalClient.Observe` may read the live object, but must not change the
  managed object's `metadata.resourceVersion` or `metadata.generation`**, for
  example by copying a fresh read over it with `DeepCopyInto`. Documented in the
  `Observe` contract and in the observedGeneration section of
  [configuration](./configuration.md). Decided 2026-12-07.
- **Why: the conflict precondition and the observedGeneration pairing.** The
  status write carries `managed`'s `resourceVersion` as its optimistic-concurrency
  precondition, and the runtime records the generation read at the start of the
  pass. Metadata kept: a stale cache makes the write a Conflict, nothing is
  persisted, `statusConflict` ends the pass and the item is requeued; the next
  pass records the right generation. Metadata replaced by a live read: the write
  succeeds and persists a `Ready` about a newer spec beside an older
  `observedGeneration`.
- **Still allowed:** late-initializing spec fields (`ResourceLateInitialized`)
  and setting conditions. A provider that wants a fresher view reads live to
  judge and leaves `managed`'s metadata alone.
- **It changes no runtime behaviour and ships with the next release.** Docs and a
  comment only; the v1.30.0 rule (never a generation read later in the pass)
  stays.

## 2026-12-07 — v1.34.0: a ReadyAssessed Observe error is a judged pass
- **For a kind that records `status.observedGeneration` or
  `status.observedAnnotationsDigest`, an `Observe` error wrapped with
  `ReadyAssessed` is now a judged pass.** The runtime stamps the digest and
  records the generation under the v1.30.0 rule: when `Ready` isn't `True`, when
  it is `True` and the returned observation is up to date, or when the reason is
  `UpdateWithheldByPolicy`, and never when `GenerationNotObserved` is set. It
  changes the `status.observedGeneration` and `status.observedAnnotationsDigest`
  fields only; `Ready` stays as the provider set it, `Synced` is still
  `ReconcileError`, the error is still returned, the requeue is the one of an
  error, and no event or log level differs.
- **Only `ResourceUpToDate` and `GenerationNotObserved` are read from the
  observation returned with the error.** Its other fields are ignored, and no
  `Create`, `Update` or `Delete` runs on that pass. An empty observation records
  the generation only when `Ready` isn't `True`.
- **A deleting path is judged too.** A provider that returns an empty
  observation with a `ReadyAssessed` `Observe` error on an object being deleted
  now records the generation (`Ready` isn't `True`) and stamps the digest. A
  kind that promises not to advance its generation while deleting must set
  `GenerationNotObserved` on that observation. Wrapping without having set
  `Ready` on that call also records the generation and stamps the digest beside a
  `Ready` that may be stale, so wrap only when `Ready` was set.
- **Unchanged:** a `Connect` error, `ReadyAssessed` or not (it returns no
  observation), an `Observe` error that isn't `ReadyAssessed` (no generation; the
  digest is cleared when `Ready` changed, left when it didn't), and every kind
  that is neither a `GenerationObserver` nor an `AnnotationsDigestObserver`.
- **What the earlier entries now read differently.** The v1.30.0 and v1.31.0
  entries and the digest table of "what is stamped" say a pass whose `Observe`
  errors records no generation and clears the digest when `Ready` changed. That
  holds for an unwrapped error only; a `ReadyAssessed` one now takes the
  `Observe`-returned-without-error row. The v1.33.0 note that
  `GenerationNotObserved` has no effect on an `Observe` error now applies to
  unwrapped errors only.
- **Why.** A provider that refuses a spec sets a real `Ready` verdict about the
  current spec and returns `ReadyAssessed(err)`. Treated as unjudged, the pass
  recorded no generation and cleared the digest, so `observedGeneration` lagged
  forever behind a current refusal. Decided 2026-12-07
  (provider-runtime#188).

## 2026-12-07 — docs: CreateWithheldByPolicy clears by metadata or outside (no release)
- **`Ready=False/CreateWithheldByPolicy` is now `clearsBy: "undetermined"`
  in `docs/ready-reasons.json`, with routes `metadata` and `outside`.** It was
  `outside`, chosen in v1.29.0, before `metadata` existed; the
  `krateo.io/management-policy` annotation edit is `metadata` since v1.31.0.
- **The routes.** `metadata`: a person edits the `krateo.io/management-policy`
  annotation to allow Create. `outside`: the external resource comes to exist
  outside Krateo and the next `Observe` finds it, the expected route under an
  observe-only policy. A new top-level `_undetermined` object carries them,
  keyed `Ready/CreateWithheldByPolicy`, with a `why`.
- **Why now.** unstructured-runtime and core-provider declare `metadata` today,
  and plumbing's registry wants one answer per reason across writers.
- **The schema test accepts `undetermined`.** Only with an `_undetermined` entry
  for the row, of at least two distinct routes sorted ascending, each one of
  `controller`, `spec`, `metadata` or `outside`, and a non-empty `why`. An entry
  no row uses, or a row without an entry, fails. The plumbing-table test checks
  an undetermined row by its routes: all terminal-class (`outside`, `metadata`)
  at status False means it must be in `TerminalReadyReasons`; a mix of terminal
  and converging routes fails, so it is decided on purpose.
- **No runtime behaviour changes** (no condition, event, requeue or log level
  differs), and it ships with the next release. Decided 2026-12-07.

## 2026-12-07 — v1.33.0: ExternalObservation.GenerationNotObserved, a per-pass opt-out from recording observedGeneration
- **`Observe` can now say that the pass's verdict doesn't describe the spec it
  was given.** It sets `ExternalObservation.GenerationNotObserved`, and the
  runtime then records `status.observedGeneration` on no write of that pass: the
  immediate status write, a write after `Create`, `Update` or `Delete`, the
  deferral after `Observe`, the deleting path and the error paths after
  `Observe`. The value stays where the last pass left it. It changes the
  `status.observedGeneration` field only; no condition, event, requeue or log
  level differs.
- **The annotations digest is still stamped.** `status.observedAnnotationsDigest`
  follows the v1.31.0 rules (`judged`) whether or not the field is set.
- **The default is unchanged.** Unset (false), every kind and every pass behaves
  byte for byte as in v1.32.0, and the field has no effect on a kind that
  doesn't implement `resource.GenerationObserver`.
- **It is for a kind whose `Observe` can judge something other than the current
  spec.** For example, external clients connected to a target the spec no longer
  names, a deleting object under a kind that promises not to advance its
  generation while deleting, or a drift path that sets a not-`True` `Ready`
  without judging the spec. Only `Observe` knows which, so the signal is per
  pass. Decided 2026-12-06.

## 2026-12-06 — plumbing v1.134.0 (no release)
- **The plumbing dependency moves from v1.130.0 to v1.134.0.** Only its
  `conditions` package changed: `ReasonNotObserved` (v1.131.0), Ready=False
  `Unavailable` no longer terminal (v1.132.0), the Ready-reason tables with
  `TerminalReadyReasons()` and `DeliberateReadyReasons()` (v1.133.0), and six
  core-provider reasons added to the terminal table (v1.134.0), none of which
  provider-runtime writes. Decided 2026-12-06.
- **Two new tests pin the vocabulary to plumbing's.**
  `TestReasonNotObservedMatchesPlumbing` fails if `ReasonNotObserved` and
  `conditions.ReasonNotObserved` ever differ, and
  `TestReadyReasonsJSONMatchesPlumbingTables` checks every Ready row of
  `docs/ready-reasons.json` against the terminal and deliberate tables
  (`outside` and `metadata` must be terminal, `deliberate` must be deliberate,
  `controller` and Ready=True in neither).
- **It changes no runtime behaviour.** No condition, event, requeue, log level
  or API changes; the bump only adds test-time checks.
- **It ships with the next release.** No tag is cut for it.

## 2026-12-06 — v1.32.0: credential-use holds the refs a record carries before it establishes a holder
- **A holder is never established over a record ref that nothing holds.** A1
  announces a ref before A2 holds it, so a pass that ends in between leaves a
  record naming a ref with no hold. A later pass with an unfollowed chain hop
  (a `Next` ref that is Missing or Deleting) keeps the record's refs without
  meeting them, and could then establish the holder over one. The check before
  `AddFinalizer` (`BeforeEstablish`, §8 R6) now also live-reads every record
  ref the pass neither held nor read, and holds it with A2 if it exists. One
  that is absent is left in the record, a cross-namespace one is held only on a
  live consent, and a kind under Disown is not held (§6.7, §9.1; decided
  2026-12-06). It never refuses: a carried ref that is Deleting, or gone between the
  read and the A2, is left in the record, not held (no Unheld entry is written), so a holder with a Missing hop still
  establishes and a Terminating Secret stuck on another finalizer blocks none.
  A ref found absent is read again after any hold the check wrote later, so
  that §6.7's read is after the check's last A2. Channel: the owner finalizer on the holder and the finalizers on
  the carried refs; no condition, event, requeue or log change.
- **Shipped since v1.22.0, inert unless a provider opts in.** Only a holder
  that names a chain (`Ref.Next`) can have an unfollowed hop, and production
  refuses chains; the established holders never reach the check.
- **Stress-audit fix, test-only.** `HELD-WITHOUT-A2` judges a skip against each
  holder version the pass worked from, not only its last A1's.

## 2026-12-06 — v1.31.0: status.observedAnnotationsDigest, the annotations Ready was decided with
- **What is written, and when.** `status.observedAnnotationsDigest`, on a kind
  that implements `resource.AnnotationsDigestObserver`: the digest
  (`conditions.JudgedAnnotationsDigest` in krateo plumbing, over its closed list
  of judged annotations: `krateo.io/paused`, `krateo.io/management-policy`, and
  the rest) of the annotations the pass judged. An annotation edit doesn't bump
  `metadata.generation`, so `observedGeneration` can't tell a reader that a
  `Ready` postdates it; a reader compares the stamp with the digest of the live
  annotations, a different one means the verdict is still to come, and an absent
  one means the readers' rules from before. It is written in `writeStatus` only,
  per write, in three cases by what the write means:

  | The write is of a pass that | The field |
  |---|---|
  | reached a verdict with the annotations in view: `Observe` returned without error (also when `Ready` equals the one read, and also when the pass then defers before `Create`, `Update` or `Delete`: a spec change doesn't hold the stamp back, unlike `observedGeneration`), a paused pass, or a pass that reported an invalid policy | **stamped**: the digest of the object in memory, the one the pass read plus the runtime's own annotation writes of that pass, never a re-fetched one |
  | changed `Ready` without a verdict (the `NotObserved` a `Connect` or `Observe` error writes) | **cleared** (omitted): the stored stamp would describe a `Ready` that is gone |
  | left `Ready` byte-identical to the one read and judged nothing (a governor deferral before `Observe`) | **left as it is**: the stored stamp describes exactly that `Ready` |

  The condition helpers stay blind to it; only `writeStatus` touches the field.
- **Opt-in, per kind.** `resource.AnnotationsDigestObserver` embeds
  `GenerationObserver`, on purpose: a kind can't opt into one without the other.
  The kind declares `ObservedAnnotationsDigest string
  `json:"observedAnnotationsDigest,omitempty"`` in its own status, never on
  `ConditionedStatus` (the shadowing reason in the v1.30.0 entry), and its CRD
  carries `status.observedAnnotationsDigest` (string): without it the API server
  prunes the stamp. A kind that doesn't implement it writes exactly the
  conditions it wrote before, so this version bump alone changes nothing.
  `examples/greeting-controller` is the reference. Its `DeepCopyObject` now copies
  the status's own fields too: it dropped `observedGeneration`, which the paused
  rule below would have read as a spec change pending on every pass.
- **New Ready writes, for opted kinds only (channel: the `Ready` condition).**
  A paused pass with a spec change pending (`metadata.generation` above
  `GetObservedGeneration`) writes `Ready=Unknown`/`ReconcilePaused` (new
  `prv1.ReadyPaused()`) and records `observedGeneration` in the same write, the
  pause being that spec's verdict; with none pending it keeps `Ready`. `Synced`
  stays `ReconcilePaused`. A pass whose `krateo.io/management-policy` or
  `krateo.io/deletion-policy` doesn't parse writes `Ready=False` with the reason
  of its `Synced` report, `ManagementPolicyInvalid` or `DeletionPolicyInvalid`
  (new `prv1.ReadyManagementPolicyInvalid(msg)` and `ReadyDeletionPolicyInvalid(msg)`),
  on every path that reports it (the report is made in `writeStatus` for any pass
  whose `Synced` is `ReconcileSuccess` or `ReconcileError`), and stamps. Both
  **Why the invalid deletion policy fails fast (decided 2026-12-06).** It makes
  `Ready=False`/`DeletionPolicyInvalid` on every pass, live healthy objects
  included, even though create and update still work. The declared deletion
  behaviour can't be honoured, and the only time a person can fix it cheaply is
  before the delete: at delete time the external resource has already been kept.
  So the verdict is "misconfigured, fix the annotation", and it surfaces at
  install. It also overwrites `Ready=Deleting` on a deleting object, which is
  fine, because a Helm delete waits for the object to disappear, not for `Ready`.
  Both reasons clear by a metadata edit, a new `clearsBy: "metadata"` in
  [`docs/ready-reasons.json`](./ready-reasons.json), which gains the three Ready
  rows (`ReconcilePaused` is `deliberate`).
- **The runtime retracts its own Ready reasons when their cause is gone
  (unpaused, policy fixed): `Ready` resets to `NotObserved` until `Observe` sets
  it.** At the start of a pass that is not paused, under valid management and
  deletion policies, a stored `Ready` whose reason is `ReconcilePaused`,
  `ManagementPolicyInvalid` or `DeletionPolicyInvalid` is reset to the
  `NotObserved` marker, so the Ready contract applies unchanged (`Observe` sets
  it, or the `ReadyNotSetAfterObserve` event fires) and a provider path that
  sets nothing can't leave a stale reason beside a fresh stamp. It applies to
  every kind (one that opted in earlier may still carry one; others never get
  these reasons, so nothing changes for them), checks only `Ready`'s reason, and
  clears the digest unless `Observe` sets `Ready` (a `Ready` that changed
  without a verdict).
- **Roll gate.** Before opting a kind in, make sure every cluster it runs on has
  a Krateo composition controller that classifies `Ready=Unknown`/`ReconcilePaused`
  as healthy and `Ready=False`/`ManagementPolicyInvalid` and `DeletionPolicyInvalid`
  as failed (the controller must be core-provider 2.13.162 or later).
- **`reconciler.JudgedAnnotationsChangedPredicate`.** An Update event passes when
  any key of `conditions.JudgedAnnotations()` differs between the old and the new
  object (added, removed, or its value changed), and is filtered otherwise;
  Create, Delete and Generic pass. A consumer ORs it with its own `For` predicate
  (`predicate.Or(existing, reconciler.JudgedAnnotationsChangedPredicate)`), so a
  kind whose predicate drops annotation-only updates still re-judges, and
  re-stamps, after an edit.
- **plumbing pin: v1.102.0 to v1.130.0.** Of what this library imports
  (`managementpolicy`, `kubeutil/event`, `tracecontext`, `env`), `tracecontext`
  and `env` are unchanged; `managementpolicy` only gains constants and doc
  comments; `kubeutil/event`'s `APIRecorder.Event` now passes the message as an
  argument of a constant `"%s"` format, so a `%` in an event message is no longer
  expanded (a behaviour fix on the event channel).

## 2026-12-06 — v1.30.0: status.observedGeneration, the generation Ready describes
- **What is written, and when.** `status.observedGeneration` (`int64`, omitted
  when zero), on a kind that implements `resource.GenerationObserver`. The
  reconciler sets it to the `metadata.generation` the pass read at its start, on
  every status write of a pass whose external `Observe` returned without error,
  under one rule: **never record a generation beside a `Ready=True` that
  `Observe` itself reported as not matching that generation's spec.** So it is
  written when `Ready`, as it stands at the write, is not `True` (it can't be
  misread as healthy), or `Observe` reported
  the resource up to date, or `Ready` is `UpdateWithheldByPolicy` (the runtime's
  deliberate verdict on this spec). That covers up to date, create (also
  withheld by policy, and observe-only with the resource absent), update
  withheld, the delete paths, a refusal (`Observe` sets `Ready=False` and
  reports out of date) whether `Update` runs or is withheld, and an error from
  `Create` or `Delete`, because `Ready` there is `Creating` or `Deleting`. It
  never stamps a generation read later in the pass.
- **What leaves it alone.** A governor deferral (also one after `Observe`), a
  pause, a `Connect` error, an `Observe` error, every pass that returns before
  `Observe` (such as an orphan deletion), and a pass with `Ready=True` and an
  out-of-date `Observe` (the resource works, at the old spec), which then runs
  `Update` (success or error) or fails adding the finalizer. The value stays at
  the last completed pass: behind the generation, never ahead of it. The next
  pass, whose `Observe` reports up to date, advances it; after a successful
  `Update` the pass requeues after the poll interval (default `1m`), so it lags by
  up to one interval unless a watch event comes sooner.
- **Opt-in, per kind.** A kind implements the new `resource.GenerationObserver`
  (`GetObservedGeneration`, `SetObservedGeneration`) over an `ObservedGeneration`
  field it declares in its own status, and regenerates its CRD so `status`
  carries the field.
  It is not part of `Managed`, so nothing breaks at compile time, and a kind that
  doesn't implement it behaves exactly as before. Without the field in the CRD the
  API server prunes the value: harmless, and no extra write, because every pass
  already ends in one `Status().Update`. `examples/greeting-controller` is the
  reference.
- **Why the field is the kind's own.** Some kinds already declare
  `status.observedGeneration` beside the inlined `ConditionedStatus`; a field
  embedded in `ConditionedStatus` would be shadowed by theirs and never
  serialized, and the CRD generator would see a duplicate property. So
  `ConditionedStatus` is unchanged, and the interface is the only contract.
- **Who reads it.** Krateo's composition rollup reads a child's `Ready=True` as
  stale when `status.observedGeneration` is below `metadata.generation`, and the
  Helm 4 wait in krateo plumbing reads the same top-level field and no
  per-condition one (decided 2026-12-05). A child that publishes neither is never
  stale, which is what every provider-runtime kind was until now.
- **Channel touched.** The status field only: no condition, event, requeue or log
  change. The management-policy truth table gains a last column,
  `records-generation`.

## 2026-12-05 — v1.29.0: `docs/ready-reasons.json`, the Ready reasons as data
- **What it is.** [`docs/ready-reasons.json`](./ready-reasons.json) lists every
  Ready reason `apis/common/v1/condition.go` constructs: its status and, for a
  status other than `True`, `clearsBy` (`controller`, `outside`, `spec` or
  `deliberate`; see [configuration](./configuration.md#management-policy)). It
  feeds a cross-repo registry in krateo plumbing that fails when two writers
  give one reason string different classes. No Go code changed.
- **A new Ready constructor cannot ship undeclared.** A test in `apis/common/v1`
  parses `condition.go`, requires every constructor in its table, and checks
  each Ready reason and status against the file, with no stale, duplicate,
  unsorted or malformed rows.
- **`Unavailable` is converging** (`clearsBy: controller`), as the library has
  always documented it ("not currently available"); decided 2026-12-05.
  Plumbing's terminal table, which still lists `Unavailable` as terminal, is
  corrected after the composition controller moves its permanent uses to
  distinct reasons. Providers that write `Unavailable` for a permanent refusal
  should move to a reason of their own.

## 2026-12-02 — v1.28.0: the runtime writes the qualified finalizer name
- **Step 2 of [#46](https://github.com/krateo-platformops/provider-runtime/issues/46)**
  (the maintainer's decisions of 2026-12-01 and 2026-12-02; the reasoning is
  [the design](./design-qualified-finalizer.md)). The default finalizer now
  **adds `managedresource.krateo.io/finalizer`**, and on a live pass **swaps**
  `finalizer.managedresource.krateo.io` for it. Removal still strips both
  names, and an object that carries either has the finalizer.
- **Tagged before every consumer had pinned v1.27.0** (the maintainer,
  2026-12-02). The library tag changes nothing on a cluster; the risk arrives
  only when a consumer adopts v1.28.0. Krateo's installer pins a consumer's
  v1.28.0-based release only after that consumer's v1.27.0-based release is
  pinned, rolled and live, so a rollback lands on a release that removes the
  new name. Outside the installer, do the same: run a v1.27.0-based release
  before a v1.28.0-based one.
- **What changes on an object: its `metadata.finalizers`.** One write per live
  object, on the first live pass after the upgrade: the old name is replaced
  in place, by the new one, in one `Update`, and the object's other
  finalizers keep their order. No event, condition, requeue or log line
  differs; the write is the managed object's own. An object that is being
  deleted is never written by this: the API server refuses a finalizer added to
  one, and the deletion pass only removes. A new object gets the new name
  directly.
- **The API server's warning stops** for every object that carries the new name
  only: it warned "prefer a domain-qualified finalizer name including a path"
  on every write of one with the old name (an envtest checks both, with the old
  name as the control).
- **Don't skip v1.27.0, and don't roll back past it.** A release before v1.27.0
  can't remove the new name, so after such a rollback a deletion of an object
  that carries the new name (alone or beside the old one) hangs in
  `Terminating`, with no event and no error. Two pods of v1.25.0 and v1.28.0
  running together also write against each other, one write per pass, until one
  is gone (the old one adds its name, the new one swaps it). To clear a stuck deletion, read the object's
  finalizers, then write back those that aren't the runtime's:
  `kubectl get <kind> <name> -n <namespace> -o jsonpath='{.metadata.finalizers}'`,
  then
  `kubectl patch <kind> <name> -n <namespace> --type=merge -p '{"metadata":{"finalizers":["<finalizer-to-keep>"]}}'`,
  or `-p '{"metadata":{"finalizers":null}}'` when it has no other. The merge
  patch replaces the whole list.
- **Move code that touches the runtime's finalizer.** Grep a provider for all
  three: the symbol `FinalizerName` (`reconciler.FinalizerName`, deprecated
  since v1.27.0, value unchanged); the string literal
  `finalizer.managedresource.krateo.io`; and code that matches finalizers by
  prefix or substring (`strings.HasPrefix(f, "finalizer.")`, a `Contains` on
  `managedresource`), which no longer matches the new name. Use
  `reconciler.FinalizerNames()` (since v1.27.0; the new name is first from
  v1.28.0). A provider that passes its own finalizer with `WithFinalizer`, or
  `resource.NewAPIFinalizer(c, FinalizerName)`, is not touched: that finalizer
  keeps its own name and is not swapped.
- **API, since v1.28.0.** `resource.NewMigratingAPIFinalizer(c, add, legacy...)`
  (a `MultiNameAPIFinalizer` that swaps), and `FinalizerNames()` lists
  `QualifiedFinalizerName` first.
- **Credential-use stays inert unless a provider wires it.** Its owner
  finalizers, on the default finalizer, remain both names, so a holder with
  either is established.
- **Before any later shrink** of the accepted set to the new name only, list
  every object that still carries the old name, in every kind the provider
  serves, and expect none:
  `kubectl get <kind> -A -o json | jq -r '.items[] | select((.metadata.finalizers // []) | index("finalizer.managedresource.krateo.io")) | "\(.metadata.namespace)/\(.metadata.name)"'`.
  An object the runtime never reaches on a live pass (paused, or failing
  `Connect` or `Observe`) keeps the old name until it is deleted or reconciled.
- **The `NamespaceFinalizersRemaining` text** in a stuck namespace's status names
  the new finalizer from now on: a runbook that greps it needs both names.

## 2026-12-01 — v1.27.0: the runtime recognises a qualified finalizer name
- **Decision** (the maintainer, 2026-12-01, [#46](https://github.com/krateo-platformops/provider-runtime/issues/46)).
  The managed-resource finalizer `finalizer.managedresource.krateo.io` has no
  path, so the API server warns on every write of an object that carries it.
  It moves to `managedresource.krateo.io/finalizer` in **two releases**; the
  reasoning, with the rollback and rolling-upgrade cases, is
  [the design](./design-qualified-finalizer.md). **This release is the first:
  it changes no write on any object.**
- **Take v1.27.0 before v1.28.0.** v1.28.0 will add the new name, and swap the
  old one for it on live objects. A release that doesn't know the new name
  can't remove it, so after a rollback past v1.27.0 a deletion of an object
  that carries the new name hangs in `Terminating`, with no event and no
  error. That holds for an object that carries both names too: the old release
  adds the old name back on a live pass, and removes only that one. Don't go
  from v1.25.0 or v1.26.0 straight to v1.28.0, and don't roll v1.28.0 back past
  v1.27.0. If an object is stuck, clear it with
  `kubectl patch <kind> <name> --type=merge -p '{"metadata":{"finalizers":null}}'`
  (it drops every finalizer on the object: list them first, and keep another
  controller's).
- **What v1.27.0 does.** The default finalizer **removes** both names and
  treats an object that carries either as having the finalizer, so it adds
  nothing to an object that has the new one. It still **adds the old name**:
  an object with the old name only, and a new object, get the same writes as
  in v1.25.0 (a test compares them call for call and by `resourceVersion`).
  Credential-use's owner finalizers, on the default finalizer, are both names,
  so a holder that carries either is established, and a deleting one is a user
  of its Secrets (its `Acquire` runs, and the release check keeps them).
- **API, since v1.27.0.** `reconciler.QualifiedFinalizerName`,
  `reconciler.FinalizerNames()` (every name the runtime accepts, the one it
  adds first), `resource.MultiNamedFinalizer` and
  `resource.NewMultiNameAPIFinalizer`. `reconciler.FinalizerName` keeps its
  value and is **deprecated**. `resource.NewAPIFinalizer(c, name)` is still a
  single-name finalizer; `resource.NamedFinalizer` is unchanged, and a
  `MultiNamedFinalizer` is optional. A custom `WithFinalizer`, such as
  alert-provider's `observability.krateo.io/hyperdx-cleanup`, is not touched:
  its own name is its one owner finalizer.
- **Move code that matches the runtime's finalizer to `FinalizerNames()`.**
  A provider that tests or strips `reconciler.FinalizerName` itself on an
  object the runtime doesn't reconcile, as incident-provider does for Closed
  incidents, must match any of `FinalizerNames()` before it takes v1.28.0.
  With v1.27.0 alone, nothing changes for it.
- **Channels touched:** none in v1.27.0 (no event, condition, requeue, log line
  or write differs). The finalizer list and the API server's warning change in
  v1.28.0, and the `NamespaceFinalizersRemaining` text in a stuck namespace's
  status then names the new finalizer: a runbook that greps it needs both.
- v1.28.0 is gated on the installer's pins showing every consumer on v1.27.0
  or later. Shrinking the accepted set to the new name only comes later, and
  only after a live list shows no object carries the old name.

## 2026-12-01 — v1.26.0: `ratelimit.Sink.Observe` takes the reconcile's context
- **A minor release with a breaking interface change.** Any type implementing
  `ratelimit.Sink` must add the ctx parameter: `Observe(ctx context.Context, s
  Signal)`. Callers of `ratelimit.Report` and users of `httpsignal` are
  unaffected. The ctx is for correlation only (logs, traces): a signal is still
  applied when it is cancelled or past its deadline, and the Governor neither
  checks `ctx.Err()` nor waits on it. Its clamp log (Info) is bound to ctx, so a
  slog-backed Logger stamps `trace_id`; the signal and clamp counters are
  recorded with ctx instead of `context.Background()`.
- **Why.** Logs written inside a sink couldn't carry trace ids. Found by
  alert-provider's consumer check.
- **Consumers checked.** A GitHub code search of krateo-platformops for
  `ratelimit.Signal` and for `ratelimit.WithSink`, re-run 2026-12-01, found 0
  uses outside provider-runtime. The control search for
  `provider-runtime/pkg/reconciler` found the consumers: incident-provider,
  alert-provider, identity-lifecycle and access-review. A search for
  `provider-runtime/pkg/ratelimit` returned 17 files, but only 2 import that
  package (both in alert-provider, under the default name `ratelimit`); the
  other 15 import `pkg/ratelimiter`, which the search matched by prefix.
  The import lines of all 17 were read: there is no alias, and no `Sink`
  implementer. The two real importers call `ratelimit.Report` and use `ratelimit.New` and
  `Governor`; `Observe(` appears there only as `ExternalClient.Observe`. Code
  search covers only default branches, so a branch or a repo outside the org
  isn't covered.
- **Decision.** The maintainer chose the interface change over an optional
  interface on 2026-12-01, so that there is only one way to implement a sink.

## 2026-12-01 — design note: a lowering-only signal for quiet downstreams (#50)
- **Docs only, nothing built.** [design-downstream-lowering](./design-downstream-lowering.md)
  designs a per-key cap, lowered by the latency of gated calls against a
  windowed baseline and recovered by +1 per `RecoveryInterval`, combined with
  every other limit by `min`, for an endpoint that slows down without a 429 or
  `Retry-After`. It is written against the shipped capacity model (v1.20.0),
  because the cost model the issue names was stopped on 2026-11-13.
- **Decided to wait** (the maintainer, 2026-12-01). The design is merged as the
  record and nothing is built. **Reopen when** a consumer enables saturation or
  the capacity model and shows a downstream whose latency rises without
  rate-limit signals. The note's other open questions stay open until then. No
  behaviour, condition, event, requeue, log level or API changes.

## 2026-11-30 — credential-use parked: no adopter needs it
- **Decision** (the maintainer, 2026-11-29). `pkg/credentialuse`, shipped in
  v1.22.0 with direct refs only, is **parked**. Reference chains won't be
  built, and no further credential-use work happens, until a consumer shows a
  need. v1.22.0's code stays as shipped, and does nothing unless a provider opts
  in with a `CredentialRefsProvider` ([the design](./design-credential-use-finalizer.md), §15).
  Not a release: no version.
- **Why.** A hold protects only an unrecoverable loss: a holder being deleted
  that still needs its Secret (its `Connect` or `Delete` reads it) while the
  Secret's namespace is torn down (design §5). A Secret deleted in a live
  namespace is released after the grace, so delete-and-recreate rotation works.
  - core-provider withdrew its adoption: its composition `Delete` no longer
    reads the chart or its credentials (core-provider#409, 2.13.77), so the hold
    protected only against namespace deletion, which didn't justify the
    lifecycle cost.
  - oasgen-provider, the only other planned adopter and the reason for chains,
    never fetches a Secret object on any path (its `Connect` and `Delete` walk
    the Configuration chain only for ref names, to size RBAC), and its `Delete`
    is non-fatal on every teardown by design. The hold would protect nothing.
  - provider-runtime's reconciler reads no Secret before `Connect`
    (`r.external.Connect`, `pkg/reconciler/reconciler.go`); `resource.GetSecret`
    is a helper providers call themselves.
- **When to reopen.** A consumer shows a holder whose `Connect` or `Delete`
  reads a Secret, where a missing Secret makes the delete fail and keep its
  finalizer (a fatal teardown), in a namespace that can be torn down while the
  holder exists. Ask both questions: does it read, and is the failure fatal.
- **Parked with it:** the chained stress sub-test item (ESTABLISHED-UNHELD, 7 of
  300; a hole or a design choice, both readings in #152), chains' walk order and
  Missing-middle-hop behaviour, `PerNamePoll`, CRD-gone items 4 and 5, the
  discovery scope check, and the stale mutants of the stress scripts.

## 2026-11-30 — v1.25.0: `ErrCreateWithheldByPolicy`
- **What it is.** An exported sentinel, `reconciler.ErrCreateWithheldByPolicy`,
  and a predicate, `IsCreateWithheldByPolicy(err)`. The one pass where the runtime
  writes a failed Ready itself and returns an error, the observe-only policy with
  the resource absent, now returns an error that wraps the sentinel, so a
  `WithReconcileErrorHook` can recognise it with `errors.Is`, also through a
  status-write conflict, instead of matching the text or trusting a Ready reason.
- **Nothing visible changes.** The error text (`observe failed: external resource
  does not exist`), the Warning event and the conditions are the same. The error
  isn't wrapped with `ReadyAssessed`: that marks a provider's own Ready.
- **The absent pass that returns nil is not it.** An absent resource whose create
  is withheld while another action is allowed returns no error, so there is
  nothing to recognise. The number was chosen by the maintainer, 2026-11-30.

## 2026-11-30 — v1.24.0: `WithReconcileErrorHook`
- **What it is.** An opt-in reconciler option,
  `WithReconcileErrorHook(fn ReconcileErrorHook)`, that calls
  `fn(ctx, mg, err)` once on every `Reconcile` that returns a non-nil error,
  just before it returns and after the pass's status write. `ctx` is
  `Reconcile`'s own, so the reconcile ID, the logger and the span are on it; `mg`
  is the object as the pass left it; `err` is the exact error returned. It is
  implemented in one place, where the top-level `Reconcile` returns, so a future
  error site is covered too. It isn't called on a nil error (success, a conflict
  requeue, a deferral, a paused or a missing object), nor when the object could
  not be read. [usage](./usage.md#the-pieces-you-opt-into) has the guide.
- **Why.** A consumer that logs one line per refused reconcile, matched by
  reconcile ID to controller-runtime's "Reconciler error" line, so that an alert
  can exclude the expected refusals, can't see every refusal from its
  `ExternalClient`: the observe-only policy with the resource absent is decided in
  the runtime. The hook covers it, without the runtime knowing the consumer's
  vocabulary.
- **No behaviour change without it**, and a nil `fn` is a no-op. The error the
  observe-only, resource-absent pass returns is unchanged (decided 2026-11-21).
  The option was decided 2026-11-29 for v1.24.0, a minor release.

## 2026-11-30 — v1.23.0: a conflict at update and delete requeues; conflicts log at Debug
- **A conflict from `ExternalClient.Update` or `Delete` requeues**, rate-limited,
  with no error, as one from Connect, Observe and Create already did. Before, it
  returned a `ReconcileError`, a Warning event and error backoff. A provider whose
  `Update` writes the managed object itself, and races another controller's
  status write after create, hit it. Nothing extra is written at a conflict in
  `Delete`: the next pass observes again.
- **On a conflict at `Update` or `Delete` nothing is written,** so an object
  whose first pass meets one shows no `Synced` condition until a later pass
  succeeds; before, it showed `ReconcileError`.
- **Conflicts log at Debug, not ERROR, at seven sites**: finalizer add and
  removal (both paths), connect, observe, the create-pending write and the
  external create. They requeued already; only the log was wrong. The
  critical-annotation stamp after a failed create still runs for a conflict,
  before the requeue.
- **The tracing contract gains two step values** on `k8s.conflict`: `update` and
  `delete` (`tracing.StepUpdate`, `tracing.StepDelete`, listed by
  `tracing.Steps()`). A consumer that switches on the step handles them or
  ignores them. [design-tracing](./design-tracing.md) §4.5 has the list.
- **Status conflicts are unchanged**: a status-write conflict is still the
  pass's error ([design](./design-status-write-conflict.md) §12 Q2).
- **A minor release**; the maintainer chose the number, v1.23.0 (decided
  2026-11-29).

## 2026-11-30 — v1.22.1: credential-use with OpenTelemetry metrics off no longer panics
- **The defect.** `telemetry.Setup` returns a nil `*Metrics` when metrics are
  disabled, and every method of `*Metrics` is a no-op on it, except the 17
  credential-use ones, which dereferenced it. With credential-use on and metrics
  off, the process panicked at the first index fill (`(*Metrics).IndexFillRatio`
  with a nil receiver): a consumer crash-looped on it. A nil `*Metrics` stored in
  a `credentialuse.MetricsRecorder` is a non-nil interface, so neither
  `credentialuse` nor the reconciler's wiring replaced it with `NopMetrics`.
- **The fix.** Every credential-use method of `*Metrics` is now a no-op on a nil
  receiver, as the rest already were. **A patch release, no API change**:
  passing the `*Metrics` from `Setup` to `reconciler.WithMetrics` is correct with
  metrics on or off. Tests iterate over every exported method of `*Metrics` on a
  nil receiver, so a future method can't repeat it.

## 2026-11-28 — v1.22.0: credential-use holds credentials, direct refs only
- **What it is.** `pkg/credentialuse` and the reconciler's adapter hold the
  Secrets, and the objects that lead to them, that a managed resource reads in
  `Connect`, with a finalizer `credential-use.<lowercase kind>.<group>/<namespace>`, for as
  long as losing them would be unrecoverable. A namespace deletion can't wedge on
  a managed resource whose credentials were deleted first. A connecter opts in by
  implementing `reconciler.CredentialRefsProvider`; one that doesn't changes
  nothing. [usage](./usage.md#credential-use) has the guide and
  [the design](./design-credential-use-finalizer.md) the protocol. **A minor
  release**, the first tag in which the package holds anything: its vocabulary
  has shipped since v1.13.0. The maintainer decided the number, v1.22.0
  (2026-11-28).
- **Direct refs only** (decided 2026-11-24). A ref with a `Next`, a chain, is
  refused in this release with `credentialuse.ErrChainsNotSupported` (#142): the
  whole list, its direct refs included. A new object doesn't connect. An
  established one keeps working, with `Synced=True/ReconcileSuccess` and the
  message `credential-use: refs refused, not held: <the error, cut> (§9)` for as
  long as it lasts (decided 2026-11-25), one `CredentialUseDegraded` event, and
  the gauge `credentialuse_refused_holders{holder_kind}`, which counts the
  holders, new ones included, whose last pass in this process was refused.
- **`MetricsRecorder` gains `RefusedHolders(holderKind string, n int)`.** An
  implementation outside this module embeds `credentialuse.NopMetrics`, or
  `*telemetry.Metrics`, not both. A recorder given to `reconciler.WithMetrics`
  that lacks a method of the interface, or embeds two recorders, **falls back to
  `NopMetrics`**: the reconciler logs a warning, and no `credentialuse_` metric
  is recorded. `pkg/telemetry` records `credentialuse.refused_holders` and the
  others.
- **New public API.**
  - `credentialuse.Clients.Discovery` (#144): a REST client for discovery. A
    holder kind whose CRD is gone is looked up in it, and what it held is released
    only if no other resource serves the kind. Nil never takes a kind for gone,
    and `Track` warns.
  - `credentialuse.IndexIDs(data)`: the objects an index ConfigMap names, for
    readers outside the tracker.
  - `scaletozero.ExistsWithOptions`, `ReconcileWithOptions` and
    `HeldWithOptions`, and their options `WithHeld`, `WithHeldIndex`,
    `WithHeldFilter` and `WithRESTMapper` (#147): a Kind whose controller holds
    credentials, or whose Disown switch hasn't settled, counts as having
    instances. `Exists` and `Reconcile` keep their signatures. `WithHeld` and
    `WithHeldIndex` are independent and add up (decided 2026-11-25): a kind that
    mixes the modes passes both. A set switch that
    parses to nothing, and an index line whose kind doesn't map, keep the
    controller up until fixed by hand (decided 2026-11-25 and 2026-11-26).
  - The reconciler's `CredentialRefsProvider`, `WithCredentialUse`,
    `WithCredentialUseShared`, `CredentialUseSource` and
    `IgnoreCredentialUseRecord`, and `CredentialUseCheckingReader`.
  - In `reconcilertest`: `AssertCredentialRefsCover`, and `RecordingReader` with
    `NewRecordingReader` and `Read`, which the connecter under test is built with.
- **RBAC, by mode** (a ClusterRole with a ClusterRoleBinding, never a namespaced
  Role; [usage](./usage.md#grants) has the table):
  - *LabelScoped* (default): `get`, `list`, `watch`, `patch` on `secrets` and each
    other protected kind; `get`, `list`, `watch` on `namespaces`; `get`, `list`,
    `watch`, `patch`, `update` on the holder kind; `get`, `list`, `watch`, `patch`
    on its CRD, by `resourceNames`; `create`, `patch` on `events`; `get` on the
    non-resource URL `/apis/*`.
  - *PerName*: the protected kinds by `resourceNames` instead (`get`, `patch`,
    and `list`, `watch` with a `metadata.name` field selector); the index:
    `configmaps` by `resourceNames` (`get`, `update`, `patch`, `watch`), and
    `create` on `configmaps` in the index namespace.
  - *PerNamePoll* isn't built: `Track` refuses it.
  - *`scaletozero` with `WithHeld`*: `get` on the holder kind's CRD (by
    `resourceNames`) and `list` on each protected kind, cluster-wide. *With
    `WithHeldIndex`*: `get` on the CRD, on the index ConfigMap and on each object
    its lines name.
  - *The standby cap's full list*: `list` on each protected kind, which the
    label-scoped informer needs already.
  - A provider with static CRDs now needs `patch` on its own CRDs, by name.
- **Operator rules decided on the way.** Vouches name the kinds:
  `<ns>/<Kind[.group]>/*`, and a bare `<ns>/*` is malformed (decided 2026-11-25).
  A graceful stop drains the index's queued checks, bounded: 10s from the last
  busy moment, at most 25s after the loops end (decided 2026-11-25, #146), so a
  `GracefulShutdownTimeout` under about 25s cuts it short; a kill stays the
  accepted case (accepted 2026-11-24). After a protected kind's CRD is recreated
  with another scope, restart the providers that track it (decided 2026-11-24).
  The limits that stay: the Disown kill path in PerName and a paused holder (each
  decided 2026-11-24), a rollout that changes which refs `RefsFunc` names,
  conflicting refs (the first wins, with a log and a metric), the standby cap and
  the cost of a release batch ([usage](./usage.md#limits)).
- **Observability.** The `credentialuse.acquire` span event and its attribute
  keys are settled; its `outcome` and reason sets are closed, and the counts
  describe one pass ([design-tracing](./design-tracing.md#45-events-on-the-root)).
  The `krateo.io/external-create-*` annotations are history, not state: judge an
  object by `Ready` and `Synced`.
- **Also.** A release batch is a turn of its key, reading at most 64 objects, with
  a time for each call (#148). A process that waits for election bounds its
  release queue at 65,536 names, 32 MiB and 16,384 keys, and makes up for an
  overflow with one list of each label-scoped protected kind when its loops start.

## 2026-11-21 — v1.21.1: Ready=Deleting and Ready=Creating keep their transition time
- **A patch release, from `release/v1.21`** (the user's decision): #119,
  cherry-picked from main (#120).
- **A slow deletion, or a create-recovery window, no longer rewrites status
  on every pass.** Each pass calls `Observe`, which sets Ready, and then sets
  `Ready=Deleting` (or `Creating`) again, which gave it a new
  `LastTransitionTime`. So each pass wrote a changed status, and a controller
  that enqueues on every update reconciled again at once: during a deletion
  that called `Delete` again, on top of the rate-limited requeue. The
  condition now keeps its stored time when it is unchanged, as v1.21.0's
  policy reports do. It predates v1.21.0: the runtime has set these itself
  since v1.8.1.

## 2026-11-21 — v1.21.0: the management policy is plumbing's, shared with unstructured-runtime
- **A minor release, cut from v1.20.1 on `release/v1.21`** (the user's
  decision, 2026-11-21). main carries the unreleased credential-use stack, and
  the plan cuts no tag from main until its last PR, so this ships from a
  release branch: #108 (the truth table), #115, #116, and #105 (OpenTelemetry
  1.47.0, which the plumbing bump requires), each cherry-picked from main
  (#117).
- **`krateo.io/management-policy` is a set of verbs** (unstructured-runtime#110,
  D9). `meta.ManagementDecision` reads both policy annotations through
  plumbing's `managementpolicy`, the package unstructured-runtime reads, and
  the reconciler's gates consult it. `observe,create` and `create` (observe is
  implied) now work; the four presets are aliases.
- **Three behaviour changes, each decided by the user:**
  - `krateo.io/deletion-policy: orphan` always wins: `observe-delete` with
    `orphan` no longer deletes (D5). A deletion policy that is neither
    `delete` nor `orphan` keeps the resource.
  - A value that doesn't parse is observe-only (D2): on an absent resource it
    is a `ReconcileError` with the observe-only event, where it was a silent
    success.
  - **Whitespace around a value is ignored** (2026-11-21, from the review of
    #115). A padded value used to match no preset: a padded management policy
    acted on nothing, and a padded deletion policy kept the external resource
    (except under `observe-delete`, which deleted regardless). **A deletion policy of `"delete\n"` (a Helm block
    scalar) or `" delete"` now deletes it**, as `delete` does, and
    `" default"` now manages fully. unstructured-runtime does the same since
    v1.30.0.
- **The truth table grows to 160 cases**, with unstructured-runtime's inputs in
  its order. 5 of the 90 earlier rows change, the same 5 as there. On every
  non-deleting row, the two runtimes now agree on the verbs called, the
  finalizer and Synced.
- **Delete on an absent resource stays as it is, and is now this runtime's
  documented contract** (the user's decision, 2026-11-21): the finalizer is
  removed without `Delete`. unstructured-runtime calls `Delete` there.
- `ShouldCreate`, `ShouldUpdate`, `ShouldDelete` and `ShouldOnlyObserve` are
  deprecated wrappers over it. `IsActionAllowed` keeps every answer it gave
  for the presets, an unset annotation and a value that doesn't parse.
- **The policy is reported** (D2, D4; the user's decisions of 2026-11-21).
  The reconciler, not each provider, writes a withheld verb on Ready:
  `False/CreateWithheldByPolicy` for an absent resource it won't create, and
  `True/UpdateWithheldByPolicy` in place of a healthy Ready on drift it won't
  correct (an unhealthy Ready keeps its reason, with a note). An annotation
  that doesn't parse wins over the pass's outcome on Synced:
  `ManagementPolicyInvalid`, else `DeletionPolicyInvalid`. The observe-only
  event is `ExternalResourceAbsentUnderPolicy`, as in unstructured-runtime.
  On the shared inputs, Synced moves on the same 33 rows as in
  unstructured-runtime#117.

## 2026-11-18 — v1.20.1: the external-create markers are written in UTC
- **A patch release, cut from v1.20.0 on `release/v1.20`.** main carries the
  unreleased credential-use stack, and the implementation plan cuts no tag
  from main until its last PR, so a fix in the meantime ships from a release
  branch (the user's decision).
- **The `krateo.io/external-create-*` markers are written in UTC** (#110).
  They were written in the process's local zone, so a container with `TZ` set
  wrote an offset. The runtime compares parsed times and was correct either
  way, but a consumer comparing the annotations as strings could order a
  mixed-offset pair wrongly and read a latched create as resolved. Compare the
  markers as parsed times, never as strings: RFC3339Nano drops trailing zeros,
  other writers of the same names (unstructured-runtime writes RFC3339 at
  second precision) differ, and markers aren't rewritten on upgrade, so one
  object can carry both forms.
- **`meta.IsActionAllowed` is deprecated** (#111). The reconciler doesn't call
  it, and its answer for delete ignores `krateo.io/deletion-policy`. Use
  `ShouldCreate`, `ShouldUpdate` and `ShouldDelete`.

## 2026-11-14 — v1.20.0: an opt-in capacity model, and a share per controller
- **A minor release. Everything new is behind the saturation input**
  (`--saturation-governor`, off by default), and the capacity model behind an
  option of its own, also off. Providers that haven't enabled saturation see no
  change (#98).
- **A capacity model, opt-in** (`RateLimit.Saturation.CapacityModel`; needs a
  CPU limit of 500m or more). It sizes local capacity from the CPU the
  container used and the reconciles in flight, so CPU use settles at
  `CPUTarget` (0.9) of the limit, and it leaves v1.19.0's pressure step as a
  veto that can only lower it ([design](./design-capacity-model.md)).
- **It is a trade, measured on GKE.** At a 500m limit, where the test workload
  saturates, it gave 86.8% of the step alone's throughput for calls 16 times
  faster (23ms against 366ms), holding local capacity at the computed knee with
  no pressure cut. It missed the bar of 95% of the throughput set before the
  run, and the user chose to ship it as this trade. At 1 CPU, where the
  workload doesn't saturate, it settled at the knee in two runs of three and
  never moved in the third: under its target it lowers nothing
  ([configuration](./configuration.md#capacity-model-measured-2026-11-13-and-14)).
- **A guaranteed share per controller, whenever saturation is on.** A freed
  slot goes first to a controller under its equal share of the local capacity,
  and otherwise is lent to any controller with work; nothing is preempted. A
  single controller behaves as before. Covered by unit and stress tests and an
  independent review; not yet measured on a cluster with several controllers.
- **New instruments for sizing a controller from outside:** per controller, the
  slots in flight, the guaranteed share, the items waiting and the arrivals;
  the cuts by the step; the CPU limit; and, with the model on, its capacity,
  the CPU used, the background, the CPU per reconcile and a required-CPU
  estimate (a lower bound while a backlog stands).
- **Known limits:** when one slot is a large share of the limit, a target
  between two slot levels can settle on either; after a cut, recovery with very
  slow reconciles is one doubling per window of up to 5 minutes.
- **Docs only, since v1.19.0:** during `Create` the `Ready` condition is the
  runtime's (#102, #103), and the CPU step's measurement at a 100m limit (#97).

## 2026-11-13 — v1.19.0: the CPU slow-down cuts once per 10s window
- **A minor release: it changes the behaviour of an opt-in feature**
  (`--saturation-governor`, off by default). Providers that haven't enabled it
  see no change (#95).
- **What was wrong.** The CPU step halved local capacity on every 1s sample of
  `cpu.pressure`'s `some avg10`, an average that still holds most of a stall
  10s after it ended, so one stall cut capacity several times. On GKE at a 250m
  limit it settled at about 72% of the limit with 31% less throughput.
- **What changed.** CPU pressure is now the share of the last 10s in which some
  task waited for CPU, from the cumulative `some total`. A cut needs a whole
  window of evidence, and the next cut a whole window measured after the last
  one. After a CPU cut, capacity rises by one per `StartupRampInterval` (2s).
  The experimental memory input is unchanged.
- **Measured on GKE (250m, 16 workers, 5 runs per arm):** 93.4% of the CPU
  limit used, pressure 41.7, 91.0% of the ungoverned throughput, no restarts.
  That meets the four bars the user set on 2026-11-08; the margins on pressure
  and throughput are thin, and it is one workload at one limit
  ([configuration](./configuration.md#cpu-step-re-measured-2026-11-13)).
- **For consumers that enable it:** `CPUPressureThreshold` keeps its name and
  default (50, still provisional), but now reads the 10s share, not `avg10`;
  the `saturation.input` metric reports the same value; the log text says
  `CPU pressure N% (some, over 10s)`; new export `ratelimit.CPUPressureWindow`.
- **The cost model was stopped.** The per-reconcile cost model (#57) is closed
  unmerged after its review: at CPU limits of 100m to 125m it could not tell
  its target from saturation. Its design documents are kept, marked not
  pursued.

## 2026-11-12 — v1.18.0: create markers keep sub-second precision
- **A minor release: the `krateo.io/external-create-pending`, `-succeeded` and
  `-failed` markers are now written with RFC3339Nano** (new export
  `meta.MarkerTimeLayout`). With second precision, a pending marker and its
  terminal marker set within one second tied, and `ExternalCreateIncomplete`
  returned "complete" by default on the tie rather than by ordering (#88,
  reported by oasgen-provider from a live azuredevops-provider-kog
  measurement: 25 resources tied).
- **Compatible with existing objects.** Parsing accepts values with or
  without a fractional second, so markers written by earlier releases still
  read back. A second-precision value is truncated, so it can only be earlier
  than the event it records: mixed old and new markers still order correctly.
- **Consumers checked:** core-provider and oasgen-provider (with the
  rest-dynamic-controller and the kog providers it generates) don't read these
  annotations outside provider-runtime's `meta` helpers.
- **Also:** the reconciler comment that called the pending-to-terminal window
  "~2s" now says it measures well under a second.
- `TestExternalCreateMarkersSubSecond` pins it; it fails with second-precision
  markers.

## 2026-11-12 — v1.17.1: a deleted object is not an error
- **A patch release. Only a log level changes.** When a reconcile's Get returns
  NotFound, the normal end of a deletion, the reconciler now logs "Managed
  resource is gone" at Debug, instead of "Cannot get managed resource" at
  ERROR. The pass still returns no error and no requeue, as before.
- **Why:** every normal deletion logged an ERROR. It carried no trace id
  (it comes before the reconcile span), inflated error counts and could trip
  log-based alerts. Reported by acmp from alert-provider on the production cluster.
- **Other Get failures** are still logged at ERROR and requeue.
- `TestNotFoundIsNotAnError` pins it.

## 2026-11-11 — v1.17.0: a failed write leaves mg's version
- **A minor release: one new export,
  `reconcilertest.AssertFailedWriteLeavesManaged`.** Behaviour is unchanged.
  It's the #80 follow-up the user approved after v1.16.0, from
  oasgen-provider's request in the review of #84.
- **What it checks:** the `ExternalClient` ordering rule. A method whose
  write of the managed object fails must leave `mg`'s resourceVersion
  untouched. A version copied onto `mg` too early, from a re-read, lets the
  runtime's next write succeed against an object the method never wrote. A
  stale version fails loudly instead.
- **How:**
  - The caller passes a kube client that fails the method's writes, for
    example the fake client with an interceptor whose `SubResourceUpdate`
    returns a conflict.
  - The helper first moves the stored version with its own `kube.Update` of
    one annotation, so a re-read returns a version `mg` doesn't carry. The
    caller's interceptor must let that Update through; failing only status
    writes does.
  - It then requires the method to return an error and its write not to
    land, and fails if `mg`'s resourceVersion changed. Only the version is
    checked: a method may change status in memory on failure.
  - A `retry.RetryOnConflict` loop that fails on every attempt is covered.
  - The rule is strict, by the user's decision: re-reading the object into
    `mg` itself, for example inside `RetryOnConflict`, fails too. Re-read into
    a copy and copy back only after success. A re-read into `mg` drops the
    pass's in-memory status, and on the REST client the Get merges the stored
    object into `mg` rather than replacing it. The failure message says so.
- **Its tests:**
  - These pass: copying the version only after success, with or without a
    retry loop.
  - These fail: copying the re-read version before the write, or despite
    its error, also inside a retry loop; re-reading into `mg` inside a retry
    loop; a method that returns nil; a write that landed; a stale `mg`.
- The `ExternalClient` doc now names both helpers.

## 2026-11-11 — v1.16.0: a status conflict names its cause
- **A minor release: the error text of a status conflict changes, and there
  are four new exports:** `reconciler.WithAPIReader`, `tracing.StepStatus`,
  `reconcilertest.AssertLeavesManagedCurrent` and `reconcilertest.Method`.
  It's option 1 of #80, the user's decision of 2026-11-11
  (design-status-write-conflict §7.1, §12). Behaviour is otherwise unchanged:
  a status write is still sent once, with no retry and no merge.
- **The contract is written down.** The `ExternalClient` doc now says a
  method that writes the managed object must leave `mg` describing what is
  stored: write `mg` itself, or copy the new resourceVersion and every field it
  wrote back onto `mg`, only after the write succeeded. Copying only the
  version silently reverts the write. A re-read-then-write can revert someone
  else's change, a human's status patch included.
- **The error names the likely cause.** A status write that conflicts now
  returns `cannot update managed resource status: <the API server's conflict>:
  the object changed since the pass's read (read at resourceVersion V): if an
  ExternalClient method writes the object itself, it must copy ... back onto mg
  (see ExternalClient); pass error: <the pass's own error>`.
  - It starts with what it said before, the prefix and the API server's
    conflict text, so existing searches still match.
  - `kerrors.IsConflict`, `errors.Is` on the pass's error, and
    `resource.IsAPIErrorWrapped` still see through it: it's a
    `kerrors.APIStatus` itself, the conflict's.
  - **So `resource.IsAPIError(err)` is now true on the bare error,** where
    it was false for the old wrapped one. A consumer that wraps a call in
    `retry.OnError(…, resource.IsAPIError, …)` would now retry a status
    conflict.
  - Before, on an error path, the status conflict replaced the pass's own
    error (an Observe or Update failure, for example). Now both are kept.
  - It stays an error that `Reconcile` returns, not a silent requeue.
  - All 20 status writes go through one function, so every one gets it. A
    status write that fails with anything but a conflict reads as before.
  - **Consumers' tests may need updating:** a test that compares a status
    conflict's error with `test.EquateErrors` against
    `errors.Wrap(conflict, errUpdateManagedStatus)` now fails, because both the
    type and the text differ. Compare with `kerrors.IsConflict`, or the prefix.
- **New step `status` on `k8s.conflict`** (`tracing.StepStatus`, in
  `tracing.Steps()`). It's the one step whose pass returns an error, so its
  root is Error.
- **`reconciler.WithAPIReader`.** Pass `mgr.GetAPIReader()` and a status
  conflict reads the object live once, for the message only: it adds the live
  resourceVersion and generation (next to the pass's, so a spec edit shows),
  the top-level status keys that differ from the pass's read, and the newest
  managedFields entry, labelled as a hint. Nothing is decided from it, and a
  failed read gives the plain message.
  - It's opt-in. `NewReconciler` can't take the reader from its manager:
    `fake.Manager` embeds a nil `manager.Manager`, whose `GetAPIReader` would
    panic, and so would any consumer's fake built the same way.
  - Its cost: one in-memory deep copy of the managed object per pass (the
    pass's read, kept for the comparison), and one uncached Get, only when a
    status write conflicts. With a rate-limit governor, the governor's copy
    is that same one, except on a pass where the trace marker write moved the
    version (at most once per trace window), which takes two.
- **`reconcilertest.AssertLeavesManagedCurrent`,** with its `Method` type. It
  runs one of a provider's methods against a stored object, writes `mg`'s
  status as the runtime would, and fails if that write conflicts or reverts a
  status field the method wrote. It checks the contract in a provider's own
  tests, on envtest or controller-runtime's fake client.
- **Consumers need no change.** oasgen-provider mirrors, incident-provider and
  git-provider write through `mg`, and alert-provider and core-provider don't
  write `mg` from handlers (design-status-write-conflict §4).

## 2026-11-11 — v1.15.0: symmetric act links, and acting passes are marked
- **A minor release: two tracing behaviours change.** Both are the user's
  decisions of 2026-11-11. Nothing changes with tracing off.
- **The act links to its root only when the root is sampled** (#74). Before,
  the act's link to its root was unconditional, while the root's link to the
  act needed the act sampled. Now both directions follow one rule: link only to
  a sampled target. Under `parentbased_always_on`, which every adopting chart
  uses, every root is sampled, so nothing visible changes today.
  "Sampled" is the head decision; the collector's tail sampler still decides
  what's stored (design-tracing §6.2).
- **`provider_runtime.acted=true` on the root of every pass that starts an act
  step** (create, update or delete), joined upstream or not, failed or not
  (design-tracing §6.7). An observe-only pass carries no such attribute, and
  it's never set to false. observability's tail sampler keeps traces with it
  (otel-collector-tailsampling 0.1.11), so a change keeps its reconcile even
  for a provider sampled at 5%. New exports: `tracing.AttrActed` and
  `tracing.MarkActed`.
- **Plumbing floor: v1.48.0** (up from v1.45.0), which carries both changes
  (plumbing#130). Consumers bumping plumbing for unstructured-runtime should
  go to v1.48.0 if they also adopt this release.
- **Also since v1.14.3:** a test pins that the default TracerProvider is read
  on every pass, not once at construction (#79).

## 2026-11-11 — v1.14.3: shared event names
- **A patch release. Behaviour is unchanged:** every span, event and
  attribute carries the same bytes as in v1.14.2.
- **Shared names:** `pkg/tracing`'s `EventReconcilePaused`
  (`reconcile.paused`), `EventConflict` (`k8s.conflict`), `EventMarkerFailed`
  (`trace.marker_failed`) and `AttrStep` (`provider_runtime.step`) now
  reference plumbing's `tracecontext` constants (plumbing v1.45.0,
  plumbing#126). unstructured-runtime emits the same constants, so a query or
  a sampler rule reads the same bytes from either runtime.
  - Their names and docs are unchanged.
  - The rate-limit events and keys stay provider-runtime's own.
  - `TestAliasedNamesAreTheirStrings` pins all four literal strings.
- **The plumbing bump, v1.44.0 to v1.45.0:** it's one commit, which adds
  `tracecontext/events.go` and its test.
  - Nothing else provider-runtime links changes. `env`, `kubeutil/event` and
    the rest of `tracecontext` are byte-identical.
  - No other module in the build graph moves.

## 2026-11-11 — v1.14.2: the trace rule lives in plumbing
- **A patch release. Behaviour is unchanged,** with tracing on or off.
- **The rule's source of truth is plumbing's `tracecontext`** (plumbing
  v1.44.0, plumbing#125). provider-runtime and unstructured-runtime now apply one
  identical `krateo.io/traceparent` rule, D8's (the user's decision).
  - `pkg/tracing`'s `Decide`, `Decision`, `Mode`, `When`, `Canonical`,
    `Object` and `StartReconcile`, `StartActStep` and `StartStep` are aliases
    and thin wrappers over it. Every exported name, signature and doc is
    unchanged.
  - The Start functions keep their `TracerProvider` signatures and pass
    `tp.Tracer(ScopeName)`, or nil when `tp` is nil, so every span keeps
    provider-runtime's instrumentation scope.
  - `Inject` reads the inbound context through `tracecontext.Inbound`.
- **What pins it:** provider-runtime's own tracing tests (D8, envtest, the
  zero-allocation tests) pass unchanged. New tests pin that a nil `tp`
  allocates nothing, that every span carries `ScopeName`, that `pkg/meta`'s
  three keys equal `tracecontext`'s, and the 10-minute default window.
  - `pkg/meta` keeps its own constants, so it still doesn't import
    OpenTelemetry.
  - `go list -deps ./pkg/tracing` gains only `plumbing/tracecontext`, with
    no SDK.
- **The plumbing bump, v1.13.0 to v1.44.0:**
  - It changes nothing else that provider-runtime links. Its other plumbing
    packages, `env` and `kubeutil/event`, are byte-identical in both
    versions.
  - No other module in the build graph moves.
  - plumbing's `go 1.26.0` directive matches provider-runtime's.
- **Follow-ups:** provider-runtime#72 closes, covered by plumbing's
  `TestStartActStepRecordOnlyActGetsNoRootLink`. `pkg/tracing` keeps a copy of
  that test, so a plumbing bump that broke the guard fails here too.
  provider-runtime#74 stays open, pinned by plumbing's
  `TestStartActStepLinksToAnUnsampledRootAsInV1141`. A change to it goes in
  `tracecontext`.

## 2026-11-10 — v1.14.1: every reconcile is its own trace
- **Design:** [design-tracing](./design-tracing.md) §13, D8, decided by the
  user on 2026-11-10 after the production cluster's first day under v1.14.0.
- **The behaviour change, with tracing on:**
  - Every `reconcile` root is a new trace. When the object carries a valid
    `krateo.io/traceparent`, the root has one link to it. In v1.14.0, a pass
    inside a new value's 10-minute window was that value's child.
  - Only the first act step for a new value, the `create`, `update` or
    `delete` span, is the value's child. It carries a link back to its
    `reconcile` root and the root's three `k8s.object.*` attributes, and the
    root links to it (when the act is sampled). What the provider does under it
    with the method's `ctx` joins the upstream trace too; `connect`, `observe`
    and every other pass don't, and every other root has exactly one link.
  - Under `parentbased_always_on`, the joined act follows the stamp's sampled
    flag: a `00` stamp drops it. Charts set `OTEL_TRACES_SAMPLER` to
    `parentbased_always_on` or leave it unset; `always_on` is allowed; never a
    ratio sampler.
  - The marker is unchanged: written with the optimistic lock just before
    that act, or when the window closes with no act. The window parents
    nothing now.
  - With tracing off, nothing changes.
- **Why:** the composition-dynamic-controller stamps every object of a
  release on every apply. Under v1.14.0, every chart upgrade put up to 10
  minutes of every child's observe-only polls into the upgrade's trace: on
  the production cluster, about 260 reconciles per upgrade, and the reconciles of 28 Alerts
  in one composition's trace (at least 3,204 spans, about 13 times the
  volume). The tail sampler kept those traces whole. It wasn't a marker bug:
  28 of 28 markers were written, and the windows closed as designed.
- **For tail sampling:** a trace that holds a stamper's span gains one
  `update`, `create` or `delete` span per object that acts on the new value,
  each with the object's `k8s.object.*` attributes and a link to a `reconcile`
  root in a trace of its own, which links back. Observe-only reconciles never
  join it.
- **API:** `tracing.StartActStep(ctx, tp, obj, step, upstream)`. `StartReconcile`
  now always starts a new root, and links to `d.Remote` in Parent and Link
  mode.

## 2026-11-10 — v1.14.0: trace every reconcile
- **Design:** [design-tracing](./design-tracing.md) (#60), built in #64, #65
  and #66, each reviewed independently.
  - `telemetry.Setup` gains a TracerProvider, and the reconciler opens a
    `reconcile` root span with `connect`, `observe`, `create`, `update` and
    `delete` children.
  - A new `krateo.io/traceparent` value is continued by the first pass that
    acts on it, within a 10-minute window (`WithTraceContinueWindow`), and is
    linked after that.
  - The marker is the `krateo.io/traceparent-continued` annotation
    (`meta.AnnotationKeyTraceparentContinued`), written with an optimistic
    lock.
- **What's in it:**
  - `pkg/tracing`: `Decide`, `StartReconcile`, `Inject`, `InjectHeader` and
    the event and step names.
  - `telemetry.Setup`'s tracing (`Config.TracingEnabled`, `ConfigFromEnv`,
    the shared resource, the protocol check following OTel's precedence).
  - httpsignal's propagation of the active span.
  - The reconciler's wiring:
    - the root span and its children, the events and the status mapping;
    - the memo, keyed by NamespacedName with the UID;
    - the locked marker write before the first act, or when the window closes,
      with a requeue before acting on a conflict;
    - `WithTracerProvider` and `WithTraceContinueWindow`.
- **Changes to existing behaviour:**
  - **The critical write carries only the runtime's own keys** (#64).
    `RetryingCriticalAnnotationUpdater`, the default
    `CriticalAnnotationUpdater`, writes back only `krateo.io/external-name`,
    the `krateo.io/external-create-*` markers and
    `krateo.io/traceparent-continued`. Before, it captured every annotation,
    re-read the object and wrote the captured map back, reverting a fresh
    `krateo.io/traceparent`, and any other writer's annotations, set while
    `Create` ran. It affects a provider that sets some other annotation on its
    managed resource in memory and relies on this write to persist it. No
    consumer in krateo-platformops does: the scan is in design-tracing §2.
  - **`telemetry.Setup` sets the global propagator** (W3C TraceContext and
    Baggage) on every call, tracing on or off. OTel's default is a no-op, so a
    provider's own `otelhttp` starts honouring and forwarding W3C context and
    baggage. core-provider and oasgen-provider already set the same
    propagator themselves.
  - **httpsignal sets `traceparent`** on outbound requests when tracing is
    on. With tracing off, it sends nothing.
  - **"Reconciling" is logged after the Get.** The per-reconcile Logger is
    bound once the root span starts, which needs the object, so the
    "Reconciling" debug record now follows the Get. A pass whose object is
    gone (NotFound) logs no "Reconciling" record.
  - **With tracing on, a concurrent write requeues before acting.** A write
    to the object between the pass's Get and the locked marker patch makes the
    update and delete paths requeue before they act, backing off from 1 s to
    60 s. Before, the act ran and the status Update failed instead. An object
    written more often than one Connect and Observe can see its act slip until
    the 10-minute window closes. That's bounded, and it's what the create path
    already does with its create-pending Update.
- **New dependency:**
  `go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp` v1.45.0.
- **Adoption:** design-tracing §11. core-provider and oasgen-provider delete
  their own `SetupTracing` when they bump; observability adds each provider's
  `OTEL_SERVICE_NAME` to the tail sampler before its chart turns tracing on.

## 2026-11-09 — v1.13.0: logs can correlate with traces
- **Additive; nothing breaks.** `logging.ContextLogger` (`WithContext(ctx)
  Logger`) is an optional interface, so a `Logger` written without it still
  compiles. The helper `logging.WithContext(l, ctx)` binds `l` when it
  implements it and returns `l` unchanged when it doesn't.
- **Why:** `NewOTelJSONHandler` already stamped `trace_id` and `span_id` from
  the record's context, but the `Logger` had no context to give it. The slog
  Logger called slog without one, so every record carried
  `context.Background()` and no controller could correlate a log with a trace.
- **The slog Logger** passes the bound context with every record, and keeps
  it through `WithName` and `WithValues`. The nop Logger stays a nop. **The
  logr Logger can't carry a context**: logr's sink takes none, and its slog
  adapter calls the handler with `context.Background()`. It comes back
  unchanged.
- **`Reconcile` binds its per-reconcile Logger** to the `ctx` it is given.
  Neither provider-runtime nor controller-runtime starts a span there, so its
  records correlate only when the provider wraps the reconciler in one that
  does. Providers bind their own Logger in `ExternalClient` methods with
  `logging.WithContext(log, ctx)`; the greeting example now does.
- **Correction:** `NewOTelHandler`'s doc named a `SetupOTLPLogs` that never
  existed. The binary's main installs the OTLP LoggerProvider, with
  `global.SetLoggerProvider`.
- **Ships first,** as its own minor release, before the credential-use and
  cost-model work.

## 2026-11-09 — unreleased, decided, not built: size local capacity from what reconciles cost
- **Design:** [design-saturation-cost-model](./design-saturation-cost-model.md),
  reviewed independently five times. The saturation input stops halving on a pressure
  reading and recovering on a timer. It measures what reconciles cost, CPU per
  slot-second and live heap per reconcile, and computes how many fit in the
  container's limits: CPU at `CPUTarget` (0.9) of `cpu.max`, memory within the
  Go memory limit less a reserve. Whole slots by error diffusion. CPU pressure
  only blocks increases. Measured on GKE the old step settled at 71% of a 250m
  limit with 31% less throughput; the model predicts 4.56 slots there, at 90%.
- **Breaking, for an off-by-default feature, when it is built:**
  `StartupRampInterval`, `WorkingSetSoftRatio`, `WorkingSetHardRatio` and
  `ExperimentalMemoryWorkingSet` are removed, with their `Default…` constants and
  the `memory_working_set` input; `RecoveryInterval` no longer touches local
  capacity. Memory becomes a separate `Memory` toggle, off by default even with
  saturation on. New options: `CPUTarget`, `MemoryReserve`, `GoMemoryLimit`.
- **Behaviour change with no CPU limit:** today pressure over 50 halves local
  capacity; the design learns the CPU the node gives at pressure onset and
  applies the same law to it.
- **Not handled, by decision:** a downstream that slows without rate-limit
  signals raises concurrency up to the ceiling; provider-runtime#50 is the
  follow-up.

## 2026-11-08 — v1.12.0: the local slot is taken before the pop
- **With saturation on, each controller's queue takes the local slot before it
  pops an item,** and gives it back when the reconcile returns. Low capacity
  behaves like fewer workers: queue order is the order work runs in, and no
  popped item sleeps through a freed slot, as a deferred one did before
  (unstructured-runtime#72's shape). The slot covers the whole reconcile, so the
  requirement that providers do expensive work inside the gated calls is gone.
  An idle controller holds no slot, so controllers sharing a governor don't
  starve each other; freed slots go round-robin across queues with work.
- **Breaking, for an off-by-default feature:** a full local capacity writes
  nothing on the object. `DeferSaturated`, `DeferRamping`, `Deferral.Local`,
  `Deferral.Cause` and the quiet startup ramp are gone, and a call without a key
  is no longer gated. The `deferrals` metric loses its `saturated` and `ramping`
  causes. The input gauges are unchanged. `ratelimit.local.capacity` now reports
  nothing with saturation off, as core-provider's does, because nothing
  enforces a local capacity then.
- New API: `ratelimit.NewGatedQueue`, `(*Governor).RegisterGatedController`.
  Saturation with `UsePriorityQueue=false` is now an error from
  `SetupRateLimitGovernor`. `Start` logs an error when a reconciler's controller
  wasn't built with `ForControllerRuntime`, and warns when a second Governor with
  saturation runs in the process.
- Design: [design-local-slot-before-pop](./design-local-slot-before-pop.md).
- **Measured on GKE on 2026-11-08,** on an e2-standard-4 node, with a 250m CPU
  limit, 16 workers and a liveness probe. Each call used 20ms of CPU plus a
  400ms wait. Saturation off, threshold 75 and threshold 50 had 5 runs each.
  No run had a restart, a failed probe or a discard. With saturation off, CPU
  sat at the limit, with pressure at 53-60%. Threshold 75 never engaged. At
  threshold 50 the queue slowed reconciles down at the limit as designed, but
  overshot: it settled at about 177ms/s, roughly 70% of the limit, with 31%
  less throughput. The cause is the step rule, not the gate. It halves on every
  1s sample of a 10s-average signal, then recovers by one slot every 30s. A
  data-driven replacement, which sizes concurrency from the limits and the
  measured cost of each reconcile, is being designed. Until it ships,
  saturation stays opt-in and off by default.
- **The release also moves to controller-runtime v0.25.2 and `k8s.io/*`
  v0.37,** from v0.23.3 and v0.35 (`k8s.io/api`, `apimachinery`, `client-go`
  and `apiextensions-apiserver` v0.37.2; `controller-tools` v0.22.0). The
  reason is v0.25.0's fix for a priority queue hang on shutdown
  ([controller-runtime#3540](https://github.com/kubernetes-sigs/controller-runtime/pull/3540)).
  If the queue shut down while handing an item to a waiting pop, `Done` and
  `Len` could block for good. The ungated controllers, which use that queue
  by default, could hit it at shutdown. A targeted test hung in 2,788 of
  200,000 runs on v0.23.3, and in none of 200,000 on v0.25.2. The gated
  queue's own guard against it stays, and design §4 says why.
- **Consumers must bump** `sigs.k8s.io/controller-runtime` to v0.25.x and
  `k8s.io/*` to v0.37.x in their own `go.mod`. Go raises them anyway when
  provider-runtime is upgraded. Their code must then build against
  controller-runtime v0.24 and v0.25. The breaking changes there are the
  `k8s.io/*` v0.36 and v0.37 APIs and `GetEventRecorder`, which now returns
  controller-runtime's `recorder.EventRecorder`. That type includes client-go's
  `events.EventRecorder`, so passing it on to plumbing's recorder still works,
  but a fake `recorder.Provider` must change. `WebhookBuilder.WithCustomPath`
  is removed and the scheme builder is deprecated. The `go` floor stays 1.26.0.
  envtest moves to 1.37.0, with setup-envtest from release-0.25.
- **Behaviour change: a server's hold is capped at `RateLimit.MaxHold`,
  default 1h.** Before, a refusal held its key for as long as the server
  asked, with no bound, so a broken or hostile server sending
  `Retry-After: 86400`, or a reset time a year away, froze every object on the
  key for that long, deletions included: the finalizer needs `Connect` and
  `Observe`, which are gated. A mock-429 probe on a test cluster found it. Now
  a deadline past now+`MaxHold` is cut to it. After the cut hold one call goes
  through; if the server still refuses, the key is held again. With the
  default, a server that asks for longer than 1h gets one call per hour
  instead of a full hold: a hold longer than `MaxHold` is retried at `MaxHold`
  intervals, so a server asking for 6h receives 6 requests instead of 1. Set
  it to 0 to honour any hold in full, which restores the old unbounded hold.
  Negative is an error.
- New API: `RateLimitOptions.MaxHold` and `ratelimit.Options.MaxHold`
  (`*time.Duration`: `nil` is 1h, 0 is no cap), `ratelimit.DefaultMaxHold`,
  and `MetricsRecorder.IncRateLimitHoldClamped`, which a custom
  `MetricsRecorder` must now implement. Suggested flag and env:
  `--rate-limit-max-hold` / `<NAME>_PROVIDER_RATE_LIMIT_MAX_HOLD`; the example
  provider declares them. The first cut per key is logged at Info, once until
  the key goes a whole `RecoveryInterval` clean, and every cut is counted in
  the new `provider_runtime.ratelimit.hold_clamped{key}` counter.

## 2026-11-08 — v1.11.0: scale idle controllers to zero
- **`pkg/scaletozero`**, for owners that run one controller Deployment per
  Kind or per version (core-provider, oasgen-provider). While the Kind has
  no instances the controller runs 0 replicas; when one appears it goes back
  up. On the production cluster, 32 idle controllers used 236 MiB. Settled with both
  owners in #39. Design: [design-scale-to-zero](./design-scale-to-zero.md).
- New API: `scaletozero.Exists`, `Decide`, `Reconcile`, `Result`, `Reason`
  (`Active`, `IdleHoldDown`, `Idle`, `Unknown`).
- **The helper is the mechanism, not the trigger.** It watches nothing: the
  owner must reconcile when the first instance of a Kind appears.
- Decisions recorded in the design:
  - `Exists` instead of `Count`: the decision is binary, so it lists one
    item at a time, stops at the first match, and follows `Continue` past
    empty pages.
  - An error never reads as 0: `Result.Replicas` is then the current
    replicas if non-zero, else `active`, with reason `Unknown`, and nothing
    is patched.
  - `Reconcile` takes `active`. It wakes a controller from 0 to `active`,
    puts an idle one to 0, and leaves any non-zero count alone while
    instances exist.
  - `Exists` needs a live reader (`mgr.GetAPIReader()`), and `Reconcile` a
    client from `client.New`.
- **Precondition:** the caller writes the Deployment's `spec.replicas`
  nowhere else, including a full-object Update that omits it.
- Tests run against envtest. CI installs its binaries, and the tests fail
  rather than skip under `CI` without them.

## 2026-11-07 — v1.10.1: queue telemetry keeps item priorities
- **With `QueueWaitRecorder` set, the priority queue now honours priorities.**
  The instrumented wrapper implemented only the plain workqueue interface, so
  controller-runtime wrapped it again and ran every item at priority 0: spec
  changes queued behind low-priority resyncs. Over a priority queue the
  wrapper is now a `priorityqueue.PriorityQueue` too, and `AddWithOpts` and
  `GetWithPriority` record wait, depth, oldest age and work like the other
  methods. With `UsePriorityQueue=false` nothing changes.

## 2026-11-05 — v1.10.0: one object on several rate-limited endpoints
- **`reconciler.RateLimitKeysProvider`** names every scope an object's calls
  reach, for objects that sync between two endpoints. A call needs a slot in
  every key plus one local slot, all or nothing, and is deferred when any key
  is throttled or full. Found by git-provider's Repo, whose `fromRepo` and
  `toRepo` can be different servers with different credentials: no one key
  could describe it honestly.
- New API: `reconciler.RateLimitKeysProvider`, `(*ratelimit.Governor).AcquireAll`.
  Additive: `RateLimitKeyer` and `Acquire` behave as before.
- `Deferral.Key` is now the key that stopped the call. For a local deferral of
  a call with several keys it is empty, and so is the `key` attribute on
  `provider_runtime.ratelimit.deferrals`.

## 2026-11-05 — v1.9.1: telemetry.Config.ServiceName works
- **The field now sets `service.name`**, unless `OTEL_SERVICE_NAME` or
  `OTEL_RESOURCE_ATTRIBUTES` name one. It never had any effect before. The
  unused `provider-runtime` default is gone, because applying it would have
  given every provider the same name.

## 2026-11-05 — v1.9.0: rate-limit governor
- **Reconciles slow down by themselves** when an external API signals a rate
  limit, per endpoint key, or when the controller's own container is
  CPU-saturated. It replaces hand-tuning `--max-reconcile-rate` and
  `--poll`. Design: [design-rate-limit-governor](./design-rate-limit-governor.md).
- **Off by default.** With nothing configured, nothing is gated and
  `ratelimit.Report` is a no-op. A provider turns each input on with one chart
  flag. The rate-limit input (`controller.Options.RateLimit.Enabled`) also
  needs `reconciler.RateLimitKeyer` and reported signals. The saturation input
  (`RateLimit.Saturation.Enabled`) bounds every gated call, keyer or not.
- A deferred pass makes no external call, writes
  `Synced=False/ReconcileDeferred` with the key and deadline in the message,
  leaves `Ready` unchanged, and requeues with a nil error, so it consumes no
  failure backoff.
- New API: `prv1.ReasonReconcileDeferred` (`"ReconcileDeferred"`, fixed;
  shared with unstructured-runtime) and `prv1.ReconcileDeferred(msg)`;
  `reconciler.RateLimitKeyer` and `reconciler.WithRateLimitGovernor`;
  `controller.Options.RateLimit`, `controller.Options.RateLimitGovernor` and
  `(*controller.Options).SetupRateLimitGovernor`; the packages
  `pkg/ratelimit` (Signal, Report, Governor, saturation sampler) and
  `pkg/ratelimit/httpsignal` (GitHub and Azure DevOps headers);
  `reconcilertest.AssertReportsRateLimits` and the recorded vendor
  responses; `provider_runtime.ratelimit.*` metrics.
- **It ships rate-limit and CPU slow-down, not memory protection.** The user
  decided this from kind measurements on the example provider (see
  [configuration](./configuration.md#the-pressure-thresholds-are-provisional)):
  - Saturation reads CPU pressure only, on a 1s sample. The threshold stays
    50%, provisional until core-provider validates it. Under a CPU limit below
    one core that means close to one call at a time; raise the threshold or
    the limit if that's too slow.
  - The memory working set is experimental and off by default
    (`ExperimentalMemoryWorkingSet`). It did not prevent OOMKills in 0 of 19
    runs on an overcommitted workload. 0.80/0.90 are its provisional ratios.
  - `memory.pressure` is dropped: it read 0 up to every OOMKill.
  - `local` starts at 1 and rises by 1 per 2s until its first cut. After any
    cut it rises by 1 per clean `RecoveryInterval` (30s), like API limits. One
    call always keeps going.
  - Saturation bounds calls without a keyer too.
  - A deferral that would write the object back unchanged skips the status
    update.
  - A deferral on the startup ramp is quiet: no `Synced`, no event, and only
    the `deferrals` metric shows it, under cause `ramping`. Otherwise a restart
    turned every healthy object `Synced=False`.
- Follow-up for the memory input is filed in the design's §11: setting the Go
  memory limit, testing headroom under it as the input, and the re-test gates.

## 2026-11-04 — docs: errors become readable status
- overview.md now states that every error a provider returns is written
  verbatim into `Synced`'s message, readable by anyone with `get` on the
  resource, and that keeping credentials and raw vendor bodies out of those
  errors is the provider's job. The runtime cannot tell what is sensitive.
  Decided with the user after oasgen-provider#433 found a vendor's error body
  exposed. No code change.

## 2026-11-04 — v1.8.2
- **The runtime sets `Ready=Deleting` when `Connect` or `Observe` fails on a
  resource being deleted** (deletion timestamp set). v1.8.0/v1.8.1 kept
  `Deleting` only if the provider had already written it, so a provider whose
  deletion path returned an error before setting `Ready` got `NotObserved` for
  an object whose fate is not in doubt. Every adopter had to remember to set
  `Deleting` first (oasgen-provider and incident-provider did). A
  `ReadyAssessed` error still wins: the provider's own `Ready` stays.
- docs/usage.md now states the per-cluster rollout order: core-provider
  2.13.56 live before any v1.8.x provider build.

## 2026-11-04 — v1.8.1
- **Fix: a resource being deleted is no longer reported as a Ready-contract
  breach.** v1.8.0 checked "a successful `Observe` must set `Ready`" before the
  runtime's own deletion branch, which sets `Ready=Deleting` itself on every
  path. So after an outage, deleting a resource whose `Observe` doesn't set
  `Ready` on its deletion path emitted a false `ReadyNotSetAfterObserve`
  Warning and Error log. The check now skips resources with a deletion
  timestamp. Found by incident-provider's adoption of v1.8.0.
- **`reconciler.ReasonReadyNotSetAfterObserve` is exported**, so a
  provider's tests can assert on the Warning event by constant rather than by
  string.
- `reconcilertest.AssertObserveSetsReady` is unchanged: a provider that sets
  `Ready` on its deletion paths can still check them with it.

## 2026-11-04 — v1.8.0
- **Behaviour change: `Ready` is `Unknown/NotObserved` when the external
  resource can't be observed.** On a `Connect` or `Observe` error the runtime
  now sets `Ready` to `NotObserved()` next to `Synced=False/ReconcileError`.
  Before, only `Synced` changed and `Ready` kept its last value, so it could
  show a stale `True` next to the error. The exceptions are a `Ready` of
  `Deleting` and an error wrapped with `reconciler.ReadyAssessed`. The message
  is constant, so `lastTransitionTime` doesn't move on repeated failures; the
  error stays on `Synced`. Conflicts still requeue without touching
  conditions.
- **The contract is explicit.** Every successful `Observe` must set `Ready`.
  The runtime never invents a value on recovery. If a successful `Observe`
  leaves `NotObserved` in place, the runtime keeps it and reports the breach
  with an Error log and a throttled Warning event, `ReadyNotSetAfterObserve`.
  See [overview](./overview.md).
- Why the runtime doesn't detect "did the provider set Ready" by comparing
  before and after: providers set `Ready` to the value it already had and
  then return an error (alert-provider's Alert, incident-provider's
  IncidentApply). A comparison can't see that, so the provider says it with
  `ReadyAssessed`.
- New API: `prv1.ReasonNotObserved` (`"NotObserved"`, fixed),
  `prv1.NotObserved()`, `reconciler.ReadyAssessed(err)`,
  `reconciler.IsReadyAssessed(err)`, and the package
  `pkg/reconciler/reconcilertest` with `AssertObserveSetsReady`.
- **Migration** (no provider changes until it bumps): see
  [usage](./usage.md#migrating-to-v180). Bump in the same PR as the
  provider's `Observe` fixes. core-provider's rollup of `NotObserved`
  (core-provider#310) must be released before a v1.8.0 provider build
  reaches a cluster.

## 2026-10-31 — v1.7.2
- A resource-version conflict while persisting late-initialized fields now
  requeues at once, like every other write to the managed resource. Before,
  it was reported as `ReconcileError` with a Warning event and waited out
  error backoff. The condition never stuck: the status write carried the same
  stale version and failed too. But each lost race showed up as an error.
  Found while checking provider-runtime for the shape unstructured-runtime
  fixed in v1.7.2, where a conflict became a lasting `ReconcileError`; that
  shape does not occur here (see [overview](./overview.md)).
- No API change.

## 2026-10-30 — v1.7.1
- `pkg/logging` now builds alongside `github.com/krateo-platformops/audit`
  v0.3.0. v1.7.0 pinned the OTel slog bridge at `otelslog` v0.8.0 with
  `otel/log` v0.9.0. audit requires `otel/log` v0.21.0, Go's version
  selection takes the higher, and `otelslog` v0.8.0 doesn't compile against
  it (`undefined: log.KeyValue`). Any provider using both failed to build
  until it bumped `otelslog` itself.
- Now `otelslog` v0.20.0 + `otel/log` v0.21.0, the pair that matches this
  module's `otel` v1.45.0. The core OTel modules are unchanged.
- No API or behaviour change.

## 2026-10-28 — v1.7.0
- **Requires Go 1.26** (`go 1.26.0`, was 1.25.6). Every `golang.org/x/net`
  release that fixes the HTTP/2 vulnerabilities this module reaches through
  client-go requires it.
- Dependency vulnerabilities closed: x/net v0.62.0, x/text v0.43.0, gRPC
  v1.85.0, OTel v1.45.0 (six Dependabot alerts, three high, plus further
  `govulncheck` findings). With Go 1.26.10, `govulncheck` reports none.
  Standard-library findings depend on the consumer's toolchain: build with
  Go ≥ 1.26.10.
- No API or behaviour change.

## 2026-10-28 — v1.6.0
- When `Observe` errors on an unresolved create handshake, the `Synced`
  condition and the returned error name the pending create alongside the
  `Observe` error. Before, only the `Observe` error was shown.
- The runtime deliberately does **not** call `Create` while `Observe` cannot
  answer. The fix for an `Observe` that errors permanently belongs in the
  provider (core-provider#236, oasgen-provider#266).
- Documented the `Observe` contract the recovery depends on, with a test for
  each error return: "would answering `ResourceExists: false` let `Create`
  duplicate it?"

## 2026-10-28 — v1.5.2, v1.5.3
- v1.5.2: a `Create` that returns a resource-version conflict, plain or
  wrapped, is now stamped `external-create-failed` like any other error (#14).
  Before, it requeued without stamping. `pending` stayed the newest marker and
  the resource waited out the recovery window, or forever before v1.4.0. Seen
  as a stuck RestDefinition on 2 of 2 fresh installs with oasgen-provider
  pinned to v1.3.0 (oasgen-provider#254). This fixes the **conflict** path
  only. A resource whose `Observe` errors needs the consumer-side `Observe`
  contract in [overview](./overview.md); a runtime bump alone does not fix
  it (core-provider#236).
- v1.5.3: no runtime change. The release-notes trigger now matches `v`-prefixed
  tags (#16), so this is the first release with a GitHub Release.

## 2026-10-27 — v1.5.0, v1.5.1
- v1.5.0 added a `ZeroEvidence` condition constructor (#11); v1.5.1 reverted
  it (#12) because its consumer uses unstructured-runtime's conditions. Do not
  use v1.5.0.

## 2026-09-25 — v1.4.0
- An unresolved create handshake no longer refuses forever (#10). After the
  create recovery grace period (2m) with `Observe` still reporting the resource
  absent, the reconciler clears `external-create-pending` and retries.
  Motivated by six Repo CRs stuck for over a day (git-provider#22).

## 2026-09-16 — v1.3.1
- An unresolved create handshake is resolved by asking `Observe` instead of
  refusing before it (#7). If the resource exists, it is adopted.

## 2026-08-07
- Adopted the Krateo Documentation Standard (this bundle) — the repo's first
  documentation, authored fresh from source.

## 2026-08-03 — v1.3.0
- Go module identity migrated to `github.com/krateo-platformops/provider-runtime`
  (full independence from the previous org); `plumbing` dependency moved to its
  new home in the same change.

## 2026-07-10 — v1.2.2
- `pkg/logging` became the shared home for the OTel-aligned log model
  (`NewOTelJSONHandler` / `NewOTelHandler` with OTLP export via the otelslog
  bridge) that consumers previously duplicated.

## 2026-04..07 — v1.2.x
- v1.2.0 added `pkg/telemetry`: OTLP metrics for the reconcile loop
  (`provider_runtime.*` instruments) plus queue-wait instrumentation in
  `pkg/controller`.
- v1.2.1 made all `Metrics` methods nil-safe (panic fix, #22).

## 2026-04-09 — v1.1.0
- Throttled event recorder (`WithThrottledRecorder`) to damp repeated
  reconcile-error events.

## 2026-03-09 — v1.0.0
- Event handling refactored onto the `plumbing` event recorder; the local
  event package removed. First 1.x line — the baseline the Krateo providers
  (core-provider et al.) build on.

## 2024-08-30 — v0.9.0
- Total refactoring (breaking): the reconciler/external-client split took its
  current shape (#9); later 0.x releases added the exponential timed-failure
  workqueue limiter, context logger utilities, and controller-runtime bumps.

## 2023-01-26 — origin
- First commit: generic managed-resource reconciler with condition types,
  credential selectors and deepcopy generation, descending from the
  Crossplane runtime pattern.
