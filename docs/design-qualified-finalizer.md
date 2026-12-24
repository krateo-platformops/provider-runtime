---
type: Architecture
title: provider-runtime — a domain-qualified managed-resource finalizer
description: Design note for issue #46. Renames finalizer.managedresource.krateo.io to a qualified name with a path, so the API server stops warning on every write. Compares a one-step and a two-release migration against rollback, rolling upgrade, in-flight deletions, custom finalizers and credential-use, and recommends two releases.
resource: github.com/krateo-platformops/provider-runtime
tags: [design, reconciler, finalizer, migration, rollback]
timestamp: 2026-12-01T00:00:00Z
---

# A domain-qualified managed-resource finalizer

**Status:** design note for
[#46](https://github.com/krateo-platformops/provider-runtime/issues/46). The
maintainer approved starting the issue on 2026-12-01 and decided the four
questions of §7 the same day, as recommended (marked "decided 2026-12-01"
there). The first release, v1.27.0, lands with this note; v1.28.0 follows.
Release numbers are proposals; the maintainer decides them. Line numbers are
of `main` at 177ae2d, before v1.27.0's change.

v1.28.0 as built: `resource.NewMigratingAPIFinalizer(c, add, legacy...)`, a
`MultiNameAPIFinalizer` that also swaps. On a live object that carries a
legacy name it replaces the first one with `add`, in place and in one Update,
drops any other legacy name, and keeps every other finalizer in order. It
never writes an object with a deletion timestamp. The default is
`NewMigratingAPIFinalizer(c, QualifiedFinalizerName, FinalizerName)`, and
`FinalizerNames()` lists `QualifiedFinalizerName` first.

v1.27.0 as built: `resource.MultiNamedFinalizer` and
`resource.NewMultiNameAPIFinalizer(c, add, accepted...)` (the default
finalizer, adding `FinalizerName`, accepting `FinalizerNames()`);
`reconciler.QualifiedFinalizerName` and `reconciler.FinalizerNames()`;
`FinalizerName` deprecated, value unchanged; credential-use's owners are the
finalizer's `FinalizerNames()` when it has them.

## 1. Today's behaviour

**The name.** `reconciler.FinalizerName = "finalizer.managedresource.krateo.io"`
(`pkg/reconciler/reconciler.go:30-32`). It has no `/`.

**The default.** `defaultMRManaged` builds
`resource.NewAPIFinalizer(m.GetClient(), FinalizerName)`
(`reconciler.go:534-539`).

**The finalizer itself** (`pkg/resource/api.go`):

- `AddFinalizer` is a no-op when the object has that exact name, otherwise it
  appends the name and calls `Update` (`api.go:45-51`).
- `RemoveFinalizer` is a no-op, returning nil, when the object lacks that
  exact name, otherwise it removes it and calls `Update` (`api.go:54-60`).
  An object that carries some other name is therefore "finalized" without a
  write.
- Both compare one string. The helpers are in `pkg/meta/meta.go:130-160`.
- `APIFinalizer.FinalizerName()` returns the one name (`api.go:41-42`), the
  `resource.NamedFinalizer` interface (`pkg/resource/interfaces.go:50-61`).

**Where the reconciler calls them.**

- `AddFinalizer`: once per non-deleting pass, after Connect, Observe and any
  create, at `reconciler.go:1503`. A pass that stops earlier (a failed Connect
  or Observe, a pause, a deferral) doesn't reach it. An object whose first
  pass fails in Connect never gets it.
- `removeFinalizer`: on a deletion pass, at `reconciler.go:1094` (the Orphan
  policy, no Connect) and `:1459` (after the external delete is confirmed).
  It is `credentialuse.go:929-934`: `r.managed.RemoveFinalizer`, or a plain
  `client.Update` when credential-use only needs its record gone.
- After a successful remove the pass returns `reconcile.Result{}` with no
  requeue (`reconciler.go:1121`, `:1486`). If the remove was a no-op because
  the object carried another name, nothing changes on the object, no event
  follows, and the object stays in `Terminating`. This is the failure mode of
  section 4.

**`WithFinalizer`** (`reconciler.go:771-776`) replaces `r.managed.Finalizer`
with any `resource.Finalizer`. Consumers can pass their own, and several do
(section 2). The default is used only when none is passed. A custom finalizer
need not implement `NamedFinalizer`; when credential-use is active it must
(`credentialuse.go:217-223`), and its name becomes the one owner finalizer:
`c.owners = []string{nf.FinalizerName()}` (`:223`), passed as
`Options.OwnerFinalizers` (`:235`; the field is `pkg/credentialuse/shared.go:125-127`,
and an empty list is a setup error, `:1202-1203`).

**Every in-repo use** (grep of the tree, `FinalizerName`, `WithFinalizer`,
`OwnerFinalizer` and the literal):

| Use | Where | Kind |
|---|---|---|
| Definition | `pkg/reconciler/reconciler.go:30-32` | code |
| Default finalizer | `pkg/reconciler/reconciler.go:538` | code |
| Owner finalizers into credential-use | `pkg/reconciler/credentialuse.go:223, 235` | code |
| Established test, release gate, remove | `reconciler.go:1137-1138, 1491`; `credentialuse.go:930`; `pkg/credentialuse/decide.go:14-29` (`IsEstablished`, `IsUser`), `informers.go:251, 324`, `tracker.go:243, 470, 637`, `shared.go:1202-1203, 1325-1330` | code, takes a list already |
| `credentialuse` finalizer prefix | `pkg/credentialuse/names.go:97` (`credential-use.`), `FinalizerName(holder, ns)` at `:122`: a different function, a different family. Not touched. | code |
| Test driver | `pkg/credentialuse/internal/driver/driver.go:35, 125-156` (`OwnerFinalizer`, one string) | test support |
| Literal in tests | `pkg/credentialuse/decide_test.go:11`, `harness_test.go:27`, `names_test.go:116` | test |
| `reconciler.FinalizerName` in tests | `pkg/reconciler/*_test.go` (about 40 sites), `pkg/credentialuse/chain_reconciler_test.go:100`, `pkg/credentialuse/e2e/{harness,teardown,lifecycle}_test.go` | test |
| Docs | `docs/configuration.md:90`, `docs/api.md:31`, `docs/overview.md:46`, `docs/design-credential-use-finalizer.md:75, 121-135, 2774-2784, 1967`, `docs/plan-credential-use-implementation.md` | docs |

`pkg/credentialuse` is parked (log 2026-11-30), but its code ships, and its
release check is the part of the issue's comment that matters here:
`IsUser` leaves out a holder that is being deleted and lacks every owner
finalizer (`decide.go:20-29`). A holder carrying only a name that isn't in
`OwnerFinalizers` is not a user, so its Secret can be released while the
holder still needs it.

## 2. Consumer use

GitHub code search over `krateo-platformops`, run 2026-12-01. Code search
covers default branches only, and indexes private repos the caller can read.

**Control:** `provider-runtime/pkg/reconciler` hits. It returned files in
incident-provider, alert-provider, identity-lifecycle and a private repo,
so the search works. The two-word query `FinalizerName provider-runtime`
returned an empty list in the same session, so an empty result of a
multi-word query proved nothing; the searches below are single terms.

| Query | Hits (repo, path) |
|---|---|
| `reconciler.FinalizerName` | `incident-provider`: `internal/controllers/incident/closed.go`, `closed_envtest_test.go`, `closed_test.go`, `resolved_test.go` |
| `FinalizerName` | the four above, and `installer`: `docs/configuration.md` (a mention in prose, line 395) |
| `NewAPIFinalizer` | `alert-provider`: `internal/controllers/alert/alert.go`, `alert_test.go`; `incident-provider`: `conflict_envtest_test.go` |
| `WithFinalizer` | `alert-provider`: `internal/controllers/alert/alert.go`; `incident-provider`: `conflict_envtest_test.go`; `snowplow`: `go/snowplow/internal/sandbox/fakeapiserver/review1372_test.go` (its own finalizer `x/y`, not this library) |
| literal `finalizer.managedresource.krateo.io` | `installer`: `docs/configuration.md`; `portal`: `helm/portal/tests/composition-architecture/objects.demo.json`, `objects.v1b.json` (fixtures); plus two paths of a private repo of the org (release notes prose, no code) |

What the code hits do:

- **`incident-provider` reads the constant to act on the finalizer.**
  `closed.go:124` returns early when the object lacks
  `reconciler.FinalizerName`, and `:147-153` builds the keep-list by
  filtering it out. A Closed incident is watched through the controller's own
  metadata cache, not the runtime's reconcile, so the runtime never swaps its
  finalizer. It is on provider-runtime v1.23.0 (`go.mod`). If the constant's
  value changed under it, a deleted Closed incident that carries the old name
  would return early and hang. If the runtime later wrote the new name only
  and the constant stayed old, it would hang the same way. **It needs a
  change of its own** before it takes the release that writes the new name
  (section 6). That change goes to its own session.
- **`alert-provider` passes its own** (`observability.krateo.io/hyperdx-cleanup`,
  `alert.go:60, 152`), already qualified. The rename doesn't touch it.
- **`installer`'s doc** names the finalizer in prose as the one on 127
  `localresources.git.krateo.io` objects. That is the size of the live
  population this migration moves.

No hit means no other public consumer uses the constant, within a
default-branch search. Non-default branches, private repos the search can't
read, and users outside the org are not covered. The live clusters carry the
name on every managed resource, which is the population that matters.

## 3. The new name

Proposal: `managedresource.krateo.io/finalizer`.

- The API server's rule is `IsQualifiedName`: an optional DNS-1123 subdomain
  prefix of at most 253 characters, a `/`, and a name of at most 63
  characters of alphanumerics, `-`, `_` and `.` that starts and ends
  alphanumeric. `ValidateFinalizerName` applies it
  (`staging/src/k8s.io/apimachinery/pkg/api/validation/objectmeta.go:116-124`,
  kubernetes/kubernetes master). The proposal is 36 characters, prefix and
  name both valid.
- The warning comes from the custom-resource validator:
  `validateKubeFinalizerName` warns when the name has no `/`, and when it has
  a `.` the text is "prefer a domain-qualified finalizer name including a
  path (/)"
  (`staging/src/k8s.io/apiextensions-apiserver/pkg/registry/customresource/validator.go:86-101`,
  master). The old name has a `.` and no `/`, so it draws that warning on
  every write of every object that carries it. A name with a `/` draws none.
  The only exceptions are the three standard names (`:80-84`).
- Precedent in Krateo: `composition.krateo.io/finalizer` is the shape already
  in use by the composition runtime (the installer's notes on live objects).
- It must not collide with credential-use's family, `credential-use.`
  (`names.go:97`). It doesn't.

The name is an open question (section 7): the prefix could instead keep the
old domain, `finalizer.managedresource.krateo.io/<x>`.

I could not run the validation here (no go commands in phase 1). The
implementation's test table must assert `validation.IsQualifiedName` returns
no error for the final name (section 5), so the claim is checked by the
real function.

## 4. The migration and its hazards

### Facts the options depend on

1. **An old release removes only its own name** (`api.go:54-60`). Where an
   object carries only the new name, the old release's remove is a no-op,
   the pass ends, and the object stays in `Terminating` forever. An old
   release's `AddFinalizer` on a live object that carries only the new name
   re-adds the old one (`api.go:46`), but that repairs nothing: the object
   then carries both names, and the old release's remove strips the old one
   and leaves the new one. Measured with v1.8.2 against v1.36.0 on an API
   server 1.36.2: every deletion afterwards hangs, live objects included
   (see "Going back to an earlier release" in the usage guide).
2. **A finalizer can't be added to an object that is being deleted.**
   `ValidateNoNewFinalizers` (`objectmeta.go:126-134`, called on update when a
   deletion timestamp is set, `:340-342`). A swap is therefore possible only
   on live objects; the deletion path can only remove.
3. **Go modules skip versions.** A consumer can go from v1.25.0 to any later
   tag. Nothing orders the tags for them.
4. **A single `Update` swaps atomically.** Removing one name and adding
   another in one write leaves no moment with neither.
5. **Two writers with opposite rules livelock.** If one release adds the old
   name when it's missing and another removes it when the new one is
   present, each write triggers the other's pass. Only a release that treats
   "any accepted name present" as present avoids it.

### Option A: one step (release N)

N adds the new name, removes both, and accepts both. Does N also strip the
old name from objects that have it? Two variants:

- **A1, add new and keep old.** Objects carry both. The warning continues,
  because the old name is still on every object, so #46's goal isn't met
  until a later strip. Not considered further.
- **A2, swap.** On a live pass, one `Update` replaces old with new.

For A2:

- **(a) Rolling upgrade.** Old pods (N-1) and new pods (N) run at once. An
  N-1 pod's pass on a swapped object adds the old name back (fact 1), and an
  N pod strips it again: fact 5. It runs until the roll ends. With leader
  election it is bounded by the hand-over; without it, it is a write loop at
  watch-event rate on every object, fighting over `resourceVersion`.
- **(b) Rollback to N-1: strands objects.** Every object N swapped carries
  the new name only. N-1's removal is a no-op, so every deletion after the
  rollback hangs, silently (section 1). Live objects are not repaired: N-1
  adds the old name back beside the new one, and its remove strips only the
  old one (measured, section 1, fact 1). Every object N swapped is stuck at
  its deletion, and needs `kubectl patch`. Rollback is the case most likely
  to be needed in the first days of a release.
- **(c) Objects before the upgrade.** They carry the old name only. N swaps
  them on their next live pass. Objects that never reach `AddFinalizer`
  (paused, failing Connect or Observe) keep the old name; N still removes it
  on deletion. They are the reason the set can't shrink on the release date.
- **(d) Deleting during the upgrade.** Fine in N: removal strips both. An
  object deleting while an N-1 pod serves it, carrying only the new name
  (swapped by N a moment before), hangs under fact 1.
- **(e) Custom `WithFinalizer`.** Unaffected: the custom name isn't the
  runtime's.
- **(f) Credential-use.** An N pod's `OwnerFinalizers` holds both, so its
  view is right. The hazard is an N-1 pod, whose list is `{old}`: a holder
  swapped to the new name looks "not established" to it. That decides the Acquire failure mode (fail-closed for a "new"
  holder, `decide.go:11-13`) and, in its release check, a holder being
  deleted that carries only the new name is not a user (`decide.go:20-29`):
  the Secret may be released while that holder's deletion still needs
  Connect. This is the namespace-teardown wedge the issue's comment names.
  It exists under any rollback or mixed roll that writes the new name.

### Option B: two releases (N recognises, N+1 writes)

- **N**: accepts both names everywhere and removes both; still **adds the old
  one**. "Present" means any accepted name present, so N never re-adds the old
  name over the new one (fact 5). Nothing on any object changes versus today.
  Credential-use gets both names in `OwnerFinalizers`.
- **N+1**: adds the new name, and on a live pass swaps old for new in one
  write. Removes both, accepts both. The set still holds both.
- **N+2 or later**: the set shrinks to the new name, after a live list shows
  no object carries the old one (the issue's comment).

Against the same questions:

- **(a) Rolling upgrade.** N-1 to N is invisible: no write differs. N to N+1:
  both accept both and treat either as present, so neither re-adds the other's
  name. No loop. A consumer that goes from N-1 straight to N+1 and runs N-1
  and N+1 pods together re-creates the A2 loop for the length of that roll.
  This is the one hole; it exists only for a consumer that skips N, and the
  log entry tells them not to (section 6).
- **(b) Rollback.** N+1 to N: safe, N removes both and accepts both. N to
  N-1: safe, N never wrote the new name, so no object carries it. **N+1 to
  N-1 or older strands** every swapped object that is deleted afterwards, as
  A2 does; this is the one unsafe rollback and it skips over N. It is
  documented, and the runbook is a `kubectl patch` per stuck object (the log
  entry names the command). Both releases are needed to remove that hazard
  from the common case: rolling N+1 back to N.
- **(c) Objects before the upgrade.** Old name only. N leaves them. N+1 swaps
  them on a live pass, and removes either name on deletion. Stragglers that
  never reach `AddFinalizer` keep the old name; the live list before N+2 finds
  them.
- **(d) Deleting during the upgrade.** The deletion path only removes, and it
  strips both names, in N and N+1. Fact 2 means nothing tries to add. An
  object deleted while carrying the old name is removed by N or N+1 alike.
- **(e) Custom `WithFinalizer`.** Unaffected, as in A.
- **(f) Credential-use.** N and N+1 pass `{old, new}` as `OwnerFinalizers`, so
  a holder with either name is established, a deleting holder with either name
  is a user (`decide.go:14-29`), and the wedge can't happen between N and N+1
  or inside either roll. Only the N+1 to N-1 rollback exposes it.

### Which strands no object under rollback

Neither strands none for every rollback: any release that has never heard of
the new name, run after the new name was written, can't remove it. What the
options differ in is **which rollbacks are safe**:

| Rollback | A2 (one step) | B (two releases) |
|---|---|---|
| to the previous release | strands | safe (N+1 to N, N to N-1) |
| two releases back | strands | strands (N+1 to N-1) |

B is the only option where the usual rollback, one release, is safe, because
a release that recognises the new name exists before any release writes it.

### The `FinalizerName` constant

`reconciler.FinalizerName` is read by `incident-provider` (section 2) and
passed to `NewAPIFinalizer` by in-repo tests, so its value is part of the
contract. Changing the value changes every such consumer's behaviour without
a compile error, and it also changes what an explicit `NewAPIFinalizer(c,
FinalizerName)` user adds. **Recommendation: leave its value unchanged**, mark
it `Deprecated:` in N (staticcheck flags callers), and add:

- `reconciler.QualifiedFinalizerName` (the new name);
- `reconciler.FinalizerNames() []string` (every name the runtime accepts at
  this release), or `reconciler.IsRuntimeFinalizer(string) bool`, so
  `incident-provider`-style code can match without naming either.

Removing `FinalizerName` instead is a breaking change in a v1 module; that is
open question 3.

### The finalizer type

`resource.NamedFinalizer` returns one name, and credential-use takes the list
from it (`credentialuse.go:217-223`). Proposal: an optional interface,
`resource.MultiNamedFinalizer { FinalizerNames() []string }`, which the default
implements; credential-use uses it when present and falls back to
`FinalizerName()`. The default is a new constructor, kept separate from
`NewAPIFinalizer` so an explicit `NewAPIFinalizer(c, name)` keeps its
single-name meaning. A custom finalizer that doesn't implement the new
interface is a single-name finalizer, as today.

## 5. Tests the implementation needs

Each name, and the failure it catches:

1. **Name table.** `validation.IsQualifiedName(QualifiedFinalizerName)` has no
   errors, and a table that `validateKubeFinalizerName`'s rule (a `/`) holds.
   Catches a name the API server warns on or rejects.
2. **Remove strips each of old, new and both, keeps other finalizers.**
   Catches a hang on deletion, and a finalizer of another controller being
   dropped.
3. **Remove is a no-op for neither**, and that the pass doesn't loop.
   Catches the silent hang of fact 1 becoming a write loop.
4. **Add treats either name as present.** An object with only the new name
   gets no old name added by N. Catches the livelock of fact 5.
5. **Swap (N+1) is one `Update`** that leaves other finalizers and order
   intact, and doesn't run on a deleting object. Catches a window with
   neither name, and a 422 from fact 2.
6. **Mixed-fleet test, two reconcilers on one fake server.** One with the N
   rules, one with N+1, over many objects and orderings, asserting no
   write loop (bounded writes) and no object with neither name. With a
   third, N-1 rule set, asserting the documented loop is the only one.
7. **Deletion in every state:** old only, new only, both, plus other
   finalizers, with the Orphan policy and without. Catches a state that
   strands under N or N+1.
8. **Credential-use set test:** `OwnerFinalizers` holds both names for the
   default; a holder with only the new name is established and is a user
   when being deleted. Catches the issue's wedge. An envtest with a real
   namespace teardown is the ground truth (stress, drain).
9. **Custom `WithFinalizer` test:** a `NamedFinalizer` with its own name keeps
   one owner and none of the migration runs. Catches the rename leaking into
   custom finalizers.
10. **`FinalizerName` constant test:** value unchanged, and
    `FinalizerNames()` contains it. Catches the silent change for
    `incident-provider`.
11. **Credential-use `IsEstablished` and `IsUser` with a two-name list**
    (extend the existing tables). Catches a regression where only the first
    entry is read; `shared.go:1325` already compares the list as a set.
12. **Set-shrink test (N+2).** After the shrink, an object with only the old
    name is not removed by the runtime. Documents the live-list precondition.
13. **Envtest warning check:** a write of a managed object that carries only
    the new name returns no warning, through a warning handler on the client.
    Catches a name that still warns. Envtest assets as CI, `-race`, whole
    package.

## 6. Release shape (proposed numbers)

The latest tag is v1.25.0, and v1.26.0 is being prepared by another builder.

| Release | Change | Class |
|---|---|---|
| **v1.27.0** | Recognise both names (remove, established, `OwnerFinalizers`), still add the old name. Add `QualifiedFinalizerName`, `FinalizerNames`, deprecate `FinalizerName`, the `MultiNamedFinalizer` interface. No write differs. | minor |
| **v1.28.0** | Add the new name and swap on live passes. Strips both on deletion. The set still holds both. | minor |
| **v1.29.0 or later** | The set shrinks to the new name, after the live list is clean. Optional. | minor |

The numbers are proposals; if v1.26.0 isn't tagged first, they shift by one.
Between v1.27.0 and v1.28.0 the gap should be long enough that every
consumer's rollout has taken v1.27.0, since a consumer that goes from v1.25.0
to v1.28.0 loses the safe-rollback property (section 4, B (a), (b)).

`docs/log.md` must tell consumers, per release:

- **v1.27.0:** nothing changes on objects; take it **before** v1.28.0; the
  deprecation of `FinalizerName`; `incident-provider`-style code that matches
  the constant should move to `FinalizerNames()` or the helper now.
- **v1.28.0:** the finalizer changes on live objects (the object's
  `metadata.finalizers`, one write per object, no event); the API server's
  warning stops for them; **do not skip v1.27.0**; **do not roll back past
  v1.27.0**: an older release can't remove the new name, and a deletion then
  hangs, with the `kubectl patch` that clears it; run the live list before
  the shrink (`kubectl get <kind> -A -o json` filtered on the old name).
- **Channels touched:** the object's finalizers; the API server's warning
  header; the `NamespaceFinalizersRemaining` text in a stuck namespace's
  status (it names the finalizer; a runbook that greps it needs both names).

`docs/configuration.md:90`, `docs/api.md:31` and `docs/overview.md:46` change
with the release that writes the new name (v1.28.0). `docs/api.md` marks the
new symbols "since v1.27.0".

## 7. Open questions for the maintainer

1. **One step or two releases?** Options: A2 (one step, a swap in a single
   release), B (two releases). *Recommendation: B.* It is the only option
   where the usual rollback (one release back) strands nothing, and it
   removes the livelock inside a roll. Its cost is a second release and a
   documented gap. **Decided 2026-12-01: B, two releases.**
2. **The name.** Options: `managedresource.krateo.io/finalizer`;
   `finalizer.managedresource.krateo.io/<x>` (keeps the old domain, so a grep
   for the old string still finds it); some other domain. *Recommendation:
   `managedresource.krateo.io/finalizer`*, the same shape as
   `composition.krateo.io/finalizer`. **Decided 2026-12-01:
   `managedresource.krateo.io/finalizer`.**
3. **The constant.** Options: keep `FinalizerName` at the old value and
   deprecate it; change its value; remove it (breaking). *Recommendation:
   keep and deprecate*, since a changed value changes `incident-provider` and
   every explicit `NewAPIFinalizer(c, FinalizerName)` user without a compile
   error, and removal needs a major version. **Decided 2026-12-01: keep
   `FinalizerName` at its value and deprecate it; add `QualifiedFinalizerName`
   and `FinalizerNames()`.**
4. **Gap between the two releases, and the shrink.** Options: a fixed time
   (for example one week); until the installer's pins show every provider on
   v1.27.0 or later; no shrink at all (accept both names forever, which
   leaves a two-name set but no manual work). *Recommendation: gate v1.28.0
   on the pins, and make the shrink optional*: the shrink's only gain is a
   shorter list, and its risk is the stragglers (section 4, (c)).
   **Decided 2026-12-01: gate v1.28.0 on the installer's pins showing every
   consumer on v1.27.0 or later; the shrink is optional and comes later.**
   **Changed 2026-12-02:** v1.28.0 is tagged without waiting for every
   consumer's pin. The installer enforces the rule per consumer instead: it
   pins a consumer's v1.28.0-based release only after that consumer's
   v1.27.0-based release is pinned, rolled and live. The library tag changes
   nothing on a cluster; the risk arrives when a consumer adopts it.
5. **Who does `incident-provider`.** It reads the constant (section 2) and
   needs the helper before v1.28.0. *Recommendation:* a note to its owner
   with the release plan; the change goes to its own session, not here.
   **Default taken 2026-12-01: a note goes to its session when v1.27.0 is
   tagged.**
6. **An escape hatch.** Option: a documented `kubectl patch` only; or a small
   `hack/` script that lists objects holding the new name only under a
   pre-v1.27.0 release and strips it. *Recommendation:* the patch in the log;
   write the script only if the rollback is needed. **Default taken
   2026-12-01: the patch in the log, no script.**
