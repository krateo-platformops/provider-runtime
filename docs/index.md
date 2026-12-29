---
type: Library
title: provider-runtime — index
description: The map of the provider-runtime documentation bundle, the Go library every Krateo provider controller is built on.
resource: github.com/krateo-platformops/provider-runtime
tags: [library, controller-runtime, managed-resource, reconciler]
timestamp: 2026-12-29T00:00:00Z
---

# provider-runtime

provider-runtime is the Go library Krateo providers are built on: a
managed-resource reconciliation runtime layered over
`sigs.k8s.io/controller-runtime`. It supplies the generic reconcile loop
(Observe → Create/Update/Delete against an external system), the shared
condition/annotation vocabulary (`Ready`/`Synced`, `krateo.io/external-name`,
`krateo.io/management-policy`, …), logging in the OTel log model, OTLP metrics,
and rate-limiting / workqueue utilities. Consumers implement an
`ExternalClient` for their external system; the library drives everything else.
It is consumed as a plain Go module — no image, no chart, no CRDs shipped.

- [overview](./overview.md) — package design and the managed-resource reconcile flow
- [usage](./usage.md) — `go get` + the minimal code to build a provider
- [configuration](./configuration.md) — build tags, environment, and the option surface the library reads
- [api](./api.md) — the exported Go API surface, package by package
- [examples](./examples.md) — index of runnable examples
- [release](./release.md) — how a version ships (git tag, Go module proxy)
- [log](./log.md) — curated history
- [design: scale to zero](./design-scale-to-zero.md) — a helper owners call to run a per-Kind controller Deployment at 0 replicas while its Kind is empty (implemented, shipped since v1.11.0; the held options are new in v1.22.0)
- [design: rate-limit governor](./design-rate-limit-governor.md) — automatic slow-down under server-side rate limits and controller CPU saturation (implemented, off by default; CPU threshold provisional; memory input experimental)
- [design: saturation cost model](./design-saturation-cost-model.md) — sizing local capacity from what reconciles cost against the container's CPU and memory limits, to replace the halve-and-recover step (not pursued: stopped on 2026-11-13 after its review; the step was fixed instead)
- [design: capacity model](./design-capacity-model.md) — local capacity sized from the container's measured CPU use at CPU limits of 500m and above, with the CPU pressure step as a veto, and a guaranteed share of the capacity per controller (built and measured: a trade of throughput for latency; the model is off by default)
- [design: downstream lowering](./design-downstream-lowering.md) — a per-key cap that can only lower concurrency for an endpoint whose latency rises with no rate-limit signal (design of record, not built, parked until a consumer shows the problem; refs #50)
- [design: tracing](./design-tracing.md) — a reconcile root span with connect/observe/create/update/delete children, the `krateo.io/traceparent` parent-or-link rule, and W3C propagation on outbound HTTP, from `telemetry.Setup` (built in v1.14.0; D8, every reconcile its own trace, in v1.14.1)
- [design: credential-use finalizer](./design-credential-use-finalizer.md) — holding the Secrets, and the objects that lead to them, that a managed resource reads, so a namespace deletion can't wedge on credentials deleted first; the protocol, Disown, PerName, RBAC and the build's findings (built, v1.22.0; direct refs only, chains are refused; parked since 2026-11-29)
- [plan: credential-use implementation](./plan-credential-use-implementation.md) — the eleven stacked PRs that built it, the tests each lands, and the ambiguities resolved on the way
- [usage: credential use](./usage.md#credential-use) — adopting it, the grants, uninstalling, the limits and the telemetry
- [design: status write conflicts](./design-status-write-conflict.md) — options for a handler that writes the managed object mid-reconcile, making the runtime's status write conflict (#80; option 1 built in v1.16.0: the contract is documented and the conflict names its cause)
- [design: qualified finalizer](./design-qualified-finalizer.md) — renaming the managed-resource finalizer to a domain-qualified name, and the one-step against two-release migration under rollback, a rolling upgrade and credential-use (#46; decided 2026-12-01: two releases; v1.27.0 recognises both names, v1.28.0 writes the new one)
- [spec: credential-use model reduction](./credential-use-model-reduction.md) — the reductions in the model checker that tests credential-use, for maintainers (archived reviews of its §12: [first](./credential-use-model-reduction-review-12.md), [second](./credential-use-model-reduction-review-12b.md), [third](./credential-use-model-reduction-review-12c.md))
- [plan: saturation cost model](./plan-saturation-cost-model-implementation.md) — archive: the plan of the stopped cost model
- [ready-reasons.json](./ready-reasons.json) — the Ready reasons as data
