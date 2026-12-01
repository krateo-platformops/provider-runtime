// Package meta contains functions for dealing with Kubernetes object metadata.
package meta

import (
	"time"

	"github.com/krateo-platformops/plumbing/managementpolicy"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MarkerTimeLayout is the layout the external-create markers are written
// with. RFC3339Nano keeps sub-second precision, so markers set within the
// same second are ordered by their times rather than tied (#88). Parsing
// accepts values with or without a fractional second, so markers written
// with second precision by earlier releases still read back: a truncated
// value can only be earlier than the event it records, never later.
//
// The markers are always written in UTC (formatMarker). Compare them as
// parsed times, never as strings: RFC3339Nano drops trailing zeros, so
// "10:00:00Z" sorts after "10:00:00.1Z" although it is earlier, and a marker
// written with a zone offset by an earlier release, or by another writer of
// the same annotation names, sorts by its local clock.
const MarkerTimeLayout = time.RFC3339Nano

// formatMarker renders t for an external-create marker: in UTC, so that every
// marker carries the same offset whatever the process's time zone.
func formatMarker(t time.Time) string {
	return t.UTC().Format(MarkerTimeLayout)
}

const (
	// AnnotationKeyExternalName is the key in the annotations map of a
	// resource for the name of the resource as it appears on provider's
	// systems.
	AnnotationKeyExternalName = "krateo.io/external-name"

	// AnnotationKeyExternalCreatePending is the key in the annotations map
	// of a resource that indicates the last time creation of the external
	// resource was pending (i.e. about to happen). Its value must be an
	// RFC3339 timestamp; see MarkerTimeLayout.
	AnnotationKeyExternalCreatePending = "krateo.io/external-create-pending"

	// AnnotationKeyExternalCreateSucceeded is the key in the annotations
	// map of a resource that represents the last time the external resource
	// was created successfully. Its value must be an RFC3339 timestamp (see
	// MarkerTimeLayout), which can be used to determine how long ago a resource was created.
	// This is useful for eventually consistent APIs that may take some time
	// before the API called by Observe will report that a recently created
	// external resource exists.
	AnnotationKeyExternalCreateSucceeded = "krateo.io/external-create-succeeded"

	// AnnotationKeyExternalCreateFailed is the key in the annotations map
	// of a resource that indicates the last time creation of the external
	// resource failed. Its value must be an RFC3339 timestamp; see
	// MarkerTimeLayout.
	AnnotationKeyExternalCreateFailed = "krateo.io/external-create-failed"

	// AnnotationKeyReconciliationPaused is the key in the annotations map
	// of a resource that indicates that further reconciliations on the
	// resource are paused. All create/update/delete/generic events on
	// the resource will be filtered and thus no further reconcile requests
	// will be queued for the resource.
	AnnotationKeyReconciliationPaused = "krateo.io/paused"

	// AnnotationKeyConnectorVerbose is the key in the annotations map
	// of a resource that indicates that the external client has verbose info enabled.
	AnnotationKeyConnectorVerbose = "krateo.io/connector-verbose"

	// AnnotationKeyManagementPolicy is the key in the annotations map
	// of a resource to instruct the provider to manage resources in a fine-grained way.
	// default: The provider can fully manage the resource.
	//          This is the default policy.
	// observe-create-update: The provider can observe, create, or update the
	//                        resource, but can not delete it.
	// observe-delete: The provider can observe or delete the resource, but
	//                 can not create and update it.
	// observe: The provider can only observe the resource.
	//          This maps to the read-only scenario where the resource is fully controlled by third party application.
	// Since unstructured-runtime#110 (D1) the value may also be a
	// comma-separated SET of verbs, e.g. "observe,create"; observe is always
	// implied (D3), and a value that does not parse acts on nothing (D2). The
	// four names above are aliases for their sets. The definition is
	// plumbing's managementpolicy, which unstructured-runtime reads too.
	AnnotationKeyManagementPolicy = managementpolicy.AnnotationKey

	// AnnotationKeyDeletionPolicy is the key in the annotations map
	// of a resource that determines what should happen to the underlying external
	// resource when a managed resource is deleted: "delete" (or unset) deletes
	// it when the management policy allows delete, "orphan" keeps it whatever
	// the management policy says (D5), and any other value keeps it too.
	AnnotationKeyDeletionPolicy = managementpolicy.DeletionAnnotationKey

	// AnnotationKeyTraceparentContinued is the key in the annotations map of a
	// managed resource under which provider-runtime records the krateo.io/traceparent
	// value it has continued, so a new value is the parent of one reconcile and
	// linked from the rest (docs/design-tracing.md §6.2). Only provider-runtime
	// writes it; never copy it onto another object.
	AnnotationKeyTraceparentContinued = "krateo.io/traceparent-continued"
)

const (
	// ManagementPolicyDefault means the provider can fully manage the resource.
	ManagementPolicyDefault = "default"
	// ManagementPolicyObserveCreateUpdate means the provider can observe, create,
	// or update the resource, but can not delete it.
	ManagementPolicyObserveCreateUpdate = "observe-create-update"
	// ManagementPolicyObserveDelete means the provider can observe or delete
	// the resource, but can not create and update it.
	ManagementPolicyObserveDelete = "observe-delete"
	// ManagementPolicyObserve means the provider can only observe the resource.
	ManagementPolicyObserve = "observe"

	// DeletionPolicyOrphan means the external resource will orphaned when its managed
	// resource is deleted.
	DeletionPolicyOrphan = managementpolicy.DeletionOrphan

	// DeletionPolicyDelete means both the  external resource will be deleted when its
	// managed resource is deleted.
	DeletionPolicyDelete = managementpolicy.DeletionDelete

	// ActionCreate means to create an Object
	ActionCreate = "create"
	// ActionUpdate means to update an Object
	ActionUpdate = "update"
	// ActionDelete means to delete an Object
	ActionDelete = "delete"
)

// AddFinalizer to the supplied Kubernetes object's metadata.
func AddFinalizer(o metav1.Object, finalizer string) {
	f := o.GetFinalizers()
	for _, e := range f {
		if e == finalizer {
			return
		}
	}
	o.SetFinalizers(append(f, finalizer))
}

// RemoveFinalizer from the supplied Kubernetes object's metadata.
func RemoveFinalizer(o metav1.Object, finalizer string) {
	f := o.GetFinalizers()
	for i, e := range f {
		if e == finalizer {
			f = append(f[:i], f[i+1:]...)
		}
	}
	o.SetFinalizers(f)
}

// FinalizerExists checks whether given finalizer is already set.
func FinalizerExists(o metav1.Object, finalizer string) bool {
	f := o.GetFinalizers()
	for _, e := range f {
		if e == finalizer {
			return true
		}
	}
	return false
}

// AddLabels to the supplied object.
func AddLabels(o metav1.Object, labels map[string]string) {
	l := o.GetLabels()
	if l == nil {
		o.SetLabels(labels)
		return
	}
	for k, v := range labels {
		l[k] = v
	}
	o.SetLabels(l)
}

// RemoveLabels with the supplied keys from the supplied object.
func RemoveLabels(o metav1.Object, labels ...string) {
	l := o.GetLabels()
	if l == nil {
		return
	}
	for _, k := range labels {
		delete(l, k)
	}
	o.SetLabels(l)
}

// AddAnnotations to the supplied object.
func AddAnnotations(o metav1.Object, annotations map[string]string) {
	a := o.GetAnnotations()
	if a == nil {
		o.SetAnnotations(annotations)
		return
	}
	for k, v := range annotations {
		a[k] = v
	}
	o.SetAnnotations(a)
}

// RemoveAnnotations with the supplied keys from the supplied object.
func RemoveAnnotations(o metav1.Object, annotations ...string) {
	a := o.GetAnnotations()
	if a == nil {
		return
	}
	for _, k := range annotations {
		delete(a, k)
	}
	o.SetAnnotations(a)
}

// WasDeleted returns true if the supplied object was deleted from the API server.
func WasDeleted(o metav1.Object) bool {
	return !o.GetDeletionTimestamp().IsZero()
}

// WasCreated returns true if the supplied object was created in the API server.
func WasCreated(o metav1.Object) bool {
	// This looks a little different from WasDeleted because DeletionTimestamp
	// returns a reference while CreationTimestamp returns a value.
	t := o.GetCreationTimestamp()
	return !t.IsZero()
}

// GetExternalName returns the external name annotation value on the resource.
func GetExternalName(o metav1.Object) string {
	return o.GetAnnotations()[AnnotationKeyExternalName]
}

// SetExternalName sets the external name annotation of the resource.
func SetExternalName(o metav1.Object, name string) {
	AddAnnotations(o, map[string]string{AnnotationKeyExternalName: name})
}

// GetExternalCreatePending returns the time at which the external resource
// was most recently pending creation.
func GetExternalCreatePending(o metav1.Object) time.Time {
	a := o.GetAnnotations()[AnnotationKeyExternalCreatePending]
	t, err := time.Parse(MarkerTimeLayout, a)
	if err != nil {
		return time.Time{}
	}
	return t
}

// SetExternalCreatePending sets the time at which the external resource was
// most recently pending creation to the supplied time.
func SetExternalCreatePending(o metav1.Object, t time.Time) {
	AddAnnotations(o, map[string]string{AnnotationKeyExternalCreatePending: formatMarker(t)})
}

// GetExternalCreateSucceeded returns the time at which the external resource
// was most recently created.
func GetExternalCreateSucceeded(o metav1.Object) time.Time {
	a := o.GetAnnotations()[AnnotationKeyExternalCreateSucceeded]
	t, err := time.Parse(MarkerTimeLayout, a)
	if err != nil {
		return time.Time{}
	}
	return t
}

// SetExternalCreateSucceeded sets the time at which the external resource was
// most recently created to the supplied time.
func SetExternalCreateSucceeded(o metav1.Object, t time.Time) {
	AddAnnotations(o, map[string]string{AnnotationKeyExternalCreateSucceeded: formatMarker(t)})
}

// GetExternalCreateFailed returns the time at which the external resource
// recently failed to create.
func GetExternalCreateFailed(o metav1.Object) time.Time {
	a := o.GetAnnotations()[AnnotationKeyExternalCreateFailed]
	t, err := time.Parse(MarkerTimeLayout, a)
	if err != nil {
		return time.Time{}
	}
	return t
}

// SetExternalCreateFailed sets the time at which the external resource most
// recently failed to create.
func SetExternalCreateFailed(o metav1.Object, t time.Time) {
	AddAnnotations(o, map[string]string{AnnotationKeyExternalCreateFailed: formatMarker(t)})
}

// ExternalCreateIncomplete returns true if creation of the external resource
// appears to be incomplete. We deem creation to be incomplete if the 'external
// create pending' annotation is the newest of all tracking annotations that are
// set (i.e. pending, succeeded, and failed).
func ExternalCreateIncomplete(o metav1.Object) bool {
	pending := GetExternalCreatePending(o)
	succeeded := GetExternalCreateSucceeded(o)
	failed := GetExternalCreateFailed(o)

	// If creation never started it can't be incomplete.
	if pending.IsZero() {
		return false
	}

	latest := succeeded
	if failed.After(succeeded) {
		latest = failed
	}

	return pending.After(latest)
}

// ExternalCreateSucceededDuring returns true if creation of the external
// resource that corresponds to the supplied managed resource succeeded within
// the supplied duration.
func ExternalCreateSucceededDuring(o metav1.Object, d time.Duration) bool {
	t := GetExternalCreateSucceeded(o)
	if t.IsZero() {
		return false
	}
	return time.Since(t) < d
}

// ExternalCreatePendingDuring returns true if a create attempt was STARTED (the pending marker was
// set) within the supplied duration.
//
// It exists to confirm-the-negative during incomplete-create recovery. An external Create that
// actually landed may not yet be visible in an eventually-consistent API, so a still-recent pending
// marker means "wait and re-observe" rather than "the create never happened, recreate it" — which
// would duplicate the external resource. Once the duration has fully elapsed and the resource is
// still not observable, the create genuinely did not land and retrying is safe.
func ExternalCreatePendingDuring(o metav1.Object, d time.Duration) bool {
	t := GetExternalCreatePending(o)
	if t.IsZero() {
		return false
	}
	return time.Since(t) < d
}

// IsPaused returns true if the object has the AnnotationKeyReconciliationPaused
// annotation set to `true`.
func IsPaused(o metav1.Object) bool {
	return o.GetAnnotations()[AnnotationKeyReconciliationPaused] == "true"
}

// IsVerbose returns true if the object has the AnnotationKeyConnectorVerbose
// annotation set to `true`.
func IsVerbose(o metav1.Object) bool {
	return o.GetAnnotations()[AnnotationKeyConnectorVerbose] == "true"
}

// ManagementDecision is what the reconciler may do to o's external resource,
// read from its krateo.io/management-policy and krateo.io/deletion-policy
// annotations by plumbing's managementpolicy package, the one definition
// provider-runtime and unstructured-runtime share (unstructured-runtime#110,
// D9). The reconciler consults it; nothing in this runtime parses either
// annotation itself.
//
// It reads no declared verbs (D8): nil means "no verb information", so the
// policy alone decides, as before.
func ManagementDecision(o metav1.Object) managementpolicy.Decision {
	return managementpolicy.For(o.GetAnnotations(), nil)
}

// IsActionAllowed determines if action is allowed to be performed on Object.
//
// Deprecated: the reconciler doesn't use it, and its answer for delete
// differs from what the reconciler does: it ignores
// krateo.io/deletion-policy, so under the default policy it allows a delete
// that orphan forbids. Use ManagementDecision, which is what the reconciler
// consults. It reads the policy through managementpolicy, so a verb set such
// as "observe,create" is understood; for the four presets, an unset
// annotation and a value that does not parse, its answers are the ones it
// always gave, and for delete it still ignores the deletion policy.
//
// The exact equivalent is
// ManagementDecision(o).Policy.Allows(managementpolicy.Verb(action)): the
// management policy alone. ManagementDecision(o).May(v) is not equivalent for
// delete: it also applies krateo.io/deletion-policy (orphan, or a value that is
// neither delete nor orphan, keeps the resource), which makes it ShouldDelete's
// answer. A caller that pairs IsActionAllowed(o, delete) with ShouldDelete, to
// tell its own teardown apart from deleting the external resource, must
// replace the first with Policy.Allows(managementpolicy.Delete), not May.
func IsActionAllowed(o metav1.Object, action string) bool {
	return ManagementDecision(o).Policy.Allows(managementpolicy.Verb(action))
}

// ShouldDelete reports whether the external resource is deleted with o: the
// policy allows delete, and the deletion policy keeps nothing.
// krateo.io/deletion-policy: orphan always wins (D5), and a deletion policy
// that is neither delete nor orphan keeps the resource too.
//
// Deprecated: use ManagementDecision(o).May(managementpolicy.Delete).
func ShouldDelete(o metav1.Object) bool {
	return ManagementDecision(o).May(managementpolicy.Delete)
}

// ShouldOnlyObserve returns true if the policy allows observe and nothing
// else: the "observe" preset, the set "observe", or a value that does not
// parse (D2: an invalid policy acts on nothing).
//
// Deprecated: use the three Policy checks negated: p := ManagementDecision(o).Policy;
// !p.Allows(managementpolicy.Create) && !p.Allows(managementpolicy.Update) &&
// !p.Allows(managementpolicy.Delete).
func ShouldOnlyObserve(o metav1.Object) bool {
	p := ManagementDecision(o).Policy
	return !p.Allows(managementpolicy.Create) && !p.Allows(managementpolicy.Update) && !p.Allows(managementpolicy.Delete)
}

// ShouldCreate returns true if the Create action is allowed.
//
// Deprecated: use ManagementDecision(o).May(managementpolicy.Create).
func ShouldCreate(o metav1.Object) bool {
	return ManagementDecision(o).May(managementpolicy.Create)
}

// ShouldUpdate returns true if the Update action is allowed.
//
// Deprecated: use ManagementDecision(o).May(managementpolicy.Update).
func ShouldUpdate(o metav1.Object) bool {
	return ManagementDecision(o).May(managementpolicy.Update)
}

// The W3C trace context of the reconcile that created or last changed an
// object, so the controller that reconciles it continues the distributed trace
// (docs/design-tracing.md §6). The same keys as unstructured-runtime's.
const (
	// AnnotationKeyTraceparent carries the W3C traceparent.
	AnnotationKeyTraceparent = "krateo.io/traceparent"

	// AnnotationKeyTracestate carries the W3C tracestate alongside
	// AnnotationKeyTraceparent.
	AnnotationKeyTracestate = "krateo.io/tracestate"
)
