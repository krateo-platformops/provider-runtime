package resource

import (
	"context"

	prv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// An Object is a Kubernetes object.
type Object interface {
	metav1.Object
	runtime.Object
}

// A Managed is a Kubernetes object representing a concrete managed
// resource (e.g. a CloudSQL instance).
type Managed interface {
	Object
	Conditioned
}

// A ManagedList is a list of managed resources.
type ManagedList interface {
	client.ObjectList

	// GetItems returns the list of managed resources.
	GetItems() []Managed
}

// A Conditioned may have conditions set or retrieved. Conditions are typically
// indicate the status of both a resource and its reconciliation process.
type Conditioned interface {
	SetConditions(c ...prv1.Condition)
	GetCondition(prv1.ConditionType) prv1.Condition
}

// A GenerationObserver records in status.observedGeneration the
// metadata.generation its status was last observed at. It is opt-in and
// deliberately not part of Managed, so a kind that doesn't implement it
// compiles and behaves as before.
//
// The reconciler sets it, on a pass whose external Observe succeeded or
// returned an error wrapped with ReadyAssessed (v1.34.0: the provider set Ready
// itself), to the metadata.generation that pass read, so the Ready and Synced
// conditions of that pass describe that generation's spec. A deferral, a pause,
// a Connect error, an Observe error not wrapped with ReadyAssessed, or any pass
// that returns before Observe leaves it alone.
// So does a pass whose Ready is True while Observe reported the resource out of
// date (typically a pass that goes on to Update): a generation is never
// recorded beside a Ready=True that Observe reported as not matching it. A
// Ready that is not True, an up-to-date Observe, and UpdateWithheldByPolicy do
// record it.
//
// The field is the kind's own: it declares an int64 ObservedGeneration with
// the JSON tag "observedGeneration,omitempty" at the top
// level of its status, beside the inlined ConditionedStatus, and implements the
// two methods on the managed type over it. (ConditionedStatus doesn't carry it:
// a kind that already declares the field would shadow an embedded one.) A
// status that already has such a field, with the same meaning, just adds the
// two methods.
//
// The kind's CRD must carry status.observedGeneration: regenerate it. Without
// the field the API server prunes the value, which is harmless but means it
// never reads back.
type GenerationObserver interface {
	GetObservedGeneration() int64
	SetObservedGeneration(int64)
}

// An AnnotationsDigestObserver records in status.observedAnnotationsDigest the
// digest of the judged annotations (plumbing's conditions.JudgedAnnotations) its
// Ready condition was decided with, since v1.31.0. Annotation edits don't bump
// metadata.generation, so observedGeneration can't tell a reader that a Ready
// verdict postdates, say, a krateo.io/paused or krateo.io/management-policy
// edit; a reader compares this field with the digest of the live annotations,
// and a different one means the verdict is still to come. An absent field means
// the readers' rules from before.
//
// It is opt-in. It embeds GenerationObserver on purpose: a paused pass writes
// Ready=Unknown/ReconcilePaused together with observedGeneration, so a kind
// can't opt into one without the other.
//
// The reconciler stamps it in writeStatus, from the annotations of the object
// the pass read (plus the runtime's own annotation writes of that pass), never
// from a re-fetch:
//
//   - STAMP on every write of a pass that reached a verdict with the annotations
//     in view: Observe returned without error, or with an error wrapped with
//     ReadyAssessed (also when the pass then defers
//     before Create, Update or Delete: unlike observedGeneration, a spec change
//     doesn't hold the stamp back), a paused pass, or a pass that reported an
//     invalid management or deletion policy;
//   - CLEAR it (set it to "") when Ready changed in the pass without any
//     verdict, such as the NotObserved a Connect error or an Observe error not
//     wrapped with ReadyAssessed writes: the
//     stored stamp would describe a Ready that is gone;
//   - LEAVE it when Ready is byte-identical to the one the pass read and nothing
//     was judged (a governor deferral before Observe): the stored stamp still
//     describes exactly that Ready.
//
// For a kind that implements it, and only for it, the reconciler also writes two
// new Ready forms, on the Ready condition: a paused pass with a spec change
// pending (metadata.generation above GetObservedGeneration) writes
// Ready=Unknown/ReconcilePaused and records observedGeneration in the same
// write; a pass whose krateo.io/management-policy or krateo.io/deletion-policy
// doesn't parse writes Ready=False with the same reason as its Synced report
// (ManagementPolicyInvalid, DeletionPolicyInvalid). Before opting a kind in,
// make sure the readers of its Ready (the composition controller of every
// cluster it runs on) classify them: Ready=Unknown/ReconcilePaused as healthy,
// the two Ready=False reasons as failed.
//
// The field is the kind's own: it declares a string ObservedAnnotationsDigest
// with the JSON tag "observedAnnotationsDigest,omitempty" at the top level of
// its status, never in ConditionedStatus (see GenerationObserver), and the
// kind's CRD must carry status.observedAnnotationsDigest, or the API server
// prunes the stamp. A kind whose For predicate drops annotation-only updates
// ORs reconciler.JudgedAnnotationsChangedPredicate into it, so an edit of a
// judged annotation still gets re-judged.
type AnnotationsDigestObserver interface {
	GenerationObserver
	GetObservedAnnotationsDigest() string
	SetObservedAnnotationsDigest(string)
}

// A Finalizer manages the finalizers on the resource.
type Finalizer interface {
	AddFinalizer(ctx context.Context, obj Object) error
	RemoveFinalizer(ctx context.Context, obj Object) error
}

// A NamedFinalizer is a Finalizer that names the finalizer it adds and
// removes. The reconciler's credential-use wiring needs it: an object that
// carries the finalizer is established, and its credentials are held from
// then on (docs/design-credential-use-finalizer.md §7.5).
//
// Its contract: RemoveFinalizer writes the object's annotations together
// with the finalizer change, in one write, as APIFinalizer's Update does, so
// that the credential-use record the reconciler removes from the object in
// memory just before goes in the same write (§8). A RemoveFinalizer that
// writes only the finalizer list leaves the record behind; the record of an
// object without its finalizer is then ignored, so that is harmless (§6.1).
type NamedFinalizer interface {
	Finalizer
	// FinalizerName is the finalizer AddFinalizer adds.
	FinalizerName() string
}

// A MultiNamedFinalizer is a NamedFinalizer that accepts several names for
// the same finalizer, as during the migration of the runtime's own finalizer
// to a qualified name (docs/design-qualified-finalizer.md). It adds
// FinalizerName; it treats any of FinalizerNames as present, and removes all
// of them. The reconciler's credential-use wiring takes FinalizerNames as the
// owner finalizers of the kind, so a holder that carries any of them is
// established.
type MultiNamedFinalizer interface {
	NamedFinalizer
	// FinalizerNames is every name the finalizer accepts, FinalizerName
	// included.
	FinalizerNames() []string
}
