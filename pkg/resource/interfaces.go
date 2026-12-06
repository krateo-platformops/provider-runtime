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
// The reconciler sets it, on a pass whose external Observe succeeded, to the
// metadata.generation that pass read, so the Ready and Synced conditions of
// that pass describe that generation's spec. A deferral, a pause, a Connect
// or Observe error, or any pass that returns before Observe leaves it alone.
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
