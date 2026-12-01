package resource

import (
	"context"
	"slices"

	"github.com/krateo-platformops/provider-runtime/pkg/errors"
	"github.com/krateo-platformops/provider-runtime/pkg/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Error strings.
const (
	errUpdateObject = "cannot update object"
)

// An APIFinalizer adds and removes finalizers to and from a resource.
type APIFinalizer struct {
	client    client.Client
	finalizer string
}

// NewNopFinalizer returns a Finalizer that does nothing.
func NewNopFinalizer() Finalizer { return nopFinalizer{} }

type nopFinalizer struct{}

func (f nopFinalizer) AddFinalizer(ctx context.Context, obj Object) error {
	return nil
}
func (f nopFinalizer) RemoveFinalizer(ctx context.Context, obj Object) error {
	return nil
}

// NewAPIFinalizer returns a new APIFinalizer.
func NewAPIFinalizer(c client.Client, finalizer string) *APIFinalizer {
	return &APIFinalizer{client: c, finalizer: finalizer}
}

var _ NamedFinalizer = (*APIFinalizer)(nil)

// FinalizerName is the finalizer the APIFinalizer adds and removes.
func (a *APIFinalizer) FinalizerName() string { return a.finalizer }

// AddFinalizer to the supplied Managed resource.
func (a *APIFinalizer) AddFinalizer(ctx context.Context, obj Object) error {
	if meta.FinalizerExists(obj, a.finalizer) {
		return nil
	}
	meta.AddFinalizer(obj, a.finalizer)
	return errors.Wrap(a.client.Update(ctx, obj), errUpdateObject)
}

// RemoveFinalizer from the supplied Managed resource.
func (a *APIFinalizer) RemoveFinalizer(ctx context.Context, obj Object) error {
	if !meta.FinalizerExists(obj, a.finalizer) {
		return nil
	}
	meta.RemoveFinalizer(obj, a.finalizer)
	return errors.Wrap(IgnoreNotFound(a.client.Update(ctx, obj)), errUpdateObject)
}

// A MultiNameAPIFinalizer adds one finalizer name and accepts several. An
// object that carries any accepted name has the finalizer, so AddFinalizer
// writes nothing for it, and RemoveFinalizer removes every accepted name in
// one write. With a single accepted name it makes the same writes as an
// APIFinalizer.
type MultiNameAPIFinalizer struct {
	client client.Client
	add    string
	names  []string // add first, no duplicates
}

// NewMultiNameAPIFinalizer returns a MultiNameAPIFinalizer that adds add and
// accepts add and every name in accepted.
func NewMultiNameAPIFinalizer(c client.Client, add string, accepted ...string) *MultiNameAPIFinalizer {
	names := []string{add}
	for _, n := range accepted {
		if !slices.Contains(names, n) {
			names = append(names, n)
		}
	}
	return &MultiNameAPIFinalizer{client: c, add: add, names: names}
}

var _ MultiNamedFinalizer = (*MultiNameAPIFinalizer)(nil)

// FinalizerName is the finalizer AddFinalizer adds.
func (a *MultiNameAPIFinalizer) FinalizerName() string { return a.add }

// FinalizerNames is every name the finalizer accepts, the one it adds first.
func (a *MultiNameAPIFinalizer) FinalizerNames() []string { return slices.Clone(a.names) }

func (a *MultiNameAPIFinalizer) hasAny(obj Object) bool {
	return slices.ContainsFunc(a.names, func(n string) bool { return meta.FinalizerExists(obj, n) })
}

// AddFinalizer to the supplied Managed resource, unless it already carries
// an accepted name.
func (a *MultiNameAPIFinalizer) AddFinalizer(ctx context.Context, obj Object) error {
	if a.hasAny(obj) {
		return nil
	}
	meta.AddFinalizer(obj, a.add)
	return errors.Wrap(a.client.Update(ctx, obj), errUpdateObject)
}

// RemoveFinalizer from the supplied Managed resource: every accepted name, in
// one write.
func (a *MultiNameAPIFinalizer) RemoveFinalizer(ctx context.Context, obj Object) error {
	if !a.hasAny(obj) {
		return nil
	}
	for _, n := range a.names {
		meta.RemoveFinalizer(obj, n)
	}
	return errors.Wrap(IgnoreNotFound(a.client.Update(ctx, obj)), errUpdateObject)
}

// A FinalizerFns satisfy the Finalizer interface.
type FinalizerFns struct {
	AddFinalizerFn    func(ctx context.Context, obj Object) error
	RemoveFinalizerFn func(ctx context.Context, obj Object) error
}

// AddFinalizer to the supplied resource.
func (f FinalizerFns) AddFinalizer(ctx context.Context, obj Object) error {
	return f.AddFinalizerFn(ctx, obj)
}

// RemoveFinalizer from the supplied resource.
func (f FinalizerFns) RemoveFinalizer(ctx context.Context, obj Object) error {
	return f.RemoveFinalizerFn(ctx, obj)
}
