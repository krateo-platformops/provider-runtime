package resource

import (
	"context"
	"slices"
	"sync"

	"github.com/krateo-platformops/provider-runtime/pkg/errors"
	"github.com/krateo-platformops/provider-runtime/pkg/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Error strings.
const (
	errUpdateObject = "cannot update object"
)

// An APIFinalizer adds and removes finalizers to and from a resource.
//
// Its writes go through UpdateKeepingUnknownFields: the finalizer list changes
// and fields the Go type of the object doesn't know survive. The live read
// that takes goes through the client unless the Reconciler gave a reader that
// never goes through a cache (ReaderAware).
type APIFinalizer struct {
	client    client.Client
	mu        sync.RWMutex
	reader    client.Reader
	finalizer string
}

var _ ReaderAware = (*APIFinalizer)(nil)

// SetAPIReader implements ReaderAware: it sets the reader unless there is one.
func (a *APIFinalizer) SetAPIReader(r client.Reader) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.reader == nil {
		a.reader = r
	}
}

func (a *APIFinalizer) read() client.Reader {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.reader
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
	return errors.Wrap(UpdateKeepingUnknownFields(ctx, a.client, a.read(), obj), errUpdateObject)
}

// RemoveFinalizer from the supplied Managed resource.
func (a *APIFinalizer) RemoveFinalizer(ctx context.Context, obj Object) error {
	if !meta.FinalizerExists(obj, a.finalizer) {
		return nil
	}
	meta.RemoveFinalizer(obj, a.finalizer)
	return errors.Wrap(IgnoreNotFound(UpdateKeepingUnknownFields(ctx, a.client, a.read(), obj)), errUpdateObject)
}

// A MultiNameAPIFinalizer adds one finalizer name and accepts several. An
// object that carries any accepted name has the finalizer, so AddFinalizer
// writes nothing for it, and RemoveFinalizer removes every accepted name in
// one write. With a single accepted name it makes the same writes as an
// APIFinalizer.
//
// One made by NewMigratingAPIFinalizer also swaps: AddFinalizer, on an object
// that isn't being deleted and carries a legacy name, replaces the legacy name
// with the one it adds, in one write.
//
// Its writes go through UpdateKeepingUnknownFields, like APIFinalizer's.
type MultiNameAPIFinalizer struct {
	client client.Client
	mu     sync.RWMutex
	reader client.Reader
	add    string
	names  []string // add first, no duplicates
	legacy []string // swapped for add on a live object; a subset of names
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

// NewMigratingAPIFinalizer returns a MultiNameAPIFinalizer that adds add,
// accepts add and every legacy name, and swaps a legacy name for add on a
// live object (since v1.28.0). The swap is in place, in one Update, so the
// object's other finalizers keep their order, and an object that carries add
// already only loses its legacy names. A v1.27.0 runtime, which recognises
// add but still adds a legacy name, treats the swapped object as having the
// finalizer and writes nothing.
func NewMigratingAPIFinalizer(c client.Client, add string, legacy ...string) *MultiNameAPIFinalizer {
	a := NewMultiNameAPIFinalizer(c, add, legacy...)
	for _, n := range legacy {
		if n != add && !slices.Contains(a.legacy, n) {
			a.legacy = append(a.legacy, n)
		}
	}
	return a
}

var _ MultiNamedFinalizer = (*MultiNameAPIFinalizer)(nil)
var _ ReaderAware = (*MultiNameAPIFinalizer)(nil)

// SetAPIReader implements ReaderAware: it sets the reader unless there is one.
func (a *MultiNameAPIFinalizer) SetAPIReader(r client.Reader) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.reader == nil {
		a.reader = r
	}
}

func (a *MultiNameAPIFinalizer) read() client.Reader {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.reader
}

// FinalizerName is the finalizer AddFinalizer adds.
func (a *MultiNameAPIFinalizer) FinalizerName() string { return a.add }

// FinalizerNames is every name the finalizer accepts, the one it adds first.
func (a *MultiNameAPIFinalizer) FinalizerNames() []string { return slices.Clone(a.names) }

func (a *MultiNameAPIFinalizer) hasAny(obj Object) bool {
	return slices.ContainsFunc(a.names, func(n string) bool { return meta.FinalizerExists(obj, n) })
}

// AddFinalizer to the supplied Managed resource, unless it already carries
// an accepted name. A finalizer with legacy names swaps them for the name it
// adds on an object that carries one, and never touches an object that is
// being deleted: the API server refuses a finalizer added to one.
func (a *MultiNameAPIFinalizer) AddFinalizer(ctx context.Context, obj Object) error {
	if len(a.legacy) > 0 {
		if obj.GetDeletionTimestamp() != nil {
			return nil
		}
		if slices.ContainsFunc(a.legacy, func(n string) bool { return meta.FinalizerExists(obj, n) }) {
			return errors.Wrap(a.update(ctx, a.swap(obj)), errUpdateObject)
		}
	}
	if a.hasAny(obj) {
		return nil
	}
	meta.AddFinalizer(obj, a.add)
	return errors.Wrap(UpdateKeepingUnknownFields(ctx, a.client, a.read(), obj), errUpdateObject)
}

// update writes obj, which is the object as the pass has it, and takes only
// the new resourceVersion back from the server's answer. An Update overwrites
// its argument with the stored object, which would drop what the pass set in
// memory and hasn't written yet (the conditions Observe set, for one): a
// swap on an object that has existed for a while happens in the middle of a
// pass, and must leave the pass as it was but for one write: one extra
// metadata write per live object that still carries a legacy name, obj keeps
// its in-memory state, and only the resourceVersion is copied back. The
// resourceVersion has to move: the pass's next write, its status write, is
// guarded by it and would conflict at the old one. A first add on a new
// object keeps reloading the object, as it always did.
func (a *MultiNameAPIFinalizer) update(ctx context.Context, obj Object) error {
	cp, ok := obj.DeepCopyObject().(client.Object)
	if !ok {
		return UpdateKeepingUnknownFields(ctx, a.client, a.read(), obj)
	}
	if err := UpdateKeepingUnknownFields(ctx, a.client, a.read(), cp); err != nil {
		return err
	}
	obj.SetResourceVersion(cp.GetResourceVersion())
	return nil
}

// swap puts the name AddFinalizer adds where the first legacy name was, and
// drops the other legacy names; with the added name already there, it only
// drops the legacy ones. Every other finalizer keeps its place.
func (a *MultiNameAPIFinalizer) swap(obj Object) Object {
	have := obj.GetFinalizers()
	has := slices.Contains(have, a.add)
	out := make([]string, 0, len(have))
	for _, f := range have {
		if !slices.Contains(a.legacy, f) {
			out = append(out, f)
			continue
		}
		if !has {
			out = append(out, a.add)
			has = true
		}
	}
	obj.SetFinalizers(out)
	return obj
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
	return errors.Wrap(IgnoreNotFound(UpdateKeepingUnknownFields(ctx, a.client, a.read(), obj)), errUpdateObject)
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
