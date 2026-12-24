package resource

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	"github.com/krateo-platformops/provider-runtime/internal/liveconflict"
	"github.com/krateo-platformops/provider-runtime/internal/objdecode"
)

// A ReaderAware writer of the API server can be given a reader for the live
// read that UpdateKeepingUnknownFields makes before every write: the manager's
// API reader (mgr.GetAPIReader()), which never goes through a cache. The
// Reconciler gives its own reader (WithAPIReader) to the finalizer and the
// critical-annotation updater it is given, in NewReconciler, after all options
// are applied, and only if the writer has none. It is the one way to give a
// reader to them.
type ReaderAware interface {
	// SetAPIReader sets the reader of the live read, unless the writer has
	// one already. It may only be called before the writer's first use. Without
	// a reader the writer's own client reads, which is live with a manager's
	// default client but starts an unstructured informer, and can be stale,
	// with Cache.Unstructured=true.
	SetAPIReader(r client.Reader)
}

// updateFaults are planted faults, for the tests of this package only: each
// switches off one guard, to show that a test fails without it. The zero value
// is the real function.
type updateFaults struct {
	noVersionCheck bool // do not compare the resourceVersion
	noLive         bool // a conflict that carries no object read
	noUIDCheck     bool // do not compare the UID
	withStatus     bool // leave the status in the difference
	keepAnswer     bool // do not put the API server's answer into the object
	readThroughW   bool // read through the writer's client, not the reader
}

// UpdateKeepingUnknownFields writes obj as client.Update does, except that
// fields the Go type of obj doesn't know survive in the stored object. A
// controller whose Go type is older than the CRD it runs against (after a
// rollback of the controller, with the newer CRD kept) decodes an object
// without those fields; client.Update would send it back without them, which
// either deletes them or is refused by the CRD (a required field, a transition
// rule), so that, for example, the removal of a finalizer never finishes.
//
// It makes two requests, a read and a write, and needs the verbs get and
// update on the kind, not patch. The get is new: a consumer that reads only
// through a cache gets by with list and watch otherwise, and without get its
// first write is refused (Forbidden, nothing written; there is no fallback to
// the typed Update, which would bring the silent loss back), so the role must
// allow get, list, watch and update. The extra read counts against the
// client's own rate limit (QPS and Burst) like any request:
//
//  1. An obj without a resourceVersion is written with a plain w.Update: no
//     read, no comparison, the same answer as before (the API server refuses
//     such an update of a custom resource). An obj that is itself
//     *unstructured.Unstructured loses nothing and gets the same plain Update.
//     So does any obj written through a client whose Scheme() is nil, such as
//     a test double (pkg/test.MockClient with no MockScheme): without a scheme
//     there is no conversion to make. A manager's client always has a scheme.
//  2. Otherwise it reads the stored object unstructured, by the GVK of obj in
//     w's scheme, through r (nil: through w). Give a reader that never goes
//     through a cache, such as mgr.GetAPIReader(): the read of an unstructured
//     object through a manager's default client is live, but through a client
//     built with Cache.Unstructured=true it starts an unstructured informer and
//     can be stale (a stale read is a conflict that requeues, never a wrong
//     write: see 3). An error of the read, NotFound included, is returned as
//     it is.
//  3. A stored UID that differs from obj's (both non-empty) is a conflict: the
//     object has been replaced, as the API server answers an Update today.
//     A stored resourceVersion that differs from obj's is a conflict too
//     (kerrors.IsConflict is true), so every caller's requeue is unchanged.
//     Nothing is written in either case.
//  4. The stored object is decoded into a new object of obj's Go type, as the
//     typed client decodes it. The JSON merge patch from that object to obj is
//     what the caller changed. Both sides went through the same Go type, so a
//     zero value, a field without omitempty, a Quantity, a metav1.Time or an
//     IntOrString in another spelling in the store gives no difference, and a
//     value that went back to its zero value with omitempty deletes the field.
//     The status, metadata.managedFields, metadata.resourceVersion,
//     metadata.generation, apiVersion and kind are not part of the difference:
//     the status has its own subresource and its own writer.
//  5. The patch is applied to the unstructured object, which is updated.
//     A list (finalizers, owner references, a slice of structs) the caller
//     changed is replaced as a whole: unknown fields inside the items of such a
//     list are lost, the one case of loss that remains. A list the caller left
//     as it was is not in the difference and is kept with everything it holds.
//  6. The answer replaces obj completely, as after client.Update: the typed
//     client zeroes its target before it decodes (controller-runtime
//     pkg/client/apiutil/apimachinery.go, targetZeroingDecoder), so what the
//     answer lacks is gone from obj, an in-memory status included. With an
//     empty difference nothing is written (a no-op Update leaves the
//     resourceVersion alone): the stored object just read, whose version was
//     just compared, replaces obj, which is what a no-op Update answers.
//     A mutating webhook doesn't see such a write.
//
// On any error obj is left as it was. A conflict that this function finds
// itself (a stale resourceVersion, another UID) is a *k8s.io/apimachinery/pkg/api/errors.StatusError
// of reason Conflict, as the API server answers, wrapped in an error of the
// library's that also carries the object it read: test it with
// k8s.io/apimachinery/pkg/api/errors.IsConflict or errors.As, not with a type
// assertion or %T.
func UpdateKeepingUnknownFields(ctx context.Context, w client.Client, r client.Reader, obj client.Object) error {
	return updateKeeping(ctx, w, r, obj, updateFaults{}, false)
}

// UpdateStatusKeepingUnknownFields is UpdateKeepingUnknownFields for the status
// subresource, the other half: the difference holds only the status, and it is
// written with Status().Update. Status fields the Go type of obj doesn't know
// survive, and a conditions list the caller changed is replaced as a whole.
// Everything else is as there: the same two requests (read, then write, which
// needs get on the kind and update on its status), the same conflicts (a
// stale UID or resourceVersion is a kerrors conflict, as the API server
// answers a status write), the same plain Status().Update for an object
// without a resourceVersion, for an unstructured one and for a client without
// a scheme, and the same empty difference: nothing is written, and obj holds
// the stored object just read. Spec and metadata changes in obj are not
// written, as a status write never wrote them, and obj holds the stored ones
// afterwards, as after Status().Update.
// A conflict it finds itself is returned as described there: test it with
// IsConflict or errors.As.
func UpdateStatusKeepingUnknownFields(ctx context.Context, w client.Client, r client.Reader, obj client.Object) error {
	return updateKeeping(ctx, w, r, obj, updateFaults{}, true)
}

func updateKeeping(ctx context.Context, w client.Client, r client.Reader, obj client.Object, f updateFaults, statusHalf bool) error {
	write := func(o client.Object) error {
		if statusHalf {
			return w.Status().Update(ctx, o)
		}
		return w.Update(ctx, o)
	}
	if _, ok := obj.(*unstructured.Unstructured); ok || obj.GetResourceVersion() == "" || w.Scheme() == nil {
		return write(obj)
	}
	if r == nil || f.readThroughW {
		r = w
	}
	gvk, err := apiutil.GVKForObject(obj, w.Scheme())
	if err != nil {
		return err
	}
	stored := &unstructured.Unstructured{}
	stored.SetGroupVersionKind(gvk)
	if err := r.Get(ctx, client.ObjectKeyFromObject(obj), stored); err != nil {
		return err
	}
	if uid := obj.GetUID(); !f.noUIDCheck && uid != "" && stored.GetUID() != "" && stored.GetUID() != uid {
		return conflict(gvk, obj, f.live(stored), fmt.Errorf("the object was replaced by another of the same name: its UID was %s, now %s", uid, stored.GetUID()))
	}
	if rv := obj.GetResourceVersion(); !f.noVersionCheck && stored.GetResourceVersion() != rv {
		return conflict(gvk, obj, f.live(stored), fmt.Errorf("the object has been modified; please apply your changes to the latest version and try again (its resourceVersion was %s, now %s)", rv, stored.GetResourceVersion()))
	}

	nu, err := w.Scheme().New(gvk)
	if err != nil {
		return err
	}
	before, isObj := nu.(client.Object)
	if !isObj {
		return fmt.Errorf("%s is not a client.Object", gvk)
	}
	if err := objdecode.ReplaceWith(before, stored); err != nil {
		return err
	}
	patch, err := diff(before, obj, f.withStatus, statusHalf)
	if err != nil {
		return err
	}
	if len(patch) == 0 {
		return objdecode.ReplaceWith(obj, stored)
	}
	applyPatch(stored.Object, patch)
	if err := write(stored); err != nil {
		return err
	}
	if f.keepAnswer {
		return nil
	}
	return objdecode.ReplaceWith(obj, stored)
}

// live is what a conflict carries (a planted fault drops it).
func (f updateFaults) live(u *unstructured.Unstructured) *unstructured.Unstructured {
	if f.noLive {
		return nil
	}
	return u
}

// conflict is the error the API server gives a stale write, with the object
// that was read. The resource is named by its Kind: asking a REST mapper for its
// plural could send a discovery request, and fail or wait, in the middle of an
// error path.
func conflict(gvk schema.GroupVersionKind, obj client.Object, live *unstructured.Unstructured, err error) error {
	return liveconflict.New(gvk, obj.GetName(), live, err)
}

// diff is the JSON merge patch (RFC 7386) from before to after, as a map, with
// numbers kept exact (no float64: an int64 beyond 2^53 stays itself), and
// without the keys the library never writes through the main resource.
func diff(before, after client.Object, withStatus, statusOnly bool) (patchMap, error) {
	b, err := asMap(before, withStatus, statusOnly)
	if err != nil {
		return nil, err
	}
	a, err := asMap(after, withStatus, statusOnly)
	if err != nil {
		return nil, err
	}
	return mergePatch(b, a), nil
}

func asMap(o client.Object, withStatus, statusOnly bool) (map[string]any, error) {
	data, err := json.Marshal(o)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	m := map[string]any{}
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	if statusOnly {
		// the status half: only the status is compared
		return map[string]any{"status": m["status"]}, nil
	}
	delete(m, "apiVersion")
	delete(m, "kind")
	if !withStatus {
		delete(m, "status")
	}
	if md, ok := m["metadata"].(map[string]any); ok {
		delete(md, "managedFields")
		delete(md, "resourceVersion")
		delete(md, "generation")
	}
	return m, nil
}

// mergePatch is the merge patch that turns b into a: a key that a lacks is
// null, an object is compared by key, everything else (a list too) is replaced
// as a whole when it differs.
func mergePatch(b, a map[string]any) patchMap {
	p := patchMap{}
	for k := range b {
		if _, ok := a[k]; !ok {
			p[k] = deleted{}
		}
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok {
			p[k] = av
			continue
		}
		am, aIsMap := av.(map[string]any)
		bm, bIsMap := bv.(map[string]any)
		if aIsMap && bIsMap {
			if sub := mergePatch(bm, am); len(sub) > 0 {
				p[k] = sub
			}
			continue
		}
		if !reflect.DeepEqual(av, bv) {
			p[k] = av
		}
	}
	return p
}

// patchMap is a difference between two objects, key by key. A value of type
// patchMap is a difference to apply below that key; deleted is a key to remove;
// anything else is a new value, taken over unchanged: a null inside it (a map
// that preserves unknown fields, a RawExtension) means what it says there and
// is not a deletion.
type patchMap map[string]any

// deleted marks a key the difference removes.
type deleted struct{}

// applyPatch applies the difference p to dst, which is an unstructured
// object's content: numbers become int64 or float64, as unstructured holds them.
func applyPatch(dst map[string]any, p patchMap) {
	for k, v := range p {
		switch pv := v.(type) {
		case deleted:
			delete(dst, k)
		case patchMap:
			d, ok := dst[k].(map[string]any)
			if !ok {
				d = map[string]any{}
				dst[k] = d
			}
			applyPatch(d, pv)
		default:
			dst[k] = unstructuredValue(v)
		}
	}
}

func unstructuredValue(v any) any {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		f, _ := x.Float64()
		return f
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = unstructuredValue(e)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = unstructuredValue(e)
		}
		return out
	default:
		return v
	}
}
