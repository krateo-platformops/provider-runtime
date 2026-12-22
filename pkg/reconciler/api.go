package reconciler

import (
	"context"
	"reflect"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/provider-runtime/pkg/errors"
	"github.com/krateo-platformops/provider-runtime/pkg/meta"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
)

// Error strings.
const (
	errCreateOrUpdateSecret      = "cannot create or update connection secret"
	errUpdateManaged             = "cannot update managed resource"
	errUpdateManagedStatus       = "cannot update managed resource status"
	errResolveReferences         = "cannot resolve references"
	errUpdateCriticalAnnotations = "cannot update critical annotations"
	errCopyObject                = "cannot copy the object read again into the supplied one"
	errObjectReplaced            = "the object was replaced by another of the same name while the critical annotations were written; nothing was written"
)

// criticalAnnotationKeys are the annotations the runtime itself owns on a
// managed resource, and the only ones RetryingCriticalAnnotationUpdater writes
// back. Writing back any other key would revert a value another writer set
// after the object was read, such as a fresh krateo.io/traceparent
// (docs/design-tracing.md §6.2, "The critical write").
var criticalAnnotationKeys = []string{
	meta.AnnotationKeyExternalName,
	meta.AnnotationKeyExternalCreatePending,
	meta.AnnotationKeyExternalCreateSucceeded,
	meta.AnnotationKeyExternalCreateFailed,
	meta.AnnotationKeyTraceparentContinued,
}

// A RetryingCriticalAnnotationUpdater is a CriticalAnnotationUpdater that
// retries annotation updates in the face of API server errors.
type RetryingCriticalAnnotationUpdater struct {
	client client.Client
}

// NewRetryingCriticalAnnotationUpdater returns a CriticalAnnotationUpdater that
// retries annotation updates in the face of API server errors.
func NewRetryingCriticalAnnotationUpdater(c client.Client) *RetryingCriticalAnnotationUpdater {
	return &RetryingCriticalAnnotationUpdater{client: c}
}

// UpdateCriticalAnnotations persists the runtime's own annotations of the
// supplied Object: krateo.io/external-name, krateo.io/external-create-pending,
// krateo.io/external-create-succeeded, krateo.io/external-create-failed and
// krateo.io/traceparent-continued, those of them it carries. It re-reads the
// object and writes those keys back onto what it read, retrying in the face of
// any API server error several times, in order to ensure annotations that
// contain critical state are persisted.
//
// Every other annotation is left as the API server has it, so a value another
// writer set after the object was read is never reverted. An annotation a
// provider set on the object in memory, other than the keys above, is not
// persisted here. Any pending changes to the supplied Object's spec, status,
// or other metadata are reset to their current state according to the API
// server.
//
// It never writes onto another object of the same name. If the object read
// again has a different UID from the one supplied (both non-empty), it writes
// nothing, leaves the supplied Object as it was, and returns an error; that
// error is not retried. An empty UID on either side is not compared.
func (u *RetryingCriticalAnnotationUpdater) UpdateCriticalAnnotations(ctx context.Context, o client.Object) error {
	// Captured once, before the loop, so a runtime key the caller didn't carry is
	// never written back from an earlier attempt's read.
	a := criticalAnnotations(o)
	uid := o.GetUID()
	err := retry.OnError(retry.DefaultRetry, resource.IsAPIError, func() error {
		nn := types.NamespacedName{Name: o.GetName(), Namespace: o.GetNamespace()}
		// Read into a copy, so an object that isn't the caller's never lands in o.
		fresh, ok := o.DeepCopyObject().(client.Object)
		if !ok {
			return errors.New(errCopyObject)
		}
		if err := u.client.Get(ctx, nn, fresh); err != nil {
			return err
		}
		if got := fresh.GetUID(); uid != "" && got != "" && got != uid {
			return errors.Errorf("%s: %s was %s, now %s", errObjectReplaced, nn, uid, got)
		}
		if err := assign(o, fresh); err != nil {
			return err
		}
		meta.AddAnnotations(o, a)
		return u.client.Update(ctx, o)
	})
	return errors.Wrap(err, errUpdateCriticalAnnotations)
}

// assign makes the object dst points to equal src, which has dst's type.
func assign(dst, src client.Object) error {
	d, s := reflect.ValueOf(dst), reflect.ValueOf(src)
	if d.Kind() != reflect.Pointer || d.IsNil() || d.Type() != s.Type() {
		return errors.New(errCopyObject)
	}
	d.Elem().Set(s.Elem())
	return nil
}

// criticalAnnotations returns the runtime's own annotations o carries.
func criticalAnnotations(o client.Object) map[string]string {
	all := o.GetAnnotations()
	out := make(map[string]string, len(criticalAnnotationKeys))
	for _, k := range criticalAnnotationKeys {
		if v, ok := all[k]; ok {
			out[k] = v
		}
	}
	return out
}
