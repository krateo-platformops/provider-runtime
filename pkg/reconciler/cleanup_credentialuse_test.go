package reconciler

import (
	"context"
	"slices"
	"strings"
	"testing"

	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/plumbing/kubeutil/errortext"
	prv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
	"github.com/krateo-platformops/provider-runtime/pkg/credentialuse"
	"github.com/krateo-platformops/provider-runtime/pkg/logging"
	pmeta "github.com/krateo-platformops/provider-runtime/pkg/meta"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
)

// With credential use, a deleted object whose owner finalizer is already gone
// but that still carries the record gets the record's removal, and then the
// finalizer's RemoveFinalizer in the same pass: a provider's own type may have
// more to release.

const leftover = "example.org/left-over"

// leftoverFinalizer is a provider's finalizer type that also releases a second
// name of an earlier release, which is not one of its owner names.
type leftoverFinalizer struct {
	*resource.APIFinalizer
	c     client.Client
	calls int
	fail  error
}

func (f *leftoverFinalizer) RemoveFinalizer(ctx context.Context, obj resource.Object) error {
	f.calls++
	if f.fail != nil {
		return f.fail
	}
	if !pmeta.FinalizerExists(obj, leftover) {
		return f.APIFinalizer.RemoveFinalizer(ctx, obj)
	}
	pmeta.RemoveFinalizer(obj, leftover)
	return f.c.Update(ctx, obj)
}

func leftoverWorld(t *testing.T, annotations ...string) (*cuWorld, *Reconciler, *leftoverFinalizer) {
	t.Helper()
	a := ann(annotations...)
	a[credentialuse.AnnotationRefs] = `[{"group":"","kind":"Secret","namespace":"demo","name":"creds"}]`
	wd := newWidget("w", a)
	wd.Finalizers = []string{leftover}
	now := metav1.Now()
	wd.DeletionTimestamp = &now
	w := newCUWorld(t, wd)
	f := &leftoverFinalizer{APIFinalizer: resource.NewAPIFinalizer(w.srv.c, FinalizerName), c: w.srv.c}
	p := &widgetProvider{ops: w.srv.ops, exists: func(*Widget) bool { return false }}
	r := w.reconciler(nil, p, secretRef("creds"), WithFinalizer(f))
	startSource(t, r)
	return w, r, f
}

func widgetGone(t *testing.T, w *cuWorld) bool {
	t.Helper()
	err := w.srv.raw.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "w"}, &Widget{})
	if err != nil && !kerrors.IsNotFound(err) {
		t.Fatal(err)
	}
	return kerrors.IsNotFound(err)
}

func TestCredentialUseStillCallsRemoveFinalizerAfterTheRecord(t *testing.T) {
	for name, c := range map[string]struct {
		annotations []string
		want        []string
	}{
		"orphan": {[]string{pmeta.AnnotationKeyDeletionPolicy, "Orphan"}, []string{"update", "update"}},
		"delete": {nil, []string{"connect", "observe", "update", "update"}},
	} {
		t.Run(name, func(t *testing.T) {
			w, r, f := leftoverWorld(t, c.annotations...)
			mustReconcile(t, r, "w")
			if f.calls != 1 || !widgetGone(t, w) {
				t.Errorf("RemoveFinalizer ran %d times, object gone: %v", f.calls, widgetGone(t, w))
			}
			if got := w.srv.ops.list(); !slices.Equal(got, c.want) {
				t.Errorf("calls = %v, want %v", got, c.want)
			}
		})
	}
}

func TestCredentialUseRetriesAFailedRemoveFinalizerAfterTheRecord(t *testing.T) {
	w, r, f := leftoverWorld(t, pmeta.AnnotationKeyDeletionPolicy, "Orphan")
	f.fail = errortext.New("the second thing could not be released")
	if _, err := r.Reconcile(context.Background(), reqFor("w")); err == nil {
		t.Fatal("Reconcile succeeded, want the finalizer's error")
	}
	got := w.srv.widget("w")
	if got.Annotations[credentialuse.AnnotationRefs] != "" || !slices.Equal(got.Finalizers, []string{leftover}) {
		t.Errorf("annotations %v, finalizers %v; want the record gone and the name kept", got.Annotations, got.Finalizers)
	}
	if s := got.GetCondition(prv1.TypeSynced); !strings.Contains(s.Message, "the second thing could not be released") {
		t.Errorf("Synced = %+v", s)
	}
	f.fail = nil
	mustReconcile(t, r, "w")
	if f.calls != 2 || !widgetGone(t, w) {
		t.Errorf("RemoveFinalizer ran %d times, object gone: %v", f.calls, widgetGone(t, w))
	}
}

// The object went away before the record's removal: nothing more to do.
func TestCredentialUseSkipsRemoveFinalizerForAVanishedObject(t *testing.T) {
	_, r, f := leftoverWorld(t)
	gone := newWidget("never-there", map[string]string{credentialuse.AnnotationRefs: "[]"})
	gone.ResourceVersion = "1"
	if err := r.removeFinalizer(context.Background(), logging.NewNopLogger(), gone); err != nil || f.calls != 0 {
		t.Errorf("error %v, RemoveFinalizer ran %d times", err, f.calls)
	}
}
