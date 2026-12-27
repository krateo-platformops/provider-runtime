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
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/krateo-platformops/plumbing/kubeutil/errortext"
	prv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
	"github.com/krateo-platformops/provider-runtime/pkg/credentialuse"
	pmeta "github.com/krateo-platformops/provider-runtime/pkg/meta"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
	"github.com/krateo-platformops/provider-runtime/pkg/resource/fake"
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
	return resource.IgnoreNotFound(f.c.Update(ctx, obj))
}

func leftoverWorld(t *testing.T, annotations ...string) (*cuWorld, *Reconciler, *leftoverFinalizer) {
	t.Helper()
	return leftoverWorldWith(t, nil, annotations...)
}

// leftoverWorldWith is leftoverWorld with the reconciler's client wrapped.
func leftoverWorldWith(t *testing.T, wrap func(*cuWorld) client.WithWatch, annotations ...string) (*cuWorld, *Reconciler, *leftoverFinalizer) {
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
	var m manager.Manager
	if wrap != nil {
		m = &fake.Manager{Client: wrap(w), Scheme: w.srv.scheme}
	}
	r := w.reconciler(m, p, secretRef("creds"), WithFinalizer(f))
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

// The object goes away with somebody else's finalizer just before the record's
// removal, which answers NotFound: there is no later pass, so RemoveFinalizer
// is called in this one.
func TestCredentialUseCallsRemoveFinalizerForAVanishedObject(t *testing.T) {
	vanished := false
	w, r, f := leftoverWorldWith(t, func(w *cuWorld) client.WithWatch {
		return interceptor.NewClient(w.srv.c, interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, o ...client.UpdateOption) error {
				if _, ok := obj.(*Widget); ok && !vanished {
					vanished = true
					cur := w.srv.widget("w")
					cur.Finalizers = nil
					if err := w.srv.raw.Update(ctx, cur); err != nil {
						return err
					}
				}
				return c.Update(ctx, obj, o...)
			},
		})
	}, pmeta.AnnotationKeyDeletionPolicy, "Orphan")
	mustReconcile(t, r, "w")
	if !vanished || !widgetGone(t, w) || f.calls != 1 {
		t.Errorf("vanished %v, RemoveFinalizer ran %d times, want once", vanished, f.calls)
	}
}
