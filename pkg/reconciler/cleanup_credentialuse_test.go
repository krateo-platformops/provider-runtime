package reconciler

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"

	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/krateo-platformops/plumbing/kubeutil/errortext"
	prv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
	"github.com/krateo-platformops/provider-runtime/pkg/credentialuse"
	"github.com/krateo-platformops/provider-runtime/pkg/logging"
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

// updateHook is the world's client, which records the calls the tests count,
// with something of the test's own before an Update of the widget "w". The
// library writes it as an *unstructured.Unstructured, so it is recognised by
// its kind and name, not by its Go type. An error of before is the Update's.
type updateHook struct {
	client.Client
	before func(ctx context.Context) error
}

func (c updateHook) Update(ctx context.Context, obj client.Object, o ...client.UpdateOption) error {
	gvk, err := apiutil.GVKForObject(obj, c.Scheme())
	if err != nil {
		return err
	}
	if gvk == widgetGVK && obj.GetName() == "w" {
		if err := c.before(ctx); err != nil {
			return err
		}
	}
	return c.Client.Update(ctx, obj, o...)
}

func leftoverWorld(t *testing.T, annotations ...string) (*cuWorld, *Reconciler, *leftoverFinalizer) {
	t.Helper()
	return leftoverWorldWith(t, nil, nil, annotations...)
}

// leftoverWorldWith is leftoverWorld with the reconciler's client wrapped and
// more options.
func leftoverWorldWith(t *testing.T, wrap func(*cuWorld) client.Client, o []ReconcilerOption, annotations ...string) (*cuWorld, *Reconciler, *leftoverFinalizer) {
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
	r := w.reconciler(m, p, secretRef("creds"), append([]ReconcilerOption{WithFinalizer(f)}, o...)...)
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
		"orphan": {[]string{pmeta.AnnotationKeyDeletionPolicy, "orphan"}, []string{"update", "update"}},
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
	w, r, f := leftoverWorld(t, pmeta.AnnotationKeyDeletionPolicy, "orphan")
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

// vanishingWorld is leftoverWorld where the object goes away with somebody
// else's finalizer just before the record's removal, which answers NotFound.
func vanishingWorld(t *testing.T, vanished *bool, o ...ReconcilerOption) (*cuWorld, *Reconciler, *leftoverFinalizer) {
	t.Helper()
	return leftoverWorldWith(t, func(w *cuWorld) client.Client {
		return updateHook{Client: w.srv.c, before: func(ctx context.Context) error {
			if *vanished {
				return nil
			}
			*vanished = true
			cur := w.srv.widget("w")
			cur.Finalizers = nil
			return w.srv.raw.Update(ctx, cur)
		}}
	}, o, pmeta.AnnotationKeyDeletionPolicy, "orphan")
}

// There is no later pass, so RemoveFinalizer is called in this one.
func TestCredentialUseCallsRemoveFinalizerForAVanishedObject(t *testing.T) {
	vanished := false
	w, r, f := vanishingWorld(t, &vanished)
	mustReconcile(t, r, "w")
	if !vanished {
		t.Fatal("the hook never fired: the widget was not updated through it")
	}
	if !widgetGone(t, w) || f.calls != 1 {
		t.Errorf("RemoveFinalizer ran %d times, want once", f.calls)
	}
}

// A release that fails then: the pass returns the status write's NotFound, not
// the release's error, which is in the log.
func TestCredentialUseLogsAFailedReleaseOfAVanishedObject(t *testing.T) {
	var logs bytes.Buffer
	log := logging.NewSlogLogger(*slog.New(logging.NewOTelJSONHandler(slog.LevelDebug, &logs)))
	vanished := false
	_, r, f := vanishingWorld(t, &vanished, WithLogger(log))
	f.fail = errortext.New("the second thing could not be released")
	_, err := r.Reconcile(context.Background(), reqFor("w"))
	if !vanished {
		t.Fatal("the hook never fired: the widget was not updated through it")
	}
	if !kerrors.IsNotFound(err) || errors.Is(err, f.fail) || f.calls != 1 {
		t.Errorf("error %v after %d calls, want the status write's NotFound", err, f.calls)
	}
	var found bool
	for _, l := range strings.Split(logs.String(), "\n") {
		found = found || strings.Contains(l, "Cannot remove managed resource finalizer") &&
			strings.Contains(l, "the second thing could not be released")
	}
	if !found {
		t.Errorf("the release's error is not in the log:\n%s", logs.String())
	}
}

// A conflict at either step is requeued without a condition, and the next pass
// finishes.
func TestCredentialUseRequeuesAConflictAtEitherStep(t *testing.T) {
	conflict := func() error {
		return kerrors.NewConflict(schema.GroupResource{Resource: "widgets"}, "w", nil)
	}
	for name, tc := range map[string]struct {
		atRecord bool
		calls    int
	}{
		"the record's update": {true, 0},
		"RemoveFinalizer":     {false, 1},
	} {
		t.Run(name, func(t *testing.T) {
			failed := false
			w, r, f := leftoverWorldWith(t, func(w *cuWorld) client.Client {
				return updateHook{Client: w.srv.c, before: func(context.Context) error {
					if tc.atRecord && !failed {
						failed = true
						return conflict()
					}
					return nil
				}}
			}, nil, pmeta.AnnotationKeyDeletionPolicy, "orphan")
			if !tc.atRecord {
				f.fail = conflict()
			}
			res, err := r.Reconcile(context.Background(), reqFor("w"))
			if tc.atRecord && !failed {
				t.Fatal("the hook never fired: the widget was not updated through it")
			}
			if err != nil || !isRateLimitedRequeue(res) || f.calls != tc.calls {
				t.Fatalf("result %+v, error %v, %d calls", res, err, f.calls)
			}
			got := w.srv.widget("w")
			if s := got.GetCondition(prv1.TypeSynced); s.Status == metav1.ConditionFalse {
				t.Errorf("Synced = %+v, want no error condition", s)
			}
			if hasRecord := got.Annotations[credentialuse.AnnotationRefs] != ""; hasRecord != tc.atRecord {
				t.Errorf("record present: %v", hasRecord)
			}
			f.fail = nil
			mustReconcile(t, r, "w")
			if f.calls != tc.calls+1 || !widgetGone(t, w) {
				t.Errorf("the next pass did not finish: %d calls", f.calls)
			}
		})
	}
}
