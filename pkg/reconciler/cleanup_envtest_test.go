package reconciler

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"

	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/plumbing/kubeutil/errortext"
	prv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
	"github.com/krateo-platformops/provider-runtime/pkg/meta"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
	"github.com/krateo-platformops/provider-runtime/pkg/resource/fake"
)

// The recipe of docs/usage.md, "Cleaning up when an object is deleted", and
// what the guide says of it, against envtest's kube-apiserver.
// TestTheCleanupRecipeIsTheGuides holds the two texts together.

// cleanupFinalizer is the runtime's own finalizer with the provider's cleanup
// in front of it.
type cleanupFinalizer struct {
	*resource.MultiNameAPIFinalizer
	release func(ctx context.Context, obj resource.Object) error // must be repeatable
}

// A second finalizer that an earlier release of the provider added. Leave it
// out if there never was one.
const oldFinalizerName = "greeting.example.org/cleanup"

func newCleanupFinalizer(c client.Client, release func(context.Context, resource.Object) error) *cleanupFinalizer {
	return &cleanupFinalizer{
		// Made as the default finalizer is, with the old name as one more
		// name it accepts.
		MultiNameAPIFinalizer: resource.NewMigratingAPIFinalizer(c,
			QualifiedFinalizerName, FinalizerName, oldFinalizerName),
		release: release,
	}
}

// RemoveFinalizer releases the provider's own state, then lets the object go.
func (f *cleanupFinalizer) RemoveFinalizer(ctx context.Context, obj resource.Object) error {
	if err := f.release(ctx, obj); err != nil {
		return err // the finalizers stay, and the pass is tried again
	}
	return f.MultiNameAPIFinalizer.RemoveFinalizer(ctx, obj)
}

// cleanupRun is a deleted widget and a reconciler with the recipe.
type cleanupRun struct {
	t      *testing.T
	key    types.NamespacedName
	ops    *apiOps
	p      *widgetProvider
	r      *Reconciler
	fail   error // what the cleanup answers
	called int
	held   []string // the finalizers in the API server when the cleanup last ran
}

func newCleanupRun(t *testing.T, name string, annotations map[string]string, finalizers ...string) *cleanupRun {
	t.Helper()
	requireTraceAPIServer(t)
	w := newWidget(name, annotations)
	w.UID = ""
	w.Finalizers = finalizers
	if err := traceClient.Create(context.Background(), w); err != nil {
		t.Fatal(err)
	}
	c := &cleanupRun{t: t, key: types.NamespacedName{Namespace: "demo", Name: name}, ops: &apiOps{}}
	clearFinalizersOnCleanup(t, c.key)
	if err := traceClient.Delete(context.Background(), w); err != nil {
		t.Fatal(err)
	}
	c.p = &widgetProvider{ops: c.ops}
	f := newCleanupFinalizer(traceClient, func(context.Context, resource.Object) error {
		c.called++
		c.held = liveWidget(t, c.key).Finalizers
		return c.fail
	})
	c.r = NewReconciler(&fake.Manager{Client: traceClient, Scheme: widgetScheme()}, resource.ManagedKind(widgetGVK),
		WithExternalConnecter(c.p), WithFinalizer(f))
	return c
}

func (c *cleanupRun) gone() bool {
	c.t.Helper()
	err := traceClient.Get(context.Background(), c.key, &Widget{})
	if err != nil && !kerrors.IsNotFound(err) {
		c.t.Fatal(err)
	}
	return kerrors.IsNotFound(err)
}

func orphan() map[string]string {
	return map[string]string{meta.AnnotationKeyDeletionPolicy: meta.DeletionPolicyOrphan}
}

var bothNames = []string{QualifiedFinalizerName, oldFinalizerName}

func TestEnvtestCleanupOnTheOrphanPath(t *testing.T) {
	c := newCleanupRun(t, "clean-orphan", orphan(), bothNames...)
	mustReconcile(t, c.r, c.key.Name)
	if c.called != 1 || !slices.Contains(c.held, QualifiedFinalizerName) {
		t.Errorf("cleanup ran %d times, with finalizers %v: want once, before the runtime's is gone", c.called, c.held)
	}
	if ops := c.ops.list(); len(ops) != 0 {
		t.Errorf("the orphan path called %v", ops)
	}
	if !c.gone() {
		t.Errorf("the object is still there, with %v", liveWidget(t, c.key).Finalizers)
	}
}

func TestEnvtestCleanupOnTheDeletePath(t *testing.T) {
	c := newCleanupRun(t, "clean-delete", nil, bothNames...)
	exists := true
	c.p.exists = func(*Widget) bool { return exists }
	mustReconcile(t, c.r, c.key.Name)
	if ops := c.ops.list(); !slices.Equal(ops, []string{"connect", "observe", "act-delete"}) || c.called != 0 {
		t.Fatalf("while the external resource exists: calls %v, cleanup ran %d times", ops, c.called)
	}
	exists = false
	mustReconcile(t, c.r, c.key.Name)
	if c.called != 1 || !slices.Contains(c.held, QualifiedFinalizerName) || !c.gone() {
		t.Errorf("cleanup ran %d times, with finalizers %v", c.called, c.held)
	}
}

func TestEnvtestAFailedCleanupKeepsTheObject(t *testing.T) {
	c := newCleanupRun(t, "clean-fails", orphan(), bothNames...)
	c.fail = errortext.New("the registry entry could not be removed")
	if _, err := c.r.Reconcile(context.Background(), reqFor(c.key.Name)); err == nil {
		t.Fatal("a failed cleanup gave no error, so no back-off")
	}
	w := liveWidget(t, c.key)
	if !slices.Equal(w.Finalizers, bothNames) {
		t.Errorf("finalizers = %v, want both kept", w.Finalizers)
	}
	synced := w.GetCondition(prv1.TypeSynced)
	if synced.Status != metav1.ConditionFalse || !strings.Contains(synced.Message, "the registry entry could not be removed") {
		t.Errorf("Synced = %s %q", synced.Status, synced.Message)
	}
	c.fail = nil
	mustReconcile(t, c.r, c.key.Name)
	if c.called != 2 || !c.gone() {
		t.Errorf("the next pass did not finish: cleanup ran %d times", c.called)
	}
}

func TestEnvtestAConflictInTheCleanupIsRequeued(t *testing.T) {
	c := newCleanupRun(t, "clean-conflict", orphan(), bothNames...)
	c.fail = kerrors.NewConflict(schema.GroupResource{Resource: "leases"}, "x", nil)
	res, err := c.r.Reconcile(context.Background(), reqFor(c.key.Name))
	if err != nil || !isRateLimitedRequeue(res) {
		t.Fatalf("result %+v, error %v", res, err)
	}
	w := liveWidget(t, c.key)
	if got := w.GetCondition(prv1.TypeSynced); got.Status == metav1.ConditionFalse || !slices.Equal(w.Finalizers, bothNames) {
		t.Errorf("Synced = %s %q, finalizers %v", got.Status, got.Message, w.Finalizers)
	}
}

// The runtime's finalizer is already gone: only the old name holds the object.
func TestEnvtestCleanupReleasesAnObjectWithOnlyTheOldName(t *testing.T) {
	for name, annotations := range map[string]map[string]string{"clean-old-orphan": orphan(), "clean-old-delete": nil} {
		t.Run(name, func(t *testing.T) {
			c := newCleanupRun(t, name, annotations, oldFinalizerName)
			c.p.exists = func(*Widget) bool { return false }
			mustReconcile(t, c.r, c.key.Name)
			if c.called != 1 || !c.gone() {
				t.Errorf("cleanup ran %d times, object gone: %v", c.called, c.gone())
			}
		})
	}
}

// On a live object the old name is swapped for the runtime's, whether or not
// the object carries the runtime's too.
func TestEnvtestTheOldNameIsSwappedOnALiveObject(t *testing.T) {
	requireTraceAPIServer(t)
	for name, finalizers := range map[string][]string{"clean-swap-old": {oldFinalizerName}, "clean-swap-both": bothNames} {
		t.Run(name, func(t *testing.T) {
			w := newWidget(name, nil)
			w.UID = ""
			w.Finalizers = slices.Clone(finalizers)
			if err := traceClient.Create(context.Background(), w); err != nil {
				t.Fatal(err)
			}
			key := types.NamespacedName{Namespace: "demo", Name: name}
			clearFinalizersOnCleanup(t, key)
			t.Cleanup(func() {
				_ = traceClient.Delete(context.Background(), &Widget{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}})
			})
			f := newCleanupFinalizer(traceClient, func(context.Context, resource.Object) error {
				t.Error("cleanup ran on a live object")
				return nil
			})
			r := NewReconciler(&fake.Manager{Client: traceClient, Scheme: widgetScheme()}, resource.ManagedKind(widgetGVK),
				WithExternalConnecter(&widgetProvider{ops: &apiOps{}}), WithFinalizer(f))
			mustReconcile(t, r, key.Name)
			if got := liveWidget(t, key).Finalizers; !slices.Equal(got, []string{QualifiedFinalizerName}) {
				t.Errorf("finalizers = %v", got)
			}
		})
	}
}

func TestEnvtestAPausedObjectIsNotCleanedUp(t *testing.T) {
	a := orphan()
	a[meta.AnnotationKeyReconciliationPaused] = "true"
	c := newCleanupRun(t, "clean-paused", a, bothNames...)
	mustReconcile(t, c.r, c.key.Name)
	if c.called != 0 || c.gone() {
		t.Errorf("cleanup ran %d times on a paused object", c.called)
	}
}

func TestTheCleanupRecipeIsTheGuides(t *testing.T) {
	read := func(path string) string {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	_, section, ok := strings.Cut(read("../../docs/usage.md"), "\n## Cleaning up when an object is deleted\n")
	_, block, ok2 := strings.Cut(section, "```go\n")
	block, _, ok3 := strings.Cut(block, "```")
	if !ok || !ok2 || !ok3 || len(block) == 0 {
		t.Fatal("the guide's section or its first block of code is not there")
	}
	// The test is inside the package, so it names the constants without it.
	block = strings.ReplaceAll(block, "reconciler.", "")
	if !strings.Contains(read("cleanup_envtest_test.go"), block) {
		t.Error("the recipe in the guide and the one these tests run differ")
	}
}
