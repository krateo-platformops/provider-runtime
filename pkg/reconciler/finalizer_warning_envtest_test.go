package reconciler

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/provider-runtime/pkg/resource"
	"github.com/krateo-platformops/provider-runtime/pkg/resource/fake"
)

// Test 13 of docs/design-qualified-finalizer.md §5, against envtest's
// kube-apiserver: a write of a managed object that carries the qualified
// finalizer name only draws no warning, and one that carries the old name draws
// "prefer a domain-qualified finalizer name including a path". The old name's
// warning is the control: without it, an empty list would prove nothing about
// the handler.

type warningRecorder struct {
	mu   sync.Mutex
	list []string
}

func (w *warningRecorder) HandleWarningHeaderWithContext(_ context.Context, _ int, _ string, text string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.list = append(w.list, text)
}

func (w *warningRecorder) reset() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.list = nil
}

func (w *warningRecorder) finalizerWarnings() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []string
	for _, s := range w.list {
		if strings.Contains(s, "finalizer") {
			out = append(out, s)
		}
	}
	return out
}

// warningClient is a client to envtest whose warnings go to the recorder.
func warningClient(t *testing.T) (client.WithWatch, *warningRecorder) {
	t.Helper()
	rec := &warningRecorder{}
	cfg := rest.CopyConfig(traceEnv.Config)
	cfg.WarningHandler = nil
	cfg.WarningHandlerWithContext = rec
	s := widgetScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	c, err := client.NewWithWatch(cfg, client.Options{Scheme: s})
	if err != nil {
		t.Fatal(err)
	}
	return c, rec
}

// clearFinalizersOnCleanup lets the live widget go when the test ends.
func clearFinalizersOnCleanup(t *testing.T, key types.NamespacedName) {
	t.Helper()
	t.Cleanup(func() {
		_ = traceClient.Patch(context.Background(), &Widget{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}},
			client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`)))
	})
}

func TestEnvtestWarningOnTheOldFinalizerName(t *testing.T) {
	requireTraceAPIServer(t)
	wc, rec := warningClient(t)
	key := createLiveWidget(t, "warn-names", nil)
	clearFinalizersOnCleanup(t, key)

	setFinalizers := func(fs ...string) {
		t.Helper()
		w := liveWidget(t, key)
		w.Finalizers = fs
		if err := wc.Update(context.Background(), w); err != nil {
			t.Fatal(err)
		}
	}

	// The control: the old name warns, so the handler is hooked up.
	setFinalizers(FinalizerName)
	if got := rec.finalizerWarnings(); len(got) == 0 {
		t.Fatalf("no finalizer warning for %q: the handler or the API server doesn't warn, so this test proves nothing", FinalizerName)
	}

	rec.reset()
	setFinalizers(QualifiedFinalizerName)
	if got := rec.finalizerWarnings(); len(got) != 0 {
		t.Errorf("warnings on a write with only %q: %v", QualifiedFinalizerName, got)
	}
	// And a second write, of something else, on the object that carries it.
	w := liveWidget(t, key)
	w.Annotations = map[string]string{"example.com/touch": "1"}
	if err := wc.Update(context.Background(), w); err != nil {
		t.Fatal(err)
	}
	if got := rec.finalizerWarnings(); len(got) != 0 {
		t.Errorf("warnings on a later write: %v", got)
	}
}

// A pass of the default Reconciler on a live object that carries the old name
// swaps it, and every write of the pass and the next ones is then quiet. The
// object is created with the old name; the pass's own writes are the test.
func TestEnvtestDefaultReconcilerSwapsAndStopsWarning(t *testing.T) {
	requireTraceAPIServer(t)
	wc, rec := warningClient(t)

	w := newWidget("warn-swap", nil)
	w.UID = ""
	w.Finalizers = []string{FinalizerName}
	if err := traceClient.Create(context.Background(), w); err != nil {
		t.Fatal(err)
	}
	key := types.NamespacedName{Namespace: "demo", Name: "warn-swap"}
	clearFinalizersOnCleanup(t, key)
	t.Cleanup(func() {
		_ = traceClient.Delete(context.Background(), &Widget{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}})
	})

	// The default finalizer: no WithFinalizer.
	p := &widgetProvider{ops: &apiOps{}}
	r := NewReconciler(&fake.Manager{Client: wc, Scheme: widgetScheme()}, resource.ManagedKind(widgetGVK), WithExternalConnecter(p))
	rec.reset()
	for range 3 {
		mustReconcile(t, r, key.Name)
	}
	if got := liveWidget(t, key).Finalizers; !slices.Equal(got, []string{QualifiedFinalizerName}) {
		t.Errorf("finalizers = %v, want only %q", got, QualifiedFinalizerName)
	}
	if got := rec.finalizerWarnings(); len(got) != 0 {
		t.Errorf("finalizer warnings during the passes: %v", got)
	}
}
