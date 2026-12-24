package reconciler

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/krateo-platformops/provider-runtime/pkg/resource"
	"github.com/krateo-platformops/provider-runtime/pkg/resource/fake"
)

type countingReader struct {
	client.Reader
	gets atomic.Int32
}

func (c *countingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.gets.Add(1)
	return c.Reader.Get(ctx, key, obj, opts...)
}

// The Reconciler gives its reader to the finalizer it is given, in
// NewReconciler, and only if the finalizer has none. One finalizer shared by
// two reconcilers is safe under -race: the first reader stays.
func TestTheReconcilerGivesItsReaderToTheFinalizer(t *testing.T) {
	c := clientfake.NewClientBuilder().WithScheme(widgetScheme()).WithStatusSubresource(&Widget{}).Build()
	w := newWidget("w", nil)
	w.UID = ""
	if err := c.Create(context.Background(), w); err != nil {
		t.Fatal(err)
	}
	shared := resource.NewAPIFinalizer(c, "reader.test.krateo.io/finalizer")
	r1, r2 := &countingReader{Reader: c}, &countingReader{Reader: c}
	var wg sync.WaitGroup
	for _, rd := range []client.Reader{r1, r2} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = NewReconciler(&fake.Manager{Client: c, Scheme: widgetScheme()}, resource.ManagedKind(widgetGVK),
				WithExternalConnecter(&widgetProvider{ops: &apiOps{}}), WithFinalizer(shared), WithAPIReader(rd))
		}()
	}
	wg.Wait()
	got := &Widget{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "w"}, got); err != nil {
		t.Fatal(err)
	}
	if err := shared.AddFinalizer(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	if n := r1.gets.Load() + r2.gets.Load(); n != 1 {
		t.Errorf("the live read went through the readers %d times, want once through one of them", n)
	}
	// A finalizer that has a reader keeps it.
	own := &countingReader{Reader: c}
	f := resource.NewAPIFinalizer(c, "reader.test.krateo.io/other")
	f.SetAPIReader(own)
	other := &countingReader{Reader: c}
	_ = NewReconciler(&fake.Manager{Client: c, Scheme: widgetScheme()}, resource.ManagedKind(widgetGVK),
		WithExternalConnecter(&widgetProvider{ops: &apiOps{}}), WithFinalizer(f), WithAPIReader(other))
	_ = c.Get(context.Background(), types.NamespacedName{Namespace: "demo", Name: "w"}, got)
	if err := f.AddFinalizer(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	if own.gets.Load() != 1 || other.gets.Load() != 0 {
		t.Errorf("own reader %d, the reconciler's %d: the finalizer's own reader must stay", own.gets.Load(), other.gets.Load())
	}
}
