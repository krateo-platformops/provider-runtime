package reconciler

import (
	"context"
	"fmt"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/krateo-platformops/provider-runtime/pkg/resource"
	"github.com/krateo-platformops/provider-runtime/pkg/resource/fake"
)

// These checks use the reader of resource.UpdateKeepingUnknownFields, which the
// code before the change does not have: they are added to TestNarrowWrites only
// when this file is there.
func init() {
	nwKeepUpdate = func(ctx context.Context, c client.Client, o client.Object) error {
		return resource.UpdateKeepingUnknownFields(ctx, c, nil, o)
	}
	nwExtra = append(nwExtra, (*nwLab).emptyDifference, (*nwLab).informers)
}

// emptyDifference: a write that changes nothing makes the read only.
func (l *nwLab) emptyDifference() {
	k := l.kinds["a"]
	reqs := &nwReqs{}
	c, err := client.New(reqs.wrap(l.admin), client.Options{Scheme: k.scheme})
	if err != nil {
		l.t.Fatal(err)
	}
	name := l.store(k, nwOpt{})
	w := l.typed(k, name)
	w.Status.State = "in-memory only" // the status is not part of the difference
	reqs.take()
	err = resource.UpdateKeepingUnknownFields(l.ctx, c, nil, w)
	got := reqs.take()
	l.emit(fmt.Sprintf("REQS|empty difference|%d request(s): %s|%s", len(got), strings.Join(got, " ; "), nwOutcome(err)))
	if err != nil || len(got) != 1 || !strings.HasPrefix(got[0], "GET ") {
		l.t.Errorf("empty difference: got %v, %v: want the read only", got, err)
	}
	if w.Status.State != "" {
		l.t.Errorf("empty difference: the object was not replaced by the stored one: status.state %q", w.Status.State)
	}

	// A no-op Update leaves the resourceVersion alone. The premise is proved with
	// an object that has no field the Go type doesn't know (such an Update is no
	// no-op on kind a: it drops the field), sent twice: the first may add a
	// managedFields entry for a new writer, the second must move nothing.
	nname := l.store(k, nwOpt{noUnk: true})
	first := l.typed(k, nname)
	if err := k.cl.Update(l.ctx, first); err != nil {
		l.t.Errorf("first Update: %v", err)
	}
	second := l.typed(k, nname)
	was := second.ResourceVersion
	if err := k.cl.Update(l.ctx, second); err != nil {
		l.t.Errorf("second Update: %v", err)
	}
	l.emit(fmt.Sprintf("NOOP|an Update that changes nothing, sent twice (no unknown field): rv before the first %s, before the second %s, after the second %s", "", was, second.ResourceVersion))
	if second.ResourceVersion != was {
		l.t.Errorf("a second no-op Update moved the resourceVersion: %s -> %s", was, second.ResourceVersion)
	}

	// An object without a resourceVersion: the same answer, the same error, as client.Update.
	w1 := l.typed(k, name)
	w1.ResourceVersion = ""
	w1.Finalizers = []string{nwFin}
	w2 := w1.DeepCopyObject().(*Widget)
	e1 := resource.UpdateKeepingUnknownFields(l.ctx, k.cl, nil, w1)
	e2 := k.cl.Update(l.ctx, w2)
	l.emit(fmt.Sprintf("NORV|no resourceVersion|library: %s|client.Update: %s", nwOutcome(e1), nwOutcome(e2)))
	if (e1 == nil) != (e2 == nil) || (e1 != nil && e1.Error() != e2.Error()) {
		l.t.Errorf("no resourceVersion: library %v, client.Update %v", e1, e2)
	}
}

// informers: the live read of a finalizer given the manager's API reader never
// starts an informer, even with Cache.Unstructured=true; without a reader it
// does with that option (the control), and the Reconciler gives its reader.
func (l *nwLab) informers() {
	k := l.kinds["a"]
	watches := func(got []string) bool {
		for _, g := range got {
			if strings.Contains(g, "?watch") {
				return true
			}
		}
		return false
	}
	for _, unstructuredCache := range []bool{false, true} {
		reqs := &nwReqs{}
		opts := manager.Options{Scheme: k.scheme, Metrics: metricsserver.Options{BindAddress: "0"}}
		if unstructuredCache {
			opts.Client = client.Options{Cache: &client.CacheOptions{Unstructured: true}}
		}
		m, err := manager.New(reqs.wrap(l.admin), opts)
		if err != nil {
			l.t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(l.ctx)
		done := make(chan error, 1)
		go func() { done <- m.Start(ctx) }()
		if !m.GetCache().WaitForCacheSync(ctx) {
			l.t.Fatal("cache did not sync")
		}
		time.Sleep(300 * time.Millisecond)
		run := func(label string, fin func() *resource.APIFinalizer, wantWatch bool) {
			name := l.store(k, nwOpt{})
			w := l.typed(k, name)
			reqs.take()
			err := fin().AddFinalizer(ctx, w)
			time.Sleep(500 * time.Millisecond)
			got := reqs.take()
			l.emit(fmt.Sprintf("INFORMER|Cache.Unstructured=%v|%s|%d request(s): %s|%s|field=%s", unstructuredCache, label, len(got), strings.Join(got, " ; "), nwOutcome(err), l.field(k, name)))
			if watches(got) != wantWatch {
				l.t.Errorf("Cache.Unstructured=%v, %s: informer started=%v, want %v (%v)", unstructuredCache, label, watches(got), wantWatch, got)
			}
		}
		run("no reader", func() *resource.APIFinalizer { return resource.NewAPIFinalizer(m.GetClient(), nwFin) }, unstructuredCache)
		run("the Reconciler's WithAPIReader reaches the finalizer", func() *resource.APIFinalizer {
			f := resource.NewAPIFinalizer(m.GetClient(), nwFin)
			_ = NewReconciler(&fake.Manager{Client: m.GetClient(), Scheme: k.scheme}, resource.ManagedKind(k.gvk),
				WithExternalConnecter(nwProvider()), WithFinalizer(f), WithAPIReader(m.GetAPIReader()))
			return f
		}, false)
		cancel()
		if err := <-done; err != nil {
			l.t.Errorf("the manager ended with an error: %v", err)
		}
	}
}
