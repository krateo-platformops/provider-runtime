package reconciler

// Two invariants around a metadata write in a pass, and the Synced of a stale
// paused object, for the Ready retraction (see retractStaleRuntimeReady).

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	prv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
	"github.com/krateo-platformops/provider-runtime/pkg/meta"
	"github.com/krateo-platformops/provider-runtime/pkg/ratelimit"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
	"github.com/krateo-platformops/provider-runtime/pkg/resource/fake"
	"github.com/krateo-platformops/provider-runtime/pkg/test"
)

// Invariant 1: after a metadata write (the trace marker), managed's status is
// what it was before the write, whatever status the API server's response
// carries: the write is sent on a copy and managed takes only the new
// resourceVersion and the annotation. A status the pass changed in memory
// before the write is therefore never replaced by the stored one.
func TestMarkerWriteKeepsManagedStatus(t *testing.T) {
	storedByTheServer := prv1.ReadyPaused()
	mock := &test.MockClient{
		MockPatch: func(_ context.Context, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
			obj.SetResourceVersion("2")
			obj.(resource.Managed).SetConditions(storedByTheServer) // the response carries the stored status
			return nil
		},
	}
	obj := &digManaged{}
	r := NewReconciler(&fake.Manager{Client: mock, Scheme: fake.SchemeWith(obj)}, resource.ManagedKind(fake.GVK(obj)))

	managed := &digManaged{ObjectMeta: metav1.ObjectMeta{Name: "o", ResourceVersion: "1"}}
	managed.SetConditions(prv1.NotObserved()) // a change made in memory before the write
	if err := r.writeMarker(context.Background(), managed, tpA); err != nil {
		t.Fatal(err)
	}
	if got := managed.GetCondition(prv1.TypeReady); !got.Equal(prv1.NotObserved()) {
		t.Errorf("Ready after the marker write = %s/%s, want the in-memory NotObserved: the response's status replaced it", got.Status, got.Reason)
	}
	if managed.GetResourceVersion() != "2" || managed.GetAnnotations()[meta.AnnotationKeyTraceparentContinued] != tpA {
		t.Errorf("version %q, annotations %v; want the new version and the marker", managed.GetResourceVersion(), managed.GetAnnotations())
	}
}

// A paused object stores Synced=False/ReconcilePaused and Ready=Unknown/ReconcilePaused.
// Unpaused, a pre-Observe deferral stores Synced=ReconcileDeferred (not
// ReconcilePaused) and Ready=NotObserved; a completing pass stores the pass's
// own Synced. With and without an API reader.
func TestUnpausedObjectLeavesTheReconcilePausedReasons(t *testing.T) {
	pausedSynced := prv1.ReconcilePaused()
	for _, withReader := range []bool{true, false} {
		suffix := "/without an API reader"
		if withReader {
			suffix = "/with an API reader"
		}
		t.Run("deferral"+suffix, func(t *testing.T) {
			g := newGovernor(t, ratelimit.Options{MaxConcurrentReconciles: 1})
			held, d := g.Acquire(context.Background(), "k")
			if d != nil {
				t.Fatal(d)
			}
			defer held()
			w := newDigWorld(digOpted, map[string]string{keyAnnotation: "k"})
			w.ready, w.observedGen, w.synced = prv1.ReadyPaused(), genRead, &pausedSynced
			conn := &keyedConnector{key: func(resource.Managed) (string, error) { return "k", nil },
				connect: func(context.Context, resource.Managed) (ExternalClient, error) {
					return &ExternalClientFns{ObserveFn: func(_ context.Context, mg resource.Managed) (ExternalObservation, error) {
						return observeAs(readyAtThisSpec, true, true)(mg)
					}}, nil
				}}
			opts := []ReconcilerOption{WithRateLimitGovernor(g)}
			if withReader {
				opts = append(opts, WithAPIReader(w.client()))
			}
			if err := w.run(t, genScript{connector: conn, opts: opts}); err != nil {
				t.Fatal(err)
			}
			got := w.stored()
			if !got.wrote {
				t.Fatal("the deferral wrote no status")
			}
			if got.sync.Reason != prv1.ReasonReconcileDeferred {
				t.Errorf("Synced reason = %s, want ReconcileDeferred", got.sync.Reason)
			}
			if got.ready.Reason != prv1.ReasonNotObserved || got.stamp != "" {
				t.Errorf("Ready = %s/%s, stamp %q; want NotObserved and the digest cleared", got.ready.Status, got.ready.Reason, got.stamp)
			}
		})
		t.Run("completing pass"+suffix, func(t *testing.T) {
			w := newDigWorld(digOpted, map[string]string{keyAnnotation: "k"})
			w.ready, w.observedGen, w.synced = prv1.ReadyPaused(), genRead, &pausedSynced
			opts := []ReconcilerOption{}
			if withReader {
				opts = append(opts, WithAPIReader(w.client()))
			}
			if err := w.run(t, genScript{observe: observeAs(readyAtThisSpec, true, true), opts: opts}); err != nil {
				t.Fatal(err)
			}
			got := w.stored()
			if got.sync.Reason != prv1.ReasonReconcileSuccess || got.sync.Status != metav1.ConditionTrue {
				t.Errorf("Synced = %s/%s, want True/ReconcileSuccess: the pass's own outcome", got.sync.Status, got.sync.Reason)
			}
			if !got.ready.Equal(readyAtThisSpec) {
				t.Errorf("Ready = %s/%s, want the provider's", got.ready.Status, got.ready.Reason)
			}
		})
	}
}
