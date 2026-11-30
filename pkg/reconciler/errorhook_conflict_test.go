package reconciler

import (
	"context"
	"errors"
	"testing"

	"github.com/krateo-platformops/provider-runtime/pkg/tracing"
)

// A conflict at any site the reconciler meets one requeues with a nil error, so
// the error hook is not called for it. It reuses the sites of
// TestConflictRequeuesWithoutAnError, update and delete included.
func TestReconcileErrorHookNotCalledOnConflictAtAnySite(t *testing.T) {
	for name, site := range conflictSites() {
		t.Run(name, func(t *testing.T) {
			h := &hookRecorder{}
			s, p, o := site.build(t, conflictErr())
			r := newTraceReconciler(s, p, append([]ReconcilerOption{WithReconcileErrorHook(h.hook)}, o...)...)

			res, err := r.Reconcile(context.Background(), reqFor("w"))
			if err != nil || !isRateLimitedRequeue(res) {
				t.Fatalf("Reconcile = %+v, %v; want a rate-limited requeue and no error", res, err)
			}
			if len(h.calls) != 0 {
				t.Errorf("hook called %d times on a conflict requeue, want 0", len(h.calls))
			}
		})
	}
}

// The same sites with any other error: Update and Delete return it, and the hook
// is called once with it, so the test above reads a hook that does fire.
func TestReconcileErrorHookCalledOnUpdateAndDeleteFailure(t *testing.T) {
	boom := errors.New("boom")
	for name, site := range conflictSites() {
		if site.step != tracing.StepUpdate && site.step != tracing.StepDelete {
			continue
		}
		t.Run(name, func(t *testing.T) {
			h := &hookRecorder{}
			s, p, o := site.build(t, boom)
			r := newTraceReconciler(s, p, append([]ReconcilerOption{WithReconcileErrorHook(h.hook)}, o...)...)

			_, err := r.Reconcile(context.Background(), reqFor("w"))
			if err == nil {
				t.Fatal("Reconcile returned a nil error, want the failure")
			}
			if len(h.calls) != 1 || h.calls[0].err != err {
				t.Fatalf("hook calls = %+v, want one call with %v", h.calls, err)
			}
		})
	}
}
