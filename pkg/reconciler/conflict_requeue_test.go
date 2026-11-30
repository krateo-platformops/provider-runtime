package reconciler

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/krateo-platformops/plumbing/kubeutil/event"
	"sigs.k8s.io/controller-runtime/pkg/client"

	prv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
	"github.com/krateo-platformops/provider-runtime/pkg/logging"
	"github.com/krateo-platformops/provider-runtime/pkg/meta"
	"github.com/krateo-platformops/provider-runtime/pkg/tracing"
)

// conflictSite is one reconciler path that can meet an error, and the step a
// conflict there records. build returns the server, provider and options that
// make exactly that path fail with err.
type conflictSite struct {
	step  tracing.Step
	build func(t *testing.T, err error) (*traceServer, *widgetProvider, []ReconcilerOption)
}

func conflictSites() map[string]conflictSite {
	absent := func(*Widget) bool { return false }
	return map[string]conflictSite{
		"Connect": {tracing.StepConnect, func(t *testing.T, err error) (*traceServer, *widgetProvider, []ReconcilerOption) {
			s := newTraceServer(t, newWidget("w", nil))
			return s, &widgetProvider{ops: s.ops, connectErr: err}, nil
		}},
		"Observe": {tracing.StepObserve, func(t *testing.T, err error) (*traceServer, *widgetProvider, []ReconcilerOption) {
			s := newTraceServer(t, newWidget("w", nil))
			return s, &widgetProvider{ops: s.ops, observeErr: err}, nil
		}},
		"FinalizerAdd": {tracing.StepFinalizer, func(t *testing.T, err error) (*traceServer, *widgetProvider, []ReconcilerOption) {
			s := newTraceServer(t, newWidget("w", nil))
			return s, &widgetProvider{ops: s.ops}, finalizerFails(err, nil)(t)
		}},
		"FinalizerRemove": {tracing.StepFinalizer, func(t *testing.T, err error) (*traceServer, *widgetProvider, []ReconcilerOption) {
			s := newTraceServer(t, deletedWidget(nil))
			return s, &widgetProvider{ops: s.ops, exists: absent}, finalizerFails(nil, err)(t)
		}},
		"FinalizerRemoveOrphan": {tracing.StepFinalizer, func(t *testing.T, err error) (*traceServer, *widgetProvider, []ReconcilerOption) {
			s := newTraceServer(t, deletedWidget(ann(meta.AnnotationKeyDeletionPolicy, meta.DeletionPolicyOrphan)))
			return s, &widgetProvider{ops: s.ops}, finalizerFails(nil, err)(t)
		}},
		"CreatePending": {tracing.StepCreatePending, func(t *testing.T, err error) (*traceServer, *widgetProvider, []ReconcilerOption) {
			s := newTraceServer(t, newWidget("w", nil))
			s.faults.update = func(client.Object) error { return err }
			return s, &widgetProvider{ops: s.ops, exists: absent}, nil
		}},
		"Create": {tracing.StepCreate, func(t *testing.T, err error) (*traceServer, *widgetProvider, []ReconcilerOption) {
			s := newTraceServer(t, newWidget("w", nil))
			return s, &widgetProvider{ops: s.ops, exists: absent, createErr: err}, nil
		}},
		"Update": {tracing.StepUpdate, func(t *testing.T, err error) (*traceServer, *widgetProvider, []ReconcilerOption) {
			w := initialized(newWidget("w", nil))
			w.Spec.Wanted = "changed" // observed differs, so Observe reports it out of date
			s := newTraceServer(t, w)
			return s, &widgetProvider{ops: s.ops, updateErr: err}, nil
		}},
		"Delete": {tracing.StepDelete, func(t *testing.T, err error) (*traceServer, *widgetProvider, []ReconcilerOption) {
			s := newTraceServer(t, deletedWidget(nil))
			return s, &widgetProvider{ops: s.ops, deleteErr: err}, nil
		}},
	}
}

func hasErrorRecord(t *testing.T, buf *bytes.Buffer) bool {
	t.Helper()
	for _, rec := range jsonRecords(t, buf) {
		if lvl, _ := rec["level"].(string); lvl == "ERROR" {
			return true
		}
	}
	return false
}

func warnings(c *eventCapture) []event.Event {
	var out []event.Event
	for _, e := range c.events {
		if e.Type == event.TypeWarning {
			out = append(out, e)
		}
	}
	return out
}

// A conflict is harmless: the pass requeues, rate-limited, with no error, no
// ReconcileError condition and no Warning event, records k8s.conflict with its
// step, and logs nothing at ERROR. Update and delete used to treat it as any
// other failure.
func TestConflictRequeuesWithoutAnError(t *testing.T) {
	for name, site := range conflictSites() {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			log := logging.NewSlogLogger(*slog.New(logging.NewOTelJSONHandler(slog.LevelDebug, &buf)))
			events := &eventCapture{}
			tp, rec := tracer(t)

			s, p, o := site.build(t, conflictErr())
			r := newTraceReconciler(s, p, append([]ReconcilerOption{WithTracerProvider(tp), WithLogger(log), WithRecorder(events)}, o...)...)
			res, err := r.Reconcile(context.Background(), reqFor("w"))

			if err != nil || !isRateLimitedRequeue(res) {
				t.Fatalf("Reconcile = %+v, %v; want a rate-limited requeue and no error", res, err)
			}
			if got := s.widget("w").GetCondition(prv1.TypeSynced); got.Reason == prv1.ReasonReconcileError {
				t.Errorf("Synced = %+v, want no ReconcileError", got)
			}
			if w := warnings(events); len(w) != 0 {
				t.Errorf("Warning events %+v, want none", w)
			}
			if hasErrorRecord(t, &buf) {
				t.Errorf("an ERROR record for a conflict:\n%s", buf.String())
			}
			root := lastRoot(t, rec)
			if got, ok := eventAttr(root, tracing.EventConflict, string(tracing.AttrStep)); !ok || got != string(site.step) {
				t.Errorf("k8s.conflict step = %q (%v), want %s", got, ok, site.step)
			}
		})
	}
}

// Any other error at the same sites still logs at ERROR, so the test above is
// reading a log that does show errors. At update and delete it still gets a
// ReconcileError condition, a Warning event and an error from Reconcile.
func TestNonConflictErrorStillFails(t *testing.T) {
	boom := errors.New("boom")
	for name, site := range conflictSites() {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			log := logging.NewSlogLogger(*slog.New(logging.NewOTelJSONHandler(slog.LevelDebug, &buf)))
			events := &eventCapture{}

			s, p, o := site.build(t, boom)
			r := newTraceReconciler(s, p, append([]ReconcilerOption{WithLogger(log), WithRecorder(events)}, o...)...)
			res, err := r.Reconcile(context.Background(), reqFor("w"))

			if !hasErrorRecord(t, &buf) {
				t.Errorf("no ERROR record for a non-conflict error:\n%s", buf.String())
			}
			if site.step != tracing.StepUpdate && site.step != tracing.StepDelete {
				return
			}
			if err == nil {
				t.Fatalf("Reconcile = %+v, nil; want the error", res)
			}
			if got := s.widget("w").GetCondition(prv1.TypeSynced); got.Reason != prv1.ReasonReconcileError {
				t.Errorf("Synced = %+v, want ReconcileError", got)
			}
			if len(warnings(events)) == 0 {
				t.Error("no Warning event")
			}
		})
	}
}
