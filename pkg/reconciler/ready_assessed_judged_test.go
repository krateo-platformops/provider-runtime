package reconciler

// These tests pin v1.34.0: an Observe error wrapped with ReadyAssessed is a
// judged pass. The runtime reads ResourceUpToDate and GenerationNotObserved from
// the observation returned with the error, stamps the digest, records the
// generation under the v1.30.0 rule, and runs no Create, Update or Delete. Plain
// Observe errors, Connect errors and kinds without the interfaces are unchanged.
// The world is the one of the digest tests: generation genRead, stored
// observedGeneration genBefore, so a record or a stamp is visible.

import (
	"context"
	"sync/atomic"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	prv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
)

// writeCalls counts the external writes a pass made.
type writeCalls struct{ create, update, del atomic.Int32 }

func (c *writeCalls) total() int32 { return c.create.Load() + c.update.Load() + c.del.Load() }

// recording is a connector whose client observes with observe and counts writes.
func (c *writeCalls) recording(observe func(resource.Managed) (ExternalObservation, error), connectErr error) ExternalConnecter {
	return ExternalConnectorFn(func(context.Context, resource.Managed) (ExternalClient, error) {
		if connectErr != nil {
			return nil, connectErr
		}
		return &ExternalClientFns{
			ObserveFn: func(_ context.Context, mg resource.Managed) (ExternalObservation, error) { return observe(mg) },
			CreateFn:  func(context.Context, resource.Managed) error { c.create.Add(1); return nil },
			UpdateFn:  func(context.Context, resource.Managed) error { c.update.Add(1); return nil },
			DeleteFn:  func(context.Context, resource.Managed) error { c.del.Add(1); return nil },
		}, nil
	})
}

// assessed sets Ready as a provider does, then returns obs with ReadyAssessed(errGen).
func assessed(ready prv1.Condition, obs ExternalObservation) func(resource.Managed) (ExternalObservation, error) {
	return func(mg resource.Managed) (ExternalObservation, error) {
		mg.SetConditions(ready)
		return obs, ReadyAssessed(errGen)
	}
}

func TestReadyAssessedObserveErrorIsJudged(t *testing.T) {
	cases := []struct {
		name         string
		ready        prv1.Condition
		obs          ExternalObservation
		wantRecorded bool
	}{
		{"Ready False, empty observation", prv1.Unavailable(), ExternalObservation{}, true},
		{"Ready True, up to date", readyAtThisSpec, ExternalObservation{ResourceUpToDate: true}, true},
		{"Ready True, empty observation", readyAtThisSpec, ExternalObservation{}, false},
		{"Ready False, GenerationNotObserved", prv1.Unavailable(), ExternalObservation{GenerationNotObserved: true}, false},
		{"Ready True, up to date, GenerationNotObserved", readyAtThisSpec, ExternalObservation{ResourceUpToDate: true, GenerationNotObserved: true}, false},
		// Fields other than the two read are ignored: no Create, Update or Delete runs.
		{"Ready False, ResourceExists false, not up to date", prv1.Unavailable(), ExternalObservation{ResourceExists: false}, true},
		{"Ready True, ResourceExists true only", readyAtThisSpec, ExternalObservation{ResourceExists: true}, false},
	}
	for _, kind := range []digKind{digOpted, digGenOnly} {
		for _, tc := range cases {
			t.Run(kind.String()+"/"+tc.name, func(t *testing.T) {
				w := newDigWorld(kind, nil)
				var calls writeCalls
				err := w.run(t, genScript{connector: calls.recording(assessed(tc.ready, tc.obs), nil)})
				if err == nil {
					t.Fatal("Reconcile returned no error, want the Observe error")
				}
				if calls.total() != 0 {
					t.Errorf("writes: create=%d update=%d delete=%d, want none", calls.create.Load(), calls.update.Load(), calls.del.Load())
				}
				got := w.stored()
				if !got.wrote {
					t.Fatal("the pass wrote no status")
				}
				if got.sync.Reason != prv1.ReasonReconcileError {
					t.Errorf("Synced reason = %q, want %q", got.sync.Reason, prv1.ReasonReconcileError)
				}
				if got.ready.Reason != tc.ready.Reason || got.ready.Status != tc.ready.Status {
					t.Errorf("Ready = %s/%s, want the provider's %s/%s", got.ready.Status, got.ready.Reason, tc.ready.Status, tc.ready.Reason)
				}
				want := int64(genBefore)
				if tc.wantRecorded {
					want = genRead
				}
				if got.obsGen != want {
					t.Errorf("observedGeneration = %d, want %d", got.obsGen, want)
				}
				if kind == digOpted {
					if wantStamp := digestOf(got.anns); got.stamp != wantStamp || got.stamp == storedStamp {
						t.Errorf("stamp = %q, want a fresh one, %q: the pass is judged", got.stamp, wantStamp)
					}
				}
			})
		}
	}
}

// A ReadyAssessed Observe error with Ready True and a stored Ready that differs:
// the digest is stamped, not cleared, whatever Ready did.
func TestReadyAssessedObserveErrorStampsWhenReadyChanged(t *testing.T) {
	w := newDigWorld(digOpted, nil)
	w.ready = prv1.Unavailable()
	var calls writeCalls
	if err := w.run(t, genScript{connector: calls.recording(assessed(readyAtThisSpec, ExternalObservation{}), nil)}); err == nil {
		t.Fatal("want the Observe error")
	}
	got := w.stored()
	if want := digestOf(got.anns); got.stamp != want || got.stamp == storedStamp {
		t.Errorf("stamp = %q, want %q", got.stamp, want)
	}
}

// Unchanged: a plain Observe error is unjudged. No generation; the digest is
// cleared because Ready changed (NotObserved next to the stored True).
func TestPlainObserveErrorStaysUnjudged(t *testing.T) {
	for _, kind := range []digKind{digOpted, digGenOnly} {
		t.Run(kind.String(), func(t *testing.T) {
			w := newDigWorld(kind, nil)
			var calls writeCalls
			observe := func(mg resource.Managed) (ExternalObservation, error) {
				// Even with Ready set and an observation, a plain error is unjudged.
				mg.SetConditions(prv1.Unavailable())
				return ExternalObservation{ResourceUpToDate: true}, errGen
			}
			if err := w.run(t, genScript{connector: calls.recording(observe, nil)}); err == nil {
				t.Fatal("want the Observe error")
			}
			got := w.stored()
			if got.obsGen != genBefore {
				t.Errorf("observedGeneration = %d, want %d unchanged", got.obsGen, genBefore)
			}
			if got.ready.Reason != prv1.ReasonNotObserved {
				t.Errorf("Ready reason = %q, want %q", got.ready.Reason, prv1.ReasonNotObserved)
			}
			if kind == digOpted && got.stamp != "" {
				t.Errorf("stamp = %q, want it cleared: Ready changed and nothing was judged", got.stamp)
			}
			if calls.total() != 0 {
				t.Errorf("writes ran: %d", calls.total())
			}
		})
	}
}

// A plain Observe error with Ready unchanged leaves the stamp, as before.
func TestPlainObserveErrorLeavesTheStampWhenReadyIsTheSame(t *testing.T) {
	w := newDigWorld(digOpted, nil)
	w.ready = prv1.NotObserved()
	var calls writeCalls
	observe := func(resource.Managed) (ExternalObservation, error) { return ExternalObservation{}, errGen }
	if err := w.run(t, genScript{connector: calls.recording(observe, nil)}); err == nil {
		t.Fatal("want the Observe error")
	}
	got := w.stored()
	if got.stamp != storedStamp || got.obsGen != genBefore {
		t.Errorf("stamp = %q, observedGeneration = %d, want %q and %d untouched", got.stamp, got.obsGen, storedStamp, genBefore)
	}
}

// Unchanged: a Connect error, ReadyAssessed or not, returns no observation and
// is unjudged. Ready is left as the provider set it (ReadyAssessed) or reset to
// NotObserved (plain); neither records a generation.
func TestConnectErrorStaysUnjudged(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		wantReady prv1.ConditionReason
		wantStamp string
	}{
		// Ready is unchanged by a ReadyAssessed Connect error: the stored stamp stays.
		{"ReadyAssessed", ReadyAssessed(errGen), readyAtThisSpec.Reason, storedStamp},
		// A plain one changes Ready to NotObserved: the stamp is cleared.
		{"plain", errGen, prv1.ReasonNotObserved, ""},
	} {
		for _, kind := range []digKind{digOpted, digGenOnly} {
			t.Run(tc.name+"/"+kind.String(), func(t *testing.T) {
				w := newDigWorld(kind, nil)
				var calls writeCalls
				if err := w.run(t, genScript{connector: calls.recording(nil, tc.err)}); err == nil {
					t.Fatal("want the Connect error")
				}
				got := w.stored()
				if got.obsGen != genBefore {
					t.Errorf("observedGeneration = %d, want %d unchanged", got.obsGen, genBefore)
				}
				if got.ready.Reason != tc.wantReady {
					t.Errorf("Ready reason = %q, want %q", got.ready.Reason, tc.wantReady)
				}
				if kind == digOpted && got.stamp != tc.wantStamp {
					t.Errorf("stamp = %q, want %q", got.stamp, tc.wantStamp)
				}
				if calls.total() != 0 {
					t.Errorf("writes ran: %d", calls.total())
				}
			})
		}
	}
}

// A ReadyAssessed Connect error with a stored Ready that is not True still
// records nothing: Connect returns no observation, so the pass is unjudged.
func TestReadyAssessedConnectErrorWithReadyNotTrueRecordsNothing(t *testing.T) {
	for _, kind := range []digKind{digOpted, digGenOnly} {
		t.Run(kind.String(), func(t *testing.T) {
			w := newDigWorld(kind, nil)
			w.ready = prv1.Unavailable()
			var calls writeCalls
			if err := w.run(t, genScript{connector: calls.recording(nil, ReadyAssessed(errGen))}); err == nil {
				t.Fatal("want the Connect error")
			}
			got := w.stored()
			if got.obsGen != genBefore {
				t.Errorf("observedGeneration = %d, want %d unchanged", got.obsGen, genBefore)
			}
			if calls.total() != 0 {
				t.Errorf("writes ran: %d", calls.total())
			}
		})
	}
}

// A ReadyAssessed Observe error on an object being deleted is judged like any
// other: an empty observation with Ready not True records the generation and
// stamps the digest; GenerationNotObserved keeps the generation back.
func TestReadyAssessedObserveErrorOnADeletingObject(t *testing.T) {
	for _, kind := range []digKind{digOpted, digGenOnly} {
		for _, tc := range []struct {
			name         string
			obs          ExternalObservation
			wantRecorded bool
		}{
			{"empty observation", ExternalObservation{}, true},
			{"GenerationNotObserved", ExternalObservation{GenerationNotObserved: true}, false},
		} {
			t.Run(kind.String()+"/"+tc.name, func(t *testing.T) {
				w := newDigWorld(kind, nil)
				w.deleting = true
				var calls writeCalls
				if err := w.run(t, genScript{connector: calls.recording(assessed(prv1.Unavailable(), tc.obs), nil)}); err == nil {
					t.Fatal("want the Observe error")
				}
				if calls.total() != 0 {
					t.Errorf("writes ran: %d", calls.total())
				}
				got := w.stored()
				want := int64(genBefore)
				if tc.wantRecorded {
					want = genRead
				}
				if got.obsGen != want {
					t.Errorf("observedGeneration = %d, want %d", got.obsGen, want)
				}
				if kind == digOpted {
					if wantStamp := digestOf(got.anns); got.stamp != wantStamp || got.stamp == storedStamp {
						t.Errorf("stamp = %q, want a fresh one, %q", got.stamp, wantStamp)
					}
				}
			})
		}
	}
}

// Unchanged: a kind that is neither a GenerationObserver nor an
// AnnotationsDigestObserver gets the same conditions and status as before.
func TestReadyAssessedObserveErrorOnAKindWithoutTheInterfaces(t *testing.T) {
	w := newDigWorld(digPlain, nil)
	var calls writeCalls
	if err := w.run(t, genScript{connector: calls.recording(assessed(prv1.Unavailable(), ExternalObservation{ResourceUpToDate: true}), nil)}); err == nil {
		t.Fatal("want the Observe error")
	}
	got := w.stored()
	if !got.wrote || got.obsGen != genBefore {
		t.Errorf("wrote = %v, observedGeneration = %d, want a write with %d untouched", got.wrote, got.obsGen, genBefore)
	}
	if got.ready.Status != metav1.ConditionFalse || got.ready.Reason != prv1.Unavailable().Reason {
		t.Errorf("Ready = %s/%s, want the provider's", got.ready.Status, got.ready.Reason)
	}
	if got.sync.Reason != prv1.ReasonReconcileError {
		t.Errorf("Synced reason = %q, want %q", got.sync.Reason, prv1.ReasonReconcileError)
	}
	if calls.total() != 0 {
		t.Errorf("writes ran: %d", calls.total())
	}
}
