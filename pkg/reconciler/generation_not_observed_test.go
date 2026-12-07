package reconciler

// These tests pin ExternalObservation.GenerationNotObserved: when Observe sets
// it, no write of the pass records status.observedGeneration, whatever Ready
// is and whichever path the pass takes after Observe. The annotations digest is
// still stamped. The world is the one of the digest tests: generation genRead,
// stored observedGeneration genBefore, so a stamp would be visible.

import (
	"context"
	"testing"
	"time"

	prv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
	"github.com/krateo-platformops/provider-runtime/pkg/meta"
	"github.com/krateo-platformops/provider-runtime/pkg/ratelimit"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
)

// notObserved wraps an Observe so that it also sets GenerationNotObserved.
func notObserved(f func(resource.Managed) (ExternalObservation, error)) func(resource.Managed) (ExternalObservation, error) {
	return func(mg resource.Managed) (ExternalObservation, error) {
		o, err := f(mg)
		o.GenerationNotObserved = true
		return o, err
	}
}

func TestGenerationNotObservedRecordsNothing(t *testing.T) {
	keyed := func(connect func() (ExternalClient, error)) ExternalConnecter {
		return &keyedConnector{key: func(resource.Managed) (string, error) { return "k", nil },
			connect: func(context.Context, resource.Managed) (ExternalClient, error) { return connect() }}
	}
	scripted := func(observe func(resource.Managed) (ExternalObservation, error)) *ExternalClientFns {
		return &ExternalClientFns{
			ObserveFn: func(_ context.Context, mg resource.Managed) (ExternalObservation, error) { return observe(mg) },
			CreateFn:  func(context.Context, resource.Managed) error { return nil },
			UpdateFn:  func(context.Context, resource.Managed) error { return nil },
			DeleteFn:  func(context.Context, resource.Managed) error { return nil },
		}
	}
	cases := []struct {
		name     string
		anns     map[string]string
		deleting bool
		s        func() genScript
		wantErr  bool
	}{
		{name: "Ready not True, up to date", s: func() genScript {
			return genScript{observe: notObserved(observeAs(prv1.Unavailable(), true, true))}
		}},
		{name: "Ready not True, drifted, Update", s: func() genScript {
			return genScript{observe: notObserved(observeAs(prv1.Unavailable(), true, false))}
		}},
		{name: "Ready True and up to date", s: func() genScript {
			return genScript{observe: notObserved(observeAs(readyAtThisSpec, true, true))}
		}},
		{name: "after Create", s: func() genScript {
			return genScript{observe: notObserved(observeAs(prv1.Unavailable(), false, false))}
		}},
		{name: "after Update", s: func() genScript {
			return genScript{observe: notObserved(observeAs(prv1.Unavailable(), true, false))}
		}},
		{name: "Update withheld by policy", anns: policyAnn("observe,create"), s: func() genScript {
			return genScript{observe: notObserved(observeAs(readyAtThisSpec, true, false))}
		}},
		{name: "create withheld by policy", anns: policyAnn("observe,update"), s: func() genScript {
			return genScript{observe: notObserved(observeAs(prv1.Unavailable(), false, false))}
		}},
		{name: "Create error", wantErr: true, s: func() genScript {
			return genScript{observe: notObserved(observeAs(prv1.Unavailable(), false, false)), createErr: errGen}
		}},
		{name: "Update error", wantErr: true, s: func() genScript {
			return genScript{observe: notObserved(observeAs(prv1.Unavailable(), true, false)), updateErr: errGen}
		}},
		{name: "finalizer error", wantErr: true, s: func() genScript {
			return genScript{observe: notObserved(observeAs(prv1.Unavailable(), true, false)), finalizerErr: errGen}
		}},
		{name: "deleting object", deleting: true, s: func() genScript {
			return genScript{observe: notObserved(observeAs(prv1.Available(), true, true))}
		}},
		{name: "deleting object, Delete error", deleting: true, wantErr: true, s: func() genScript {
			return genScript{observe: notObserved(observeAs(prv1.Available(), true, true)), delErr: errGen}
		}},
		{name: "deferred after Observe, before Create", anns: map[string]string{keyAnnotation: "k"}, s: func() genScript {
			g := newGovernor(t, ratelimit.Options{MaxConcurrentReconciles: 2})
			return genScript{opts: []ReconcilerOption{WithRateLimitGovernor(g)},
				connector: keyed(func() (ExternalClient, error) {
					return scripted(notObserved(func(mg resource.Managed) (ExternalObservation, error) {
						g.Observe(context.Background(), ratelimit.Signal{Key: "k", Throttled: true, RetryAfter: time.Minute})
						mg.SetConditions(prv1.Unavailable())
						return ExternalObservation{}, nil
					})), nil
				})}
		}},
	}
	for _, kind := range []digKind{digOpted, digGenOnly} {
		for _, tc := range cases {
			t.Run(kind.String()+"/"+tc.name, func(t *testing.T) {
				w := newDigWorld(kind, tc.anns)
				w.deleting = tc.deleting
				err := w.run(t, tc.s())
				if (err != nil) != tc.wantErr {
					t.Fatalf("Reconcile error = %v, want error: %v", err, tc.wantErr)
				}
				got := w.stored()
				if !got.wrote {
					t.Fatal("the pass wrote no status")
				}
				if got.obsGen != genBefore {
					t.Errorf("observedGeneration = %d, want %d unchanged: Observe said the verdict is not of this spec", got.obsGen, genBefore)
				}
				if kind == digOpted {
					if want := digestOf(got.anns); got.stamp != want || got.stamp == storedStamp {
						t.Errorf("stamp = %q, want a fresh one, %q: the digest is stamped regardless", got.stamp, want)
					}
				}
			})
		}
	}
}

// With the field unset the same passes record the generation as they always did.
func TestGenerationNotObservedUnsetKeepsTheRule(t *testing.T) {
	for _, kind := range []digKind{digOpted, digGenOnly} {
		t.Run(kind.String(), func(t *testing.T) {
			w := newDigWorld(kind, map[string]string{meta.AnnotationKeyManagementPolicy: "observe,create,update,delete"})
			if err := w.run(t, genScript{observe: observeAs(prv1.Unavailable(), true, true)}); err != nil {
				t.Fatal(err)
			}
			if got := w.stored(); got.obsGen != genRead {
				t.Errorf("observedGeneration = %d, want %d: unset keeps today's rule", got.obsGen, genRead)
			}
		})
	}
}

// A kind that is not a GenerationObserver is untouched by the field.
func TestGenerationNotObservedOnAKindWithoutTheInterface(t *testing.T) {
	w := newDigWorld(digPlain, nil)
	if err := w.run(t, genScript{observe: notObserved(observeAs(prv1.Unavailable(), true, true))}); err != nil {
		t.Fatal(err)
	}
	if got := w.stored(); !got.wrote || got.obsGen != genBefore {
		t.Errorf("wrote = %v, observedGeneration = %d, want a write with %d untouched", got.wrote, got.obsGen, genBefore)
	}
}
