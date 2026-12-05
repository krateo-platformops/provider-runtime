package reconciler

// These tests pin status.observedGeneration: the reconciler records the
// metadata.generation a pass read, for a kind that implements
// resource.GenerationObserver, on every status write of a pass whose external
// Observe returned without error, and writes it on no other pass.
//
// The world: the object the mock API server returns has generation 5 on the
// pass's first Get and one more on every later Get (a spec edit that lands
// mid-pass, seen by any re-read), and status.observedGeneration 2 with Ready
// True from an earlier pass. A pass that records its generation must store 5,
// never a later one.

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	prv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
	"github.com/krateo-platformops/provider-runtime/pkg/meta"
	"github.com/krateo-platformops/provider-runtime/pkg/ratelimit"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
	"github.com/krateo-platformops/provider-runtime/pkg/resource/fake"
	"github.com/krateo-platformops/provider-runtime/pkg/test"
)

const (
	genRead   int64 = 5 // the generation of the pass's first read
	genBefore int64 = 2 // status.observedGeneration an earlier pass left
)

// plainManaged is a managed kind that does not implement
// resource.GenerationObserver: its status is a field, so the methods of
// ConditionedStatus are not promoted to it.
type plainManaged struct {
	metav1.ObjectMeta
	Status genStatus `json:"status"` // carries the field, but the type has no methods for it
}

func (m *plainManaged) GetObjectKind() schema.ObjectKind { return schema.EmptyObjectKind }
func (m *plainManaged) DeepCopyObject() runtime.Object {
	out := &plainManaged{}
	j, err := json.Marshal(m)
	if err != nil {
		panic(err)
	}
	_ = json.Unmarshal(j, out)
	return out
}
func (m *plainManaged) GetCondition(ct prv1.ConditionType) prv1.Condition {
	return m.Status.GetCondition(ct)
}
func (m *plainManaged) SetConditions(c ...prv1.Condition) { m.Status.SetConditions(c...) }

// genManaged is a managed kind that opts in: its own status declares
// observedGeneration beside the inlined ConditionedStatus, and the managed type
// implements resource.GenerationObserver over it.
type genManaged struct {
	metav1.ObjectMeta
	Status genStatus `json:"status"`
}

type genStatus struct {
	prv1.ConditionedStatus `json:",inline"`
	ObservedGeneration     int64 `json:"observedGeneration,omitempty"`
}

func (m *genManaged) GetObjectKind() schema.ObjectKind { return schema.EmptyObjectKind }
func (m *genManaged) DeepCopyObject() runtime.Object {
	out := &genManaged{}
	j, err := json.Marshal(m)
	if err != nil {
		panic(err)
	}
	_ = json.Unmarshal(j, out)
	return out
}
func (m *genManaged) GetCondition(ct prv1.ConditionType) prv1.Condition {
	return m.Status.GetCondition(ct)
}
func (m *genManaged) SetConditions(c ...prv1.Condition) { m.Status.SetConditions(c...) }
func (m *genManaged) GetObservedGeneration() int64      { return m.Status.ObservedGeneration }
func (m *genManaged) SetObservedGeneration(g int64)     { m.Status.ObservedGeneration = g }

var _ resource.GenerationObserver = &genManaged{}

// genWorld is a mock API server for one object.
type genWorld struct {
	mu        sync.Mutex
	gets      int
	statusUps int
	anns      map[string]string
	deleting  bool
	plain     bool
	persisted client.Object
}

func (w *genWorld) client() *test.MockClient {
	return &test.MockClient{
		MockGet: func(_ context.Context, key client.ObjectKey, obj client.Object) error {
			w.mu.Lock()
			defer w.mu.Unlock()
			gen := genRead + int64(w.gets)
			w.gets++
			anns := map[string]string{}
			for k, v := range w.anns {
				anns[k] = v
			}
			var ts *metav1.Time
			if w.deleting {
				n := metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
				ts = &n
			}
			switch o := obj.(type) {
			case *genManaged:
				o.ObjectMeta = metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, UID: types.UID("uid-" + key.Name), Generation: gen, Annotations: anns, DeletionTimestamp: ts}
				o.Status.ObservedGeneration = genBefore
				o.SetConditions(fixedReady)
			case *plainManaged:
				o.ObjectMeta = metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, UID: types.UID("uid-" + key.Name), Generation: gen, Annotations: anns, DeletionTimestamp: ts}
				o.Status.ObservedGeneration = genBefore
				o.SetConditions(fixedReady)
			}
			return nil
		},
		MockUpdate: func(context.Context, client.Object, ...client.UpdateOption) error { return nil },
		MockStatusUpdate: func(_ context.Context, obj client.Object, _ ...client.SubResourceUpdateOption) error {
			w.mu.Lock()
			defer w.mu.Unlock()
			w.statusUps++
			w.persisted = obj.DeepCopyObject().(client.Object)
			return nil
		},
	}
}

func (w *genWorld) stored() (obsGen int64, ready prv1.Condition, wrote bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch o := w.persisted.(type) {
	case *genManaged:
		return o.Status.ObservedGeneration, o.GetCondition(prv1.TypeReady), true
	case *plainManaged:
		return o.Status.ObservedGeneration, o.GetCondition(prv1.TypeReady), true
	}
	return 0, prv1.Condition{}, false
}

// genScript scripts the ExternalClient of one pass.
type genScript struct {
	observe                                  func(mg resource.Managed) (ExternalObservation, error)
	connectErr, createErr, updateErr, delErr error
	finalizerErr                             error
	opts                                     []ReconcilerOption
	connector                                ExternalConnecter // replaces the default one
}

var errGen = errors.New("boom")

// observeAs sets Ready as a provider does and reports the resource.
func observeAs(ready prv1.Condition, exists, upToDate bool) func(resource.Managed) (ExternalObservation, error) {
	return func(mg resource.Managed) (ExternalObservation, error) {
		mg.SetConditions(ready)
		return ExternalObservation{ResourceExists: exists, ResourceUpToDate: upToDate}, nil
	}
}

var readyAtThisSpec = prv1.Condition{
	Type: prv1.TypeReady, Status: metav1.ConditionTrue, Reason: "ObservedAtThisSpec", Message: "observed at the pass's spec",
	LastTransitionTime: metav1.NewTime(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)),
}

func (w *genWorld) run(t *testing.T, s genScript) (reconcile.Result, error) {
	t.Helper()
	var obj client.Object = &genManaged{}
	if w.plain {
		obj = &plainManaged{}
	}
	conn := s.connector
	if conn == nil {
		conn = ExternalConnectorFn(func(context.Context, resource.Managed) (ExternalClient, error) {
			if s.connectErr != nil {
				return nil, s.connectErr
			}
			return &ExternalClientFns{
				ObserveFn: func(_ context.Context, mg resource.Managed) (ExternalObservation, error) { return s.observe(mg) },
				CreateFn:  func(context.Context, resource.Managed) error { return s.createErr },
				UpdateFn:  func(context.Context, resource.Managed) error { return s.updateErr },
				DeleteFn:  func(context.Context, resource.Managed) error { return s.delErr },
			}, nil
		})
	}
	mgr := &fake.Manager{Client: w.client(), Scheme: fake.SchemeWith(obj)}
	r := NewReconciler(mgr, resource.ManagedKind(fake.GVK(obj)), append([]ReconcilerOption{
		WithExternalConnecter(conn),
		WithFinalizer(resource.FinalizerFns{
			AddFinalizerFn:    func(context.Context, resource.Object) error { return s.finalizerErr },
			RemoveFinalizerFn: func(context.Context, resource.Object) error { return nil },
		}),
	}, s.opts...)...)
	return r.Reconcile(context.Background(), request("obj"))
}

func policyAnn(mp string) map[string]string {
	return map[string]string{meta.AnnotationKeyManagementPolicy: mp}
}

// TestObservedGenerationPaths: for every class of pass, whether the
// generation the pass read is recorded.
func TestObservedGenerationPaths(t *testing.T) {
	throttledGov := func(key string) *ratelimit.Governor {
		g := newGovernor(t, ratelimit.Options{MaxConcurrentReconciles: 2})
		g.Observe(context.Background(), ratelimit.Signal{Key: key, Throttled: true, RetryAfter: time.Minute})
		return g
	}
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

	upToDate := observeAs(readyAtThisSpec, true, true)
	drifted := observeAs(readyAtThisSpec, true, false)
	absent := observeAs(prv1.Unavailable(), false, false)
	driftedFalse := observeAs(prv1.Unavailable(), true, false)
	readyTrueAtThisSpec := func(c prv1.Condition) bool {
		return c.Status == metav1.ConditionTrue && c.Reason == readyAtThisSpec.Reason
	}

	cases := []struct {
		name     string
		anns     map[string]string
		deleting bool
		s        genScript
		wantSet  bool // the pass records genRead
		wantErr  bool
		wantNoWr bool // the pass writes no status at all
		ready    func(prv1.Condition) bool
	}{
		// After a successful Observe: recorded.
		{name: "up to date", s: genScript{observe: upToDate}, wantSet: true},
		{name: "create", s: genScript{observe: absent}, wantSet: true},
		{name: "create, withheld by policy", anns: policyAnn("observe,update"), s: genScript{observe: absent}, wantSet: true},
		{name: "absent, observe-only", anns: policyAnn("observe"), s: genScript{observe: absent}, wantSet: true, wantErr: true},
		// Ready=True beside UpdateWithheldByPolicy is the runtime's verdict on this spec: recorded.
		{name: "update, withheld by policy", anns: policyAnn("observe,create"), s: genScript{observe: drifted}, wantSet: true,
			ready: func(c prv1.Condition) bool {
				return c.Status == metav1.ConditionTrue && c.Reason == prv1.ReasonUpdateWithheldByPolicy
			}},
		// Observe's Ready is not True: it can't be misread as healthy, so the generation is recorded.
		{name: "update, Ready=False from Observe", s: genScript{observe: driftedFalse}, wantSet: true},
		{name: "update error, Ready=False from Observe", s: genScript{observe: driftedFalse, updateErr: errGen}, wantSet: true, wantErr: true},
		{name: "finalizer error, Ready=False from Observe", s: genScript{observe: driftedFalse, finalizerErr: errGen}, wantSet: true, wantErr: true},
		{name: "delete", deleting: true, s: genScript{observe: observeAs(prv1.Available(), true, true)}, wantSet: true},
		{name: "delete, drifted", deleting: true, s: genScript{observe: observeAs(prv1.Available(), true, false)}, wantSet: true},
		{name: "delete error", deleting: true, s: genScript{observe: observeAs(prv1.Available(), true, true), delErr: errGen}, wantSet: true, wantErr: true,
			ready: func(c prv1.Condition) bool { return c.Reason == prv1.ReasonDeleting }},
		{name: "create error", s: genScript{observe: absent, createErr: errGen}, wantSet: true, wantErr: true,
			ready: func(c prv1.Condition) bool { return c.Reason == prv1.ReasonCreating }},

		// Ready=True that Observe reported as not matching the spec (out of date): the generation
		// stays behind, whether Update succeeds, fails, or the finalizer cannot be added. The next
		// pass, whose Observe reports up to date, advances it.
		{name: "update succeeds, Ready=True and out of date", s: genScript{observe: drifted}, ready: readyTrueAtThisSpec},
		{name: "update error, Ready=True and out of date", s: genScript{observe: drifted, updateErr: errGen}, wantErr: true, ready: readyTrueAtThisSpec},
		{name: "finalizer error, Ready=True and out of date", s: genScript{observe: drifted, finalizerErr: errGen}, wantErr: true, ready: readyTrueAtThisSpec},

		// Before Observe, or Observe failed: unchanged.
		{name: "paused", anns: map[string]string{meta.AnnotationKeyReconciliationPaused: "true"}, s: genScript{observe: upToDate}},
		{name: "orphan deletion returns before Observe", deleting: true, anns: map[string]string{meta.AnnotationKeyDeletionPolicy: meta.DeletionPolicyOrphan},
			s: genScript{observe: upToDate}, wantNoWr: true},
		{name: "Connect error", s: genScript{connectErr: errGen}, wantErr: true},
		{name: "Observe error", s: genScript{observe: func(resource.Managed) (ExternalObservation, error) { return ExternalObservation{}, errGen }}, wantErr: true},
		{name: "deferred before Connect", anns: map[string]string{keyAnnotation: "k"}, s: genScript{opts: []ReconcilerOption{WithRateLimitGovernor(throttledGov("k"))},
			connector: keyed(func() (ExternalClient, error) { return scripted(upToDate), nil })}},
		{name: "deferred before Observe", s: genScript{opts: []ReconcilerOption{WithRateLimitGovernor(throttledGov("c"))},
			connector: ExternalConnectorFn(func(context.Context, resource.Managed) (ExternalClient, error) {
				return &keyedClient{ExternalClientFns: *scripted(upToDate), key: func(resource.Managed) (string, error) { return "c", nil }}, nil
			})}},
		// Filled in below: the Observe of the pass throttles the key, so the gate before Create defers.
		{name: "deferred after Observe, before Create"},
	}
	for _, plain := range []bool{false, true} {
		for _, tc := range cases {
			name := tc.name
			if plain {
				name += "/kind without the interface"
			}
			t.Run(name, func(t *testing.T) {
				w := &genWorld{anns: tc.anns, deleting: tc.deleting, plain: plain}
				s := tc.s
				if tc.name == "deferred after Observe, before Create" {
					g := newGovernor(t, ratelimit.Options{MaxConcurrentReconciles: 2})
					s.opts = []ReconcilerOption{WithRateLimitGovernor(g)}
					s.connector = keyed(func() (ExternalClient, error) {
						return scripted(func(mg resource.Managed) (ExternalObservation, error) {
							g.Observe(context.Background(), ratelimit.Signal{Key: "k", Throttled: true, RetryAfter: time.Minute})
							mg.SetConditions(prv1.Unavailable())
							return ExternalObservation{}, nil
						}), nil
					})
					w.anns = map[string]string{keyAnnotation: "k"}
				}
				_, err := w.run(t, s)
				if (err != nil) != tc.wantErr {
					t.Fatalf("Reconcile error = %v, want error: %v", err, tc.wantErr)
				}
				got, ready, wrote := w.stored()
				if tc.wantNoWr {
					if wrote {
						t.Fatalf("the pass wrote a status, want none")
					}
					return
				}
				if !wrote {
					t.Fatalf("the pass wrote no status")
				}
				if tc.ready != nil && !tc.ready(ready) {
					t.Errorf("stored Ready = %s/%s (%q), not the one this pass leaves", ready.Status, ready.Reason, ready.Message)
				}
				switch {
				case plain:
					// The kind doesn't opt in: the field is never touched (it can't be), and the pass is the same.
					if got != genBefore {
						t.Errorf("observedGeneration = %d on a kind without the interface, want %d untouched", got, genBefore)
					}
				case tc.wantSet:
					if got != genRead {
						t.Errorf("observedGeneration = %d, want %d: the generation the pass read", got, genRead)
					}
				default:
					if got != genBefore {
						t.Errorf("observedGeneration = %d, want %d unchanged", got, genBefore)
					}
				}
			})
		}
	}
}

// A provider's Observe that refuses (Ready=False, any reason) inside a
// successful Observe: the generation is recorded whether the runtime goes on to
// Update (which succeeds) or the policy withholds the Update, and Ready is the
// one the provider set.
func TestObservedGenerationAfterARefusalInsideObserve(t *testing.T) {
	refused := prv1.Condition{Type: prv1.TypeReady, Status: metav1.ConditionFalse, Reason: "BlockedUntilSpecChange", Message: "the spec cannot be applied",
		LastTransitionTime: metav1.NewTime(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))}
	cases := []struct {
		name       string
		anns       map[string]string
		wantUpdate bool
	}{
		{name: "Update runs and succeeds", wantUpdate: true},
		{name: "Update withheld by policy", anns: policyAnn("observe,create")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := &genWorld{anns: tc.anns}
			updates := 0
			conn := ExternalConnectorFn(func(context.Context, resource.Managed) (ExternalClient, error) {
				return &ExternalClientFns{
					ObserveFn: func(_ context.Context, mg resource.Managed) (ExternalObservation, error) {
						mg.SetConditions(refused)
						return ExternalObservation{ResourceExists: true, ResourceUpToDate: false}, nil
					},
					UpdateFn: func(context.Context, resource.Managed) error { updates++; return nil },
				}, nil
			})
			if _, err := w.run(t, genScript{connector: conn}); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if (updates == 1) != tc.wantUpdate {
				t.Fatalf("Update calls = %d, want it called: %v", updates, tc.wantUpdate)
			}
			got, ready, wrote := w.stored()
			if !wrote {
				t.Fatal("no status written")
			}
			if got != genRead {
				t.Errorf("observedGeneration = %d, want %d", got, genRead)
			}
			if ready.Status != metav1.ConditionFalse || ready.Reason != "BlockedUntilSpecChange" {
				t.Errorf("stored Ready = %s/%s, want the provider's False/BlockedUntilSpecChange", ready.Status, ready.Reason)
			}
		})
	}
}

// On a real API server, where the CRD carries status.observedGeneration (the
// widget CRD preserves unknown fields), the value persists: a pass records the
// generation it read, a spec edit moves the generation on, a pass whose Observe
// fails leaves the stored value behind it, and the next successful pass catches up.
func TestObservedGenerationPersistsOnAnAPIServer(t *testing.T) {
	requireTraceAPIServer(t)
	key := createLiveWidget(t, "observedgen", nil)
	p := &widgetProvider{ops: &apiOps{}}
	r := liveReconciler(traceClient, p)

	// The first pass has work to do (Ready=True, out of date, then Update): the generation stays
	// behind. The second observes the resource up to date and records it.
	mustReconcile(t, r, "observedgen")
	w := liveWidget(t, key)
	if w.Generation < 1 || w.Status.ObservedGeneration != 0 {
		t.Fatalf("after the first pass observedGeneration = %d, generation = %d; want it behind (0) beside Ready=True and an Update", w.Status.ObservedGeneration, w.Generation)
	}
	mustReconcile(t, r, "observedgen")
	w = liveWidget(t, key)
	if w.Status.ObservedGeneration != w.Generation {
		t.Fatalf("after the second pass observedGeneration = %d, generation = %d; want them equal and set", w.Status.ObservedGeneration, w.Generation)
	}
	first := w.Generation

	w.Spec.Wanted = "something-else"
	if err := traceClient.Update(context.Background(), w); err != nil {
		t.Fatal(err)
	}
	if w = liveWidget(t, key); w.Generation <= first {
		t.Fatalf("the spec edit left generation at %d, want it above %d", w.Generation, first)
	}

	p.observeErr = errGen
	if _, err := r.Reconcile(context.Background(), reqFor("observedgen")); err == nil {
		t.Fatal("want the Observe error")
	}
	w = liveWidget(t, key)
	if w.Status.ObservedGeneration != first {
		t.Errorf("after a failed Observe observedGeneration = %d, want %d (generation is %d)", w.Status.ObservedGeneration, first, w.Generation)
	}

	// The edited spec is out of date at Observe and Ready=True: the pass updates, and the
	// generation stays behind until the next pass observes it up to date.
	p.observeErr = nil
	mustReconcile(t, r, "observedgen")
	if w = liveWidget(t, key); w.Status.ObservedGeneration != first {
		t.Errorf("after the pass that updated observedGeneration = %d, want %d (generation is %d)", w.Status.ObservedGeneration, first, w.Generation)
	}
	mustReconcile(t, r, "observedgen")
	if w = liveWidget(t, key); w.Status.ObservedGeneration != w.Generation {
		t.Errorf("after the next pass observedGeneration = %d, want the generation %d", w.Status.ObservedGeneration, w.Generation)
	}
}
