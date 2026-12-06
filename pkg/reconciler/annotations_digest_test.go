package reconciler

// These tests pin status.observedAnnotationsDigest, the stamp of the judged
// annotations (resource.AnnotationsDigestObserver), and the Ready forms a kind
// that opts in gets (paused with a spec change pending, an invalid policy).
//
// The world: the object the mock API server returns has generation 5,
// status.observedGeneration 2 (or the value a case names), Ready
// readyAtThisSpec (True) and a stored stamp of "sha256:stored", with the
// annotations a case names. One Reconcile call per case, against that object;
// the status write it makes is what the case reads back.

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/conditions"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	prv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
	"github.com/krateo-platformops/provider-runtime/pkg/meta"
	"github.com/krateo-platformops/provider-runtime/pkg/ratelimit"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
	"github.com/krateo-platformops/provider-runtime/pkg/resource/fake"
	"github.com/krateo-platformops/provider-runtime/pkg/test"
)

const storedStamp = "sha256:stored"

// digManaged is a kind that opts into the annotations digest (and so into
// observedGeneration): its own status declares both fields.
type digManaged struct {
	metav1.ObjectMeta
	Status digStatus `json:"status"`
}

type digStatus struct {
	prv1.ConditionedStatus    `json:",inline"`
	ObservedGeneration        int64  `json:"observedGeneration,omitempty"`
	ObservedAnnotationsDigest string `json:"observedAnnotationsDigest,omitempty"`
}

func (m *digManaged) GetObjectKind() schema.ObjectKind { return schema.EmptyObjectKind }

// DeepCopyObject copies as generated code does, so a time keeps its monotonic
// reading: a JSON round trip drops it, and a copy would then never DeepEqual
// the object it was taken from (the governor's pristine comparison needs it to).
func (m *digManaged) DeepCopyObject() runtime.Object {
	out := &digManaged{ObjectMeta: *m.DeepCopy(), Status: m.Status}
	out.Status.Conditions = append([]prv1.Condition(nil), m.Status.Conditions...)
	return out
}
func (m *digManaged) GetCondition(ct prv1.ConditionType) prv1.Condition {
	return m.Status.GetCondition(ct)
}
func (m *digManaged) SetConditions(c ...prv1.Condition)    { m.Status.SetConditions(c...) }
func (m *digManaged) GetObservedGeneration() int64         { return m.Status.ObservedGeneration }
func (m *digManaged) SetObservedGeneration(g int64)        { m.Status.ObservedGeneration = g }
func (m *digManaged) GetObservedAnnotationsDigest() string { return m.Status.ObservedAnnotationsDigest }
func (m *digManaged) SetObservedAnnotationsDigest(d string) {
	m.Status.ObservedAnnotationsDigest = d
}

var _ resource.AnnotationsDigestObserver = &digManaged{}

// The kinds a case runs on. digOpted opts into the digest. digGenOnly
// (genManaged) implements GenerationObserver but not the digest, and digPlain
// (plainManaged) neither: for both, a version bump must change nothing.
type digKind int

const (
	digOpted digKind = iota
	digGenOnly
	digPlain
)

func (k digKind) String() string {
	return [...]string{"opted kind", "kind with observedGeneration only", "kind without the interfaces"}[k]
}

// digWorld is a mock API server for one object.
type digWorld struct {
	mu          sync.Mutex
	kind        digKind
	anns        map[string]string
	generation  int64
	observedGen int64
	ready       prv1.Condition
	stamp       string
	persisted   client.Object
	// deleting gives the object a deletionTimestamp; removeErr fails the
	// finalizer's removal.
	deleting  bool
	removeErr error
	// synced, when set, is the Synced condition the object is read with.
	synced *prv1.Condition
	// patches counts the metadata patches (the trace marker).
	patches int
}

func newDigWorld(kind digKind, anns map[string]string) *digWorld {
	return &digWorld{kind: kind, anns: anns, generation: genRead, observedGen: genBefore, ready: readyAtThisSpec, stamp: storedStamp}
}

func (w *digWorld) object() client.Object {
	switch w.kind {
	case digGenOnly:
		return &genManaged{}
	case digPlain:
		return &plainManaged{}
	}
	return &digManaged{}
}

func (w *digWorld) client() *test.MockClient {
	return &test.MockClient{
		MockGet: func(_ context.Context, key client.ObjectKey, obj client.Object) error {
			w.mu.Lock()
			defer w.mu.Unlock()
			anns := map[string]string{}
			for k, v := range w.anns {
				anns[k] = v
			}
			om := metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, UID: types.UID("uid-" + key.Name), Generation: w.generation, Annotations: anns, ResourceVersion: "1"}
			if w.deleting {
				ts := metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
				om.DeletionTimestamp = &ts
			}
			switch o := obj.(type) {
			case *digManaged:
				o.ObjectMeta = om
				o.Status.ObservedGeneration = w.observedGen
				o.Status.ObservedAnnotationsDigest = w.stamp
				o.SetConditions(w.ready)
				if w.synced != nil {
					o.SetConditions(*w.synced)
				}
			case *genManaged:
				o.ObjectMeta = om
				o.Status.ObservedGeneration = w.observedGen
				o.SetConditions(w.ready)
			case *plainManaged:
				o.ObjectMeta = om
				o.Status.ObservedGeneration = w.observedGen
				o.SetConditions(w.ready)
			}
			return nil
		},
		MockUpdate: func(context.Context, client.Object, ...client.UpdateOption) error { return nil },
		// A metadata write (the trace marker) moves the resourceVersion, as the API server does.
		MockPatch: func(_ context.Context, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
			w.mu.Lock()
			defer w.mu.Unlock()
			w.patches++
			obj.SetResourceVersion("2")
			return nil
		},
		MockStatusUpdate: func(_ context.Context, obj client.Object, _ ...client.SubResourceUpdateOption) error {
			w.mu.Lock()
			defer w.mu.Unlock()
			w.persisted = obj.DeepCopyObject().(client.Object)
			return nil
		},
	}
}

// digStored is what the pass's status write left.
type digStored struct {
	wrote       bool
	obsGen      int64
	stamp       string
	ready, sync prv1.Condition
	conditions  []prv1.Condition // by type order of the stored list, times zeroed
	anns        map[string]string
}

func (w *digWorld) stored() digStored {
	w.mu.Lock()
	defer w.mu.Unlock()
	var s digStored
	var cs prv1.ConditionedStatus
	switch o := w.persisted.(type) {
	case *digManaged:
		s.obsGen, s.stamp, cs, s.anns = o.Status.ObservedGeneration, o.Status.ObservedAnnotationsDigest, o.Status.ConditionedStatus, o.Annotations
	case *genManaged:
		s.obsGen, cs, s.anns = o.Status.ObservedGeneration, o.Status.ConditionedStatus, o.Annotations
	case *plainManaged:
		s.obsGen, cs, s.anns = o.Status.ObservedGeneration, o.Status.ConditionedStatus, o.Annotations
	default:
		return s
	}
	s.wrote = true
	s.ready, s.sync = cs.GetCondition(prv1.TypeReady), cs.GetCondition(prv1.TypeSynced)
	for _, c := range cs.Conditions {
		c.LastTransitionTime = metav1.Time{}
		s.conditions = append(s.conditions, c)
	}
	return s
}

func (w *digWorld) run(t *testing.T, s genScript) error {
	t.Helper()
	obj := w.object()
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
			RemoveFinalizerFn: func(context.Context, resource.Object) error { return w.removeErr },
		}),
	}, s.opts...)...)
	_, err := r.Reconcile(context.Background(), request("obj"))
	return err
}

func digestOf(anns map[string]string) string { return conditions.JudgedAnnotationsDigest(anns) }

// What a case expects of the stored stamp.
type stampWant int

const (
	stampFresh   stampWant = iota // the digest of the annotations the pass judged (the object as written, runtime writes included)
	stampCleared                  // absent
	stampLeft                     // the stored one, untouched
)

// TestAnnotationsDigestStampCases is the three-case rule of writeStatus, by the
// path of the pass: STAMP when a verdict was reached with the annotations in
// view, CLEAR when Ready changed with none, LEAVE when Ready is the one read
// and nothing was judged.
func TestAnnotationsDigestStampCases(t *testing.T) {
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
	judgedAnns := map[string]string{meta.AnnotationKeyManagementPolicy: "observe,create,update,delete", "krateo.io/hooks-unverified": "yes", keyAnnotation: "k"}

	cases := []struct {
		name    string
		anns    map[string]string
		ready   *prv1.Condition // Ready the pass reads; default readyAtThisSpec
		s       func() genScript
		want    stampWant
		wantErr bool
		// wantGenBehind: observedGeneration stays at the earlier value (a deferral after Observe).
		wantGenBehind bool
		// wantAnnsGrow: the runtime wrote annotations during the pass, so the stamp must differ from the digest of the annotations the pass read.
		wantAnnsGrow bool
	}{
		// STAMP.
		{name: "Observe ok, Ready changes", anns: judgedAnns, want: stampFresh,
			s: func() genScript { return genScript{observe: observeAs(prv1.Available(), true, true)} }},
		{name: "Observe ok, Ready equal to the one read: re-judged, fresh digest", anns: judgedAnns, want: stampFresh,
			s: func() genScript { return genScript{observe: observeAs(readyAtThisSpec, true, true)} }},
		{name: "Observe ok, no judged annotation at all", anns: map[string]string{keyAnnotation: "k"}, want: stampFresh,
			s: func() genScript { return genScript{observe: observeAs(readyAtThisSpec, true, true)} }},
		{name: "Observe ok, then Update fails", anns: judgedAnns, want: stampFresh, wantErr: true,
			s: func() genScript {
				return genScript{observe: observeAs(readyAtThisSpec, true, false), updateErr: errGen}
			}},
		{name: "Observe ok, then the finalizer fails", anns: judgedAnns, want: stampFresh, wantErr: true,
			s: func() genScript {
				return genScript{observe: observeAs(readyAtThisSpec, true, false), finalizerErr: errGen}
			}},
		{name: "Observe ok, create: the runtime's own annotation writes are in the digest", anns: judgedAnns, want: stampFresh, wantAnnsGrow: true,
			s: func() genScript { return genScript{observe: observeAs(prv1.Unavailable(), false, false)} }},
		{name: "deferred after Observe, before Create: stamped, observedGeneration not advanced", anns: map[string]string{keyAnnotation: "k"},
			want: stampFresh, wantGenBehind: true,
			s: func() genScript {
				g := newGovernor(t, ratelimit.Options{MaxConcurrentReconciles: 2})
				return genScript{opts: []ReconcilerOption{WithRateLimitGovernor(g)},
					connector: keyed(func() (ExternalClient, error) {
						return scripted(func(mg resource.Managed) (ExternalObservation, error) {
							g.Observe(context.Background(), ratelimit.Signal{Key: "k", Throttled: true, RetryAfter: time.Minute})
							mg.SetConditions(prv1.Unavailable())
							return ExternalObservation{}, nil
						}), nil
					})}
			}},

		// CLEAR: Ready changed (to NotObserved) and no verdict was reached.
		{name: "Connect error, Ready changes", anns: judgedAnns, want: stampCleared, wantErr: true,
			s: func() genScript { return genScript{connectErr: errGen} }},
		{name: "Observe error, Ready changes", anns: judgedAnns, want: stampCleared, wantErr: true,
			s: func() genScript {
				return genScript{observe: func(resource.Managed) (ExternalObservation, error) { return ExternalObservation{}, errGen }}
			}},

		// LEAVE: Ready is byte-identical to the one read, nothing was judged.
		{name: "Connect error, Ready already NotObserved", anns: judgedAnns, want: stampLeft, wantErr: true, ready: condPtr(prv1.NotObserved()),
			s: func() genScript { return genScript{connectErr: errGen} }},
		{name: "deferred before Connect", anns: map[string]string{keyAnnotation: "k"}, want: stampLeft,
			s: func() genScript {
				return genScript{opts: []ReconcilerOption{WithRateLimitGovernor(throttledGov("k"))},
					connector: keyed(func() (ExternalClient, error) {
						return scripted(observeAs(readyAtThisSpec, true, true)), nil
					})}
			}},
		{name: "deferred before Observe", anns: judgedAnns, want: stampLeft,
			s: func() genScript {
				return genScript{opts: []ReconcilerOption{WithRateLimitGovernor(throttledGov("c"))},
					connector: ExternalConnectorFn(func(context.Context, resource.Managed) (ExternalClient, error) {
						return &keyedClient{ExternalClientFns: *scripted(observeAs(readyAtThisSpec, true, true)), key: func(resource.Managed) (string, error) { return "c", nil }}, nil
					})}
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newDigWorld(digOpted, tc.anns)
			if tc.ready != nil {
				w.ready = *tc.ready
			}
			err := w.run(t, tc.s())
			if (err != nil) != tc.wantErr {
				t.Fatalf("Reconcile error = %v, want error: %v", err, tc.wantErr)
			}
			got := w.stored()
			if !got.wrote {
				t.Fatal("the pass wrote no status")
			}
			switch tc.want {
			case stampFresh:
				if want := digestOf(got.anns); got.stamp != want {
					t.Errorf("stamp = %q, want %q: the digest of the annotations the pass judged", got.stamp, want)
				}
				if got.stamp == storedStamp {
					t.Errorf("stamp = the stored one, want a fresh stamp")
				}
				if tc.wantAnnsGrow && got.stamp == digestOf(tc.anns) {
					t.Errorf("stamp = the digest of the annotations the pass READ, want the one that includes the runtime's own writes of the pass")
				}
				if !tc.wantAnnsGrow && got.stamp != digestOf(tc.anns) {
					t.Errorf("stamp = %q, want the digest of the annotations as read, %q", got.stamp, digestOf(tc.anns))
				}
			case stampCleared:
				if got.stamp != "" {
					t.Errorf("stamp = %q, want it cleared: Ready changed and no verdict was reached", got.stamp)
				}
			case stampLeft:
				if got.stamp != storedStamp {
					t.Errorf("stamp = %q, want the stored %q untouched: Ready is the one read and nothing was judged", got.stamp, storedStamp)
				}
			}
			if tc.wantGenBehind && got.obsGen != genBefore {
				t.Errorf("observedGeneration = %d, want %d: a deferral never advances it", got.obsGen, genBefore)
			}
		})
	}
}

func condPtr(c prv1.Condition) *prv1.Condition { return &c }

// TestAnnotationsDigestIsOptIn: a kind that doesn't implement the interface
// has its conditions, and its observedGeneration, exactly as a pass wrote them
// before the digest existed, whatever the path.
func TestAnnotationsDigestIsOptIn(t *testing.T) {
	for _, kind := range []digKind{digGenOnly, digPlain} {
		t.Run(kind.String(), func(t *testing.T) {
			// A pass on a healthy object: Ready as Observe set it, Synced=ReconcileSuccess.
			w := newDigWorld(kind, map[string]string{"krateo.io/hooks-unverified": "yes"})
			if err := w.run(t, genScript{observe: observeAs(readyAtThisSpec, true, true)}); err != nil {
				t.Fatal(err)
			}
			got := w.stored()
			wantConds := []prv1.Condition{
				{Type: prv1.TypeReady, Status: metav1.ConditionTrue, Reason: "ObservedAtThisSpec", Message: "observed at the pass's spec"},
				{Type: prv1.TypeSynced, Status: metav1.ConditionTrue, Reason: prv1.ReasonReconcileSuccess},
			}
			assertConditions(t, got.conditions, wantConds)
		})
	}
}

func assertConditions(t *testing.T, got, want []prv1.Condition) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("conditions = %+v, want %+v", got, want)
	}
	for i := range want {
		g, wnt := got[i], want[i]
		wnt.LastTransitionTime = metav1.Time{}
		if g != wnt {
			t.Errorf("condition %d = %+v, want %+v", i, g, wnt)
		}
	}
}

// TestAnnotationsDigestPaused: a paused pass. An opted kind with a spec change
// pending (generation past observedGeneration) writes Ready=Unknown/ReconcilePaused
// with the generation, in one write; with none pending it keeps Ready. Both stamp.
// A kind that did not opt in writes what it always did: Synced=ReconcilePaused,
// Ready and observedGeneration as they were.
func TestAnnotationsDigestPaused(t *testing.T) {
	paused := map[string]string{meta.AnnotationKeyReconciliationPaused: "true"}
	syncedPaused := prv1.Condition{Type: prv1.TypeSynced, Status: metav1.ConditionFalse, Reason: prv1.ReasonReconcilePaused}
	readyKept := readyAtThisSpec
	readyPausedUnknown := prv1.Condition{Type: prv1.TypeReady, Status: metav1.ConditionUnknown, Reason: prv1.ReasonReconcilePaused}

	t.Run("opted, spec change pending", func(t *testing.T) {
		w := newDigWorld(digOpted, paused)
		if err := w.run(t, genScript{}); err != nil {
			t.Fatal(err)
		}
		got := w.stored()
		assertConditions(t, got.conditions, []prv1.Condition{readyPausedUnknown, syncedPaused})
		if got.obsGen != genRead {
			t.Errorf("observedGeneration = %d, want %d: the pause is this spec's verdict, recorded in the same write", got.obsGen, genRead)
		}
		if want := digestOf(paused); got.stamp != want {
			t.Errorf("stamp = %q, want %q", got.stamp, want)
		}
	})
	t.Run("opted, no spec change pending", func(t *testing.T) {
		w := newDigWorld(digOpted, paused)
		w.observedGen = genRead
		if err := w.run(t, genScript{}); err != nil {
			t.Fatal(err)
		}
		got := w.stored()
		assertConditions(t, got.conditions, []prv1.Condition{readyKept, syncedPaused})
		if got.obsGen != genRead {
			t.Errorf("observedGeneration = %d, want %d unchanged", got.obsGen, genRead)
		}
		if want := digestOf(paused); got.stamp != want {
			t.Errorf("stamp = %q, want %q: a paused pass stamps also when Ready is kept", got.stamp, want)
		}
	})
	t.Run("opted, paused with no Ready yet and generation 1", func(t *testing.T) {
		w := newDigWorld(digOpted, paused)
		w.generation, w.observedGen, w.ready, w.stamp = 1, 0, prv1.Condition{}, ""
		if err := w.run(t, genScript{}); err != nil {
			t.Fatal(err)
		}
		got := w.stored()
		if got.ready.Status != metav1.ConditionUnknown || got.ready.Reason != prv1.ReasonReconcilePaused || got.obsGen != 1 {
			t.Errorf("Ready = %s/%s, observedGeneration = %d; want Unknown/ReconcilePaused and 1", got.ready.Status, got.ready.Reason, got.obsGen)
		}
	})
	for _, kind := range []digKind{digGenOnly, digPlain} {
		t.Run(kind.String()+", conditions exactly as before", func(t *testing.T) {
			w := newDigWorld(kind, paused)
			if err := w.run(t, genScript{}); err != nil {
				t.Fatal(err)
			}
			got := w.stored()
			assertConditions(t, got.conditions, []prv1.Condition{readyKept, syncedPaused})
			if got.obsGen != genBefore {
				t.Errorf("observedGeneration = %d, want %d: a paused pass never recorded it for this kind", got.obsGen, genBefore)
			}
		})
	}
}

// TestAnnotationsDigestPolicyInvalid: a pass that reports an unparseable
// management or deletion policy on Synced also writes Ready=False with the same
// reason and message, and stamps, for an opted kind; on any path that reports
// it (an Observe that succeeds, a Connect error, an Observe error). Another
// kind keeps its Ready, and its Synced report, as before.
func TestAnnotationsDigestPolicyInvalid(t *testing.T) {
	mp := map[string]string{meta.AnnotationKeyManagementPolicy: "observe-create"}
	dp := map[string]string{meta.AnnotationKeyDeletionPolicy: "orphaned"}
	both := map[string]string{meta.AnnotationKeyManagementPolicy: "observe-create", meta.AnnotationKeyDeletionPolicy: "orphaned"}
	paths := []struct {
		name    string
		s       genScript
		wantErr bool
		// readyOther: the Ready a kind that did not opt in ends up with.
		readyOther prv1.Condition
	}{
		{name: "Observe ok", s: genScript{observe: observeAs(readyAtThisSpec, true, true)}, readyOther: readyAtThisSpec},
		{name: "Connect error", s: genScript{connectErr: errGen}, wantErr: true, readyOther: prv1.NotObserved()},
		{name: "Observe error", s: genScript{observe: func(resource.Managed) (ExternalObservation, error) { return ExternalObservation{}, errGen }}, wantErr: true, readyOther: prv1.NotObserved()},
	}
	reasons := []struct {
		name   string
		anns   map[string]string
		reason prv1.ConditionReason
	}{
		{"management policy", mp, prv1.ReasonManagementPolicyInvalid},
		{"deletion policy", dp, prv1.ReasonDeletionPolicyInvalid},
		{"both invalid: the management policy's report wins", both, prv1.ReasonManagementPolicyInvalid},
	}
	for _, p := range paths {
		for _, rc := range reasons {
			t.Run(rc.name+"/"+p.name+"/opted", func(t *testing.T) {
				w := newDigWorld(digOpted, rc.anns)
				if err := w.run(t, p.s); (err != nil) != p.wantErr {
					t.Fatalf("Reconcile error = %v, want error: %v", err, p.wantErr)
				}
				got := w.stored()
				if got.sync.Status != metav1.ConditionFalse || got.sync.Reason != rc.reason {
					t.Fatalf("Synced = %s/%s, want False/%s", got.sync.Status, got.sync.Reason, rc.reason)
				}
				if got.ready.Status != metav1.ConditionFalse || got.ready.Reason != rc.reason || got.ready.Message != got.sync.Message {
					t.Errorf("Ready = %s/%s (%q), want False/%s with Synced's message %q", got.ready.Status, got.ready.Reason, got.ready.Message, rc.reason, got.sync.Message)
				}
				if want := digestOf(got.anns); got.stamp != want {
					t.Errorf("stamp = %q, want %q", got.stamp, want)
				}
			})
			for _, kind := range []digKind{digGenOnly, digPlain} {
				t.Run(rc.name+"/"+p.name+"/"+kind.String(), func(t *testing.T) {
					w := newDigWorld(kind, rc.anns)
					if err := w.run(t, p.s); (err != nil) != p.wantErr {
						t.Fatalf("Reconcile error = %v, want error: %v", err, p.wantErr)
					}
					got := w.stored()
					if got.sync.Reason != rc.reason {
						t.Fatalf("Synced reason = %s, want %s", got.sync.Reason, rc.reason)
					}
					if !got.ready.Equal(p.readyOther) {
						t.Errorf("Ready = %s/%s (%q), want what the pass wrote before the digest existed: %s/%s", got.ready.Status, got.ready.Reason, got.ready.Message, p.readyOther.Status, p.readyOther.Reason)
					}
				})
			}
		}
	}
}

// TestAnnotationsDigestRejudgedAfterAnEdit: the same Ready under changed
// annotations is re-judged, so the digest follows the annotations: the case a
// reader of an unchanged Ready depends on.
func TestAnnotationsDigestRejudgedAfterAnEdit(t *testing.T) {
	before := map[string]string{meta.AnnotationKeyManagementPolicy: "observe,create,update,delete"}
	after := map[string]string{meta.AnnotationKeyManagementPolicy: "observe,create,update"}
	stamps := map[string]string{}
	for name, anns := range map[string]map[string]string{"before": before, "after": after} {
		w := newDigWorld(digOpted, anns)
		if err := w.run(t, genScript{observe: observeAs(readyAtThisSpec, true, true)}); err != nil {
			t.Fatal(err)
		}
		got := w.stored()
		if !got.ready.Equal(readyAtThisSpec) {
			t.Fatalf("Ready moved: %s/%s", got.ready.Status, got.ready.Reason)
		}
		stamps[name] = got.stamp
	}
	if stamps["before"] == stamps["after"] || stamps["before"] == "" || stamps["after"] == "" {
		t.Fatalf("stamps %v: want two different, non-empty digests for two annotation sets under the same Ready", stamps)
	}
}

// The runtime retracts its own Ready reasons when their cause is gone: a pass
// that is not paused, under valid policies, resets a stored Ready of
// ReconcilePaused, ManagementPolicyInvalid or DeletionPolicyInvalid to the
// NotObserved marker, so the Ready contract applies unchanged: Observe sets
// Ready, or the ReadyNotSetAfterObserve event fires. Never the stale reason
// next to a fresh stamp.
func TestRuntimeReadyReasonsAreRetracted(t *testing.T) {
	stale := map[string]prv1.Condition{
		"DeletionPolicyInvalid":   prv1.ReadyDeletionPolicyInvalid("m"),
		"ManagementPolicyInvalid": prv1.ReadyManagementPolicyInvalid("m"),
		// A pause with a spec change pending: observedGeneration was recorded (5 = generation).
		"ReconcilePaused": prv1.ReadyPaused(),
	}
	for name, staleReady := range stale {
		for _, kind := range []digKind{digOpted, digGenOnly, digPlain} {
			prefix := name + "/" + kind.String()
			t.Run(prefix+"/provider sets Ready", func(t *testing.T) {
				w := newDigWorld(kind, map[string]string{keyAnnotation: "k"})
				w.ready, w.observedGen = staleReady, genRead
				ev := &eventCapture{}
				if err := w.run(t, genScript{observe: observeAs(readyAtThisSpec, true, true), opts: []ReconcilerOption{WithRecorder(ev)}}); err != nil {
					t.Fatal(err)
				}
				got := w.stored()
				if !got.ready.Equal(readyAtThisSpec) {
					t.Errorf("Ready = %s/%s, want the provider's", got.ready.Status, got.ready.Reason)
				}
				if kind == digOpted {
					if want := digestOf(got.anns); got.stamp != want {
						t.Errorf("stamp = %q, want fresh %q", got.stamp, want)
					}
				}
			})
			t.Run(prefix+"/provider leaves Ready unset", func(t *testing.T) {
				w := newDigWorld(kind, map[string]string{keyAnnotation: "k"})
				w.ready, w.observedGen = staleReady, genRead
				ev := &eventCapture{}
				silent := func(resource.Managed) (ExternalObservation, error) {
					return ExternalObservation{ResourceExists: true, ResourceUpToDate: true}, nil
				}
				if err := w.run(t, genScript{observe: silent, opts: []ReconcilerOption{WithRecorder(ev)}}); err != nil {
					t.Fatal(err)
				}
				got := w.stored()
				if got.ready.Reason != prv1.ReasonNotObserved || got.ready.Status != metav1.ConditionUnknown {
					t.Errorf("Ready = %s/%s, want Unknown/NotObserved, never the stale %s", got.ready.Status, got.ready.Reason, name)
				}
				if len(ev.withReason(ReasonReadyNotSetAfterObserve)) != 1 {
					t.Errorf("events %v, want exactly one ReadyNotSetAfterObserve", ev.events)
				}
			})
		}
	}

	// An ordinary Ready on a kind that never opted in is untouched, whatever the provider does.
	for _, kind := range []digKind{digGenOnly, digPlain} {
		t.Run("ordinary Ready/"+kind.String(), func(t *testing.T) {
			w := newDigWorld(kind, nil)
			silent := func(resource.Managed) (ExternalObservation, error) {
				return ExternalObservation{ResourceExists: true, ResourceUpToDate: true}, nil
			}
			if err := w.run(t, genScript{observe: silent}); err != nil {
				t.Fatal(err)
			}
			assertConditions(t, w.stored().conditions, []prv1.Condition{
				{Type: prv1.TypeReady, Status: metav1.ConditionTrue, Reason: "ObservedAtThisSpec", Message: "observed at the pass's spec"},
				{Type: prv1.TypeSynced, Status: metav1.ConditionTrue, Reason: prv1.ReasonReconcileSuccess},
			})
		})
	}

	// Still invalid, still paused: not retracted.
	t.Run("cause still present", func(t *testing.T) {
		w := newDigWorld(digOpted, map[string]string{meta.AnnotationKeyDeletionPolicy: "orphaned"})
		w.ready = prv1.ReadyDeletionPolicyInvalid("m")
		if err := w.run(t, genScript{observe: observeAs(readyAtThisSpec, true, true)}); err != nil {
			t.Fatal(err)
		}
		if got := w.stored(); got.ready.Reason != prv1.ReasonDeletionPolicyInvalid {
			t.Errorf("Ready reason = %s, want DeletionPolicyInvalid while the policy is still invalid", got.ready.Reason)
		}
	})

	// The reset is a Ready that changed without a verdict: a pre-Observe deferral after it clears the stamp.
	// Both with and without an API reader: pristine, which decides whether a deferral owes a
	// write, is the object as read in either configuration, never one taken after the reset.
	for _, withReader := range []bool{true, false} {
		name := "reset then a pre-Observe deferral writes it and clears the digest"
		if withReader {
			name += "/with an API reader"
		} else {
			name += "/without an API reader"
		}
		t.Run(name, func(t *testing.T) {
			// At capacity: the key's only slot is taken, so the deferral's Synced message
			// is the same on every pass.
			g := newGovernor(t, ratelimit.Options{MaxConcurrentReconciles: 1})
			held, d := g.Acquire(context.Background(), "k")
			if d != nil {
				t.Fatal(d)
			}
			defer held()
			w := newDigWorld(digOpted, map[string]string{keyAnnotation: "k"})
			w.ready = prv1.ReadyDeletionPolicyInvalid("m")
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
			// The object is read already carrying this deferral's Synced, so the deferral
			// writes only if the reset (not its Synced) is a change from the object as read.
			w.synced = condPtr(prv1.ReconcileDeferred("reconciliation deferred: k is at its concurrency limit of 1 call(s); waiting for capacity; no server deadline was given"))
			if err := w.run(t, genScript{connector: conn, opts: opts}); err != nil {
				t.Fatal(err)
			}
			got := w.stored()
			if !got.wrote {
				t.Fatal("the deferral wrote no status")
			}
			if got.stamp != "" {
				t.Errorf("stamp = %q, want it cleared: Ready was reset without a verdict", got.stamp)
			}
			if got.ready.Reason != prv1.ReasonNotObserved {
				t.Errorf("Ready reason = %s, want NotObserved", got.ready.Reason)
			}
		})
	}
}

// The trace marker is a metadata write before the governor's gate: it moves the
// resourceVersion (on a copy; managed takes only the version and the annotation),
// and the deferral's pristine copy is then taken from managed. The Ready
// retraction must survive it in storage: the stored Ready is never the stale
// runtime reason, and the digest follows the 2d rule, whether the pass
// completes or defers, with and without an API reader.
func TestRetractionSurvivesAMarkerWrite(t *testing.T) {
	stale := map[string]prv1.Condition{
		"DeletionPolicyInvalid": prv1.ReadyDeletionPolicyInvalid("m"),
		"ReconcilePaused":       prv1.ReadyPaused(),
	}
	newWorld := func(ready prv1.Condition) *digWorld {
		w := newDigWorld(digOpted, map[string]string{keyAnnotation: "k", meta.AnnotationKeyTraceparent: tpA})
		w.ready, w.observedGen = ready, genRead
		return w
	}
	for name, staleReady := range stale {
		for _, withReader := range []bool{true, false} {
			suffix := "/without an API reader"
			if withReader {
				suffix = "/with an API reader"
			}
			tpOpts := func(tp *sdktrace.TracerProvider, w *digWorld, extra ...ReconcilerOption) []ReconcilerOption {
				opts := append([]ReconcilerOption{WithTracerProvider(tp), WithTraceContinueWindow(0)}, extra...)
				if withReader {
					opts = append(opts, WithAPIReader(w.client()))
				}
				return opts
			}
			t.Run(name+"/the pass completes, Observe sets Ready"+suffix, func(t *testing.T) {
				tp, _ := tracer(t)
				w := newWorld(staleReady)
				if err := w.run(t, genScript{observe: observeAs(readyAtThisSpec, true, true), opts: tpOpts(tp, w)}); err != nil {
					t.Fatal(err)
				}
				if w.patches != 1 {
					t.Fatalf("premise: %d marker patches, want 1", w.patches)
				}
				got := w.stored()
				if !got.ready.Equal(readyAtThisSpec) || got.stamp != digestOf(got.anns) {
					t.Errorf("Ready = %s/%s, stamp %q; want the provider's Ready and a fresh stamp", got.ready.Status, got.ready.Reason, got.stamp)
				}
			})
			t.Run(name+"/the pass completes, Observe leaves Ready unset"+suffix, func(t *testing.T) {
				tp, _ := tracer(t)
				w := newWorld(staleReady)
				ev := &eventCapture{}
				silent := func(resource.Managed) (ExternalObservation, error) {
					return ExternalObservation{ResourceExists: true, ResourceUpToDate: true}, nil
				}
				if err := w.run(t, genScript{observe: silent, opts: tpOpts(tp, w, WithRecorder(ev))}); err != nil {
					t.Fatal(err)
				}
				if w.patches != 1 {
					t.Fatalf("premise: %d marker patches, want 1", w.patches)
				}
				got := w.stored()
				if got.ready.Reason != prv1.ReasonNotObserved || len(ev.withReason(ReasonReadyNotSetAfterObserve)) != 1 {
					t.Errorf("Ready = %s/%s, events %v; want NotObserved and one ReadyNotSetAfterObserve", got.ready.Status, got.ready.Reason, ev.events)
				}
			})
			t.Run(name+"/the pass defers before Connect"+suffix, func(t *testing.T) {
				tp, _ := tracer(t)
				g := newGovernor(t, ratelimit.Options{MaxConcurrentReconciles: 1})
				held, d := g.Acquire(context.Background(), "k")
				if d != nil {
					t.Fatal(d)
				}
				defer held()
				w := newWorld(staleReady)
				// Read already carrying the deferral's Synced: the deferral writes only if the
				// reset is a change from the object as read, the marker's version move included.
				w.synced = condPtr(prv1.ReconcileDeferred("reconciliation deferred: k is at its concurrency limit of 1 call(s); waiting for capacity; no server deadline was given"))
				conn := &keyedConnector{key: func(resource.Managed) (string, error) { return "k", nil },
					connect: func(context.Context, resource.Managed) (ExternalClient, error) {
						return &ExternalClientFns{ObserveFn: func(_ context.Context, mg resource.Managed) (ExternalObservation, error) {
							return observeAs(readyAtThisSpec, true, true)(mg)
						}}, nil
					}}
				if err := w.run(t, genScript{connector: conn, opts: tpOpts(tp, w, WithRateLimitGovernor(g))}); err != nil {
					t.Fatal(err)
				}
				if w.patches != 1 {
					t.Fatalf("premise: %d marker patches, want 1", w.patches)
				}
				got := w.stored()
				if !got.wrote {
					t.Fatal("the deferral wrote no status: the stale Ready would stay in storage")
				}
				if got.ready.Reason != prv1.ReasonNotObserved || got.stamp != "" {
					t.Errorf("Ready = %s/%s, stamp %q; want NotObserved and the digest cleared", got.ready.Status, got.ready.Reason, got.stamp)
				}
			})
		}
	}
}

// TestAnnotationsDigestPolicyInvalidOnADeletingObject pins the decided
// behaviour (2026-12-06): for an opted kind an invalid policy makes
// Ready=False/<reason> also over the Ready=Deleting of a deleting object. The
// declared deletion behaviour can't be honoured, so the verdict is
// "misconfigured"; a Helm delete waits for the object to go away, not for Ready.
//
// A deleting object under an invalid policy keeps the external resource (the
// policy parses to observe only, an unrecognised deletion policy keeps it), so
// the pass takes the early finalizer removal, before Connect and Observe, and
// writes no status when the removal works: there is no Ready to overwrite.
// The overwrite happens when the removal fails: that pass writes
// Ready=Deleting and Synced=ReconcileError, and the invalid-policy report is
// the last thing set before the write.
func TestAnnotationsDigestPolicyInvalidOnADeletingObject(t *testing.T) {
	cases := []struct {
		name   string
		anns   map[string]string
		reason prv1.ConditionReason
	}{
		{"unrecognised deletion policy", map[string]string{meta.AnnotationKeyDeletionPolicy: "orphaned"}, prv1.ReasonDeletionPolicyInvalid},
		{"unrecognised management policy", map[string]string{meta.AnnotationKeyManagementPolicy: "observe-create"}, prv1.ReasonManagementPolicyInvalid},
	}
	for _, tc := range cases {
		t.Run(tc.name+"/finalizer removal fails/opted", func(t *testing.T) {
			w := newDigWorld(digOpted, tc.anns)
			w.deleting, w.removeErr = true, errGen
			if err := w.run(t, genScript{}); err == nil {
				t.Fatal("want the finalizer error")
			}
			got := w.stored()
			if !got.wrote {
				t.Fatal("no status written")
			}
			if got.ready.Status != metav1.ConditionFalse || got.ready.Reason != tc.reason {
				t.Errorf("Ready = %s/%s, want False/%s (not Deleting)", got.ready.Status, got.ready.Reason, tc.reason)
			}
			if want := digestOf(got.anns); got.stamp != want {
				t.Errorf("stamp = %q, want %q", got.stamp, want)
			}
		})
		for _, kind := range []digKind{digGenOnly, digPlain} {
			t.Run(tc.name+"/finalizer removal fails/"+kind.String(), func(t *testing.T) {
				w := newDigWorld(kind, tc.anns)
				w.deleting, w.removeErr = true, errGen
				if err := w.run(t, genScript{}); err == nil {
					t.Fatal("want the finalizer error")
				}
				got := w.stored()
				if got.ready.Reason != prv1.ReasonDeleting {
					t.Errorf("Ready reason = %s, want Deleting as before", got.ready.Reason)
				}
				if got.sync.Reason != tc.reason {
					t.Errorf("Synced reason = %s, want %s", got.sync.Reason, tc.reason)
				}
			})
		}
		t.Run(tc.name+"/finalizer removal works: no status write, nothing to overwrite", func(t *testing.T) {
			w := newDigWorld(digOpted, tc.anns)
			w.deleting = true
			if err := w.run(t, genScript{}); err != nil {
				t.Fatal(err)
			}
			if got := w.stored(); got.wrote {
				t.Errorf("the pass wrote a status (Ready %s/%s), want none: the early removal ends it", got.ready.Status, got.ready.Reason)
			}
		})
	}
}
