package reconciler

import (
	"context"
	"testing"
	"time"

	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	prv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
	"github.com/krateo-platformops/provider-runtime/pkg/errors"
	"github.com/krateo-platformops/provider-runtime/pkg/meta"
	"github.com/krateo-platformops/provider-runtime/pkg/ratelimit"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
	"github.com/krateo-platformops/provider-runtime/pkg/resource/fake"
	"github.com/krateo-platformops/provider-runtime/pkg/test"
)

// hookCall is one call of the error hook, with what it saw at call time.
type hookCall struct {
	ctxValue any
	ready    prv1.Condition
	err      error
}

// ctxKey is a test context key. controller-runtime's reconcile ID key is
// unexported, with no setter, so the tests mark the context they hand to
// Reconcile with their own value and read it back in the hook.
type ctxKey struct{}

type hookRecorder struct{ calls []hookCall }

func (h *hookRecorder) hook(ctx context.Context, mg resource.Managed, err error) {
	h.calls = append(h.calls, hookCall{
		ctxValue: ctx.Value(ctxKey{}),
		ready:    mg.GetCondition(prv1.TypeReady),
		err:      err,
	})
}

func hookReconciler(annotations map[string]string, observe func(context.Context, resource.Managed) (ExternalObservation, error), h *hookRecorder, getErr, updateErr, statusErr error) *Reconciler {
	m := &fake.Manager{
		Client: &test.MockClient{
			MockGet: test.NewMockGetFn(getErr, func(obj client.Object) error {
				obj.(*fake.Managed).SetAnnotations(annotations)
				return nil
			}),
			MockUpdate:       test.NewMockUpdateFn(updateErr),
			MockStatusUpdate: test.NewMockSubResourceUpdateFn(statusErr),
		},
		Scheme: fake.SchemeWith(&fake.Managed{}),
	}
	return NewReconciler(m, resource.ManagedKind(fake.GVK(&fake.Managed{})),
		WithExternalConnecter(ExternalConnectorFn(func(_ context.Context, _ resource.Managed) (ExternalClient, error) {
			return &ExternalClientFns{ObserveFn: observe}, nil
		})),
		WithFinalizer(resource.FinalizerFns{AddFinalizerFn: func(_ context.Context, _ resource.Object) error { return nil }}),
		WithReconcileErrorHook(h.hook),
	)
}

func upToDateObserve(context.Context, resource.Managed) (ExternalObservation, error) {
	return ExternalObservation{ResourceExists: true, ResourceUpToDate: true}, nil
}

func TestReconcileErrorHookObserveOnlyAbsent(t *testing.T) {
	h := &hookRecorder{}
	r := hookReconciler(
		map[string]string{meta.AnnotationKeyManagementPolicy: meta.ManagementPolicyObserve},
		func(context.Context, resource.Managed) (ExternalObservation, error) {
			return ExternalObservation{ResourceExists: false}, nil
		}, h, nil, nil, nil)

	ctx := context.WithValue(context.Background(), ctxKey{}, "reconcile-1")
	_, err := r.Reconcile(ctx, request("a"))
	if err == nil {
		t.Fatal("Reconcile returned a nil error, want the observe-only absent error (unchanged)")
	}
	if len(h.calls) != 1 {
		t.Fatalf("hook called %d times, want exactly 1", len(h.calls))
	}
	c := h.calls[0]
	if c.err != err {
		t.Errorf("hook got error %v, want the exact error Reconcile returned, %v", c.err, err)
	}
	if c.ready.Reason != prv1.ReasonCreateWithheldByPolicy {
		t.Errorf("hook saw Ready reason %q, want %q", c.ready.Reason, prv1.ReasonCreateWithheldByPolicy)
	}
	if c.ctxValue != "reconcile-1" {
		t.Errorf("hook's context lost the value on Reconcile's context: got %v", c.ctxValue)
	}
}

func TestReconcileErrorHookGenericFailure(t *testing.T) {
	h := &hookRecorder{}
	errBoom := errors.New("boom")
	r := hookReconciler(nil, func(context.Context, resource.Managed) (ExternalObservation, error) {
		return ExternalObservation{}, errBoom
	}, h, nil, nil, nil)

	_, err := r.Reconcile(context.Background(), request("a"))
	if err == nil {
		t.Fatal("Reconcile returned a nil error, want the observe failure")
	}
	if len(h.calls) != 1 || h.calls[0].err != err {
		t.Fatalf("hook calls = %+v, want one call with the error Reconcile returned (%v)", h.calls, err)
	}
	if got := h.calls[0].ready.Reason; got == prv1.ReasonCreateWithheldByPolicy {
		t.Errorf("unexpected Ready reason %q on a generic failure", got)
	}
}

// A status write that fails is the pass's error, and the hook is called once
// with it.
func TestReconcileErrorHookStatusWriteFailure(t *testing.T) {
	h := &hookRecorder{}
	r := hookReconciler(nil, upToDateObserve, h, nil, nil, errors.New("status boom"))

	_, err := r.Reconcile(context.Background(), request("a"))
	if err == nil {
		t.Fatal("Reconcile returned a nil error, want the status write failure")
	}
	if len(h.calls) != 1 || h.calls[0].err != err {
		t.Fatalf("hook calls = %+v, want one call with %v", h.calls, err)
	}
}

// A managed object that couldn't be read is not handed to the hook.
func TestReconcileErrorHookNotCalledWhenObjectUnreadable(t *testing.T) {
	h := &hookRecorder{}
	r := hookReconciler(nil, upToDateObserve, h, errors.New("get boom"), nil, nil)

	if _, err := r.Reconcile(context.Background(), request("a")); err == nil {
		t.Fatal("Reconcile returned a nil error, want the Get failure")
	}
	if len(h.calls) != 0 {
		t.Errorf("hook called %d times for an object that was never read, want 0", len(h.calls))
	}
}

func TestReconcileErrorHookNotCalledOnNilError(t *testing.T) {
	notFound := kerrors.NewNotFound(schema.GroupResource{}, "a")
	conflict := kerrors.NewConflict(schema.GroupResource{Resource: "manageds"}, "a", errors.New("modified"))

	lateInit := func(context.Context, resource.Managed) (ExternalObservation, error) {
		return ExternalObservation{ResourceExists: true, ResourceUpToDate: true, ResourceLateInitialized: true}, nil
	}

	// A conflict on the object's Update (here the late-initialization write) is a
	// rate-limited requeue with a nil error. A conflict on the status write is not:
	// that pass returns an error, and the hook is called.
	cases := map[string]struct {
		annotations map[string]string
		observe     func(context.Context, resource.Managed) (ExternalObservation, error)
		getErr      error
		updateErr   error
	}{
		"Success":  {observe: upToDateObserve},
		"Conflict": {observe: lateInit, updateErr: conflict},
		"Paused":   {observe: upToDateObserve, annotations: map[string]string{meta.AnnotationKeyReconciliationPaused: "true"}},
		"NotFound": {observe: upToDateObserve, getErr: notFound},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h := &hookRecorder{}
			r := hookReconciler(tc.annotations, tc.observe, h, tc.getErr, tc.updateErr, nil)
			if _, err := r.Reconcile(context.Background(), request("a")); err != nil {
				t.Fatalf("Reconcile returned %v, want a nil error for this case", err)
			}
			if len(h.calls) != 0 {
				t.Errorf("hook called %d times on a nil-error pass, want 0", len(h.calls))
			}
		})
	}
}

func TestReconcileErrorHookNotCalledOnDeferral(t *testing.T) {
	g := newGovernor(t, ratelimit.Options{MaxConcurrentReconciles: 2})
	g.Observe(context.Background(), ratelimit.Signal{Key: "ghe.example.com", Throttled: true, RetryAfter: 30 * time.Second})

	srv := newAPIServer(map[string]string{"repo": "ghe.example.com"}, fixedReady, prv1.ReconcileSuccess())
	conn := &keyedConnector{key: keyFromAnnotation, connect: func(context.Context, resource.Managed) (ExternalClient, error) {
		c := countingClient(&clientCalls{}, upToDate)
		return &c, nil
	}}
	h := &hookRecorder{}
	r := newRateLimitedReconciler(srv, WithExternalConnecter(conn), WithRateLimitGovernor(g), WithReconcileErrorHook(h.hook))

	if _, err := r.Reconcile(context.Background(), request("repo")); err != nil {
		t.Fatalf("Reconcile returned %v, want a nil error: a deferral is not a failure", err)
	}
	if len(h.calls) != 0 {
		t.Errorf("hook called %d times on a deferral, want 0", len(h.calls))
	}
}

func absentObserve(context.Context, resource.Managed) (ExternalObservation, error) {
	return ExternalObservation{ResourceExists: false}, nil
}

// The observe-only absent pass returns an error that IsCreateWithheldByPolicy
// recognises, with its text and conditions unchanged, and the hook receives it.
func TestIsCreateWithheldByPolicyObserveOnlyAbsent(t *testing.T) {
	h := &hookRecorder{}
	r := hookReconciler(map[string]string{meta.AnnotationKeyManagementPolicy: meta.ManagementPolicyObserve},
		absentObserve, h, nil, nil, nil)

	_, err := r.Reconcile(context.Background(), request("a"))
	if !IsCreateWithheldByPolicy(err) {
		t.Fatalf("IsCreateWithheldByPolicy(%v) = false, want true", err)
	}
	if !errors.Is(err, ErrCreateWithheldByPolicy) {
		t.Errorf("errors.Is(err, ErrCreateWithheldByPolicy) = false for %v", err)
	}
	if got, want := err.Error(), "observe failed: external resource does not exist"; got != want {
		t.Errorf("error text = %q, want %q", got, want)
	}
	if len(h.calls) != 1 || !IsCreateWithheldByPolicy(h.calls[0].err) {
		t.Fatalf("hook calls = %+v, want one call whose error IsCreateWithheldByPolicy", h.calls)
	}
	if got := h.calls[0].ready.Reason; got != prv1.ReasonCreateWithheldByPolicy {
		t.Errorf("Ready reason = %q, want %q", got, prv1.ReasonCreateWithheldByPolicy)
	}
}

// A status write that conflicts on the observe-only absent pass wraps the pass's
// error; the sentinel is still found.
func TestIsCreateWithheldByPolicyThroughStatusConflict(t *testing.T) {
	conflict := kerrors.NewConflict(schema.GroupResource{Resource: "manageds"}, "a", errors.New("modified"))
	h := &hookRecorder{}
	r := hookReconciler(map[string]string{meta.AnnotationKeyManagementPolicy: meta.ManagementPolicyObserve},
		absentObserve, h, nil, nil, conflict)

	_, err := r.Reconcile(context.Background(), request("a"))
	if err == nil {
		t.Fatal("Reconcile returned a nil error, want the status conflict")
	}
	var sce *statusConflictError
	if !errors.As(err, &sce) {
		t.Fatalf("error %v is not a statusConflictError", err)
	}
	if !IsCreateWithheldByPolicy(err) {
		t.Errorf("IsCreateWithheldByPolicy(%v) = false through a status conflict, want true", err)
	}
}

func TestIsCreateWithheldByPolicyFalseElsewhere(t *testing.T) {
	if IsCreateWithheldByPolicy(nil) {
		t.Error("IsCreateWithheldByPolicy(nil) = true, want false")
	}
	if IsCreateWithheldByPolicy(ReadyAssessed(errors.New("external resource does not exist"))) {
		t.Error("a provider error wrapped with ReadyAssessed is not the sentinel")
	}

	h := &hookRecorder{}
	r := hookReconciler(nil, func(context.Context, resource.Managed) (ExternalObservation, error) {
		return ExternalObservation{}, errors.New("boom")
	}, h, nil, nil, nil)
	_, err := r.Reconcile(context.Background(), request("a"))
	if err == nil || IsCreateWithheldByPolicy(err) {
		t.Errorf("generic Observe error %v: IsCreateWithheldByPolicy must be false", err)
	}

	// Absent with create withheld but another action allowed: nil, not the sentinel.
	h = &hookRecorder{}
	r = hookReconciler(map[string]string{meta.AnnotationKeyManagementPolicy: "observe,update"},
		absentObserve, h, nil, nil, nil)
	_, err = r.Reconcile(context.Background(), request("a"))
	if err != nil || len(h.calls) != 0 {
		t.Errorf("observe,update absent: err = %v, hook calls = %d, want nil and 0", err, len(h.calls))
	}
}

// A nil fn is a no-op: Reconcile still returns the error.
func TestWithReconcileErrorHookNilIsNoop(t *testing.T) {
	m := &fake.Manager{
		Client: &test.MockClient{
			MockGet:          test.NewMockGetFn(nil),
			MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
		},
		Scheme: fake.SchemeWith(&fake.Managed{}),
	}
	r := NewReconciler(m, resource.ManagedKind(fake.GVK(&fake.Managed{})),
		WithExternalConnecter(ExternalConnectorFn(func(_ context.Context, _ resource.Managed) (ExternalClient, error) {
			return &ExternalClientFns{ObserveFn: func(context.Context, resource.Managed) (ExternalObservation, error) {
				return ExternalObservation{}, errors.New("boom")
			}}, nil
		})),
		WithFinalizer(resource.FinalizerFns{AddFinalizerFn: func(_ context.Context, _ resource.Object) error { return nil }}),
		WithReconcileErrorHook(nil),
	)
	if _, err := r.Reconcile(context.Background(), request("a")); err == nil {
		t.Fatal("Reconcile returned a nil error, want the observe failure")
	}
}
