package reconciler

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/plumbing/kubeutil/errortext"

	prv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
	"github.com/krateo-platformops/provider-runtime/pkg/logging"
	"github.com/krateo-platformops/provider-runtime/pkg/ratelimit"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
	"github.com/krateo-platformops/provider-runtime/pkg/resource/fake"
)

// textMarker is in every field of the refused requests below. It is in no text
// the runtime shows, wherever it shows one.
const textMarker = "MARK-7f3a91c2"

// refusedRequest is the answer of an API server that refuses a request, with
// the marker in every field a status has and no details. With known true the reason is one metav1 defines,
// so that the code and reason show; otherwise the reason is the marker.
func refusedRequest(known bool) error {
	reason := metav1.StatusReason(textMarker)
	if known {
		reason = metav1.StatusReasonForbidden
	}
	return &kerrors.StatusError{ErrStatus: metav1.Status{
		TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"},
		ListMeta: metav1.ListMeta{ResourceVersion: textMarker, Continue: textMarker},
		Status:   textMarker,
		Message:  "refused " + textMarker,
		Reason:   reason,
		Code:     403,
	}}
}

// failingDisconnect is a connecter whose Disconnect fails.
type failingDisconnect struct {
	*widgetProvider
	err error
}

func (d failingDisconnect) Disconnect(context.Context) error { return d.err }

// passShown is everything one pass showed, in every place a text can go.
type passShown struct {
	err     error
	synced  string
	events  []string
	logs    string
	spans   string
	hook    []string
	persist *Widget
}

// all is every text of the run, in one string.
func (r passShown) all() string {
	out := []string{r.synced, r.logs, r.spans}
	if r.err != nil {
		out = append(out, r.err.Error(), fmt.Sprintf("%+v", r.err), fmt.Sprintf("%#v", r.err))
	}
	out = append(out, r.events...)
	out = append(out, r.hook...)
	return strings.Join(out, "\n")
}

// reconcileFailing reconciles the widget w once on s, with options o, and
// collects what the pass showed: the condition, both recorders' events, every
// log record at every level, the spans, the error hook's error and the
// returned error.
func reconcileFailing(t *testing.T, s *traceServer, p *widgetProvider, o ...ReconcilerOption) passShown {
	t.Helper()
	var logs bytes.Buffer
	log := logging.NewSlogLogger(*slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	tp, rec := tracer(t)
	events, throttled := &eventCapture{}, &eventCapture{}
	var out passShown
	opts := append([]ReconcilerOption{
		WithLogger(log), WithTracerProvider(tp), WithRecorder(events), WithThrottledRecorder(throttled),
		WithReconcileErrorHook(func(_ context.Context, _ resource.Managed, err error) {
			out.hook = append(out.hook, err.Error(), fmt.Sprintf("%+v", err))
		}),
	}, o...)
	_, out.err = newTraceReconciler(s, p, opts...).Reconcile(context.Background(), reqFor("w"))
	out.synced = s.widget("w").GetCondition(prv1.TypeSynced).Message
	out.persist = s.widget("w")
	for _, e := range append(eventsOf(events), eventsOf(throttled)...) {
		out.events = append(out.events, e.reason+" "+e.message)
	}
	out.logs = logs.String()
	out.spans = spanTexts(rec)
	return out
}

type seenEvent struct{ reason, message string }

func eventsOf(c *eventCapture) []seenEvent {
	var out []seenEvent
	for _, e := range c.events {
		out = append(out, seenEvent{string(e.Reason), e.Message})
	}
	return out
}

// spanTexts is every name, status and attribute of every span, and of their events.
func spanTexts(rec *tracetest.SpanRecorder) string {
	var sb strings.Builder
	for _, sp := range rec.Ended() {
		sb.WriteString(sp.Name() + " " + sp.Status().Description + "\n")
		for _, kv := range sp.Attributes() {
			sb.WriteString(string(kv.Key) + "=" + kv.Value.String() + "\n")
		}
		for _, e := range sp.Events() {
			sb.WriteString(e.Name + "\n")
			for _, kv := range e.Attributes {
				sb.WriteString(string(kv.Key) + "=" + kv.Value.String() + "\n")
			}
		}
	}
	return sb.String()
}

// Every place the provider's code hands an error to the runtime, and every
// request of the runtime's own about the managed resource, with a refusal
// that has the marker in every field: the marker is in no condition, event,
// log record, span, hook error or returned error, and the code, the reason and
// the runtime's own words are there.
func TestAnErrorHasOnePublicTextEverywhere(t *testing.T) {
	fresh := func() *Widget { return newWidget("w", nil) }
	deleted := func() *Widget { return deletedWidget(nil) }
	absent := func(s *traceServer) *widgetProvider {
		return &widgetProvider{ops: s.ops, exists: func(*Widget) bool { return false }}
	}
	plain := func(s *traceServer) *widgetProvider { return &widgetProvider{ops: s.ops} }
	pass := func(words string) string { return words + ": 403 Forbidden" }
	own := func(step string) string { return step + " Widget demo/w failed: 403 Forbidden" }

	cases := map[string]struct {
		widget func() *Widget
		build  func(s *traceServer, failure error) (*widgetProvider, []ReconcilerOption)
		want   string
	}{
		// the provider's code
		"Connect": {fresh, func(s *traceServer, f error) (*widgetProvider, []ReconcilerOption) {
			p := plain(s)
			p.connectErr = f
			return p, nil
		}, pass(errReconcileConnect)},
		"Observe": {fresh, func(s *traceServer, f error) (*widgetProvider, []ReconcilerOption) {
			p := plain(s)
			p.observeErr = f
			return p, nil
		}, pass(errReconcileObserve)},
		"Create": {fresh, func(s *traceServer, f error) (*widgetProvider, []ReconcilerOption) {
			p := absent(s)
			p.createErr = f
			return p, nil
		}, pass(errReconcileCreate)},
		"Update": {fresh, func(s *traceServer, f error) (*widgetProvider, []ReconcilerOption) {
			p := plain(s)
			p.updateErr = f
			return p, nil
		}, pass(errReconcileUpdate)},
		"Delete": {deleted, func(s *traceServer, f error) (*widgetProvider, []ReconcilerOption) {
			p := plain(s)
			p.deleteErr = f
			return p, nil
		}, pass(errReconcileDelete)},
		"Disconnect": {fresh, func(s *traceServer, f error) (*widgetProvider, []ReconcilerOption) {
			p := plain(s)
			return p, []ReconcilerOption{WithExternalConnectDisconnecter(failingDisconnect{p, f})}
		}, "403 Forbidden"},
		"the finalizer given with WithFinalizer, add": {fresh, func(s *traceServer, f error) (*widgetProvider, []ReconcilerOption) {
			return plain(s), []ReconcilerOption{WithFinalizer(resource.FinalizerFns{
				AddFinalizerFn: func(context.Context, resource.Object) error { return f },
			})}
		}, pass(errCreateIncomplete)},
		"the finalizer given with WithFinalizer, remove": {deleted, func(s *traceServer, f error) (*widgetProvider, []ReconcilerOption) {
			return absent(s), []ReconcilerOption{WithFinalizer(resource.FinalizerFns{
				RemoveFinalizerFn: func(context.Context, resource.Object) error { return f },
			})}
		}, pass(errUpdateManagedStatus)},
		"the updater given with WithCriticalAnnotationUpdater": {fresh, func(s *traceServer, f error) (*widgetProvider, []ReconcilerOption) {
			return absent(s), []ReconcilerOption{WithCriticalAnnotationUpdater(CriticalAnnotationUpdateFn(
				func(context.Context, client.Object) error { return f }))}
		}, pass(errUpdateManagedAnnotations)},
		"RateLimitKey": {fresh, func(s *traceServer, f error) (*widgetProvider, []ReconcilerOption) {
			p := plain(s)
			kc := &keyedConnector{
				key:     func(resource.Managed) (string, error) { return "", f },
				connect: p.Connect,
			}
			return p, []ReconcilerOption{WithExternalConnecter(kc), WithRateLimitGovernor(newGovernor(t, ratelimit.Options{MaxConcurrentReconciles: 1}))}
		}, "403 Forbidden"},
		// the runtime's own requests, about the managed resource
		"the read of the managed resource": {fresh, func(s *traceServer, f error) (*widgetProvider, []ReconcilerOption) {
			s.faults.get = func(client.ObjectKey, client.Object) (bool, error) { return true, f }
			return plain(s), nil
		}, errGetManaged + ": " + own("get")},
		"the write of the status": {fresh, func(s *traceServer, f error) (*widgetProvider, []ReconcilerOption) {
			s.faults.status = func(client.Object) error { return f }
			return plain(s), nil
		}, errUpdateManagedStatus + ": " + own("update-status")},
		"the write of the create-pending annotation": {fresh, func(s *traceServer, f error) (*widgetProvider, []ReconcilerOption) {
			s.faults.update = func(client.Object) error { return f }
			return absent(s), nil
		}, errUpdateManaged + ": " + own("update")},
		"the write of the late-initialized fields": {func() *Widget { return initialized(newWidget("w", nil)) }, func(s *traceServer, f error) (*widgetProvider, []ReconcilerOption) {
			s.faults.update = func(client.Object) error { return f }
			p := plain(s)
			p.lateInit, p.observeHook = true, lateInitField
			return p, nil
		}, errUpdateManaged + ": " + own("update")},
	}
	for name, c := range cases {
		for _, known := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, a reason that is known %v", name, known), func(t *testing.T) {
				s := newTraceServer(t, c.widget())
				p, o := c.build(s, refusedRequest(known))
				got := reconcileFailing(t, s, p, o...)
				if strings.Contains(got.all(), textMarker) {
					t.Errorf("the marker is shown:\n%s", got.all())
				}
				if known && !strings.Contains(got.all(), c.want) {
					t.Errorf("%q is not shown:\n%s", c.want, got.all())
				}
			})
		}
	}
}

// The error of the default finalizer and of the default critical annotation
// updater are the runtime's own requests about the managed resource; the ones
// given with WithFinalizer and WithCriticalAnnotationUpdater are the provider's
// code (the table above).
func TestTheDefaultFinalizerAndUpdaterAreTheRuntimesOwnRequests(t *testing.T) {
	own := func(step string) string { return step + " Widget demo/w failed: 403 Forbidden" }
	t.Run("finalizer", func(t *testing.T) {
		s := newTraceServer(t, newWidget("w", nil))
		s.faults.update = func(client.Object) error { return refusedRequest(true) }
		got := reconcileOwn(t, s, &widgetProvider{ops: s.ops})
		if strings.Contains(got.all(), textMarker) || !strings.Contains(got.all(), own("update")) {
			t.Errorf("want %q and no marker:\n%s", own("update"), got.all())
		}
	})
	t.Run("updater", func(t *testing.T) {
		s := newTraceServer(t, newWidget("w", nil))
		updates := 0
		s.faults.update = func(client.Object) error {
			// the create-pending write and the finalizer's pass; the updater's writes fail
			if updates++; updates > 2 {
				return refusedRequest(true)
			}
			return nil
		}
		got := reconcileOwn(t, s, &widgetProvider{ops: s.ops, exists: func(*Widget) bool { return false }})
		if strings.Contains(got.all(), textMarker) || !strings.Contains(got.all(), own("annotate")) {
			t.Errorf("want %q and no marker:\n%s", own("annotate"), got.all())
		}
	})
}

// reconcileOwn is reconcileFailing with the runtime's default finalizer and
// critical annotation updater.
func reconcileOwn(t *testing.T, s *traceServer, p *widgetProvider, o ...ReconcilerOption) passShown {
	t.Helper()
	var logs bytes.Buffer
	log := logging.NewSlogLogger(*slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	events := &eventCapture{}
	r := NewReconciler(&fake.Manager{Client: s.c, Scheme: s.scheme}, resource.ManagedKind(widgetGVK),
		append([]ReconcilerOption{WithExternalConnecter(p), WithLogger(log), WithRecorder(events)}, o...)...)
	var out passShown
	_, out.err = r.Reconcile(context.Background(), reqFor("w"))
	out.synced = s.widget("w").GetCondition(prv1.TypeSynced).Message
	for _, e := range eventsOf(events) {
		out.events = append(out.events, e.reason+" "+e.message)
	}
	out.logs = logs.String()
	return out
}

// embeddingFinalizer is a provider's finalizer that embeds the library's.
type embeddingFinalizer struct{ *resource.APIFinalizer }

// A finalizer of the library given with WithFinalizer (most providers do) is the runtime's own
// request, like the default: the text has the object's kind and name, and the error is not counted
// as the provider's. The decision is by the type: a provider's type that embeds ours is the
// provider's code, and is counted.
func TestTheLibrarysFinalizerGivenAsAnOptionIsTheRuntimesOwnRequest(t *testing.T) {
	for name, tc := range map[string]struct {
		finalizer func(s *traceServer) resource.Finalizer
		wantText  string
		wantCount []string
	}{
		"NewAPIFinalizer": {func(s *traceServer) resource.Finalizer { return resource.NewAPIFinalizer(s.c, FinalizerName) },
			"update Widget demo/w failed", nil},
		"NewMultiNameAPIFinalizer": {func(s *traceServer) resource.Finalizer { return resource.NewMultiNameAPIFinalizer(s.c, FinalizerName) },
			"update Widget demo/w failed", nil},
		"a type of the provider's that embeds it": {func(s *traceServer) resource.Finalizer {
			return embeddingFinalizer{resource.NewAPIFinalizer(s.c, FinalizerName)}
		}, "", []string{"*errors.StatusError"}},
	} {
		t.Run(name, func(t *testing.T) {
			s := newTraceServer(t, newWidget("w", nil))
			s.faults.update = func(client.Object) error { return refusedRequest(false) }
			m := &countingMetrics{}
			got := reconcileOwn(t, s, &widgetProvider{ops: s.ops}, WithFinalizer(tc.finalizer(s)), WithMetrics(m))
			if strings.Contains(got.all(), textMarker) {
				t.Errorf("the marker is shown:\n%s", got.all())
			}
			if tc.wantText != "" && !strings.Contains(got.all(), tc.wantText) {
				t.Errorf("%q is not shown:\n%s", tc.wantText, got.all())
			}
			if tc.wantText == "" && strings.Contains(got.all(), "update Widget demo/w failed") {
				t.Errorf("a provider's type has the runtime's own text:\n%s", got.all())
			}
			if c := m.counted(); fmt.Sprint(c) != fmt.Sprint(tc.wantCount) {
				t.Errorf("counted %v, want %v", c, tc.wantCount)
			}
		})
	}
}

// nil stays nil, an error that is already one of ours is not made again, and
// every sentinel the runtime and the library tell apart still is.
func TestTheEntranceKeepsWhatErrorsAreToldApartBy(t *testing.T) {
	r := &Reconciler{objectKind: "Widget", objectGroup: "g.example"}
	if got := r.entrance(context.Background(), logging.NewNopLogger(), nil, nil); got != nil {
		t.Errorf("entrance(nil) = %#v, want nil", got)
	}
	if got := r.own(nil, &fake.Managed{}, "get"); got != nil {
		t.Errorf("own(nil) = %#v, want nil", got)
	}
	ours := errortext.New("fixed words")
	if got := r.entrance(context.Background(), logging.NewNopLogger(), nil, ours); got != error(ours) {
		t.Errorf("an error of ours was made again: %#v", got)
	}

	conflict := refusedRequest(true)
	sentinel := errors.New("the sentinel")
	for name, in := range map[string]error{
		"an API error":       kerrors.NewConflict(widgetGR, "w", errors.New("the object has been modified")),
		"a sentinel":         fmt.Errorf("outer: %w", sentinel),
		"a ready assessment": ReadyAssessed(sentinel),
		"a deadline":         context.DeadlineExceeded,
		"a refusal":          conflict,
	} {
		got := r.entrance(context.Background(), logging.NewNopLogger(), nil, in)
		if got == nil {
			t.Errorf("%s: entrance(%v) = nil", name, in)
			continue
		}
		if !errors.Is(got, in) {
			t.Errorf("%s: errors.Is(entrance(err), err) = false", name)
		}
	}
	if !kerrors.IsConflict(r.entrance(context.Background(), logging.NewNopLogger(), nil, kerrors.NewConflict(widgetGR, "w", errors.New("x")))) {
		t.Error("kerrors.IsConflict is false after the entrance")
	}
	if !IsReadyAssessed(r.entrance(context.Background(), logging.NewNopLogger(), nil, ReadyAssessed(sentinel))) {
		t.Error("IsReadyAssessed is false after the entrance")
	}
	if !errors.Is(r.entrance(context.Background(), logging.NewNopLogger(), nil, ErrCreateWithheldByPolicy), ErrCreateWithheldByPolicy) {
		t.Error("ErrCreateWithheldByPolicy is lost after the entrance")
	}
	if !errors.Is(r.entrance(context.Background(), logging.NewNopLogger(), nil, context.Canceled), context.Canceled) {
		t.Error("context.Canceled is lost after the entrance")
	}
}

// A conflict of the provider's code still requeues without a condition, with
// the text of the error made public.
func TestAConflictOfTheProviderStillRequeues(t *testing.T) {
	s := newTraceServer(t, newWidget("w", nil))
	res, err := newTraceReconciler(s, &widgetProvider{ops: s.ops, observeErr: conflictErr()}).Reconcile(context.Background(), reqFor("w"))
	if err != nil || res != rateLimitedRequeue() {
		t.Fatalf("Reconcile = %+v, %v; want a rate-limited requeue and no error", res, err)
	}
	if got := s.widget("w").GetCondition(prv1.TypeSynced); got.Reason == prv1.ReasonReconcileError {
		t.Errorf("a conflict was written as %s: %q", got.Reason, got.Message)
	}
}

// ErrCreateWithheldByPolicy and the error of an object replaced under the
// critical annotation updater are fixed words: their public text is their text,
// and the sentinel is still found.
func TestTheRuntimesOwnSentinelsAreFixedWords(t *testing.T) {
	wrapped := fmt.Errorf("around a value 8c1d: %w", ErrCreateWithheldByPolicy)
	if !errors.Is(wrapped, ErrCreateWithheldByPolicy) || !IsCreateWithheldByPolicy(wrapped) {
		t.Error("the sentinel is not found through a wrapper")
	}
	if got := errortext.PublicText(wrapped, errortext.Object{}, ""); got != ErrCreateWithheldByPolicy.Error() {
		t.Errorf("public text %q, want %q", got, ErrCreateWithheldByPolicy.Error())
	}
	if got := errortext.PublicText(errortext.New(errObjectReplaced), errortext.Object{}, ""); got != errObjectReplaced {
		t.Errorf("public text %q, want %q", got, errObjectReplaced)
	}
}
