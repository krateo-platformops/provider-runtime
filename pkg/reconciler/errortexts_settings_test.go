package reconciler

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"

	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/plumbing/kubeutil/errortext"

	"github.com/krateo-platformops/provider-runtime/pkg/credentialuse"
	"github.com/krateo-platformops/provider-runtime/pkg/logging"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
	"github.com/krateo-platformops/provider-runtime/pkg/telemetry"
)

// countingMetrics is a MetricsRecorder that counts the errors that were not
// recognised: the nil *telemetry.Metrics it embeds does nothing, as a disabled
// metrics setup does.
type countingMetrics struct {
	*telemetry.Metrics
	mu    sync.Mutex
	types []string
}

func (c *countingMetrics) IncUnrecognisedError(_ context.Context, t string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.types = append(c.types, t)
}

func (c *countingMetrics) counted() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.types...)
}

// loggedReconciler is a Reconciler over a widget whose Observe fails with err,
// with a logger that keeps every record of every level.
func loggedReconciler(t *testing.T, err error, o ...ReconcilerOption) (*Reconciler, *bytes.Buffer, *traceServer) {
	t.Helper()
	var logs bytes.Buffer
	log := logging.NewSlogLogger(*slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	s := newTraceServer(t, newWidget("w", nil))
	r := newTraceReconciler(s, &widgetProvider{ops: s.ops, observeErr: err}, append([]ReconcilerOption{WithLogger(log)}, o...)...)
	return r, &logs, s
}

// The errors that were not recognised are counted by the Go type of the
// innermost error; the ones that were recognised are not.
func TestUnrecognisedErrorsAreCountedByType(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want []string
	}{
		"a plain error":               {errors.New("a text 91ab"), []string{"*errors.errorString"}},
		"a wrapped plain error":       {fmt.Errorf("outer: %w", errors.New("a text 91ab")), []string{"*errors.errorString"}},
		"an API error with a reason":  {refusedRequest(true), nil},
		"a deadline":                  {context.DeadlineExceeded, nil},
		"an API error with no reason": {refusedRequest(false), []string{"*errors.StatusError"}},
	} {
		t.Run(name, func(t *testing.T) {
			m := &countingMetrics{}
			r, _, _ := loggedReconciler(t, tc.err, WithMetrics(m))
			_, _ = r.Reconcile(context.Background(), reqFor("w"))
			if got := m.counted(); fmt.Sprint(got) != fmt.Sprint(tc.want) {
				t.Errorf("counted %v, want %v", got, tc.want)
			}
		})
	}
}

// At most 50 different types have a label; the others are counted as "other".
func TestTheCounterHasAtMostFiftyTypes(t *testing.T) {
	var e errorTexts
	seen := map[string]bool{}
	for i := 0; i < 120; i++ {
		seen[e.typeLabel(fmt.Sprintf("*pkg.T%d", i))] = true
	}
	if len(seen) != maxUnrecognisedTypes+1 || !seen[otherErrorType] {
		t.Errorf("%d labels, want %d types and %q", len(seen), maxUnrecognisedTypes, otherErrorType)
	}
	if got := e.typeLabel("*pkg.T0"); got != "*pkg.T0" {
		t.Errorf("a type that has a label lost it: %q", got)
	}
	if got := e.typeLabel("*pkg.New"); got != otherErrorType {
		t.Errorf("a new type past the bound is %q, want %q", got, otherErrorType)
	}
}

// The line for an error that was not recognised names its types and the length
// of its text, and by default nothing else.
func TestTheLineForAnUnrecognisedErrorHasNoText(t *testing.T) {
	r, logs, _ := loggedReconciler(t, errors.New("a text 91ab"))
	_, err := r.Reconcile(context.Background(), reqFor("w"))
	if err == nil {
		t.Fatal("Reconcile returned nil")
	}
	if !strings.Contains(logs.String(), "types=*errors.errorString") || !strings.Contains(logs.String(), "text_length=11") {
		t.Errorf("no line with the types and the length:\n%s", logs.String())
	}
	if strings.Contains(logs.String(), "91ab") || strings.Contains(logs.String(), "error_full") {
		t.Errorf("the text is in the log by default:\n%s", logs.String())
	}
}

// FullText adds error_full to the one line of the runtime for an error that was
// not recognised, once per fault and object, and to nothing else. A warning
// says so at every start.
func TestFullTextIsOnlyInTheOneLogLine(t *testing.T) {
	const text = "a text 91ab"
	var logs bytes.Buffer
	log := logging.NewSlogLogger(*slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	s := newTraceServer(t, newWidget("w", nil))
	tp, rec := tracer(t)
	events, throttled := &eventCapture{}, &eventCapture{}
	var hook []string
	r := newTraceReconciler(s, &widgetProvider{ops: s.ops, observeErr: errors.New(text)},
		WithLogger(log), WithTracerProvider(tp), WithRecorder(events), WithThrottledRecorder(throttled),
		WithErrorTexts(ErrorTextOptions{FullText: true}),
		WithReconcileErrorHook(func(_ context.Context, _ resource.Managed, err error) { hook = append(hook, err.Error()) }))

	if !strings.Contains(logs.String(), "full text of errors is on") {
		t.Errorf("no warning at the start:\n%s", logs.String())
	}
	var errs []string
	for i := 0; i < 3; i++ {
		_, err := r.Reconcile(context.Background(), reqFor("w"))
		errs = append(errs, err.Error())
	}
	if n := strings.Count(logs.String(), `"error_full":"`+text+`"`); n != 1 {
		t.Errorf("error_full with the text %d times, want once per fault and object:\n%s", n, logs.String())
	}
	if n := strings.Count(logs.String(), "text_length=11"); n != 3 {
		t.Errorf("the line for the error was written %d times, want once per pass", n)
	}
	// nowhere else
	elsewhere := strings.Join(append(append(append(errs, hook...), spanTexts(rec), s.widget("w").GetCondition("Synced").Message),
		append(eventTexts(events), eventTexts(throttled)...)...), "\n")
	if strings.Contains(elsewhere, "91ab") {
		t.Errorf("the full text is in a condition, event, span, hook or error:\n%s", elsewhere)
	}
	rest := strings.ReplaceAll(logs.String(), `"error_full":"`+text+`"`, "")
	if strings.Contains(rest, "91ab") {
		t.Errorf("the full text is in another field of the log:\n%s", rest)
	}
}

// A fault of another object is logged again; the memory of what was logged
// has a bound.
func TestFullTextOncePerFaultAndObject(t *testing.T) {
	var e errorTexts
	if !e.firstSight("a", "x") || e.firstSight("a", "x") {
		t.Error("the same fault of the same object must be logged once")
	}
	if !e.firstSight("b", "x") || !e.firstSight("a", "y") {
		t.Error("another object or another fault must be logged")
	}
	for i := 0; i < 5*maxFullTextSeen; i++ {
		e.firstSight("o", fmt.Sprint(i))
	}
	if len(e.seen) > maxFullTextSeen {
		t.Errorf("%d faults remembered, want at most %d", len(e.seen), maxFullTextSeen)
	}
}

func eventTexts(c *eventCapture) []string {
	var out []string
	for _, e := range eventsOf(c) {
		out = append(out, e.reason+" "+e.message)
	}
	return out
}

// A refusal by an admission policy shows the policy's own text only for a
// policy that was listed, and the hint after the name of one that was not.
func TestPoliciesAreListedWithTheOption(t *testing.T) {
	const text = "no widget may be that big 5d2e"
	refusal := &kerrors.StatusError{ErrStatus: metav1.Status{
		Status: metav1.StatusFailure, Code: 422, Reason: metav1.StatusReasonInvalid,
		Message: "ValidatingAdmissionPolicy 'size' with binding 'b' denied request: " + text,
		Details: &metav1.StatusDetails{Kind: "widgets"},
	}}
	for name, tc := range map[string]struct {
		opts []ReconcilerOption
		want string
	}{
		"by default": {nil, "Refused by policy size; its text is not shown here."},
		"with a hint": {[]ReconcilerOption{WithErrorTexts(ErrorTextOptions{PolicyHint: "Ask the cluster."})},
			"Refused by policy size; its text is not shown here. Ask the cluster."},
		"listed": {[]ReconcilerOption{WithErrorTexts(ErrorTextOptions{Policies: []errortext.Policy{{Kind: errortext.PolicyKindValidatingAdmissionPolicy, Name: "size"}}})},
			`Refused by policy size; the policy's own text: "` + text + `"`},
		"another policy listed": {[]ReconcilerOption{WithErrorTexts(ErrorTextOptions{Policies: []errortext.Policy{{Kind: errortext.PolicyKindValidatingAdmissionPolicy, Name: "other"}}})},
			"Refused by policy size; its text is not shown here."},
	} {
		t.Run(name, func(t *testing.T) {
			s := newTraceServer(t, newWidget("w", nil))
			s.faults.status = func(client.Object) error { return refusal }
			_, err := newTraceReconciler(s, &widgetProvider{ops: s.ops}, tc.opts...).Reconcile(context.Background(), reqFor("w"))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %v, want it to contain %q", err, tc.want)
			}
			if !strings.Contains(tc.want, "own text") && err != nil && strings.Contains(err.Error(), "5d2e") {
				t.Errorf("the policy's text is shown: %v", err)
			}
		})
	}
}

// An error the provider made with errortext.With over one nobody recognised is
// one of ours and keeps its text as it came, and it is counted by the type of
// what it was made from, logged once per pass, and, with FullText on, its
// original text is in the one log line and nowhere else.
func TestAProvidersWithOverAnUnknownErrorIsDiagnosed(t *testing.T) {
	const text = "a text 6e2b"
	m := &countingMetrics{}
	err := errortext.With(errors.New(text), "reading the settings")
	var logs bytes.Buffer
	log := logging.NewSlogLogger(*slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	s := newTraceServer(t, newWidget("w", nil))
	tp, rec := tracer(t)
	events, throttled := &eventCapture{}, &eventCapture{}
	var hook []string
	r := newTraceReconciler(s, &widgetProvider{ops: s.ops, observeErr: err},
		WithLogger(log), WithMetrics(m), WithTracerProvider(tp), WithRecorder(events), WithThrottledRecorder(throttled),
		WithErrorTexts(ErrorTextOptions{FullText: true}),
		WithReconcileErrorHook(func(_ context.Context, _ resource.Managed, e error) { hook = append(hook, e.Error()) }))
	_, got := r.Reconcile(context.Background(), reqFor("w"))

	if want := "reading the settings: *errors.errorString (its text is not shown here)"; got == nil || !strings.Contains(got.Error(), want) {
		t.Errorf("returned error %v, want its text as it came: %q", got, want)
	}
	if c := m.counted(); fmt.Sprint(c) != "[*errors.errorString]" {
		t.Errorf("counted %v, want the type of what it was made from, once", c)
	}
	if n := strings.Count(logs.String(), "types=*errortext.Error"); n != 1 {
		t.Errorf("the diagnosis line was written %d times, want once:\n%s", n, logs.String())
	}
	if n := strings.Count(logs.String(), `"error_full":"`+text+`"`); n != 1 {
		t.Errorf("error_full %d times, want once:\n%s", n, logs.String())
	}
	rest := strings.ReplaceAll(logs.String(), `"error_full":"`+text+`"`, "")
	elsewhere := strings.Join(append(append(append([]string{rest, got.Error(), spanTexts(rec), s.widget("w").GetCondition("Synced").Message}, hook...),
		eventTexts(events)...), eventTexts(throttled)...), "\n")
	if strings.Contains(elsewhere, "6e2b") {
		t.Errorf("the original text is somewhere but error_full:\n%s", elsewhere)
	}
}

// With over an error that was recognised is not counted or logged, and a
// provider's own fixed error is not either.
func TestAProvidersWithOverARecognisedErrorIsNotCounted(t *testing.T) {
	for name, err := range map[string]error{
		"over an API error": errortext.With(refusedRequest(true), "reading the settings"),
		"over a deadline":   errortext.With(context.DeadlineExceeded, "reading the settings"),
		"fixed words":       errortext.New("no settings"),
	} {
		t.Run(name, func(t *testing.T) {
			m := &countingMetrics{}
			r, logs, _ := loggedReconciler(t, err, WithMetrics(m))
			_, _ = r.Reconcile(context.Background(), reqFor("w"))
			if c := m.counted(); len(c) != 0 || strings.Contains(logs.String(), "diagnosis") {
				t.Errorf("counted %v, log:\n%s", c, logs.String())
			}
		})
	}
}

// infoLog keeps the lines logged at Info.
type infoLog struct {
	logging.Logger
	mu    sync.Mutex
	lines []string
}

func (l *infoLog) Info(msg string, kv ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprint(append([]any{msg}, kv...)...))
}

// noUnrecognisedCount is a MetricsRecorder with no IncUnrecognisedError method.
type noUnrecognisedCount struct{ MetricsRecorder }

// A recorder that can't count the errors that were not recognised is said once, at the start, with
// what to do; one that can, or no recorder (metrics are off), is not.
func TestARecorderThatDoesNotCountUnrecognisedErrorsIsSaid(t *testing.T) {
	for name, tc := range map[string]struct {
		metrics MetricsRecorder
		want    int
	}{
		"a recorder without the method": {noUnrecognisedCount{}, 1},
		"a recorder with it":            {&countingMetrics{}, 0},
		"*telemetry.Metrics":            {(*telemetry.Metrics)(nil), 0},
		"metrics off":                   {nil, 0},
	} {
		t.Run(name, func(t *testing.T) {
			log := &infoLog{Logger: logging.NewNopLogger()}
			s := newTraceServer(t, newWidget("w", nil))
			_ = newTraceReconciler(s, &widgetProvider{ops: s.ops}, WithLogger(log), WithMetrics(tc.metrics))
			n := 0
			for _, l := range log.lines {
				if strings.Contains(l, "IncUnrecognisedError") && strings.Contains(l, "embed *telemetry.Metrics") {
					n++
				}
			}
			if n != tc.want {
				t.Errorf("%d lines about the recorder, want %d: %q", n, tc.want, log.lines)
			}
		})
	}
}

// The provider's CredentialRefs is asked more than once in a pass: by Acquire, and by CheckRead for
// each read of an object that no ref names. Its error is diagnosed and counted once per pass, where
// Acquire's result comes back, for a new object and for an established one alike, and CheckRead
// counts nothing. What the pass shows of the error is its public text.
func TestAFailingCredentialRefsIsCountedOncePerPass(t *testing.T) {
	for name, established := range map[string]bool{"a new object": false, "an established object": true} {
		t.Run(name, func(t *testing.T) {
			obj := newWidget("w", nil)
			if established {
				obj.Finalizers = []string{FinalizerName}
			}
			w := newCUWorld(t, obj)
			m := &countingMetrics{}
			failing := func(resource.Managed) ([]credentialuse.Ref, error) {
				return nil, errortext.With(errors.New("a text 6e2b"), "reading the references")
			}
			r := w.reconciler(nil, &widgetProvider{ops: w.srv.ops}, failing, WithMetrics(m))
			startSource(t, r)
			if r.cu.tracker == nil {
				t.Fatalf("not tracked: %v", r.cu.setupErr)
			}
			for pass := 1; pass <= 2; pass++ {
				_, err := r.Reconcile(context.Background(), reqFor("w"))
				if !established && (err == nil || strings.Contains(err.Error(), "6e2b")) {
					t.Errorf("pass %d: %v; want an error without the provider's words", pass, err)
				}
				if got := m.counted(); len(got) != pass || got[pass-1] != "*errors.errorString" {
					t.Fatalf("after %d passes counted %v, want one for each", pass, got)
				}
			}
			// CheckRead asks for the references of each unnamed read: nothing is counted.
			for range 3 {
				r.cu.tracker.CheckRead(obj, schema.GroupKind{Kind: "Secret"}, "demo", "other")
			}
			if got := m.counted(); len(got) != 2 {
				t.Errorf("after reads of an unnamed object counted %v, want the two of the passes", got)
			}
		})
	}
}

// providerRefsError shows the public text and lets errors.Is and errors.As find what they found in the
// error before it was put in the type: the provider's own error, and the runtime's.
func TestTheRefsErrorIsTheSameAsBefore(t *testing.T) {
	r, _, _ := loggedReconciler(t, nil)
	sentinel := errors.New("a text 6e2b")
	provider := errortext.With(sentinel, "reading the references")
	e := &providerRefsError{public: r.wrapErr(provider, errortext.Object{}, ""), original: provider}
	wrapped := fmt.Errorf("credential-use: naming the refs: %w", e)
	if want := "reading the references: *errors.errorString (its text is not shown here)"; e.Error() != want {
		t.Errorf("the text is %q, want %q", e.Error(), want)
	}
	if !errors.Is(wrapped, sentinel) || !errors.Is(wrapped, provider) {
		t.Error("errors.Is doesn't find the provider's error through the type")
	}
	var pe *providerRefsError
	var public *errortext.Error
	if !errors.As(wrapped, &pe) || pe.original != provider || !errors.As(wrapped, &public) {
		t.Error("errors.As doesn't find the type, or the public error inside it")
	}
	if out := r.fromLibrary(wrapped); out == nil || strings.Contains(out.Error(), "6e2b") || out.Error() != e.Error() {
		t.Errorf("fromLibrary = %v, want the public text of the closure's error", out)
	}
}

// The same error value (a variable of the provider's) returned by two passes is counted twice, once
// per pass, and logged once per pass.
func TestTheSameErrorValueIsCountedOncePerPass(t *testing.T) {
	m := &countingMetrics{}
	r, logs, _ := loggedReconciler(t, errSharedUnknown, WithMetrics(m))
	for i := 0; i < 2; i++ {
		_, _ = r.Reconcile(context.Background(), reqFor("w"))
	}
	if c := m.counted(); len(c) != 2 {
		t.Errorf("counted %v, want two", c)
	}
	if n := strings.Count(logs.String(), `"diagnosis"`); n != 2 {
		t.Errorf("%d diagnosis lines, want 2:\n%s", n, logs.String())
	}
}

// errSharedUnknown is an error value of a provider's package, returned by every pass.
var errSharedUnknown = errortext.With(errors.New("a shared text 6e2b"), "reading")

// The type that is counted is the innermost one, through an error of ours.
func TestTheCountedTypeLooksThroughOurErrors(t *testing.T) {
	err := errortext.With(errortext.Wrap(errors.New("x"), errortext.Object{}, ""), "reading")
	if got := innermostType(err); got != "*errors.errorString" {
		t.Errorf("innermostType = %q", got)
	}
}

// The real path: the provider's references closure returns an error it made with errortext.With over
// an unknown one, and the pass goes through Acquire to a refusal to connect. The error is counted
// exactly once, in the closure, and logged once; what Acquire returns is not counted again, and the
// original text is in no condition.
func TestAProvidersRefsErrorIsCountedOnceThroughAcquire(t *testing.T) {
	m := &countingMetrics{}
	var logs bytes.Buffer
	log := logging.NewSlogLogger(*slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	w := newCUWorld(t, newWidget("w", nil))
	refsErr := errortext.With(errors.New("a text 6e2b"), "naming the references")
	r := w.reconciler(nil, &widgetProvider{ops: w.srv.ops}, func(resource.Managed) ([]credentialuse.Ref, error) { return nil, refsErr },
		WithMetrics(m), WithLogger(log))
	startSource(t, r)
	_, got := r.Reconcile(context.Background(), reqFor("w"))
	if got == nil {
		t.Fatal("Reconcile succeeded, want the refusal to connect")
	}
	if c := m.counted(); fmt.Sprint(c) != "[*errors.errorString]" {
		t.Errorf("counted %v, want the one in the closure", c)
	}
	if n := strings.Count(logs.String(), `"diagnosis"`); n != 1 {
		t.Errorf("%d diagnosis lines, want 1:\n%s", n, logs.String())
	}
	if strings.Contains(got.Error()+w.srv.widget("w").GetCondition("Synced").Message, "6e2b") {
		t.Errorf("the original text is shown: %v", got)
	}
}

// A sample of the line the runtime writes for an error it did not recognise, through the handler a
// provider uses (NewOTelJSONHandler): the log has the whole line, as it will be in the pod's log.
func TestTheLineForAnUnrecognisedErrorThroughTheOTelHandler(t *testing.T) {
	var buf bytes.Buffer
	log := logging.NewSlogLogger(*slog.New(logging.NewOTelJSONHandler(slog.LevelDebug, &buf, logging.ServiceNameAttr("sample")...)))
	s := newTraceServer(t, newWidget("w", nil))
	r := newTraceReconciler(s, &widgetProvider{ops: s.ops, observeErr: errors.New("a text 6e2b")},
		WithLogger(log), WithErrorTexts(ErrorTextOptions{FullText: true}))
	_, _ = r.Reconcile(context.Background(), reqFor("w"))
	var line string
	for _, l := range strings.Split(buf.String(), "\n") {
		if strings.Contains(l, "diagnosis") {
			line = l
		}
	}
	t.Logf("sample line: %s", line)
	if !strings.Contains(line, `"error_full":"a text 6e2b"`) || !strings.Contains(line, `"diagnosis":"types=`) {
		t.Errorf("the line has no diagnosis and error_full: %q", line)
	}
}
