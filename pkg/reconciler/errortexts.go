package reconciler

import (
	"context"
	"errors"
	"hash/fnv"
	"reflect"
	"sync"

	"github.com/krateo-platformops/plumbing/kubeutil/errortext"

	"github.com/krateo-platformops/provider-runtime/pkg/logging"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
)

// ErrorTextOptions are the settings of the texts the runtime builds from the
// errors of the provider's code, with WithErrorTexts. Every field is off by
// default.
type ErrorTextOptions struct {
	// Policies lists the admission policies and webhooks whose own message the
	// runtime may show, marked as the policy's own text. The names are exact.
	Policies []errortext.Policy

	// PolicyHint is a fixed sentence that follows the name of a policy whose
	// message is not shown, for instance where an operator can read it.
	PolicyHint string

	// FullText adds the field error_full to the one log line the runtime
	// writes for an error it did not recognise: the original text, unfiltered,
	// once per fault and object. It is for diagnosing a problem and nothing
	// else: it never goes to a condition, an event, a span or the error hook.
	// A warning is logged at every start while it is on.
	FullText bool
}

// WithErrorTexts sets the options of the texts of errors (ErrorTextOptions).
// Without it the runtime shows no policy text, no full text and no hint.
func WithErrorTexts(o ErrorTextOptions) ReconcilerOption {
	return func(r *Reconciler) {
		r.errtext.configure(o)
	}
}

// UnrecognisedErrorRecorder is the optional interface a MetricsRecorder
// implements to count the errors the runtime did not recognise, by the Go type
// of the innermost error. It is not part of MetricsRecorder, which stays as it
// is; the telemetry package's recorder implements it.
type UnrecognisedErrorRecorder interface {
	// IncUnrecognisedError counts one error whose innermost Go type is errType,
	// or "other" past the first maxUnrecognisedTypes different types.
	IncUnrecognisedError(ctx context.Context, errType string)
}

const (
	// maxUnrecognisedTypes bounds the different type labels of the counter.
	maxUnrecognisedTypes = 50
	// otherErrorType is the label of every type past the bound.
	otherErrorType = "other"
	// maxFullTextSeen bounds the memory of the faults whose full text was logged.
	maxFullTextSeen = 1024
	// maxTypeLabel bounds one type label, in bytes.
	maxTypeLabel = 100
)

// errorTexts is what the Reconciler keeps for the texts of errors.
type errorTexts struct {
	opts     []errortext.Option
	fullText bool

	mu    sync.Mutex
	types map[string]struct{}
	seen  map[uint64]struct{}
}

// configure applies WithErrorTexts.
func (e *errorTexts) configure(o ErrorTextOptions) {
	e.opts = nil
	if len(o.Policies) > 0 {
		e.opts = append(e.opts, errortext.WithPolicyTexts(o.Policies...))
	}
	if o.PolicyHint != "" {
		e.opts = append(e.opts, errortext.WithPolicyHint(o.PolicyHint))
	}
	e.fullText = o.FullText
}

// typeLabel is the label the counter gets for a type: the type itself while
// fewer than maxUnrecognisedTypes different ones were counted, "other" after.
func (e *errorTexts) typeLabel(t string) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, ok := e.types[t]; ok {
		return t
	}
	if len(e.types) >= maxUnrecognisedTypes {
		return otherErrorType
	}
	if e.types == nil {
		e.types = map[string]struct{}{}
	}
	e.types[t] = struct{}{}
	return t
}

// firstSight reports whether the full text of this fault of this object was not
// logged yet, and remembers it. The memory is bounded: when it is full it starts
// again, so a fault may be logged once more.
func (e *errorTexts) firstSight(object, text string) bool {
	h := fnv.New64a()
	_, _ = h.Write([]byte(object))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(text))
	k := h.Sum64()
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, ok := e.seen[k]; ok {
		return false
	}
	if e.seen == nil || len(e.seen) >= maxFullTextSeen {
		e.seen = map[uint64]struct{}{}
	}
	e.seen[k] = struct{}{}
	return true
}

// innermostType is the Go type of the innermost error of a single chain of
// wrappers, as a label, never a text. It looks through an *errortext.Error
// (its Unwrap is the original), so an error the provider made with
// errortext.With or Wrap is counted by what it was made from.
func innermostType(err error) string {
	for i := 0; i < 32; i++ {
		next := errors.Unwrap(err)
		if next == nil {
			break
		}
		err = next
	}
	t := reflect.TypeOf(err).String()
	if len(t) > maxTypeLabel {
		t = t[:maxTypeLabel]
	}
	return t
}

// isOurs reports an error that is already an *errortext.Error at its top.
func isOurs(err error) bool {
	_, ok := err.(*errortext.Error) //nolint:errorlint // only the error itself, not a wrapper around it
	return ok
}

// wrapErr is the one place where an error becomes public text. obj is what the
// request that failed was about; an empty Object says the runtime does not know.
// It is nil for nil, and an error that is already one of ours is kept.
func (r *Reconciler) wrapErr(err error, obj errortext.Object, step string) error {
	if err == nil || isOurs(err) {
		return err
	}
	return errortext.Wrap(err, obj, step, r.errtext.opts...)
}

// entrance is where an error of the PROVIDER's code comes in: Connect, Observe,
// Create, Update, Delete, Disconnect, the rate-limit keys, the credential
// references (the closure the credential-use library calls) and a finalizer
// or annotation updater of the provider's own type. The runtime does not know what the
// provider's request was about, so the object is empty. An error that was not
// recognised is also logged once, as its Go types and the length of its text,
// and counted: also one the provider made with errortext.With or Wrap from one
// that was not, which is one of ours and keeps its text as it came. The caller
// decides how often it comes in: a call that repeats in a pass (the rate-limit
// keys, asked up to three times) comes in once, where it is logged. What the
// credential-use library returns is not the provider's code: see fromLibrary.
// The result is nil for nil.
func (r *Reconciler) entrance(ctx context.Context, log logging.Logger, mg resource.Managed, err error) error {
	if err == nil {
		return nil
	}
	if d := errortext.Diagnosis(err, errortext.Object{}, ""); d != "" {
		r.unrecognised(ctx, log, mg, err, d)
	}
	return r.wrapErr(err, errortext.Object{}, "")
}

// fromLibrary is where an error the credential-use library returns comes in:
// Acquire's conflict and failure, and BeforeEstablish's. It is not the
// provider's code, and an error of the provider's inside it (the credential
// references) was diagnosed and counted when it came in through entrance, so
// this only gives it its public text, for an unknown object: no log line and
// no counter, which is how nothing is counted twice. The result is nil for nil.
func (r *Reconciler) fromLibrary(err error) error {
	return r.wrapErr(err, errortext.Object{}, "")
}

// own is where an error of one of the runtime's own requests about the managed
// resource comes in: its Get, Update, Status().Update, the library's finalizers,
// the library's annotation updater and the trace marker. The object is the
// managed resource. step is one word, without spaces, for what the request
// did: "get", "update", "update-status" or "annotate"; the text reads
// "<step> <Kind> <namespace>/<name> failed: <code and reason>".
func (r *Reconciler) own(err error, mg resource.Managed, step string) error {
	return r.ownNamed(err, mg.GetNamespace(), mg.GetName(), step)
}

// ownNamed is own for a managed resource that was not read: only its name is known.
func (r *Reconciler) ownNamed(err error, namespace, name, step string) error {
	if err == nil || isOurs(err) {
		return err
	}
	return r.wrapErr(err, errortext.Object{Group: r.objectGroup, Kind: r.objectKind, Namespace: namespace, Name: name}, step)
}

// ownsFinalizer says that f is one of the library's own finalizers, whose
// requests are the runtime's own, about the managed resource, whether it is the
// default or was given with WithFinalizer: the decision is by the type, not by
// whether an option was used. A provider's type, even one that embeds ours, is
// the provider's code (a type switch on the exact type does not match it).
func ownsFinalizer(f resource.Finalizer) bool {
	switch f.(type) {
	case *resource.APIFinalizer, *resource.MultiNameAPIFinalizer:
		return true
	}
	return false
}

// ownsUpdater is ownsFinalizer for the critical annotation updater.
func ownsUpdater(u CriticalAnnotationUpdater) bool {
	_, ok := u.(*RetryingCriticalAnnotationUpdater)
	return ok
}

// finalizerErr is the error of a call of the finalizer: the runtime's own
// request when it is one of the library's finalizers, an error of the
// provider's code when it is a type of the provider's.
func (r *Reconciler) finalizerErr(ctx context.Context, log logging.Logger, mg resource.Managed, err error) error {
	if ownsFinalizer(r.managed.Finalizer) {
		return r.own(err, mg, "update")
	}
	return r.entrance(ctx, log, mg, err)
}

// updaterErr is the same for the critical annotation updater.
func (r *Reconciler) updaterErr(ctx context.Context, log logging.Logger, mg resource.Managed, err error) error {
	if ownsUpdater(r.managed.CriticalAnnotationUpdater) {
		return r.own(err, mg, "annotate")
	}
	return r.entrance(ctx, log, mg, err)
}

// unrecognised logs the one line for an error that was not recognised and
// counts it by type. d is errortext.Diagnosis of err.
func (r *Reconciler) unrecognised(ctx context.Context, log logging.Logger, mg resource.Managed, err error, d string) {
	if m, ok := r.metrics.(UnrecognisedErrorRecorder); ok {
		m.IncUnrecognisedError(ctx, r.errtext.typeLabel(innermostType(err)))
	}
	if log == nil {
		return
	}
	kv := []any{"diagnosis", d}
	if r.errtext.fullText && mg != nil {
		obj := string(mg.GetUID()) + "/" + mg.GetNamespace() + "/" + mg.GetName()
		if text := errortext.FullText(err, errortext.Object{}, ""); text != "" && r.errtext.firstSight(obj, text) {
			kv = append(kv, "error_full", text)
		}
	}
	log.Info("An error was not recognised, so its text is not shown here", kv...)
}
