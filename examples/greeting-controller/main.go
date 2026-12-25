// Command greeting-controller is a minimal, compilable managed-resource
// controller built on provider-runtime. It reconciles a Greeting custom
// resource against a fake "external system" (an in-process store of external
// names), demonstrating the full wiring a real Krateo provider uses:
//
//   - a Managed type (Greeting) embedding provider-runtime conditions,
//   - an ExternalConnecter / ExternalClient pair (Observe/Create/Update/Delete),
//   - reconciler.NewReconciler with functional options,
//   - controller.DefaultOptions() -> ForControllerRuntime() queue wiring,
//   - the OTel-model slog logging handler from pkg/logging.
//
// Build it with `go build .` (no cluster needed). Running it requires a
// kubeconfig and the Greeting CRD from ./crd.yaml — see README.md.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/kubeutil/errortext"

	prv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
	"github.com/krateo-platformops/provider-runtime/pkg/controller"
	"github.com/krateo-platformops/provider-runtime/pkg/logging"
	"github.com/krateo-platformops/provider-runtime/pkg/meta"
	"github.com/krateo-platformops/provider-runtime/pkg/ratelimit"
	"github.com/krateo-platformops/provider-runtime/pkg/reconciler"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
)

// GroupVersion identifies the example API group.
var GroupVersion = schema.GroupVersion{Group: "examples.krateo.io", Version: "v1"}

// GreetingSpec is the desired state: just a message.
type GreetingSpec struct {
	Message string `json:"message,omitempty"`
}

// GreetingStatus embeds provider-runtime's conditioned status and declares its
// own observedGeneration, the field resource.GenerationObserver records.
type GreetingStatus struct {
	prv1.ConditionedStatus `json:",inline"`

	// ObservedGeneration is the metadata.generation the reconciler last
	// observed; Ready and Synced describe that generation's spec.
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// ObservedAnnotationsDigest is the digest of the judged annotations the
	// Ready condition was decided with (resource.AnnotationsDigestObserver).
	ObservedAnnotationsDigest string `json:"observedAnnotationsDigest,omitempty"`
}

// Greeting is a managed resource: it satisfies resource.Managed by combining
// Kubernetes object metadata with provider-runtime conditions.
type Greeting struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   GreetingSpec   `json:"spec,omitempty"`
	Status GreetingStatus `json:"status,omitempty"`
}

// GetCondition satisfies resource.Conditioned.
func (g *Greeting) GetCondition(ct prv1.ConditionType) prv1.Condition {
	return g.Status.GetCondition(ct)
}

// SetConditions satisfies resource.Conditioned.
func (g *Greeting) SetConditions(c ...prv1.Condition) {
	g.Status.SetConditions(c...)
}

// GetObservedGeneration satisfies resource.GenerationObserver. Implementing it
// is the opt-in: the reconciler then records the metadata.generation each
// successful pass observed in status.observedGeneration, which crd.yaml must
// declare.
func (g *Greeting) GetObservedGeneration() int64 {
	return g.Status.ObservedGeneration
}

// SetObservedGeneration satisfies resource.GenerationObserver.
func (g *Greeting) SetObservedGeneration(gen int64) {
	g.Status.ObservedGeneration = gen
}

var _ resource.GenerationObserver = &Greeting{}

// GetObservedAnnotationsDigest satisfies resource.AnnotationsDigestObserver.
// Implementing it, with GenerationObserver above, is the opt-in: the reconciler
// then stamps status.observedAnnotationsDigest with the digest of the judged
// annotations its Ready was decided with, which crd.yaml must declare.
func (g *Greeting) GetObservedAnnotationsDigest() string {
	return g.Status.ObservedAnnotationsDigest
}

// SetObservedAnnotationsDigest satisfies resource.AnnotationsDigestObserver.
func (g *Greeting) SetObservedAnnotationsDigest(d string) {
	g.Status.ObservedAnnotationsDigest = d
}

var _ resource.AnnotationsDigestObserver = &Greeting{}

// DeepCopyObject satisfies runtime.Object. It copies the status's own fields
// too: the cache hands the reconciler a copy, and a copy that lost
// observedGeneration would read as a spec change pending on every paused pass.
func (g *Greeting) DeepCopyObject() runtime.Object {
	out := &Greeting{TypeMeta: g.TypeMeta, Spec: g.Spec}
	g.DeepCopyInto(&out.ObjectMeta)
	if cs := g.Status.DeepCopy(); cs != nil {
		out.Status.ConditionedStatus = *cs
	}
	out.Status.ObservedGeneration = g.Status.ObservedGeneration
	out.Status.ObservedAnnotationsDigest = g.Status.ObservedAnnotationsDigest
	return out
}

// GreetingList is the list kind, required for scheme registration and caching.
type GreetingList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Greeting `json:"items"`
}

// DeepCopyObject satisfies runtime.Object.
func (gl *GreetingList) DeepCopyObject() runtime.Object {
	out := &GreetingList{TypeMeta: gl.TypeMeta}
	gl.DeepCopyInto(&out.ListMeta)
	out.Items = make([]Greeting, len(gl.Items))
	for i := range gl.Items {
		out.Items[i] = *gl.Items[i].DeepCopyObject().(*Greeting)
	}
	return out
}

// externalStore stands in for a real external system (a cloud API, a Git
// host, ...). Keyed by external name.
type externalStore map[string]string

// connector satisfies reconciler.ExternalConnecter. A real provider would read
// credentials here (e.g. via resource.GetSecret) and build an API client.
type connector struct {
	log   logging.Logger
	store externalStore
}

func (c *connector) Connect(_ context.Context, _ resource.Managed) (reconciler.ExternalClient, error) {
	return &external{log: c.log, store: c.store}, nil
}

// RateLimitKey satisfies reconciler.RateLimitKeyer, which opts this provider's
// calls into the rate-limit governor when it is enabled. Every Greeting talks
// to the same external store, so there is one key. A provider for an HTTP API
// returns the endpoint host (httpsignal.HostKey of its base URL), or
// host|credential-reference when the quota is per identity. It must not do
// I/O.
func (c *connector) RateLimitKey(_ resource.Managed) (string, error) {
	return "greeting-store", nil
}

// errNotAGreeting is an error with fixed words. The runtime shows an error by
// its Go type unless it is an errortext error: use errortext.New for your own
// errors, and errortext.With(err, "words") to add words to one, never fmt.Errorf.
var errNotAGreeting error = errortext.New("managed resource is not a Greeting")

// external satisfies reconciler.ExternalClient against the fake store.
type external struct {
	log   logging.Logger
	store externalStore
}

// Observe sets the Ready condition on every path that returns a nil error: that
// is the provider-runtime Ready contract (since v1.8.0), checked per path in
// main_test.go with reconcilertest.AssertObserveSetsReady. On an error the
// runtime sets Ready to NotObserved itself.
func (e *external) Observe(_ context.Context, mg resource.Managed) (reconciler.ExternalObservation, error) {
	g, ok := mg.(*Greeting)
	if !ok {
		return reconciler.ExternalObservation{}, errNotAGreeting
	}

	name := meta.GetExternalName(g)
	if name == "" {
		g.SetConditions(prv1.Unavailable().WithMessage("the external greeting has not been created"))
		return reconciler.ExternalObservation{ResourceExists: false}, nil
	}

	got, exists := e.store[name]
	if !exists {
		g.SetConditions(prv1.Unavailable().WithMessage("the external greeting does not exist"))
		return reconciler.ExternalObservation{ResourceExists: false}, nil
	}

	// The greeting exists and serves a message, so it is available even while
	// the message is out of date; Update brings it up to date.
	g.SetConditions(prv1.Available())
	if got != g.Spec.Message {
		return reconciler.ExternalObservation{
			ResourceExists:   true,
			ResourceUpToDate: false,
			Diff:             fmt.Sprintf("message: %q != %q", got, g.Spec.Message),
		}, nil
	}

	return reconciler.ExternalObservation{ResourceExists: true, ResourceUpToDate: true}, nil
}

func (e *external) Create(ctx context.Context, mg resource.Managed) error {
	g := mg.(*Greeting)
	meta.SetExternalName(g, g.GetName())
	e.store[g.GetName()] = g.Spec.Message
	logging.WithContext(e.log, ctx).Info("created external resource", "externalName", g.GetName())
	return nil
}

func (e *external) Update(ctx context.Context, mg resource.Managed) error {
	g := mg.(*Greeting)
	e.store[meta.GetExternalName(g)] = g.Spec.Message
	logging.WithContext(e.log, ctx).Info("updated external resource", "externalName", meta.GetExternalName(g))
	return nil
}

func (e *external) Delete(ctx context.Context, mg resource.Managed) error {
	g := mg.(*Greeting)
	delete(e.store, meta.GetExternalName(g))
	logging.WithContext(e.log, ctx).Info("deleted external resource", "externalName", meta.GetExternalName(g))
	return nil
}

// rateLimitFlags declares the rate-limit governor's flags on fs, each defaulting
// to its env. The governor is off unless the chart turns it on. One flag (or
// its env) enables each input; every other setting has a working default. See
// docs/configuration.md for the full table.
func rateLimitFlags(fs *flag.FlagSet, o *controller.RateLimitOptions) {
	fs.BoolVar(&o.Enabled, "rate-limit-governor",
		env.Bool("GREETING_PROVIDER_RATE_LIMIT_GOVERNOR", false),
		"Slow reconciles down automatically when the external API signals a rate limit.")
	o.MaxHold = new(time.Duration)
	fs.DurationVar(o.MaxHold, "rate-limit-max-hold",
		env.Duration("GREETING_PROVIDER_RATE_LIMIT_MAX_HOLD", ratelimit.DefaultMaxHold),
		"The longest a server's refusal holds its key, however long the server asks for. 0 means no cap.")
	fs.BoolVar(&o.Saturation.Enabled, "saturation-governor",
		env.Bool("GREETING_PROVIDER_SATURATION_GOVERNOR", false),
		"Slow reconciles down automatically when this container is CPU-saturated.")
	fs.BoolVar(&o.Saturation.ExperimentalMemoryWorkingSet, "saturation-experimental-memory",
		env.Bool("GREETING_PROVIDER_SATURATION_EXPERIMENTAL_MEMORY", false),
		"EXPERIMENTAL: also read the memory working set. It is not OOM protection; see docs/configuration.md.")
}

func main() {
	// OTel-model JSON logs on stderr (timestamp, SeverityText/Number,
	// service.name, trace/span ids when a span is in context).
	log := logging.NewSlogLogger(*slog.New(
		logging.NewOTelJSONHandler(slog.LevelDebug, os.Stderr,
			logging.ServiceNameAttr("greeting-controller")...)))

	o := controller.DefaultOptions()
	o.Logger = log

	rateLimitFlags(flag.CommandLine, &o.RateLimit)
	flag.Parse()

	scheme := runtime.NewScheme()
	scheme.AddKnownTypes(GroupVersion, &Greeting{}, &GreetingList{})
	metav1.AddToGroupVersion(scheme, GroupVersion)

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{Scheme: scheme})
	if err != nil {
		log.Error(err, "unable to create manager")
		os.Exit(1)
	}

	if err := o.SetupRateLimitGovernor(mgr); err != nil {
		log.Error(err, "unable to set up the rate-limit governor")
		os.Exit(1)
	}

	r := reconciler.NewReconciler(mgr,
		resource.ManagedKind(GroupVersion.WithKind("Greeting")),
		reconciler.WithExternalConnecter(&connector{log: log, store: externalStore{}}),
		reconciler.WithLogger(log.WithValues("controller", "greeting")),
		// A no-op when the governor is off (o.RateLimitGovernor is nil).
		reconciler.WithRateLimitGovernor(o.RateLimitGovernor),
		// A status write that conflicts reads the object live once, to say in
		// the error what changed. Nothing is decided from the read.
		reconciler.WithAPIReader(mgr.GetAPIReader()),
	)

	if err := ctrl.NewControllerManagedBy(mgr).
		Named("greeting").
		// Spec changes only, plus an edit of a judged annotation. That edit
		// doesn't bump the generation, so the predicate is ORed in: the pass it
		// triggers re-stamps status.observedAnnotationsDigest.
		For(&Greeting{}, builder.WithPredicates(predicate.Or(predicate.GenerationChangedPredicate{}, reconciler.JudgedAnnotationsChangedPredicate))).
		WithOptions(o.ForControllerRuntime()).
		Complete(r); err != nil {
		log.Error(err, "unable to create controller")
		os.Exit(1)
	}

	log.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		log.Error(err, "manager exited with error")
		os.Exit(1)
	}
}
