package reconciler

// The stamp against a real API server. The mock-client tests show what the
// reconciler sends; these show what the API server stores, which is the contract
// readers depend on: after a write that changes Ready without a verdict, the
// field is ABSENT in storage, also when the object was read with a stamp.
//
// The kind is its own (digLive, group digest.example.krateo.io), with a CRD
// whose status declares observedGeneration and observedAnnotationsDigest, so
// the Widget kind and the management-policy truth table are not disturbed.

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/conditions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	prv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
	"github.com/krateo-platformops/provider-runtime/pkg/ratelimit"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
	"github.com/krateo-platformops/provider-runtime/pkg/resource/fake"
)

var digLiveGVK = schema.GroupVersionKind{Group: "digest.example.krateo.io", Version: "v1", Kind: "DigLive"}

type digLive struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              struct {
		Message string `json:"message,omitempty"`
	} `json:"spec,omitempty"`
	Status digStatus `json:"status,omitempty"`
}

type digLiveList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []digLive `json:"items"`
}

func (m *digLive) DeepCopyObject() runtime.Object {
	out := &digLive{}
	j, err := json.Marshal(m)
	if err != nil {
		panic(err)
	}
	_ = json.Unmarshal(j, out)
	return out
}
func (m *digLiveList) DeepCopyObject() runtime.Object {
	out := &digLiveList{}
	j, err := json.Marshal(m)
	if err != nil {
		panic(err)
	}
	_ = json.Unmarshal(j, out)
	return out
}
func (m *digLive) GetCondition(ct prv1.ConditionType) prv1.Condition {
	return m.Status.GetCondition(ct)
}
func (m *digLive) SetConditions(c ...prv1.Condition)    { m.Status.SetConditions(c...) }
func (m *digLive) GetObservedGeneration() int64         { return m.Status.ObservedGeneration }
func (m *digLive) SetObservedGeneration(g int64)        { m.Status.ObservedGeneration = g }
func (m *digLive) GetObservedAnnotationsDigest() string { return m.Status.ObservedAnnotationsDigest }
func (m *digLive) SetObservedAnnotationsDigest(d string) {
	m.Status.ObservedAnnotationsDigest = d
}

var _ resource.AnnotationsDigestObserver = &digLive{}

// addDigLive registers the types under the kind names the CRD declares (the
// Go names are unexported, so AddKnownTypes would derive "digLive").
func addDigLive(s *runtime.Scheme) {
	s.AddKnownTypeWithName(digLiveGVK, &digLive{})
	s.AddKnownTypeWithName(digLiveGVK.GroupVersion().WithKind("DigLiveList"), &digLiveList{})
	metav1.AddToGroupVersion(s, digLiveGVK.GroupVersion())
}

func digLiveScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	addDigLive(s)
	return s
}

// digLiveCRD declares the two status fields, so the API server keeps them, and
// prunes anything else: a field the reconciler wrote and the schema doesn't
// declare would not survive.
func digLiveCRD() *apiextensionsv1.CustomResourceDefinition {
	preserve := &apiextensionsv1.JSONSchemaProps{Type: "object", XPreserveUnknownFields: ptr.To(true)}
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "diglives." + digLiveGVK.Group},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: digLiveGVK.Group,
			Names: apiextensionsv1.CustomResourceDefinitionNames{Kind: "DigLive", ListKind: "DigLiveList", Plural: "diglives", Singular: "diglive"},
			Scope: apiextensionsv1.NamespaceScoped,
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name: digLiveGVK.Version, Served: true, Storage: true,
				Subresources: &apiextensionsv1.CustomResourceSubresources{Status: &apiextensionsv1.CustomResourceSubresourceStatus{}},
				Schema: &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
					Type: "object",
					Properties: map[string]apiextensionsv1.JSONSchemaProps{
						"spec": *preserve,
						"status": {Type: "object", Properties: map[string]apiextensionsv1.JSONSchemaProps{
							"conditions":                {Type: "array", Items: &apiextensionsv1.JSONSchemaPropsOrArray{Schema: preserve}},
							"observedGeneration":        {Type: "integer", Format: "int64"},
							"observedAnnotationsDigest": {Type: "string"},
						}},
					},
				}},
			}},
		},
	}
}

// storedDigest reads the object as the API server stores it (unstructured, so
// absence is visible) and returns the stamp and whether the key is there.
func storedDigest(t *testing.T, key types.NamespacedName) (string, bool, prv1.ConditionReason) {
	t.Helper()
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(digLiveGVK)
	if err := traceClient.Get(context.Background(), key, u); err != nil {
		t.Fatal(err)
	}
	d, found, err := unstructured.NestedString(u.Object, "status", "observedAnnotationsDigest")
	if err != nil {
		t.Fatal(err)
	}
	var reason prv1.ConditionReason
	conds, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	for _, c := range conds {
		m := c.(map[string]any)
		if m["type"] == string(prv1.TypeReady) {
			reason = prv1.ConditionReason(m["reason"].(string))
		}
	}
	return d, found, reason
}

func TestAnnotationsDigestOnAnAPIServer(t *testing.T) {
	requireTraceAPIServer(t)
	ctx := context.Background()
	anns := map[string]string{"krateo.io/hooks-unverified": "yes", keyAnnotation: "k"}
	obj := &digLive{ObjectMeta: metav1.ObjectMeta{Name: "live", Namespace: "demo", Annotations: anns}}
	obj.APIVersion, obj.Kind = digLiveGVK.GroupVersion().String(), digLiveGVK.Kind
	if err := traceClient.Create(ctx, obj); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = traceClient.Delete(ctx, &digLive{ObjectMeta: metav1.ObjectMeta{Name: "live", Namespace: "demo"}})
	})
	key := types.NamespacedName{Namespace: "demo", Name: "live"}

	g := newGovernor(t, ratelimit.Options{MaxConcurrentReconciles: 2})
	mode := "ok"
	conn := &keyedConnector{
		key: func(resource.Managed) (string, error) { return "k", nil },
		connect: func(context.Context, resource.Managed) (ExternalClient, error) {
			if mode == "connect-error" {
				return nil, errGen
			}
			return &ExternalClientFns{
				ObserveFn: func(_ context.Context, mg resource.Managed) (ExternalObservation, error) {
					mg.SetConditions(prv1.Available())
					return ExternalObservation{ResourceExists: true, ResourceUpToDate: true}, nil
				},
			}, nil
		},
	}
	r := NewReconciler(&fake.Manager{Client: traceClient, Scheme: digLiveScheme()}, resource.ManagedKind(digLiveGVK),
		WithExternalConnecter(conn),
		WithRateLimitGovernor(g),
		WithFinalizer(resource.FinalizerFns{
			AddFinalizerFn:    func(context.Context, resource.Object) error { return nil },
			RemoveFinalizerFn: func(context.Context, resource.Object) error { return nil },
		}))
	pass := func(wantErr bool) {
		t.Helper()
		_, err := r.Reconcile(ctx, reqFor("live"))
		if (err != nil) != wantErr {
			t.Fatalf("Reconcile error = %v, want error: %v", err, wantErr)
		}
	}
	reqLive := func() map[string]string {
		u := &digLive{}
		if err := traceClient.Get(ctx, key, u); err != nil {
			t.Fatal(err)
		}
		return u.Annotations
	}

	// Pass 1 stamps: present, equal to the digest of the live annotations.
	pass(false)
	want := conditions.JudgedAnnotationsDigest(reqLive())
	d, found, reason := storedDigest(t, key)
	if !found || d != want || reason != prv1.ReasonAvailable {
		t.Fatalf("after pass 1: stamp %q (present %v), Ready reason %q; want %q, present, Available", d, found, reason, want)
	}

	// A pre-Observe deferral leaves it unchanged in storage.
	g.Observe(ctx, ratelimit.Signal{Key: "k", Throttled: true, RetryAfter: time.Minute})
	pass(false)
	d2, found2, reason2 := storedDigest(t, key)
	if !found2 || d2 != want || reason2 != prv1.ReasonAvailable {
		t.Fatalf("after a deferral: stamp %q (present %v), Ready reason %q; want it unchanged (%q) beside an unchanged Ready", d2, found2, reason2, want)
	}
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(digLiveGVK)
	if err := traceClient.Get(ctx, key, u); err != nil {
		t.Fatal(err)
	}
	if c, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions"); len(c) == 0 {
		t.Fatal("premise: no conditions stored")
	}
	synced := ""
	conds, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	for _, c := range conds {
		if m := c.(map[string]any); m["type"] == string(prv1.TypeSynced) {
			synced, _ = m["reason"].(string)
		}
	}
	if synced != string(prv1.ReasonReconcileDeferred) {
		t.Fatalf("premise: Synced reason after the throttled pass = %q, want the pass to have been deferred", synced)
	}

	// A pass that ends in a Connect error changes Ready (to NotObserved) with no
	// verdict, on an object read WITH a stamp: the stored field is absent.
	g2 := newGovernor(t, ratelimit.Options{MaxConcurrentReconciles: 2}) // an unthrottled governor for the next passes
	r = NewReconciler(&fake.Manager{Client: traceClient, Scheme: digLiveScheme()}, resource.ManagedKind(digLiveGVK),
		WithExternalConnecter(conn),
		WithRateLimitGovernor(g2),
		WithFinalizer(resource.FinalizerFns{
			AddFinalizerFn:    func(context.Context, resource.Object) error { return nil },
			RemoveFinalizerFn: func(context.Context, resource.Object) error { return nil },
		}))
	mode = "connect-error"
	pass(true)
	d3, found3, reason3 := storedDigest(t, key)
	if found3 || d3 != "" || reason3 != prv1.ReasonNotObserved {
		t.Fatalf("after the Connect error: stamp %q (present %v), Ready reason %q; want the field ABSENT beside NotObserved", d3, found3, reason3)
	}

	// The next healthy pass stamps again.
	mode = "ok"
	pass(false)
	d4, found4, _ := storedDigest(t, key)
	if !found4 || d4 != conditions.JudgedAnnotationsDigest(reqLive()) {
		t.Fatalf("after recovery: stamp %q (present %v), want the live digest", d4, found4)
	}
}
