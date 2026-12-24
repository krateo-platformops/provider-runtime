package reconciler

// A measurement, not a regression test (issue #218). It stores objects whose CRD
// has fields the Go type (Widget: spec.wanted only) does not know, through an
// unstructured client, and writes them with the library's real functions, with a
// real Reconciler, and with two candidate helpers that exist only in this file:
//
//	A. a JSON merge patch with the optimistic lock (as writeMarker does);
//	B. a live unstructured Get, UID and resourceVersion compared, metadata
//	   changed, unstructured Update.
//
// Every result is printed as a line "ROW|kind|write|impl|outcome|field|deletion"
// (and written to $NARROW_OUT when set). Run it with
//
//	NARROW_REQUIRE=1 KUBEBUILDER_ASSETS=... go test -run '^TestNarrowWrites$' -v ./pkg/reconciler/
//
// NARROW_REQUIRE=1 makes a missing envtest fail the test instead of skipping it.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/krateo-platformops/provider-runtime/pkg/meta"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
	"github.com/krateo-platformops/provider-runtime/pkg/resource/fake"
)

const (
	nwFin    = "narrow.test.krateo.io/finalizer"
	nwLegacy = "narrow.test.krateo.io/legacy"
	nwOther  = "other.test.krateo.io/finalizer"
	nwNS     = "demo"
)

// nwKind is one CRD: the Go type knows spec.wanted and the Widget status, the
// CRD knows more.
type nwKind struct {
	id     string
	what   string
	group  string
	gvk    schema.GroupVersionKind
	scheme *runtime.Scheme
	cl     client.WithWatch // admin, typed and unstructured
	crd    *apiextensionsv1.CustomResourceDefinition
	// unk is where the field the Go type doesn't know is stored.
	unkPath []string
	hasUnk  bool // the stored objects carry it
}

type nwRow struct{ kind, write, impl, outcome, field, deletion string }

type nwLab struct {
	t      *testing.T
	ctx    context.Context
	admin  *rest.Config
	kinds  map[string]*nwKind
	rows   []nwRow
	n      int
	notes  []string
	scheme *runtime.Scheme
	meta   client.Client // CRDs and RBAC
}

func (l *nwLab) row(k *nwKind, write, impl, outcome, field, deletion string) {
	r := nwRow{k.id, write, impl, outcome, field, deletion}
	l.rows = append(l.rows, r)
	line := fmt.Sprintf("ROW|%s|%s|%s|%s|%s|%s", r.kind, r.write, r.impl, r.outcome, r.field, r.deletion)
	l.emit(line)
	bad := strings.Contains(outcome, "refused") || strings.Contains(outcome, "returned error") || strings.Contains(outcome, "last error")
	if bad {
		l.t.Errorf("%s / %s / %s: %s", k.id, write, impl, outcome)
	}
	// The unknown field must still be there, or the object gone with the deletion
	// that was asked for. Exception, documented and unchanged by this step: the
	// status write of the Reconciler replaces the status, so a status field the
	// Go type does not know is lost on kind d.
	if field != "kept" && field != "n/a" && field != "object gone" && !(k.id == "d" && impl == "reconciler") {
		l.t.Errorf("%s / %s / %s: the unknown field is %s", k.id, write, impl, field)
	}
	if !strings.HasPrefix(deletion, "finished") && !strings.HasPrefix(deletion, "n/a") {
		l.t.Errorf("%s / %s / %s: deletion: %s", k.id, write, impl, deletion)
	}
}

func (l *nwLab) note(format string, a ...any) {
	line := "NOTE|" + fmt.Sprintf(format, a...)
	l.notes = append(l.notes, line)
	l.emit(line)
}

var nwOutMu sync.Mutex

func (l *nwLab) emit(line string) {
	line = strings.ReplaceAll(line, "\n", " ")
	fmt.Println(line)
	if p := os.Getenv("NARROW_OUT"); p != "" {
		nwOutMu.Lock()
		defer nwOutMu.Unlock()
		f, err := os.OpenFile(p, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err == nil {
			_, _ = f.WriteString(line + "\n")
			_ = f.Close()
		}
	}
}

// ---------------------------------------------------------------- CRDs

func nwCRD(id string, mut func(spec, status *apiextensionsv1.JSONSchemaProps)) *apiextensionsv1.CustomResourceDefinition {
	group := id + ".narrow.test.krateo.io"
	spec := apiextensionsv1.JSONSchemaProps{Type: "object", Properties: map[string]apiextensionsv1.JSONSchemaProps{
		"wanted": {Type: "string"},
		"unk":    {Type: "string", MaxLength: ptr.To(int64(64))},
	}}
	status := apiextensionsv1.JSONSchemaProps{Type: "object", XPreserveUnknownFields: ptr.To(true), Properties: map[string]apiextensionsv1.JSONSchemaProps{
		"extra": {Type: "string"},
	}}
	if mut != nil {
		mut(&spec, &status)
	}
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "widgets." + group},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: group,
			Names: apiextensionsv1.CustomResourceDefinitionNames{Kind: "Widget", ListKind: "WidgetList", Plural: "widgets", Singular: "widget"},
			Scope: apiextensionsv1.NamespaceScoped,
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name: "v1", Served: true, Storage: true,
				Subresources: &apiextensionsv1.CustomResourceSubresources{Status: &apiextensionsv1.CustomResourceSubresourceStatus{}},
				Schema: &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
					Type: "object",
					Properties: map[string]apiextensionsv1.JSONSchemaProps{
						"spec":   spec,
						"status": status,
					},
				}},
			}},
		},
	}
}

func (l *nwLab) install(id, what string, hasUnk bool, unkPath []string, crd *apiextensionsv1.CustomResourceDefinition) *nwKind {
	t := l.t
	group := crd.Spec.Group
	gvk := schema.GroupVersionKind{Group: group, Version: "v1", Kind: "Widget"}
	s := runtime.NewScheme()
	s.AddKnownTypes(gvk.GroupVersion(), &Widget{}, &WidgetList{})
	metav1.AddToGroupVersion(s, gvk.GroupVersion())
	cl, err := client.NewWithWatch(l.admin, client.Options{Scheme: s})
	if err != nil {
		t.Fatal(err)
	}
	k := &nwKind{id: id, what: what, group: group, gvk: gvk, scheme: s, cl: cl, crd: crd, unkPath: unkPath, hasUnk: hasUnk}
	if err := l.meta.Create(l.ctx, crd); err != nil {
		t.Fatalf("create crd %s: %v", id, err)
	}
	l.kinds[id] = k
	l.waitServed(k)
	return k
}

// waitServed waits until the kind can be listed.
func (l *nwLab) waitServed(k *nwKind) {
	l.t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for {
		u := &unstructured.UnstructuredList{}
		u.SetGroupVersionKind(k.gvk.GroupVersion().WithKind("WidgetList"))
		err := k.cl.List(l.ctx, u, client.InNamespace(nwNS))
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			l.t.Fatalf("kind %s not served: %v", k.id, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// ---------------------------------------------------------------- objects

type nwOpt struct {
	finalizers  []string
	annotations map[string]string
	noUnk       bool
	name        string
}

// store creates the object through an unstructured client, with the unknown
// field set (spec.unk, or status.extra for kind d), and checks that it is there.
func (l *nwLab) store(k *nwKind, o nwOpt) string {
	t := l.t
	t.Helper()
	l.n++
	name := fmt.Sprintf("o%d", l.n)
	if o.name != "" {
		name = o.name
	}
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(k.gvk)
	u.SetName(name)
	u.SetNamespace(nwNS)
	spec := map[string]any{"wanted": "w0"}
	if k.hasUnk && !o.noUnk && k.unkPath[0] == "spec" {
		spec["unk"] = "stored"
	}
	u.Object["spec"] = spec
	ann := map[string]string{"keep": "me"}
	for a, v := range o.annotations {
		ann[a] = v
	}
	u.SetAnnotations(ann)
	if len(o.finalizers) > 0 {
		u.SetFinalizers(o.finalizers)
	}
	if err := k.cl.Create(l.ctx, u); err != nil {
		t.Fatalf("store %s/%s: %v", k.id, name, err)
	}
	if k.hasUnk && k.unkPath[0] == "status" {
		u.Object["status"] = map[string]any{"extra": "stored"}
		if err := k.cl.Status().Update(l.ctx, u); err != nil {
			t.Fatalf("store status %s/%s: %v", k.id, name, err)
		}
	}
	// The control of every "kept" claim: the field is there before the write.
	if k.hasUnk && !o.noUnk {
		if got := l.field(k, name); got != "kept" {
			t.Fatalf("setup: %s/%s: the stored object does not carry the unknown field (%s)", k.id, name, got)
		}
	}
	t.Cleanup(func() { l.release(k, name) })
	return name
}

func (l *nwLab) release(k *nwKind, name string) {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(k.gvk)
	u.SetName(name)
	u.SetNamespace(nwNS)
	_ = k.cl.Patch(l.ctx, u, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`)))
	_ = k.cl.Delete(l.ctx, u)
}

func (l *nwLab) live(k *nwKind, name string) (*unstructured.Unstructured, error) {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(k.gvk)
	err := k.cl.Get(l.ctx, types.NamespacedName{Namespace: nwNS, Name: name}, u)
	return u, err
}

// field says whether the unknown field is still in the stored object.
func (l *nwLab) field(k *nwKind, name string) string {
	if !k.hasUnk {
		return "n/a"
	}
	u, err := l.live(k, name)
	if kerrors.IsNotFound(err) {
		return "object gone"
	}
	if err != nil {
		return "get failed: " + err.Error()
	}
	v, found, _ := unstructured.NestedString(u.Object, k.unkPath...)
	if found && v == "stored" {
		return "kept"
	}
	return "LOST"
}

func (l *nwLab) typed(k *nwKind, name string) *Widget {
	w := &Widget{}
	if err := k.cl.Get(l.ctx, types.NamespacedName{Namespace: nwNS, Name: name}, w); err != nil {
		l.t.Fatalf("typed get %s/%s: %v", k.id, name, err)
	}
	return w
}

func (l *nwLab) del(k *nwKind, name string) {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(k.gvk)
	u.SetName(name)
	u.SetNamespace(nwNS)
	if err := k.cl.Delete(l.ctx, u); err != nil {
		l.t.Fatalf("delete %s/%s: %v", k.id, name, err)
	}
}

// outcome renders an error: accepted, or refused with the API server's reason.
func nwOutcome(err error) string {
	if err == nil {
		return "accepted"
	}
	s := strings.ReplaceAll(err.Error(), "\n", " ")
	if len(s) > 170 {
		s = s[:170] + "..."
	}
	return fmt.Sprintf("refused/%s: %s", kerrors.ReasonForError(err), s)
}

func (l *nwLab) deletion(k *nwKind, name string) string {
	u, err := l.live(k, name)
	if kerrors.IsNotFound(err) {
		return "finished (object gone)"
	}
	if err != nil {
		return "get failed: " + err.Error()
	}
	if u.GetDeletionTimestamp() == nil {
		return "n/a (not deleting)"
	}
	return fmt.Sprintf("STUCK (deleting, finalizers %v)", u.GetFinalizers())
}

// ---------------------------------------------------------------- requests

type nwReqs struct {
	mu sync.Mutex
	l  []string
}

type nwRT func(*http.Request) (*http.Response, error)

func (f nwRT) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func (r *nwReqs) wrap(cfg *rest.Config) *rest.Config {
	c := rest.CopyConfig(cfg)
	c.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return nwRT(func(req *http.Request) (*http.Response, error) {
			if strings.Contains(req.URL.Path, "/widgets") {
				p := req.URL.Path
				if i := strings.Index(p, "/namespaces/"); i >= 0 {
					p = p[i+len("/namespaces/"):]
				}
				s := req.Method + " " + p
				if req.URL.Query().Get("watch") != "" {
					s += " ?watch"
				}
				if req.Method == http.MethodPatch {
					s += " (" + req.Header.Get("Content-Type") + ")"
				}
				r.mu.Lock()
				r.l = append(r.l, s)
				r.mu.Unlock()
			}
			return rt.RoundTrip(req)
		})
	})
	return c
}

func (r *nwReqs) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.l
	r.l = nil
	return out
}

// ---------------------------------------------------------------- write log

type nwWrites struct {
	mu sync.Mutex
	l  []string
}

func (w *nwWrites) add(what string, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err == nil {
		w.l = append(w.l, what+":accepted")
		return
	}
	s := strings.ReplaceAll(err.Error(), "\n", " ")
	if len(s) > 110 {
		s = s[:110] + "..."
	}
	w.l = append(w.l, fmt.Sprintf("%s:refused/%s(%s)", what, kerrors.ReasonForError(err), s))
}

func (w *nwWrites) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return strings.Join(w.l, " ; ")
}

func nwLogging(c client.WithWatch, w *nwWrites) client.WithWatch {
	return interceptor.NewClient(c, interceptor.Funcs{
		Update: func(ctx context.Context, cc client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			err := cc.Update(ctx, obj, opts...)
			w.add("Update", err)
			return err
		},
		Patch: func(ctx context.Context, cc client.WithWatch, obj client.Object, p client.Patch, opts ...client.PatchOption) error {
			err := cc.Patch(ctx, obj, p, opts...)
			w.add("Patch", err)
			return err
		},
		SubResourceUpdate: func(ctx context.Context, cc client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			err := cc.SubResource(sub).Update(ctx, obj, opts...)
			w.add("Status", err)
			return err
		},
	})
}

// ---------------------------------------------------------------- reconciler

func (l *nwLab) reconciler(k *nwKind, c client.Client, p *widgetProvider, o ...ReconcilerOption) *Reconciler {
	return NewReconciler(&fake.Manager{Client: c, Scheme: k.scheme}, resource.ManagedKind(k.gvk),
		append([]ReconcilerOption{WithExternalConnecter(p), WithFinalizer(resource.NewAPIFinalizer(c, nwFin))}, o...)...)
}

func nwProvider() *widgetProvider { return &widgetProvider{ops: &apiOps{}} }

// ---------------------------------------------------------------- the test

func TestNarrowWrites(t *testing.T) {
	if traceClient == nil && os.Getenv("NARROW_REQUIRE") != "" {
		t.Fatal("NARROW_REQUIRE is set and envtest did not start: KUBEBUILDER_ASSETS is missing")
	}
	requireTraceAPIServer(t)
	l := &nwLab{t: t, ctx: context.Background(), admin: traceEnv.Config, kinds: map[string]*nwKind{}}
	ms := runtime.NewScheme()
	_ = corev1.AddToScheme(ms)
	_ = rbacv1.AddToScheme(ms)
	_ = apiextensionsv1.AddToScheme(ms)
	l.scheme = ms
	mc, err := client.New(traceEnv.Config, client.Options{Scheme: ms})
	if err != nil {
		t.Fatal(err)
	}
	l.meta = mc

	l.emit("NOTE|go type: Widget{spec.wanted; status: ConditionedStatus,state,script,initialized,checkStarted,observed,observedGeneration}")
	if sv, err := nwServerVersion(traceEnv.Config); err == nil {
		l.emit("NOTE|kube-apiserver " + sv)
	}

	// The kinds. unk is spec.unk, or status.extra for d.
	spec := []string{"spec", "unk"}
	l.install("a", "optional spec field", true, spec, nwCRD("a", nil))
	l.install("b", "required spec field", true, spec, nwCRD("b", func(s, _ *apiextensionsv1.JSONSchemaProps) { s.Required = []string{"unk"} }))
	l.install("c", "spec field immutable (self == oldSelf on the field)", true, spec, nwCRD("c", func(s, _ *apiextensionsv1.JSONSchemaProps) {
		p := s.Properties["unk"]
		p.XValidations = apiextensionsv1.ValidationRules{{Rule: "self == oldSelf", Message: "unk is immutable"}}
		s.Properties["unk"] = p
	}))
	l.install("cp", "spec field immutable and not removable (rule on spec)", true, spec, nwCRD("cp", func(s, _ *apiextensionsv1.JSONSchemaProps) {
		s.XValidations = apiextensionsv1.ValidationRules{{Rule: "!has(oldSelf.unk) || (has(self.unk) && self.unk == oldSelf.unk)", Message: "unk is immutable and cannot be removed"}}
	}))
	l.install("d", "status field the type does not know", true, []string{"status", "extra"}, nwCRD("d", nil))
	// bs: the objects were stored before the CRD made spec.unk required; they lack it.
	bs := l.install("bs", "required spec field, stored objects lack it (ratcheting control)", false, spec, nwCRD("bs", nil))
	// The control kind for "the field is lost": a with a preserve-unknown-fields? not needed.

	// bs objects are created while the schema has no requirement, then the CRD
	// requires the field.
	bsNames := map[string]string{}
	for _, w := range []string{"fin-add", "fin-remove", "annot"} {
		opt := nwOpt{noUnk: true}
		if w == "fin-remove" {
			opt.finalizers = []string{nwFin}
		}
		bsNames[w] = l.store(bs, opt)
	}
	cur := &apiextensionsv1.CustomResourceDefinition{}
	if err := mc.Get(l.ctx, types.NamespacedName{Name: bs.crd.Name}, cur); err != nil {
		t.Fatal(err)
	}
	sch := cur.Spec.Versions[0].Schema.OpenAPIV3Schema
	sp := sch.Properties["spec"]
	sp.Required = []string{"unk"}
	sch.Properties["spec"] = sp
	if err := mc.Update(l.ctx, cur); err != nil {
		t.Fatal(err)
	}
	// Wait until the API server enforces it: a create without the field is refused.
	deadline := time.Now().Add(60 * time.Second)
	for {
		l.n++
		probe := &unstructured.Unstructured{}
		probe.SetGroupVersionKind(bs.gvk)
		probe.SetName(fmt.Sprintf("probe%d", l.n))
		probe.SetNamespace(nwNS)
		probe.Object["spec"] = map[string]any{"wanted": "x"}
		err := bs.cl.Create(l.ctx, probe)
		if kerrors.IsInvalid(err) {
			l.emit("NOTE|bs: the CRD now requires spec.unk; a create without it is refused: " + nwOutcome(err))
			break
		}
		if err == nil {
			_ = bs.cl.Delete(l.ctx, probe)
		}
		if time.Now().After(deadline) {
			t.Fatal("bs: the requirement was never enforced")
		}
		time.Sleep(300 * time.Millisecond)
	}

	order := []string{"a", "b", "bs", "c", "cp", "d"}
	l.today(order, bsNames)
	l.viaReconciler(order)
	l.conflicts()
	l.requests()
	l.rbac()
	l.memory()
	for _, f := range nwExtra {
		f(l)
	}
}

// nwKeepUpdate is the library's write of an object: client.Update before the
// change, resource.UpdateKeepingUnknownFields after it (the file that has the
// reader sets it).
var nwKeepUpdate = func(ctx context.Context, c client.Client, o client.Object) error { return c.Update(ctx, o) }

// nwExtra are checks of the new API, in files that the code before the change does not compile.
var nwExtra []func(l *nwLab)

func nwServerVersion(cfg *rest.Config) (string, error) {
	d, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return "", err
	}
	v, err := d.ServerVersion()
	if err != nil {
		return "", err
	}
	return v.GitVersion, nil
}

// pick returns the object name for kind k: the stored one for bs, a new one otherwise.
func (l *nwLab) pick(k *nwKind, bsNames map[string]string, write string, o nwOpt) string {
	if k.id == "bs" {
		return bsNames[write]
	}
	return l.store(k, o)
}

// today: the library's own functions, called directly on a typed object.
func (l *nwLab) today(order []string, bsNames map[string]string) {
	for _, id := range order {
		k := l.kinds[id]
		// finalizer add: APIFinalizer
		name := l.pick(k, bsNames, "fin-add", nwOpt{})
		err := resource.NewAPIFinalizer(k.cl, nwFin).AddFinalizer(l.ctx, l.typed(k, name))
		l.row(k, "finalizer add (APIFinalizer)", "today", nwOutcome(err), l.field(k, name), "n/a")

		// MultiNameAPIFinalizer add
		if id != "bs" {
			name = l.store(k, nwOpt{})
			err = resource.NewMultiNameAPIFinalizer(k.cl, nwFin, nwLegacy).AddFinalizer(l.ctx, l.typed(k, name))
			l.row(k, "finalizer add (MultiName)", "today", nwOutcome(err), l.field(k, name), "n/a")

			// swap
			name = l.store(k, nwOpt{finalizers: []string{nwLegacy}})
			err = resource.NewMigratingAPIFinalizer(k.cl, nwFin, nwLegacy).AddFinalizer(l.ctx, l.typed(k, name))
			l.row(k, "finalizer swap (Migrating)", "today", nwOutcome(err), l.field(k, name), "n/a")
		}

		// finalizer remove on a deleting object
		name = l.pick(k, bsNames, "fin-remove", nwOpt{finalizers: []string{nwFin}})
		l.del(k, name)
		err = resource.NewAPIFinalizer(k.cl, nwFin).RemoveFinalizer(l.ctx, l.typed(k, name))
		l.row(k, "finalizer remove (APIFinalizer)", "today", nwOutcome(err), l.field(k, name), l.deletion(k, name))

		if id != "bs" {
			name = l.store(k, nwOpt{finalizers: []string{nwFin, nwLegacy}})
			l.del(k, name)
			err = resource.NewMultiNameAPIFinalizer(k.cl, nwFin, nwLegacy).RemoveFinalizer(l.ctx, l.typed(k, name))
			l.row(k, "finalizer remove (MultiName)", "today", nwOutcome(err), l.field(k, name), l.deletion(k, name))

			// removal of the credential-use record with the finalizer: an annotation
			// removed in memory, then the same RemoveFinalizer write (the record's
			// removal is that write; no credential-use reconciler is run here).
			name = l.store(k, nwOpt{finalizers: []string{nwFin}, annotations: map[string]string{"cu-record": "x"}})
			l.del(k, name)
			w := l.typed(k, name)
			meta.RemoveAnnotations(w, "cu-record")
			err = resource.NewAPIFinalizer(k.cl, nwFin).RemoveFinalizer(l.ctx, w)
			l.row(k, "finalizer + annotation removal in one write", "today", nwOutcome(err), l.field(k, name), l.deletion(k, name))

			// the record's removal alone (R12), as the Reconciler writes it
			name = l.store(k, nwOpt{annotations: map[string]string{"cu-record": "x"}})
			w = l.typed(k, name)
			meta.RemoveAnnotations(w, "cu-record")
			err = nwKeepUpdate(l.ctx, k.cl, w)
			l.row(k, "annotation removal alone", "today", nwOutcome(err), l.field(k, name), "n/a")

			// the control: a consumer's own typed client.Update, which is not our
			// function. It is expected to lose the field, or to be refused: whoever
			// writes with client.Update themselves must use UpdateKeepingUnknownFields.
			name = l.store(k, nwOpt{annotations: map[string]string{"cu-record": "x"}})
			w = l.typed(k, name)
			meta.RemoveAnnotations(w, "cu-record")
			err = k.cl.Update(l.ctx, w)
			f := l.field(k, name)
			l.emit(fmt.Sprintf("ROW|%s|annotation removal alone (the consumer's own client.Update)|control|%s|%s|n/a", k.id, nwOutcome(err), f))
			degraded := err != nil || f == "LOST"
			if id == "d" {
				degraded = err == nil && f == "kept" // the status is not in a metadata write
			}
			if !degraded {
				l.t.Errorf("control %s: the consumer's own client.Update did not lose or refuse: %v, %s", id, err, f)
			}
		}

		// UpdateCriticalAnnotations
		name = l.pick(k, bsNames, "annot", nwOpt{})
		w := l.typed(k, name)
		meta.SetExternalName(w, "ext-1")
		err = NewRetryingCriticalAnnotationUpdater(k.cl).UpdateCriticalAnnotations(l.ctx, w)
		l.row(k, "UpdateCriticalAnnotations", "today", nwOutcome(err), l.field(k, name), "n/a")
	}
}

// viaReconciler drives one pass of a real Reconciler per write site and records
// every write the pass made, in order.
func (l *nwLab) viaReconciler(order []string) {
	for _, id := range order {
		if id == "bs" {
			continue
		}
		k := l.kinds[id]
		pass := func(site string, o nwOpt, p *widgetProvider, opts ...ReconcilerOption) string {
			name := l.store(k, o)
			w := &nwWrites{}
			r := l.reconciler(k, nwLogging(k.cl, w), p, opts...)
			_, err := r.Reconcile(l.ctx, reqFor(name))
			summary := w.String()
			if summary == "" {
				summary = "no write"
			}
			if err != nil {
				summary += " => returned error: " + strings.ReplaceAll(err.Error(), "\n", " ")
			}
			l.row(k, site, "reconciler", summary, l.field(k, name), "n/a")
			return name
		}
		// create-pending, Create, UpdateCriticalAnnotations, status: the finalizer is stored already.
		p := nwProvider()
		p.exists = func(*Widget) bool { return false }
		pass("create pass: create-pending, crit. annotations, status", nwOpt{finalizers: []string{nwFin}}, p)

		// the create-pending marker cleared after the grace period
		p = nwProvider()
		p.exists = func(*Widget) bool { return false }
		pass("clear create-pending (grace elapsed)", nwOpt{
			finalizers:  []string{nwFin},
			annotations: map[string]string{meta.AnnotationKeyExternalCreatePending: time.Now().Add(-time.Hour).Format(time.RFC3339)},
		}, p, WithCreateRecoveryGracePeriod(time.Second))

		// late initialization (spec)
		p = nwProvider()
		p.lateInit = true
		p.observeHook = func(_ context.Context, w *Widget) { w.Spec.Wanted = "late" }
		name := pass("late initialization (spec.wanted)", nwOpt{finalizers: []string{nwFin}}, p)
		u, _ := l.live(k, name)
		v, _, _ := unstructured.NestedString(u.Object, "spec", "wanted")
		l.emit(fmt.Sprintf("NOTE|%s late-init: stored spec.wanted afterwards = %q (w0 = not written)", id, v))
		if v != "late" {
			l.t.Errorf("%s: late initialization did not write spec.wanted: %q", id, v)
		}

		// status write alone
		p = nwProvider()
		name = pass("status write (provider update, status)", nwOpt{finalizers: []string{nwFin}}, p)

		// first pass on an object without the finalizer: add finalizer, create-pending ...
		p = nwProvider()
		p.exists = func(*Widget) bool { return false }
		pass("first pass: finalizer add, create-pending, ...", nwOpt{}, p)

		// deletion, until the object is gone or 6 passes
		name = l.store(k, nwOpt{finalizers: []string{nwFin}})
		w := &nwWrites{}
		p = nwProvider()
		p.exists = func(*Widget) bool { return p.ops.count("act-delete") == 0 }
		r := l.reconciler(k, nwLogging(k.cl, w), p)
		l.del(k, name)
		var last error
		passes := 0
		for ; passes < 6; passes++ {
			_, last = r.Reconcile(l.ctx, reqFor(name))
			if _, err := l.live(k, name); kerrors.IsNotFound(err) {
				passes++
				break
			}
		}
		out := fmt.Sprintf("%d pass(es); writes: %s", passes, w.String())
		if last != nil {
			out += " ; last error: " + strings.ReplaceAll(last.Error(), "\n", " ")
		}
		l.row(k, "deletion through the Reconciler", "reconciler", out, l.field(k, name), l.deletion(k, name))
	}
}

// ---------------------------------------------------------------- conflicts

func (l *nwLab) conflicts() {
	k := l.kinds["a"]
	t := l.t
	other := func(name, patch string) {
		u := &unstructured.Unstructured{}
		u.SetGroupVersionKind(k.gvk)
		u.SetName(name)
		u.SetNamespace(nwNS)
		if err := k.cl.Patch(l.ctx, u, client.RawPatch(types.MergePatchType, []byte(patch))); err != nil {
			t.Fatal(err)
		}
	}
	finals := func(name string) []string {
		u, _ := l.live(k, name)
		return u.GetFinalizers()
	}
	has := func(l []string, f string) bool {
		for _, x := range l {
			if x == f {
				return true
			}
		}
		return false
	}
	add := func(c client.Client, w *Widget) error {
		return resource.NewAPIFinalizer(c, nwFin).AddFinalizer(l.ctx, w)
	}

	// 1: somebody wrote metadata after the caller read: a conflict, nothing written.
	name := l.store(k, nwOpt{})
	w := l.typed(k, name)
	other(name, `{"metadata":{"annotations":{"someone":"else"}}}`)
	err := add(k.cl, w)
	l.emit(fmt.Sprintf("CONFLICT|stale object, other writer changed an annotation|IsConflict=%v|%s|finalizers=%v", kerrors.IsConflict(err), nwOutcome(err), finals(name)))
	if !kerrors.IsConflict(err) || has(finals(name), nwFin) {
		t.Errorf("stale object: want a conflict and nothing written, got %v, finalizers %v", err, finals(name))
	}

	// 2: somebody added a finalizer after the caller read: a conflict, theirs stays, ours is not written.
	name = l.store(k, nwOpt{})
	w = l.typed(k, name)
	other(name, `{"metadata":{"finalizers":["`+nwOther+`"]}}`)
	err = add(k.cl, w)
	l.emit(fmt.Sprintf("CONFLICT|stale object, other writer added a finalizer|IsConflict=%v|%s|finalizers=%v", kerrors.IsConflict(err), nwOutcome(err), finals(name)))
	if !kerrors.IsConflict(err) || !has(finals(name), nwOther) || has(finals(name), nwFin) {
		t.Errorf("stale object, foreign finalizer: got %v, finalizers %v", err, finals(name))
	}

	// 3: somebody adds a finalizer between the function's read and its write.
	name = l.store(k, nwOpt{})
	w = l.typed(k, name)
	hit := false
	c := interceptor.NewClient(k.cl, interceptor.Funcs{
		Get: func(ctx context.Context, cc client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			err := cc.Get(ctx, key, obj, opts...)
			if _, isU := obj.(*unstructured.Unstructured); isU && !hit {
				hit = true
				other(name, `{"metadata":{"finalizers":["`+nwOther+`"]}}`)
			}
			return err
		},
	})
	err = add(c, w)
	l.emit(fmt.Sprintf("CONFLICT|other writer added a finalizer between the read and the write|read through the client: %v|IsConflict=%v|%s|finalizers=%v", hit, kerrors.IsConflict(err), nwOutcome(err), finals(name)))
	if hit && (!kerrors.IsConflict(err) || !has(finals(name), nwOther) || has(finals(name), nwFin)) {
		t.Errorf("write between read and write: got %v, finalizers %v", err, finals(name))
	}
	if !hit {
		t.Errorf("the finalizer did not read the object unstructured through the client it was given")
	}

	// 4: removal while another finalizer is held: ours goes, theirs stays, the object is not gone.
	name = l.store(k, nwOpt{finalizers: []string{nwFin, nwOther}})
	l.del(k, name)
	err = resource.NewAPIFinalizer(k.cl, nwFin).RemoveFinalizer(l.ctx, l.typed(k, name))
	l.emit(fmt.Sprintf("CONFLICT|remove with a second finalizer held|%s|finalizers=%v", nwOutcome(err), finals(name)))
	if err != nil || has(finals(name), nwFin) || !has(finals(name), nwOther) {
		t.Errorf("remove with a second finalizer: got %v, finalizers %v", err, finals(name))
	}

	// 5: the object was deleted and another of the same name made after the caller read: nothing written onto it.
	name = l.store(k, nwOpt{name: "same-name"})
	w = l.typed(k, name)
	l.release(k, name)
	for i := 0; i < 50; i++ {
		if _, err := l.live(k, name); kerrors.IsNotFound(err) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	l.store(k, nwOpt{name: "same-name"})
	err = add(k.cl, w)
	l.emit(fmt.Sprintf("CONFLICT|object replaced by another of the same name|IsConflict=%v|%s|finalizers=%v", kerrors.IsConflict(err), nwOutcome(err), finals(name)))
	if err == nil || len(finals(name)) != 0 {
		t.Errorf("replaced object: want an error and nothing written, got %v, finalizers %v", err, finals(name))
	}

	// 6: critical annotations on a stale object: they re-read, so the write goes on top of the current version.
	name = l.store(k, nwOpt{})
	w = l.typed(k, name)
	meta.SetExternalName(w, "ext-1")
	other(name, `{"metadata":{"annotations":{"someone":"else"}}}`)
	err = NewRetryingCriticalAnnotationUpdater(k.cl).UpdateCriticalAnnotations(l.ctx, w)
	u, _ := l.live(k, name)
	l.emit(fmt.Sprintf("CONFLICT|critical annotations on a stale object|%s|external-name=%q someone=%q field=%s", nwOutcome(err), u.GetAnnotations()[meta.AnnotationKeyExternalName], u.GetAnnotations()["someone"], l.field(k, name)))
	if err != nil || u.GetAnnotations()[meta.AnnotationKeyExternalName] != "ext-1" || u.GetAnnotations()["someone"] != "else" || l.field(k, name) != "kept" {
		t.Errorf("critical annotations on a stale object: got %v, annotations %v, field %s", err, u.GetAnnotations(), l.field(k, name))
	}
}

// ---------------------------------------------------------------- requests

// requests: what a write costs in requests. Today's code makes one request per
// metadata write; the new one makes a read and a write.
func (l *nwLab) requests() {
	k := l.kinds["a"]
	reqs := &nwReqs{}
	c, err := client.New(reqs.wrap(l.admin), client.Options{Scheme: k.scheme})
	if err != nil {
		l.t.Fatal(err)
	}
	getW := func(name string) *Widget { return l.typed(k, name) }
	check := func(write string, o nwOpt, deleting bool, fn func(w *Widget) error, wantVerbs ...string) {
		name := l.store(k, o)
		if deleting {
			l.del(k, name)
		}
		w := getW(name)
		reqs.take()
		err := fn(w)
		got := reqs.take()
		l.emit(fmt.Sprintf("REQS|%s|%d request(s): %s|%s", write, len(got), strings.Join(got, " ; "), nwOutcome(err)))
		if err != nil {
			l.t.Errorf("%s: %v", write, err)
		}
		if len(got) != len(wantVerbs) {
			l.t.Errorf("%s: %d requests %v, want %v", write, len(got), got, wantVerbs)
			return
		}
		for i, v := range wantVerbs {
			if !strings.HasPrefix(got[i], v+" ") {
				l.t.Errorf("%s: request %d is %q, want a %s", write, i, got[i], v)
			}
		}
	}
	check("finalizer add", nwOpt{}, false, func(w *Widget) error {
		return resource.NewAPIFinalizer(c, nwFin).AddFinalizer(l.ctx, w)
	}, "GET", "PUT")
	check("finalizer add, already there: nothing", nwOpt{finalizers: []string{nwFin}}, false, func(w *Widget) error {
		return resource.NewAPIFinalizer(c, nwFin).AddFinalizer(l.ctx, w)
	})
	check("finalizer remove", nwOpt{finalizers: []string{nwFin}}, true, func(w *Widget) error {
		return resource.NewAPIFinalizer(c, nwFin).RemoveFinalizer(l.ctx, w)
	}, "GET", "PUT")
	check("critical annotations", nwOpt{}, false, func(w *Widget) error {
		meta.SetExternalName(w, "ext-1")
		return NewRetryingCriticalAnnotationUpdater(c).UpdateCriticalAnnotations(l.ctx, w)
	}, "GET", "PUT")
}

// ---------------------------------------------------------------- rbac

// rbac: a user with exactly get, list, watch and update on the kind, and update
// on its status, makes every write. No patch is needed.
func (l *nwLab) rbac() {
	t := l.t
	k := l.kinds["a"]
	mkUser := func(name string, verbs []string) client.WithWatch {
		cr := &rbacv1.ClusterRole{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Rules: []rbacv1.PolicyRule{
				{APIGroups: []string{k.group}, Resources: []string{"widgets"}, Verbs: verbs},
				{APIGroups: []string{k.group}, Resources: []string{"widgets/status"}, Verbs: []string{"update"}},
			},
		}
		crb := &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: name},
			Subjects:   []rbacv1.Subject{{APIGroup: "rbac.authorization.k8s.io", Kind: "Group", Name: name}},
		}
		if err := l.meta.Create(l.ctx, cr); err != nil {
			t.Fatal(err)
		}
		if err := l.meta.Create(l.ctx, crb); err != nil {
			t.Fatal(err)
		}
		u, err := traceEnv.AddUser(envtest.User{Name: name, Groups: []string{name}}, &rest.Config{})
		if err != nil {
			t.Fatal(err)
		}
		c, err := client.NewWithWatch(u.Config(), client.Options{Scheme: k.scheme})
		if err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(60 * time.Second)
		for {
			uu := &unstructured.UnstructuredList{}
			uu.SetGroupVersionKind(k.gvk.GroupVersion().WithKind("WidgetList"))
			err := c.List(l.ctx, uu, client.InNamespace(nwNS))
			if err == nil {
				return c
			}
			if time.Now().After(deadline) {
				t.Fatalf("rbac %s never in force: %v", name, err)
			}
			time.Sleep(300 * time.Millisecond)
		}
	}

	// Without get: the library's first write is refused, with a clear error, and nothing is written.
	nog := mkUser("narrow-u0", []string{"list", "watch", "update"})
	name0 := l.store(k, nwOpt{})
	w0 := l.typed(k, name0)
	err0 := resource.NewAPIFinalizer(nog, nwFin).AddFinalizer(l.ctx, w0)
	u0, _ := l.live(k, name0)
	l.emit(fmt.Sprintf("RBAC|list,watch,update, no get|finalizer add|%s|stored finalizers=%v field=%s", nwOutcome(err0), u0.GetFinalizers(), l.field(k, name0)))
	if !kerrors.IsForbidden(err0) || len(u0.GetFinalizers()) != 0 || l.field(k, name0) != "kept" {
		t.Errorf("without get: want Forbidden and nothing written, got %v, finalizers %v", err0, u0.GetFinalizers())
	}

	name := "narrow-u1"
	verbs := []string{"get", "list", "watch", "update"}
	c := mkUser(name, verbs)
	// A verb outside the role is refused, so the user's limits are real (the control).
	probe := l.store(k, nwOpt{})
	pu := &unstructured.Unstructured{}
	pu.SetGroupVersionKind(k.gvk)
	pu.SetName(probe)
	pu.SetNamespace(nwNS)
	perr := c.Patch(l.ctx, pu, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":{"x":"y"}}}`)))
	l.emit("RBAC|control: a patch by the same user|" + nwOutcome(perr))
	if !kerrors.IsForbidden(perr) {
		t.Errorf("control: the user can patch (%v): the test proves nothing", perr)
	}
	get := func(n string) *Widget {
		w := &Widget{}
		if err := c.Get(l.ctx, types.NamespacedName{Namespace: nwNS, Name: n}, w); err != nil {
			t.Fatalf("get: %v", err)
		}
		return w
	}
	do := func(write string, o nwOpt, deleting bool, fn func(n string) error) {
		n := l.store(k, o)
		if deleting {
			l.del(k, n)
		}
		err := fn(n)
		l.emit(fmt.Sprintf("RBAC|get,list,watch,update only|%s|%s|field=%s deletion=%s", write, nwOutcome(err), l.field(k, n), l.deletion(k, n)))
		if err != nil || l.field(k, n) == "LOST" {
			t.Errorf("rbac %s: %v, field %s", write, err, l.field(k, n))
		}
	}
	do("finalizer add", nwOpt{}, false, func(n string) error { return resource.NewAPIFinalizer(c, nwFin).AddFinalizer(l.ctx, get(n)) })
	do("finalizer remove", nwOpt{finalizers: []string{nwFin}}, true, func(n string) error {
		return resource.NewAPIFinalizer(c, nwFin).RemoveFinalizer(l.ctx, get(n))
	})
	do("critical annotations", nwOpt{}, false, func(n string) error {
		w := get(n)
		meta.SetExternalName(w, "e")
		return NewRetryingCriticalAnnotationUpdater(c).UpdateCriticalAnnotations(l.ctx, w)
	})
	// a whole create pass and a whole deletion
	n := l.store(k, nwOpt{})
	w := &nwWrites{}
	p := nwProvider()
	p.exists = func(*Widget) bool { return false }
	r := l.reconciler(k, nwLogging(c, w), p)
	_, rerr := r.Reconcile(l.ctx, reqFor(n))
	l.emit(fmt.Sprintf("RBAC|get,list,watch,update only|first Reconciler pass|%s ; err=%v|field=%s", w.String(), rerr, l.field(k, n)))
	if rerr != nil || strings.Contains(w.String(), "refused") || l.field(k, n) != "kept" {
		t.Errorf("rbac: first Reconciler pass: %s, err %v, field %s", w.String(), rerr, l.field(k, n))
	}
}

// ---------------------------------------------------------------- in memory

// memory: after a write the caller's object is what client.Update leaves in it.
// Each write is made on two twins that hold the same state in memory, one by
// the library and one by client.Update (the code before the change), and the
// two objects are compared, but for what belongs to the object (name, UID,
// resourceVersion, times).
func (l *nwLab) memory() {
	k := l.kinds["a"]
	norm := func(w *Widget) string {
		c := w.DeepCopyObject().(*Widget)
		c.Name, c.UID, c.ResourceVersion, c.CreationTimestamp = "", "", "", metav1.Time{}
		c.ManagedFields = nil
		b, _ := json.Marshal(c)
		return string(b)
	}
	for _, scenario := range []string{"finalizer add", "finalizer remove (deleting)", "critical annotations"} {
		var fins []string
		if scenario == "finalizer remove (deleting)" {
			fins = []string{nwFin, nwOther}
		}
		// the unknown field is absent from both twins: they differ in nothing else
		mk := func() (string, *Widget) {
			name := l.store(k, nwOpt{finalizers: fins, noUnk: true})
			if len(fins) > 0 {
				l.del(k, name)
			}
			w := l.typed(k, name)
			// state the pass holds in memory and has not written
			w.Spec.Wanted = "in-memory-spec"
			w.Status.State = "in-memory-status"
			w.Annotations["mem"] = "x"
			meta.SetExternalName(w, "ext-mem")
			return name, w
		}
		_, viaLib := mk()
		_, viaUpdate := mk()
		var err1, err2 error
		switch scenario {
		case "finalizer add":
			meta.AddFinalizer(viaUpdate, nwFin)
			err1 = resource.NewAPIFinalizer(k.cl, nwFin).AddFinalizer(l.ctx, viaLib)
			err2 = k.cl.Update(l.ctx, viaUpdate)
		case "finalizer remove (deleting)":
			meta.RemoveFinalizer(viaUpdate, nwOther)
			err1 = resource.NewAPIFinalizer(k.cl, nwOther).RemoveFinalizer(l.ctx, viaLib)
			err2 = k.cl.Update(l.ctx, viaUpdate)
		default:
			// the updater re-reads: the in-memory spec, status and other annotations are reset
			err1 = NewRetryingCriticalAnnotationUpdater(k.cl).UpdateCriticalAnnotations(l.ctx, viaLib)
			viaUpdate.SetResourceVersion(viaUpdate.GetResourceVersion())
			fresh := l.typed(k, viaUpdate.Name)
			meta.AddAnnotations(fresh, map[string]string{meta.AnnotationKeyExternalName: "ext-mem"})
			err2 = k.cl.Update(l.ctx, fresh)
			viaUpdate = fresh
		}
		a, b := norm(viaLib), norm(viaUpdate)
		l.emit(fmt.Sprintf("MEM|%s|library: %s|client.Update: %s|same in memory: %v", scenario, nwOutcome(err1), nwOutcome(err2), a == b))
		if err1 != nil || err2 != nil || a != b {
			l.t.Errorf("memory after %s: library %v, client.Update %v\nlibrary:       %s\nclient.Update: %s", scenario, err1, err2, a, b)
		}
	}
}
