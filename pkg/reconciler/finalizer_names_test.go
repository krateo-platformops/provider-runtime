package reconciler

import (
	"context"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	prv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
	"github.com/krateo-platformops/provider-runtime/pkg/credentialuse"
	pmeta "github.com/krateo-platformops/provider-runtime/pkg/meta"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
	"github.com/krateo-platformops/provider-runtime/pkg/resource/fake"
)

// The tests of docs/design-qualified-finalizer.md §5. Since v1.27.0 the
// runtime recognises QualifiedFinalizerName; since v1.28.0 it adds it, and
// swaps FinalizerName for it on a live object.

// Test 1: the qualified name is one the API server accepts and doesn't warn
// on, and the old one is the one it warns on (customresource/validator.go in
// kubernetes: a name without a "/").
func TestQualifiedFinalizerNameIsQualified(t *testing.T) {
	if errs := validation.IsQualifiedName(QualifiedFinalizerName); len(errs) > 0 {
		t.Errorf("IsQualifiedName(%q) = %v", QualifiedFinalizerName, errs)
	}
	if len(strings.Split(QualifiedFinalizerName, "/")) != 2 {
		t.Errorf("%q has no path: the API server warns on a finalizer without a /", QualifiedFinalizerName)
	}
	if len(strings.Split(FinalizerName, "/")) != 1 {
		t.Errorf("%q has a path: it is the legacy, unqualified name", FinalizerName)
	}
	if credentialuse.IsCredentialUseFinalizer(QualifiedFinalizerName) {
		t.Errorf("%q is in credential-use's finalizer family", QualifiedFinalizerName)
	}
}

// Test 10: FinalizerName keeps its value, whatever else changes, because
// consumers match it and pass it to NewAPIFinalizer; FinalizerNames lists it,
// the name the runtime adds first (the qualified one since v1.28.0), then
// the legacy one.
func TestFinalizerNamesKeepsTheLegacyValue(t *testing.T) {
	if FinalizerName != "finalizer.managedresource.krateo.io" {
		t.Errorf("FinalizerName = %q: its value must not change", FinalizerName)
	}
	if got := FinalizerNames(); !slices.Equal(got, []string{QualifiedFinalizerName, FinalizerName}) {
		t.Errorf("FinalizerNames = %v, want the name added first, then the other", got)
	}
	// A copy each time.
	FinalizerNames()[0] = "changed"
	if FinalizerNames()[0] != QualifiedFinalizerName {
		t.Error("FinalizerNames returned a shared slice")
	}
}

// The default finalizer adds FinalizerName and accepts every one of
// FinalizerNames, and the reconciler's credential-use owners are all of them.
func TestDefaultFinalizerIsMultiNamed(t *testing.T) {
	srv := newTraceServer(t, newWidget("w", nil))
	r := NewReconciler(&fake.Manager{Client: srv.c, Scheme: srv.scheme}, resource.ManagedKind(widgetGVK),
		WithExternalConnecter(&widgetProvider{ops: srv.ops}))
	mf, ok := r.managed.Finalizer.(resource.MultiNamedFinalizer)
	if !ok {
		t.Fatalf("the default finalizer is %T, not a MultiNamedFinalizer", r.managed.Finalizer)
	}
	if mf.FinalizerName() != QualifiedFinalizerName {
		t.Errorf("the default adds %q, want %q (v1.28.0)", mf.FinalizerName(), QualifiedFinalizerName)
	}
	if got := mf.FinalizerNames(); !slices.Equal(got, FinalizerNames()) {
		t.Errorf("the default accepts %v, want %v", got, FinalizerNames())
	}
	if got := ownerFinalizers(mf); !slices.Equal(got, FinalizerNames()) {
		t.Errorf("owners = %v, want %v", got, FinalizerNames())
	}
}

type namedFns struct {
	resource.FinalizerFns
	name string
}

func (n namedFns) FinalizerName() string { return n.name }

type multiFns struct {
	namedFns
	names []string
}

func (m multiFns) FinalizerNames() []string { return m.names }

func TestOwnerFinalizers(t *testing.T) {
	cases := map[string]struct {
		nf   resource.NamedFinalizer
		want []string
	}{
		"single name":              {namedFns{name: "a.example.com/f"}, []string{"a.example.com/f"}},
		"APIFinalizer":             {resource.NewAPIFinalizer(nil, FinalizerName), []string{FinalizerName}},
		"the default":              {newDefaultFinalizer(nil), FinalizerNames()},
		"multi, legacy name added": {resource.NewMultiNameAPIFinalizer(nil, FinalizerName, FinalizerNames()...), []string{FinalizerName, QualifiedFinalizerName}},
		"multi without its own":    {multiFns{namedFns{name: "a"}, []string{"b", "c"}}, []string{"a", "b", "c"}},
		"multi with an empty name": {multiFns{namedFns{name: "a"}, []string{"", "a", "b"}}, []string{"a", "b"}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := ownerFinalizers(tc.nf); !slices.Equal(got, tc.want) {
				t.Errorf("ownerFinalizers = %v, want %v", got, tc.want)
			}
		})
	}
}

// finalizerRun reconciles w once, with a Reconciler built with the options
// optsFor gives for the server's client, and returns every call, the stored
// object's resourceVersion and finalizers, and whether it is gone.
func finalizerRun(t *testing.T, w *Widget, exists bool, optsFor func(client.Client) []ReconcilerOption) (ops []string, rv string, fin []string, gone bool) {
	t.Helper()
	srv := newTraceServer(t, w)
	p := &widgetProvider{ops: srv.ops, exists: func(*Widget) bool { return exists }}
	opts := []ReconcilerOption{WithExternalConnecter(p)}
	if optsFor != nil {
		opts = append(opts, optsFor(srv.c)...)
	}
	r := NewReconciler(&fake.Manager{Client: srv.c, Scheme: srv.scheme}, resource.ManagedKind(widgetGVK), opts...)
	mustReconcile(t, r, "w")
	stored := &Widget{}
	err := srv.raw.Get(context.Background(), reqFor("w").NamespacedName, stored)
	if kerrors.IsNotFound(err) {
		return srv.ops.list(), "", nil, true
	}
	if err != nil {
		t.Fatal(err)
	}
	return srv.ops.list(), stored.ResourceVersion, stored.Finalizers, false
}

func finalizerWidget(deleting, orphan bool, finalizers ...string) *Widget {
	w := newWidget("w", nil)
	if orphan {
		w.Annotations = map[string]string{pmeta.AnnotationKeyDeletionPolicy: "Orphan"}
	}
	w.Finalizers = finalizers
	if deleting {
		now := metav1.Now()
		w.DeletionTimestamp = &now
	}
	return w
}

var v125Finalizer = func(c client.Client) []ReconcilerOption {
	return []ReconcilerOption{WithFinalizer(resource.NewAPIFinalizer(c, FinalizerName))}
}

// v1.28.0 changes what a live pass writes, and only that. A deletion pass
// makes the same calls and leaves the same object (finalizers and
// resourceVersion) as one with resource.NewAPIFinalizer(c, FinalizerName),
// which is v1.25.0's default: removal strips the old name, as before.
func TestDeletionWritesWhatV125Wrote(t *testing.T) {
	other := "other.example.com/f"
	cases := map[string]struct {
		w      func() *Widget
		exists bool
	}{
		"external there":         {func() *Widget { return finalizerWidget(true, false, FinalizerName) }, true},
		"external gone":          {func() *Widget { return finalizerWidget(true, false, FinalizerName) }, false},
		"orphan":                 {func() *Widget { return finalizerWidget(true, true, FinalizerName) }, true},
		"old name and other":     {func() *Widget { return finalizerWidget(true, false, other, FinalizerName) }, false},
		"other only, gone":       {func() *Widget { return finalizerWidget(true, false, other) }, false},
		"old name, orphan, gone": {func() *Widget { return finalizerWidget(true, true, other, FinalizerName) }, false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			gops, grv, gfin, ggone := finalizerRun(t, tc.w(), tc.exists, nil)
			wops, wrv, wfin, wgone := finalizerRun(t, tc.w(), tc.exists, v125Finalizer)
			if !slices.Equal(gops, wops) {
				t.Errorf("calls = %v, want v1.25.0's %v", gops, wops)
			}
			if grv != wrv || ggone != wgone || !slices.Equal(gfin, wfin) {
				t.Errorf("stored: resourceVersion %q finalizers %v gone %v; v1.25.0: %q %v %v", grv, gfin, ggone, wrv, wfin, wgone)
			}
		})
	}
}

// The live pass of v1.28.0 (the table of docs/design-qualified-finalizer.md
// §4): a new object gets the qualified name; one with the old name has it
// replaced in place, in one more write than v1.25.0 made, and keeps another
// controller's finalizers in order; one with both loses the old name; one
// with the qualified name is left alone. No object ever ends with neither.
func TestLivePassWritesTheQualifiedName(t *testing.T) {
	other := "other.example.com/f"
	cases := map[string]struct {
		have       []string
		want       []string
		extraWrite bool // one write more than v1.25.0 made
	}{
		"a new object":                 {nil, []string{QualifiedFinalizerName}, false},
		"old":                          {[]string{FinalizerName}, []string{QualifiedFinalizerName}, true},
		"old, then other":              {[]string{FinalizerName, other}, []string{QualifiedFinalizerName, other}, true},
		"other, then old":              {[]string{other, FinalizerName}, []string{other, QualifiedFinalizerName}, true},
		"both":                         {[]string{FinalizerName, QualifiedFinalizerName}, []string{QualifiedFinalizerName}, true},
		"both, with another between":   {[]string{QualifiedFinalizerName, other, FinalizerName}, []string{QualifiedFinalizerName, other}, true},
		"the qualified name":           {[]string{QualifiedFinalizerName}, []string{QualifiedFinalizerName}, false},
		"the qualified name and other": {[]string{other, QualifiedFinalizerName}, []string{other, QualifiedFinalizerName}, false},
		"other only":                   {[]string{other}, []string{other, QualifiedFinalizerName}, false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			exists := tc.have != nil
			gops, _, gfin, ggone := finalizerRun(t, finalizerWidget(false, false, tc.have...), exists, nil)
			if ggone || !slices.Equal(gfin, tc.want) {
				t.Errorf("finalizers = %v (gone %v), want %v", gfin, ggone, tc.want)
			}
			// What v1.25.0 does on the same object, for the write count: with the
			// old name it adds nothing; with neither it adds the old name.
			wops, _, _, _ := finalizerRun(t, finalizerWidget(false, false, tc.have...), exists, v125Finalizer)
			updates := func(ops []string) int { return strings.Count(strings.Join(ops, ","), "update") }
			wantUpdates := updates(wops)
			if tc.extraWrite {
				wantUpdates++
			}
			// v1.25.0 adds the old name to an object that carries only the
			// qualified one: a write v1.28.0 doesn't make.
			if !slices.Contains(tc.have, FinalizerName) && slices.Contains(tc.have, QualifiedFinalizerName) {
				wantUpdates--
			}
			if updates(gops) != wantUpdates {
				t.Errorf("update calls = %d in %v, want %d (v1.25.0: %v)", updates(gops), gops, wantUpdates, wops)
			}
		})
	}
}

// The swap is one write in the middle of a pass, and the pass's own status
// write comes after it. The swap takes back only the new resourceVersion from
// the server's answer, so that status write carries the current one: it
// doesn't conflict, and it writes what Observe set in memory in the same
// pass. A swap that left the object at the old resourceVersion would turn the
// first pass on every existing object into a conflict and a requeue.
func TestSwapPassWritesStatusWithoutConflict(t *testing.T) {
	srv := newTraceServer(t, finalizerWidget(false, false, FinalizerName))
	p := &widgetProvider{ops: srv.ops, exists: func(*Widget) bool { return true }}
	r := NewReconciler(&fake.Manager{Client: srv.c, Scheme: srv.scheme}, resource.ManagedKind(widgetGVK), WithExternalConnecter(p))
	res, err := r.Reconcile(context.Background(), reqFor("w"))
	if err != nil || isRateLimitedRequeue(res) {
		t.Fatalf("Reconcile = %v, %v: the pass after a swap conflicted", res, err)
	}
	stored := srv.widget("w")
	if !slices.Equal(stored.Finalizers, []string{QualifiedFinalizerName}) {
		t.Errorf("finalizers = %v, want only %q", stored.Finalizers, QualifiedFinalizerName)
	}
	if got := stored.GetCondition(prv1.TypeSynced); got.Status != metav1.ConditionTrue {
		t.Errorf("Synced = %+v: the pass's status write didn't land", got)
	}
	if got := stored.GetCondition(prv1.TypeReady); got.Status != metav1.ConditionTrue {
		t.Errorf("Ready = %+v: what Observe set in memory before the swap was dropped", got)
	}
}

// Test 7: a deletion in every state the finalizer list can be in, with and
// without the Orphan policy. Whatever the runtime's names the object carries,
// the pass removes them all, keeps another controller's finalizer, and an
// object left with no finalizer is gone. A name left behind hangs the object.
func TestDeletionStripsEveryRuntimeName(t *testing.T) {
	other := "other.example.com/f"
	states := map[string][]string{
		"old":           {FinalizerName},
		"new":           {QualifiedFinalizerName},
		"both":          {FinalizerName, QualifiedFinalizerName},
		"both, swapped": {QualifiedFinalizerName, FinalizerName},
		"old and other": {other, FinalizerName},
		"new and other": {QualifiedFinalizerName, other},
		"all three":     {FinalizerName, other, QualifiedFinalizerName},
		"other only":    {other},
	}
	for name, have := range states {
		for _, orphan := range []bool{false, true} {
			t.Run(name+map[bool]string{false: "", true: ", orphan"}[orphan], func(t *testing.T) {
				_, _, fin, gone := finalizerRun(t, finalizerWidget(true, orphan, have...), false, nil)
				want := []string(nil)
				if slices.Contains(have, other) {
					want = []string{other}
				}
				if len(want) == 0 {
					if !gone {
						t.Errorf("the object is still there with finalizers %v", fin)
					}
					return
				}
				if gone || !slices.Equal(fin, want) {
					t.Errorf("finalizers = %v (gone %v), want %v", fin, gone, want)
				}
			})
		}
	}
}

// Test 4 at the reconciler: a live object that carries the new name only gets
// no old name added, and is not written by the finalizer step.
func TestLiveObjectWithTheNewNameOnlyIsLeftAlone(t *testing.T) {
	_, _, fin, gone := finalizerRun(t, finalizerWidget(false, false, QualifiedFinalizerName), true, nil)
	if gone || !slices.Equal(fin, []string{QualifiedFinalizerName}) {
		t.Errorf("finalizers = %v (gone %v), want only %s", fin, gone, QualifiedFinalizerName)
	}
}

// Test 8: with the default finalizer, credential-use's owners are both
// names, so a deleting holder that carries only the new name is established
// and its pass acquires, as one with the old name does. With a single owner
// it would look finalized, skip Acquire, and the release check would leave
// it out: the namespace-teardown wedge of the issue's comment.
func TestCredentialUseOwnersAreBothNames(t *testing.T) {
	deleting := func(finalizers ...string) *Widget {
		w := newWidget("w", nil)
		w.Finalizers = finalizers
		now := metav1.Now()
		w.DeletionTimestamp = &now
		return w
	}
	for name, f := range map[string]string{"old": FinalizerName, "new": QualifiedFinalizerName} {
		t.Run(name, func(t *testing.T) {
			secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "creds", Namespace: "demo"}}
			w := newCUWorld(t, deleting("other", f), secret)
			def := newDefaultFinalizer(w.srv.c)
			r := w.reconciler(nil, &widgetProvider{ops: w.srv.ops, exists: func(*Widget) bool { return false }}, secretRef("creds"), WithFinalizer(def))
			if !slices.Equal(r.cu.owners, FinalizerNames()) {
				t.Fatalf("owners = %v, want %v", r.cu.owners, FinalizerNames())
			}
			startSource(t, r)
			mustReconcile(t, r, "w")
			if !slices.Contains(w.srv.ops.list(), "md-patch widgets") {
				t.Errorf("calls = %v; want a deleting holder with the %s name to acquire", w.srv.ops.list(), name)
			}
		})
	}
}

// Test 9: a custom finalizer, which names itself, is the one owner: the
// runtime's names play no part, and the default isn't consulted.
func TestCredentialUseCustomFinalizerKeepsOneOwner(t *testing.T) {
	custom := "custom.example.com/cleanup"
	w := newCUWorld(t, newWidget("w", nil))
	f := namedFns{name: custom, FinalizerFns: resource.FinalizerFns{
		AddFinalizerFn:    func(context.Context, resource.Object) error { return nil },
		RemoveFinalizerFn: func(context.Context, resource.Object) error { return nil },
	}}
	r := w.reconciler(nil, &widgetProvider{ops: w.srv.ops}, secretRef("creds"), WithFinalizer(f))
	if !slices.Equal(r.cu.owners, []string{custom}) {
		t.Errorf("owners = %v, want only %q", r.cu.owners, custom)
	}
	if got, ok := r.managed.Finalizer.(resource.MultiNamedFinalizer); ok {
		t.Errorf("the custom finalizer was replaced by a %T", got)
	}
}
