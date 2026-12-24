package reconciler

import (
	"encoding/json"
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/provider-runtime/pkg/resource"
)

func init() {
	nwExtra = append(nwExtra, (*nwLab).statusRoundTrip, (*nwLab).statusRequests)
}

// nwNew is the NEWER Go type of kind d: it knows status.extra.
type nwNew struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              WidgetSpec  `json:"spec,omitempty"`
	Status            nwNewStatus `json:"status,omitempty"`
}

type nwNewStatus struct {
	WidgetStatus
	Extra string `json:"extra,omitempty"`
}

func (w *nwNew) DeepCopyObject() runtime.Object {
	out := &nwNew{}
	b, _ := json.Marshal(w)
	_ = json.Unmarshal(b, out)
	return out
}

type nwNewList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []nwNew `json:"items"`
}

func (l *nwNewList) DeepCopyObject() runtime.Object {
	out := &nwNewList{}
	b, _ := json.Marshal(l)
	_ = json.Unmarshal(b, out)
	return out
}

// statusRoundTrip: the status is written with the newer type, one pass of the
// older type (a real Reconciler, which changes conditions and a status field it
// knows) goes over it, and the newer type finds its field.
func (l *nwLab) statusRoundTrip() {
	k := l.kinds["d"]
	t := l.t
	s := runtime.NewScheme()
	s.AddKnownTypeWithName(k.gvk, &nwNew{})
	s.AddKnownTypeWithName(k.gvk.GroupVersion().WithKind("WidgetList"), &nwNewList{})
	metav1.AddToGroupVersion(s, k.gvk.GroupVersion())
	newCl, err := client.NewWithWatch(l.admin, client.Options{Scheme: s})
	if err != nil {
		t.Fatal(err)
	}
	name := l.store(k, nwOpt{finalizers: []string{nwFin}})
	key := types.NamespacedName{Namespace: nwNS, Name: name}

	// 1: the newer type writes the field it knows (and the older type's pass will not).
	nn := &nwNew{}
	if err := newCl.Get(l.ctx, key, nn); err != nil {
		t.Fatal(err)
	}
	nn.Status.Extra = "written-by-the-newer-type"
	if err := resource.UpdateStatusKeepingUnknownFields(l.ctx, newCl, nil, nn); err != nil {
		t.Fatalf("newer type status write: %v", err)
	}
	u, _ := l.live(k, name)
	got, _, _ := unstructured.NestedString(u.Object, "status", "extra")
	if got != "written-by-the-newer-type" {
		t.Fatalf("the newer type's write: status.extra = %q", got)
	}

	// 2: one pass of the older type changes conditions and a field it knows.
	w := &nwWrites{}
	p := nwProvider()
	r := l.reconciler(k, nwLogging(k.cl, w), p)
	if _, err := r.Reconcile(l.ctx, reqFor(name)); err != nil {
		t.Fatalf("the older type's pass: %v", err)
	}
	u, _ = l.live(k, name)
	got, _, _ = unstructured.NestedString(u.Object, "status", "extra")
	conds, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	initialized, _, _ := unstructured.NestedBool(u.Object, "status", "initialized")

	// 3: the newer type reads it back.
	nn2 := &nwNew{}
	if err := newCl.Get(l.ctx, key, nn2); err != nil {
		t.Fatal(err)
	}
	l.emit(fmt.Sprintf("STATUSROUNDTRIP|older type's pass wrote: %s|conditions %d, initialized %v|status.extra afterwards %q, read by the newer type %q", w.String(), len(conds), initialized, got, nn2.Status.Extra))
	if !strings.Contains(w.String(), "Status:") && len(conds) == 0 {
		t.Errorf("the older type's pass wrote no status: %s", w.String())
	}
	if len(conds) == 0 || !initialized {
		t.Errorf("the older type's pass did not change the status it knows: %d conditions, initialized %v", len(conds), initialized)
	}
	if got != "written-by-the-newer-type" || nn2.Status.Extra != "written-by-the-newer-type" {
		t.Errorf("status.extra after the older type's pass: %q, read back %q: want it kept", got, nn2.Status.Extra)
	}
}

// statusRequests: what a pass costs in requests, for the kinds of pass there are.
// A pass whose status is what is stored sends no write.
func (l *nwLab) statusRequests() {
	k := l.kinds["a"]
	reqs := &nwReqs{}
	c, err := client.NewWithWatch(reqs.wrap(l.admin), client.Options{Scheme: k.scheme})
	if err != nil {
		l.t.Fatal(err)
	}
	pass := func(label string, r *Reconciler, name string) []string {
		reqs.take()
		_, err := r.Reconcile(l.ctx, reqFor(name))
		got := reqs.take()
		l.emit(fmt.Sprintf("REQSPASS|%s|%d request(s): %s|err=%v", label, len(got), strings.Join(got, " ; "), err))
		return got
	}
	statusPuts := func(got []string) int {
		n := 0
		for _, g := range got {
			if strings.HasPrefix(g, "PUT ") && strings.Contains(g, "/status") {
				n++
			}
		}
		return n
	}

	// create pass
	name := l.store(k, nwOpt{finalizers: []string{nwFin}})
	p := nwProvider()
	p.exists = func(*Widget) bool { return false }
	pass("create pass", l.reconciler(k, c, p), name)

	// steady state: up to date; the first passes settle the status
	name = l.store(k, nwOpt{finalizers: []string{nwFin}})
	r := l.reconciler(k, c, nwProvider())
	var last []string
	for i := 1; i <= 4; i++ {
		last = pass(fmt.Sprintf("existing object, pass %d", i), r, name)
	}
	if statusPuts(last) != 0 {
		l.t.Errorf("the steady state still writes the status: %v", last)
	}

	// deletion: delete the external resource, then release the finalizer
	name = l.store(k, nwOpt{finalizers: []string{nwFin}})
	p = nwProvider()
	p.exists = func(*Widget) bool { return p.ops.count("act-delete") == 0 }
	r = l.reconciler(k, c, p)
	l.del(k, name)
	pass("deletion, pass 1 (delete the external resource)", r, name)
	pass("deletion, pass 2 (release the finalizer)", r, name)
}
