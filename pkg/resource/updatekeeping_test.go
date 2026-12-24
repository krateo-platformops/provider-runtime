package resource

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	apiresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/provider-runtime/internal/liveconflict"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	kerrors "k8s.io/apimachinery/pkg/api/errors"
)

// kThing is a Go type older than its stored object: it knows few fields, and
// has the field kinds that make a difference between two spellings of one
// value (omitempty or not, Quantity, Time, IntOrString, a list of structs).
type kThing struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              kSpec   `json:"spec"`
	Status            kStatus `json:"status,omitempty"`
}

type kSpec struct {
	Name   string               `json:"name,omitempty"`
	NoOmit string               `json:"noOmit"`
	Qty    apiresource.Quantity `json:"qty,omitempty"`
	When   *metav1.Time         `json:"when,omitempty"`
	Port   intstr.IntOrString   `json:"port,omitempty"`
	Items  []kItem              `json:"items,omitempty"`
	Big    int64                `json:"big,omitempty"`
}

type kItem struct {
	Name string `json:"name"`
}

type kStatus struct {
	State string `json:"state,omitempty"`
}

func (t *kThing) DeepCopyObject() runtime.Object {
	out := &kThing{}
	b, err := json.Marshal(t)
	if err != nil {
		panic(err)
	}
	if err := json.Unmarshal(b, out); err != nil {
		panic(err)
	}
	return out
}

type kThingList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []kThing `json:"items"`
}

func (l *kThingList) DeepCopyObject() runtime.Object {
	out := &kThingList{}
	b, _ := json.Marshal(l)
	_ = json.Unmarshal(b, out)
	return out
}

var kGVK = schema.GroupVersionKind{Group: "keep.test.krateo.io", Version: "v1", Kind: "KThing"}

func kScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	s.AddKnownTypeWithName(kGVK, &kThing{})
	s.AddKnownTypeWithName(kGVK.GroupVersion().WithKind("KThingList"), &kThingList{})
	metav1.AddToGroupVersion(s, kGVK.GroupVersion())
	return s
}

// stub is a client whose unstructured reads and writes are those of a stored
// object kept as raw content, with fields and spellings no typed client would
// keep. It enforces the resourceVersion precondition and counts its calls.
type stub struct {
	client.Client // for Scheme
	mu            sync.Mutex
	stored        map[string]any
	rv            int
	gets, updates int
	typedUpdates  int
	statusWrites  int // Status().Update calls, of any type
	typedStatus   int
	body          map[string]any // the last Update's body
}

func newStub(stored map[string]any) *stub {
	s := &stub{Client: clientfake.NewClientBuilder().WithScheme(kScheme()).Build(), stored: stored, rv: 1}
	s.stored["apiVersion"] = kGVK.GroupVersion().String()
	s.stored["kind"] = kGVK.Kind
	md := s.stored["metadata"].(map[string]any)
	md["resourceVersion"] = "1"
	return s
}

func (s *stub) Get(_ context.Context, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gets++
	data, err := json.Marshal(s.stored)
	if err != nil {
		return err
	}
	if u, ok := obj.(*unstructured.Unstructured); ok {
		return u.UnmarshalJSON(data)
	}
	return json.Unmarshal(data, obj)
}

func (s *stub) Update(_ context.Context, obj client.Object, _ ...client.UpdateOption) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.updates++
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		s.typedUpdates++
		return nil
	}
	if rv := u.GetResourceVersion(); rv != "" && rv != fmt.Sprint(s.rv) {
		return kerrors.NewConflict(schema.GroupResource{Resource: "kthings"}, u.GetName(), fmt.Errorf("stale"))
	}
	s.body = runtime.DeepCopyJSON(u.Object)
	s.rv++
	u.SetResourceVersion(fmt.Sprint(s.rv))
	s.stored = runtime.DeepCopyJSON(u.Object)
	return nil
}

// Status is the stub's status subresource: an Update takes only the status of
// what it is given, as the API server does, and moves the resourceVersion.
func (s *stub) Status() client.SubResourceWriter { return &stubStatus{s: s} }

type stubStatus struct {
	client.SubResourceWriter
	s *stub
}

func (t *stubStatus) Update(_ context.Context, obj client.Object, _ ...client.SubResourceUpdateOption) error {
	s := t.s
	s.mu.Lock()
	defer s.mu.Unlock()
	s.statusWrites++
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		s.typedStatus++
		return nil
	}
	if rv := u.GetResourceVersion(); rv != "" && rv != fmt.Sprint(s.rv) {
		return kerrors.NewConflict(schema.GroupResource{Resource: "kthings"}, u.GetName(), fmt.Errorf("stale"))
	}
	s.rv++
	s.stored["status"] = runtime.DeepCopyJSON(u.Object)["status"]
	s.stored["metadata"].(map[string]any)["resourceVersion"] = fmt.Sprint(s.rv)
	u.Object = runtime.DeepCopyJSON(s.stored)
	return nil
}

func stored(extra func(spec map[string]any)) map[string]any {
	spec := map[string]any{"name": "n", "unk": "stored"}
	if extra != nil {
		extra(spec)
	}
	return map[string]any{
		"metadata": map[string]any{"name": "o", "namespace": "ns", "uid": "u1", "labels": map[string]any{"l": "v"}},
		"spec":     spec,
		"status":   map[string]any{"state": "stored", "extra": "stored"},
	}
}

func specOf(m map[string]any) map[string]any {
	s, _ := m["spec"].(map[string]any)
	return s
}

// A scenario returns what is wrong, or nil. Each is run with the real function
// and, planted, with the fault that its guard is for.
type scenario struct {
	name string
	// fault is the planted fault this scenario must catch, or the zero value.
	catches func(f updateFaults) bool
	run     func(f updateFaults) error
}

func read(s *stub) *kThing {
	o := &kThing{}
	_ = s.Get(context.Background(), types.NamespacedName{}, o)
	s.gets = 0
	return o
}

func scenarios() []scenario {
	ctx := context.Background()
	add := func(o *kThing) { o.Finalizers = append(o.Finalizers, "f") }
	return []scenario{
		{"unknown fields survive, the change is written", nil, func(f updateFaults) error {
			s := newStub(stored(nil))
			o := read(s)
			add(o)
			if err := updateKeeping(ctx, s, nil, o, f, false); err != nil {
				return err
			}
			if specOf(s.stored)["unk"] != "stored" {
				return fmt.Errorf("unknown spec field lost: %v", s.stored)
			}
			if st := s.stored["status"].(map[string]any); st["extra"] != "stored" {
				return fmt.Errorf("unknown status field lost: %v", st)
			}
			if fs := s.stored["metadata"].(map[string]any)["finalizers"]; fmt.Sprint(fs) != "[f]" {
				return fmt.Errorf("finalizer not written: %v", fs)
			}
			return nil
		}},
		{"a value back to its zero value is deleted", nil, func(f updateFaults) error {
			s := newStub(stored(nil))
			o := read(s)
			o.Spec.Name = ""
			if err := updateKeeping(ctx, s, nil, o, f, false); err != nil {
				return err
			}
			if _, ok := specOf(s.stored)["name"]; ok {
				return fmt.Errorf("spec.name was not deleted: %v", specOf(s.stored))
			}
			if specOf(s.stored)["unk"] != "stored" {
				return fmt.Errorf("unknown field lost")
			}
			return nil
		}},
		{"a field without omitempty, absent in the store: no difference", nil, func(f updateFaults) error {
			s := newStub(stored(nil))
			o := read(s)
			add(o)
			if err := updateKeeping(ctx, s, nil, o, f, false); err != nil {
				return err
			}
			if v, ok := specOf(s.body)["noOmit"]; ok {
				return fmt.Errorf("spec.noOmit=%v was sent", v)
			}
			return nil
		}},
		{"another spelling of a Quantity, a Time, an int in the store is no difference", nil, func(f updateFaults) error {
			s := newStub(stored(func(sp map[string]any) {
				sp["qty"] = "1000m"                      // the canonical spelling is "1"
				sp["when"] = "2026-01-01T01:00:00+01:00" // the Go type writes UTC
				sp["port"] = int64(8080)                 //
				sp["items"] = []any{map[string]any{"name": "a", "unk": "kept"}}
			}))
			o := read(s)
			add(o)
			if err := updateKeeping(ctx, s, nil, o, f, false); err != nil {
				return err
			}
			sp := specOf(s.stored)
			if sp["qty"] != "1000m" || sp["when"] != "2026-01-01T01:00:00+01:00" || fmt.Sprint(sp["port"]) != "8080" {
				return fmt.Errorf("a spelling became a difference: %v", sp)
			}
			if it := sp["items"].([]any)[0].(map[string]any); it["unk"] != "kept" {
				return fmt.Errorf("an unchanged list lost an unknown field: %v", it)
			}
			return nil
		}},
		{"a changed list is replaced as a whole: unknown fields in its items are lost", nil, func(f updateFaults) error {
			s := newStub(stored(func(sp map[string]any) {
				sp["items"] = []any{map[string]any{"name": "a", "unk": "gone"}}
			}))
			o := read(s)
			o.Spec.Items = append(o.Spec.Items, kItem{Name: "b"})
			if err := updateKeeping(ctx, s, nil, o, f, false); err != nil {
				return err
			}
			items := specOf(s.stored)["items"].([]any)
			if len(items) != 2 {
				return fmt.Errorf("items: %v", items)
			}
			if _, ok := items[0].(map[string]any)["unk"]; ok {
				return fmt.Errorf("the documented loss did not happen: %v", items)
			}
			return nil
		}},
		{"null in the store stays", nil, func(f updateFaults) error {
			s := newStub(stored(func(sp map[string]any) { sp["nullable"] = nil }))
			o := read(s)
			add(o)
			if err := updateKeeping(ctx, s, nil, o, f, false); err != nil {
				return err
			}
			if v, ok := specOf(s.stored)["nullable"]; !ok || v != nil {
				return fmt.Errorf("the null was not kept: %v", specOf(s.stored))
			}
			return nil
		}},
		{"int64 beyond 2^53 is exact, kept and written", nil, func(f updateFaults) error {
			const big = int64(9007199254740993)
			s := newStub(stored(func(sp map[string]any) { sp["big"] = big; sp["other"] = big + 2 }))
			o := read(s)
			add(o)
			if err := updateKeeping(ctx, s, nil, o, f, false); err != nil {
				return err
			}
			if got := specOf(s.stored)["big"]; got != big {
				return fmt.Errorf("big was %v (%T), want %d", got, got, big)
			}
			if got := specOf(s.stored)["other"]; got != big+2 {
				return fmt.Errorf("other was %v (%T), want %d", got, got, big+2)
			}
			o = read(s)
			o.Spec.Big = big + 4
			if err := updateKeeping(ctx, s, nil, o, f, false); err != nil {
				return err
			}
			if got := specOf(s.stored)["big"]; got != big+4 {
				return fmt.Errorf("a changed big was %v (%T), want %d", got, got, big+4)
			}
			return nil
		}},
		{"the status is not in the difference", func(f updateFaults) bool { return f.withStatus }, func(f updateFaults) error {
			s := newStub(stored(nil))
			o := read(s)
			add(o)
			o.Status.State = "in memory"
			o.Generation = 99
			if err := updateKeeping(ctx, s, nil, o, f, false); err != nil {
				return err
			}
			if st := s.stored["status"].(map[string]any); st["state"] != "stored" {
				return fmt.Errorf("status written: %v", st)
			}
			if g, ok := s.stored["metadata"].(map[string]any)["generation"]; ok {
				return fmt.Errorf("generation written: %v", g)
			}
			return nil
		}},
		{"a stale resourceVersion is a conflict and nothing is written", func(f updateFaults) bool { return f.noVersionCheck || f.noLive }, func(f updateFaults) error {
			s := newStub(stored(nil))
			o := read(s)
			s.stored["metadata"].(map[string]any)["resourceVersion"] = "2"
			s.rv = 2
			s.stored["metadata"].(map[string]any)["finalizers"] = []any{"theirs"}
			add(o)
			err := updateKeeping(ctx, s, nil, o, f, false)
			if !kerrors.IsConflict(err) {
				return fmt.Errorf("want a conflict, got %v", err)
			}
			var se *kerrors.StatusError
			if !errors.As(err, &se) || se.Status().Reason != metav1.StatusReasonConflict {
				return fmt.Errorf("errors.As to *StatusError: %v", err)
			}
			var lc *liveconflict.Error
			if !errors.As(err, &lc) || lc.Live == nil || lc.Live.GetResourceVersion() != "2" {
				return fmt.Errorf("the conflict carries no read of the stored object (resourceVersion 2): %v", err)
			}
			if s.updates != 0 {
				return fmt.Errorf("%d update(s) sent", s.updates)
			}
			return nil
		}},
		{"another UID is a conflict and nothing is written", func(f updateFaults) bool { return f.noUIDCheck }, func(f updateFaults) error {
			s := newStub(stored(nil))
			o := read(s)
			s.stored["metadata"].(map[string]any)["uid"] = "u2"
			add(o)
			err := updateKeeping(ctx, s, nil, o, f, false)
			if !kerrors.IsConflict(err) {
				return fmt.Errorf("want a conflict, got %v", err)
			}
			if s.updates != 0 {
				return fmt.Errorf("%d update(s) sent", s.updates)
			}
			return nil
		}},
		{"an object without a resourceVersion gets a plain Update, no read", nil, func(f updateFaults) error {
			s := newStub(stored(nil))
			o := read(s)
			o.ResourceVersion = ""
			add(o)
			if err := updateKeeping(ctx, s, nil, o, f, false); err != nil {
				return err
			}
			if s.gets != 0 || s.typedUpdates != 1 || s.updates != 1 {
				return fmt.Errorf("%d reads, %d typed updates of %d", s.gets, s.typedUpdates, s.updates)
			}
			return nil
		}},
		{"the answer is in the object, as client.Update leaves it", func(f updateFaults) bool { return f.keepAnswer }, func(f updateFaults) error {
			s := newStub(stored(nil))
			o := read(s)
			add(o)
			o.Status.State = "in memory"
			if err := updateKeeping(ctx, s, nil, o, f, false); err != nil {
				return err
			}
			if o.ResourceVersion != "2" {
				return fmt.Errorf("resourceVersion %q, want 2", o.ResourceVersion)
			}
			if o.Status.State != "stored" {
				return fmt.Errorf("status %q: the stored one is the answer", o.Status.State)
			}
			if o.Kind != "" || o.APIVersion != "" {
				return fmt.Errorf("type metadata %q %q: the typed client clears it", o.APIVersion, o.Kind)
			}
			return nil
		}},
		{"an empty difference sends no write and leaves the stored object in memory", nil, func(f updateFaults) error {
			s := newStub(stored(nil))
			o := read(s)
			o.Status.State = "in memory"
			if err := updateKeeping(ctx, s, nil, o, f, false); err != nil {
				return err
			}
			if s.updates != 0 || s.gets != 1 {
				return fmt.Errorf("%d reads, %d writes", s.gets, s.updates)
			}
			if o.Status.State != "stored" {
				return fmt.Errorf("status %q", o.Status.State)
			}
			return nil
		}},
		{"the live read goes through the reader, not the writer", func(f updateFaults) bool { return f.readThroughW }, func(f updateFaults) error {
			w := newStub(stored(nil))
			r := newStub(stored(nil))
			o := read(r)
			add(o)
			w.gets = 0
			if err := updateKeeping(ctx, w, r, o, f, false); err != nil {
				return err
			}
			if r.gets != 1 || w.gets != 0 {
				return fmt.Errorf("reader %d reads, writer %d reads", r.gets, w.gets)
			}
			return nil
		}},
		{"without a reader the writer reads", nil, func(f updateFaults) error {
			w := newStub(stored(nil))
			o := read(w)
			add(o)
			if err := updateKeeping(ctx, w, nil, o, f, false); err != nil {
				return err
			}
			if w.gets != 1 || w.updates != 1 {
				return fmt.Errorf("%d reads, %d writes", w.gets, w.updates)
			}
			return nil
		}},
		{"status half: an unknown status field survives, only the status is written, by Status().Update", nil, func(f updateFaults) error {
			s := newStub(stored(nil))
			o := read(s)
			o.Status.State = "new"
			o.Spec.Name = "changed in memory"
			o.Finalizers = []string{"mine"}
			if err := updateKeeping(ctx, s, nil, o, f, true); err != nil {
				return err
			}
			st := s.stored["status"].(map[string]any)
			if st["state"] != "new" || st["extra"] != "stored" {
				return fmt.Errorf("status %v", st)
			}
			if specOf(s.stored)["name"] != "n" || specOf(s.stored)["unk"] != "stored" {
				return fmt.Errorf("spec %v: a status write must not write the spec", specOf(s.stored))
			}
			if fs := s.stored["metadata"].(map[string]any)["finalizers"]; fs != nil {
				return fmt.Errorf("finalizers written: %v", fs)
			}
			if s.statusWrites != 1 || s.updates != 0 {
				return fmt.Errorf("%d status writes, %d updates", s.statusWrites, s.updates)
			}
			if o.Spec.Name != "n" || len(o.Finalizers) != 0 || o.Status.State != "new" || o.ResourceVersion != "2" {
				return fmt.Errorf("the object holds spec %q finalizers %v status %q rv %s: want the stored ones and the answer", o.Spec.Name, o.Finalizers, o.Status.State, o.ResourceVersion)
			}
			return nil
		}},
		{"status half: an empty difference writes nothing", nil, func(f updateFaults) error {
			s := newStub(stored(nil))
			o := read(s)
			o.Spec.Name = "changed in memory" // not part of a status write
			if err := updateKeeping(ctx, s, nil, o, f, true); err != nil {
				return err
			}
			if s.statusWrites != 0 || s.updates != 0 || s.gets != 1 {
				return fmt.Errorf("%d reads, %d status writes, %d updates", s.gets, s.statusWrites, s.updates)
			}
			if o.Spec.Name != "n" {
				return fmt.Errorf("spec.name %q: the stored one is what a status write leaves", o.Spec.Name)
			}
			return nil
		}},
		{"status half: a stale resourceVersion is a conflict, nothing is written, the object is as it was", func(f updateFaults) bool { return f.noVersionCheck }, func(f updateFaults) error {
			s := newStub(stored(nil))
			o := read(s)
			o.Status.State = "new"
			s.stored["metadata"].(map[string]any)["resourceVersion"] = "2"
			s.rv = 2
			before, _ := json.Marshal(o)
			err := updateKeeping(ctx, s, nil, o, f, true)
			if !kerrors.IsConflict(err) {
				return fmt.Errorf("want a conflict, got %v", err)
			}
			if s.statusWrites != 0 {
				return fmt.Errorf("%d status writes", s.statusWrites)
			}
			after, _ := json.Marshal(o)
			if string(before) != string(after) {
				return fmt.Errorf("the object changed on an error: %s -> %s", before, after)
			}
			return nil
		}},
		{"status half: another UID is a conflict", func(f updateFaults) bool { return f.noUIDCheck }, func(f updateFaults) error {
			s := newStub(stored(nil))
			o := read(s)
			o.Status.State = "new"
			s.stored["metadata"].(map[string]any)["uid"] = "u2"
			err := updateKeeping(ctx, s, nil, o, f, true)
			if !kerrors.IsConflict(err) {
				return fmt.Errorf("want a conflict, got %v", err)
			}
			return nil
		}},
		{"status half: an object without a resourceVersion gets a plain Status().Update", nil, func(f updateFaults) error {
			s := newStub(stored(nil))
			o := read(s)
			o.ResourceVersion = ""
			o.Status.State = "new"
			if err := updateKeeping(ctx, s, nil, o, f, true); err != nil {
				return err
			}
			if s.gets != 0 || s.typedStatus != 1 {
				return fmt.Errorf("%d reads, %d typed status writes", s.gets, s.typedStatus)
			}
			return nil
		}},
		{"status half: the answer is in the object", func(f updateFaults) bool { return f.keepAnswer }, func(f updateFaults) error {
			s := newStub(stored(nil))
			o := read(s)
			o.Status.State = "new"
			if err := updateKeeping(ctx, s, nil, o, f, true); err != nil {
				return err
			}
			if o.ResourceVersion != "2" {
				return fmt.Errorf("resourceVersion %q", o.ResourceVersion)
			}
			return nil
		}},
		{"a NotFound from the read is returned as it is", nil, func(f updateFaults) error {
			s := &notFoundStub{stub: newStub(stored(nil))}
			o := &kThing{}
			o.Name, o.Namespace, o.ResourceVersion = "o", "ns", "1"
			err := updateKeeping(ctx, s, nil, o, f, false)
			if !kerrors.IsNotFound(err) {
				return fmt.Errorf("want NotFound, got %v", err)
			}
			return nil
		}},
	}
}

type notFoundStub struct{ *stub }

func (n *notFoundStub) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return kerrors.NewNotFound(schema.GroupResource{Resource: "kthings"}, "o")
}

func TestUpdateKeepingUnknownFields(t *testing.T) {
	for _, sc := range scenarios() {
		t.Run(sc.name, func(t *testing.T) {
			if err := sc.run(updateFaults{}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Each guard has a test that fails without it: the function with the fault
// planted fails the scenario that is for it.
func TestUpdateKeepingUnknownFieldsPlantedFaults(t *testing.T) {
	faults := map[string]updateFaults{
		"no version comparison":            {noVersionCheck: true},
		"no UID comparison":                {noUIDCheck: true},
		"status in difference":             {withStatus: true},
		"answer not taken over":            {keepAnswer: true},
		"cached read":                      {readThroughW: true},
		"conflict without the read object": {noLive: true},
	}
	for name, f := range faults {
		t.Run(name, func(t *testing.T) {
			caught := 0
			for _, sc := range scenarios() {
				if sc.catches == nil || !sc.catches(f) {
					continue
				}
				if sc.run(f) == nil {
					t.Errorf("%q passes with the fault %q planted", sc.name, name)
				}
				caught++
			}
			if caught == 0 {
				t.Errorf("no scenario is for the fault %q", name)
			}
		})
	}
}

// The consumers' fake client keeps working: the library's writes against
// controller-runtime's fake, which holds typed objects, leave the object as
// client.Update does.
func TestUpdateKeepingUnknownFieldsOnTheFakeClient(t *testing.T) {
	ctx := context.Background()
	mk := func() (client.Client, *kThing) {
		o := &kThing{ObjectMeta: metav1.ObjectMeta{Name: "o", Namespace: "ns", Labels: map[string]string{"l": "v"}}}
		o.Spec.Name = "n"
		o.Spec.Qty = apiresource.MustParse("1")
		c := clientfake.NewClientBuilder().WithScheme(kScheme()).WithObjects(o).WithStatusSubresource(&kThing{}).Build()
		got := &kThing{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "o"}, got); err != nil {
			t.Fatal(err)
		}
		got.Spec.NoOmit = "x"
		got.Spec.Name = ""
		got.Finalizers = []string{"f"}
		got.Annotations = map[string]string{"a": "b"}
		got.Status.State = "in memory"
		return c, got
	}
	c1, o1 := mk()
	c2, o2 := mk()
	if err := UpdateKeepingUnknownFields(ctx, c1, nil, o1); err != nil {
		t.Fatal(err)
	}
	if err := c2.Update(ctx, o2); err != nil {
		t.Fatal(err)
	}
	a, _ := json.Marshal(o1)
	b, _ := json.Marshal(o2)
	if string(a) != string(b) {
		t.Errorf("in memory after the write:\nlibrary       %s\nclient.Update %s", a, b)
	}
	s1, s2 := &kThing{}, &kThing{}
	_ = c1.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "o"}, s1)
	_ = c2.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "o"}, s2)
	a, _ = json.Marshal(s1)
	b, _ = json.Marshal(s2)
	if string(a) != string(b) {
		t.Errorf("stored after the write:\nlibrary       %s\nclient.Update %s", a, b)
	}
	// a conflict on a stale object, as the fake gives it today
	stale := o1.DeepCopyObject().(*kThing)
	stale.ResourceVersion = "1"
	stale.Finalizers = nil
	if err := UpdateKeepingUnknownFields(ctx, c1, nil, stale); !kerrors.IsConflict(err) {
		t.Errorf("stale write: want a conflict, got %v", err)
	}
}

// An object that is itself unstructured is written with a plain Update.
func TestUpdateKeepingUnknownFieldsUnstructured(t *testing.T) {
	ctx := context.Background()
	c := clientfake.NewClientBuilder().WithScheme(kScheme()).Build()
	u := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"name": "n"}}}
	u.SetGroupVersionKind(kGVK)
	u.SetName("o")
	u.SetNamespace("ns")
	if err := c.Create(ctx, u); err != nil {
		t.Fatal(err)
	}
	u.SetFinalizers([]string{"f"})
	if err := UpdateKeepingUnknownFields(ctx, c, nil, u); err != nil {
		t.Fatal(err)
	}
	if len(u.GetFinalizers()) != 1 {
		t.Errorf("finalizers %v", u.GetFinalizers())
	}
}
