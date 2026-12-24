package test

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/krateo-platformops/provider-runtime/pkg/resource"
)

// tsThing is a kind with a status subresource, as a provider's managed
// resource is: real TypeMeta and ObjectMeta JSON.
type tsThing struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Status            tsStatus `json:"status,omitempty"`
}

type tsStatus struct {
	State string `json:"state,omitempty"`
}

func (t *tsThing) DeepCopyObject() runtime.Object {
	out := &tsThing{}
	b, _ := json.Marshal(t)
	_ = json.Unmarshal(b, out)
	return out
}

type tsThingList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []tsThing `json:"items"`
}

func (l *tsThingList) DeepCopyObject() runtime.Object {
	out := &tsThingList{}
	b, _ := json.Marshal(l)
	_ = json.Unmarshal(b, out)
	return out
}

var tsGVK = schema.GroupVersionKind{Group: "typedstatus.test.example.org", Version: "v1", Kind: "Thing"}

func tsScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	s.AddKnownTypeWithName(tsGVK, &tsThing{})
	s.AddKnownTypeWithName(tsGVK.GroupVersion().WithKind("ThingList"), &tsThingList{})
	metav1.AddToGroupVersion(s, tsGVK.GroupVersion())
	return s
}

func tsObjs(noTypeMeta bool) []client.Object {
	var out []client.Object
	for _, n := range []string{"t1", "t2"} {
		o := &tsThing{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: n, UID: types.UID("uid-" + n)}}
		if !noTypeMeta {
			o.SetGroupVersionKind(tsGVK)
		}
		out = append(out, o)
	}
	return out
}

var tsKey = types.NamespacedName{Namespace: "ns", Name: "t1"}

// tsClient is a fake client over tsScheme with the status subresource, raw or
// wrapped, and the tracker that holds what is stored. create is "with" (the
// objects go to WithObjects) or "after" (typed Create after Build).
func tsClient(t *testing.T, wrapped, noTypeMeta bool, create string) (client.Client, clienttesting.ObjectTracker) {
	return tsClientT(t, wrapped, noTypeMeta, create, true)
}

// tsClientT: plainTracker is client-go's tracker, kept to read what is stored;
// without it the fake client has its own default tracker, as consumers have,
// and the returned tracker is nil.
func tsClientT(t *testing.T, wrapped, noTypeMeta bool, create string, plainTracker bool) (client.Client, clienttesting.ObjectTracker) {
	t.Helper()
	s := tsScheme()
	var tr clienttesting.ObjectTracker
	b := clientfake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&tsThing{})
	if plainTracker {
		tr = clienttesting.NewObjectTracker(s, serializer.NewCodecFactory(s).UniversalDecoder())
		b = b.WithObjectTracker(tr)
	}
	if create == "with" {
		b = b.WithObjects(tsObjs(noTypeMeta)...)
	}
	var c client.Client = b.Build()
	if wrapped {
		c = TypedStatusWrites(c.(client.WithWatch))
	}
	if create == "after" {
		for _, o := range tsObjs(noTypeMeta) {
			if err := c.Create(context.Background(), o); err != nil {
				t.Fatalf("create: %v", err)
			}
		}
	}
	return c, tr
}

func tsStored(tr clienttesting.ObjectTracker) string {
	if tr == nil {
		return "unknown (default tracker)"
	}
	o, err := tr.Get(tsGVK.GroupVersion().WithResource("things"), "ns", "t1")
	if err != nil {
		return "err:" + err.Error()
	}
	return fmt.Sprintf("%T", o)
}

// tsSteps runs the steps on t1 and returns the first error.
func tsSteps(ctx context.Context, c client.Client, steps ...string) error {
	for i, s := range steps {
		w := &tsThing{}
		if err := c.Get(ctx, tsKey, w); err != nil {
			return fmt.Errorf("get before %s: %w", s, err)
		}
		var err error
		switch s {
		case "typedstatus":
			w.Status.State = fmt.Sprintf("typed%d", i)
			err = c.Status().Update(ctx, w)
		case "oursstatus":
			w.Status.State = fmt.Sprintf("ours%d", i)
			err = resource.UpdateStatusKeepingUnknownFields(ctx, c, nil, w)
		case "oursfin":
			w.SetFinalizers(append(w.GetFinalizers(), fmt.Sprintf("typedstatus.test.example.org/f%d", i)))
			err = resource.UpdateKeepingUnknownFields(ctx, c, nil, w)
		case "typedupdate":
			w.SetAnnotations(map[string]string{"typedstatus.test.example.org/n": fmt.Sprint(i)})
			err = c.Update(ctx, w)
		case "typedpatch":
			orig := w.DeepCopyObject().(client.Object)
			w.SetAnnotations(map[string]string{"typedstatus.test.example.org/n": fmt.Sprint(i)})
			err = c.Patch(ctx, w, client.MergeFrom(orig))
		case "plainustatus":
			u := &unstructured.Unstructured{}
			u.SetGroupVersionKind(tsGVK)
			if err = c.Get(ctx, tsKey, u); err == nil {
				_ = unstructured.SetNestedField(u.Object, fmt.Sprintf("plain%d", i), "status", "state")
				err = c.Status().Update(ctx, u)
			}
		}
		if err != nil {
			return fmt.Errorf("%s: %w", s, err)
		}
	}
	return nil
}

const tsNoLongerNeeded = "controller-runtime's fake client no longer fails here: TypedStatusWrites may no longer be needed for this chain (stored: %s)"

// Chains of writes on one object, then a typed List. raw is the fake client
// as controller-runtime gives it: where it must fail, the test is the control
// that tells us when controller-runtime has fixed it. wrapped must always
// work. redNoTM and redTM say whether the raw client fails when the object was
// stored without or with TypeMeta.
//
// The fault shows when the last write of the object before the status write
// of the runtime was a typed Update (that removes the TypeMeta from the stored
// object, with or without it in the fixture), or when nothing of the runtime
// wrote the object before and the fixture has no TypeMeta. A write of the
// object by the runtime gives the stored object its TypeMeta; a typed status
// write or a typed Patch doesn't take it away.
func TestTypedStatusWrites(t *testing.T) {
	cases := []struct {
		name           string
		create         string // "with" (WithObjects, the default) or "after" (Create after Build)
		steps          []string
		redNoTM, redTM bool
		// redPlainOnly: redNoTM holds only with client-go's tracker. Measured: a
		// typed Create without TypeMeta does not lead to the fault with the
		// fake client's default tracker.
		redPlainOnly bool
	}{
		{"status of the runtime alone", "", []string{"oursstatus"}, true, false, false},
		{"created after Build, status of the runtime", "after", []string{"oursstatus"}, true, false, true},
		{"finalizer, then status of the runtime", "", []string{"oursfin", "oursstatus"}, false, false, false},
		{"finalizer, typed status, status of the runtime", "", []string{"oursfin", "typedstatus", "oursstatus"}, false, false, false},
		{"finalizer, typed Patch, status of the runtime", "", []string{"oursfin", "typedpatch", "oursstatus"}, false, false, false},
		{"finalizer, typed Update, status of the runtime", "", []string{"oursfin", "typedupdate", "oursstatus"}, true, true, false},
		{"typed Patch, status of the runtime", "", []string{"typedpatch", "oursstatus"}, true, false, false},
		{"typed Update, status of the runtime", "", []string{"typedupdate", "oursstatus"}, true, true, false},
		{"typed status, plain unstructured status", "", []string{"typedstatus", "plainustatus"}, true, false, false},
	}
	ctx := context.Background()
	for _, plain := range []bool{true, false} {
		for _, noTM := range []bool{true, false} {
			for _, tc := range cases {
				red := tc.redTM
				if noTM {
					red = tc.redNoTM && (plain || !tc.redPlainOnly)
				}
				create := tc.create
				if create == "" {
					create = "with"
				}
				name := fmt.Sprintf("%s/plainTracker=%v/noTypeMeta=%v", tc.name, plain, noTM)
				t.Run(name+"/raw", func(t *testing.T) {
					c, tr := tsClientT(t, false, noTM, create, plain)
					if err := tsSteps(ctx, c, tc.steps...); err != nil {
						t.Fatalf("steps: %v", err)
					}
					err := c.List(ctx, &tsThingList{})
					switch {
					case red && err == nil:
						t.Fatalf(tsNoLongerNeeded, tsStored(tr))
					case red && !strings.Contains(err.Error(), "unstructured.Unstructured"):
						t.Errorf("List error %q is not the one measured", err)
					case !red && err != nil:
						t.Errorf("List: %v", err)
					}
				})
				t.Run(name+"/wrapped", func(t *testing.T) {
					c, tr := tsClientT(t, true, noTM, create, plain)
					if err := tsSteps(ctx, c, tc.steps...); err != nil {
						t.Fatalf("steps: %v", err)
					}
					var l tsThingList
					if err := c.List(ctx, &l); err != nil {
						t.Fatalf("List: %v (stored: %s)", err, tsStored(tr))
					}
					if len(l.Items) != 2 {
						t.Errorf("items = %d, want 2", len(l.Items))
					}
					if got := tsStored(tr); strings.Contains(got, "Unstructured") {
						t.Errorf("stored %s, want the Go type", got)
					}
				})
			}
		}
	}
}

func tsUnstructured(name, rv, state string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"namespace": "ns", "name": name, "resourceVersion": rv},
		"status":   map[string]any{"state": state},
	}}
	u.SetGroupVersionKind(tsGVK)
	return u
}

// A conflict and a NotFound come through as the fake client gives them, and the
// object the caller passed is left as it was.
func TestTypedStatusWritesErrorsPassThrough(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		u    *unstructured.Unstructured
		is   func(error) bool
	}{
		{"stale resourceVersion is a conflict", tsUnstructured("t1", "1", "x"), apierrors.IsConflict},
		{"a missing object is NotFound", tsUnstructured("nope", "1", "x"), apierrors.IsNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, _ := tsClient(t, false, true, "with")
			wrapped, _ := tsClient(t, true, true, "with")
			// move t1 on, so that "1" is stale
			w := &tsThing{}
			for _, c := range []client.Client{raw, wrapped} {
				if err := c.Get(ctx, tsKey, w); err != nil {
					t.Fatal(err)
				}
				w.Status.State = "moved"
				if err := c.Status().Update(ctx, w); err != nil {
					t.Fatal(err)
				}
			}
			before := tc.u.DeepCopy()
			rawErr := raw.Status().Update(ctx, tc.u.DeepCopy())
			err := wrapped.Status().Update(ctx, tc.u)
			if err == nil || !tc.is(err) {
				t.Fatalf("wrapped error = %v, want the kind of error the raw client gives (%v)", err, rawErr)
			}
			if rawErr == nil || err.Error() != rawErr.Error() {
				t.Errorf("wrapped error %q differs from the raw client's %q", err, rawErr)
			}
			if !reflect.DeepEqual(tc.u.Object, before.Object) {
				t.Errorf("the object was changed by a failed write: %v", tc.u.Object)
			}
		})
	}
}

// Calls the wrapper leaves alone give what the raw client gives.
func TestTypedStatusWritesLeavesTheRestAlone(t *testing.T) {
	ctx := context.Background()

	t.Run("a typed object", func(t *testing.T) {
		for _, wrapped := range []bool{false, true} {
			c, _ := tsClient(t, wrapped, false, "with")
			w := &tsThing{}
			if err := c.Get(ctx, tsKey, w); err != nil {
				t.Fatal(err)
			}
			w.Status.State = "typed"
			if err := c.Status().Update(ctx, w); err != nil {
				t.Fatalf("wrapped=%v: %v", wrapped, err)
			}
			if w.ResourceVersion == "" || w.Status.State != "typed" {
				t.Errorf("wrapped=%v: rv=%q state=%q", wrapped, w.ResourceVersion, w.Status.State)
			}
		}
	})

	t.Run("another subresource", func(t *testing.T) {
		var msgs []string
		for _, wrapped := range []bool{false, true} {
			c, _ := tsClient(t, wrapped, false, "with")
			u := tsUnstructured("t1", "999", "x")
			err := c.SubResource("approval").Update(ctx, u)
			msgs = append(msgs, fmt.Sprint(err))
		}
		if msgs[0] != msgs[1] {
			t.Errorf("raw %q, wrapped %q", msgs[0], msgs[1])
		}
	})

	t.Run("a kind the scheme does not know", func(t *testing.T) {
		var msgs []string
		for _, wrapped := range []bool{false, true} {
			s := runtime.NewScheme()
			metav1.AddToGroupVersion(s, tsGVK.GroupVersion())
			var c client.Client = clientfake.NewClientBuilder().WithScheme(s).Build()
			if wrapped {
				c = TypedStatusWrites(c.(client.WithWatch))
			}
			msgs = append(msgs, fmt.Sprint(c.Status().Update(ctx, tsUnstructured("t1", "1", "x"))))
		}
		if msgs[0] != msgs[1] {
			t.Errorf("raw %q, wrapped %q", msgs[0], msgs[1])
		}
	})

	t.Run("a kind known only as unstructured", func(t *testing.T) {
		var msgs []string
		for _, wrapped := range []bool{false, true} {
			s := runtime.NewScheme()
			metav1.AddToGroupVersion(s, tsGVK.GroupVersion())
			s.AddKnownTypeWithName(tsGVK, &unstructured.Unstructured{})
			var c client.Client = clientfake.NewClientBuilder().WithScheme(s).Build()
			if wrapped {
				c = TypedStatusWrites(c.(client.WithWatch))
			}
			msgs = append(msgs, fmt.Sprint(c.Status().Update(ctx, tsUnstructured("t1", "1", "x"))))
		}
		if msgs[0] != msgs[1] {
			t.Errorf("raw %q, wrapped %q", msgs[0], msgs[1])
		}
	})

	t.Run("SubResourceBody goes through unchanged", func(t *testing.T) {
		var states []string
		for _, wrapped := range []bool{false, true} {
			c, _ := tsClient(t, wrapped, false, "with")
			cur := &tsThing{}
			if err := c.Get(ctx, tsKey, cur); err != nil {
				t.Fatal(err)
			}
			body := cur.DeepCopyObject().(*tsThing)
			body.Status.State = "from-body"
			u := tsUnstructured("t1", cur.ResourceVersion, "from-object")
			if err := c.Status().Update(ctx, u, client.WithSubResourceBody(body)); err != nil {
				t.Fatalf("wrapped=%v: %v", wrapped, err)
			}
			got := &tsThing{}
			if err := c.Get(ctx, tsKey, got); err != nil {
				t.Fatal(err)
			}
			states = append(states, got.Status.State)
		}
		if states[0] != states[1] {
			t.Errorf("raw stored %q, wrapped stored %q", states[0], states[1])
		}
	})
}

// The unstructured object carries the answer: the new resourceVersion and the
// status, so that the same object can be written again.
func TestTypedStatusWritesPutsTheAnswerBack(t *testing.T) {
	ctx := context.Background()
	c, _ := tsClient(t, true, true, "with")
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(tsGVK)
	if err := c.Get(ctx, tsKey, u); err != nil {
		t.Fatal(err)
	}
	rv0 := u.GetResourceVersion()
	for i, state := range []string{"one", "two"} {
		if err := unstructured.SetNestedField(u.Object, state, "status", "state"); err != nil {
			t.Fatal(err)
		}
		if err := c.Status().Update(ctx, u); err != nil {
			t.Fatalf("write %d of the same object: %v", i+1, err)
		}
		if u.GetResourceVersion() == rv0 {
			t.Errorf("write %d: the resourceVersion %q was not put back", i+1, rv0)
		}
		rv0 = u.GetResourceVersion()
		if got, _, _ := unstructured.NestedString(u.Object, "status", "state"); got != state {
			t.Errorf("write %d: status.state = %q", i+1, got)
		}
		if u.GetKind() != tsGVK.Kind || u.GetAPIVersion() != tsGVK.GroupVersion().String() {
			t.Errorf("write %d: kind %q apiVersion %q", i+1, u.GetKind(), u.GetAPIVersion())
		}
	}
}
