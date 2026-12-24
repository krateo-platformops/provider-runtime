package resource

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

// noScheme is a client double that has no scheme, as pkg/test.MockClient has
// when it is not given one.
type noScheme struct{ *stub }

func (noScheme) Scheme() *runtime.Scheme { return nil }

// A client without a scheme can't say which kind the object is: the write is
// the plain one, with no read, and the object is not touched by the library.
func TestUpdateKeepingUnknownFieldsWithoutAScheme(t *testing.T) {
	s := newStub(stored(nil))
	o := &kThing{}
	if err := json.Unmarshal(mustJSON(s.stored), o); err != nil {
		t.Fatal(err)
	}
	o.Status.State = "in memory"
	c := noScheme{s}
	if err := UpdateKeepingUnknownFields(context.Background(), c, nil, o); err != nil {
		t.Fatal(err)
	}
	if s.gets != 0 || s.typedUpdates != 1 {
		t.Errorf("%d reads, %d typed updates: want the plain Update only", s.gets, s.typedUpdates)
	}
	if o.Status.State != "in memory" {
		t.Errorf("status %q: the library must not have touched the object", o.Status.State)
	}
	if err := UpdateStatusKeepingUnknownFields(context.Background(), c, nil, o); err != nil {
		t.Fatal(err)
	}
	if s.gets != 0 || s.typedStatus != 1 {
		t.Errorf("status: %d reads, %d typed status writes: want the plain write only", s.gets, s.typedStatus)
	}
}

func mustJSON(m map[string]any) []byte {
	b, err := json.Marshal(m)
	if err != nil {
		panic(err)
	}
	return b
}

// A null inside a value the difference sets is part of that value: it is not a
// deletion. Only a key the caller removed is deleted.
func TestAnExplicitNullInANewValueIsKept(t *testing.T) {
	before := map[string]any{"keep": "x", "gone": "y", "m": map[string]any{"a": "1", "b": "2"}}
	after := map[string]any{
		"keep":  "x",
		"nullk": nil, // a key that is new and null
		"fresh": map[string]any{"inner": nil, "n": "1"},
		"m":     map[string]any{"a": "1", "c": nil},
	}
	dst := map[string]any{"keep": "x", "gone": "y", "unknown": "u", "m": map[string]any{"a": "1", "b": "2", "uk": "kept"}}
	applyPatch(dst, mergePatch(before, after))
	want := map[string]any{
		"keep":    "x",
		"unknown": "u",
		"nullk":   nil,
		"fresh":   map[string]any{"inner": nil, "n": "1"},
		"m":       map[string]any{"a": "1", "c": nil, "uk": "kept"},
	}
	if !reflect.DeepEqual(dst, want) {
		t.Errorf("after the patch:\n got %v\nwant %v", dst, want)
	}
}

var _ client.Client = noScheme{}

// panicMapper is a client whose REST mapper must never be asked: a conflict is
// built without any discovery request.
type panicMapper struct{ *stub }

func (panicMapper) RESTMapper() meta.RESTMapper { panic("the REST mapper was asked") }

func TestAConflictNeverAsksTheRESTMapper(t *testing.T) {
	s := newStub(stored(nil))
	o := &kThing{}
	if err := json.Unmarshal(mustJSON(s.stored), o); err != nil {
		t.Fatal(err)
	}
	o.Status.State = "new"
	s.stored["metadata"].(map[string]any)["resourceVersion"] = "2"
	s.rv = 2
	for name, f := range map[string]func() error{
		"update": func() error { return UpdateKeepingUnknownFields(context.Background(), panicMapper{s}, nil, o) },
		"status": func() error { return UpdateStatusKeepingUnknownFields(context.Background(), panicMapper{s}, nil, o) },
	} {
		if err := f(); !kerrors.IsConflict(err) {
			t.Errorf("%s: want a conflict, got %v", name, err)
		}
	}
}
