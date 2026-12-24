package objdecode

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

type obj struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              struct {
		A    string            `json:"a,omitempty"`
		Map  map[string]string `json:"map,omitempty"`
		List []string          `json:"list,omitempty"`
		Big  int64             `json:"big,omitempty"`
	} `json:"spec,omitempty"`
	Skipped string `json:"-"`
	hidden  string
}

func (o *obj) DeepCopyObject() runtime.Object {
	out := *o
	out.Spec.Map = map[string]string{}
	for k, v := range o.Spec.Map {
		out.Spec.Map[k] = v
	}
	out.Spec.List = append([]string(nil), o.Spec.List...)
	return &out
}

func answer(spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "g/v1", "kind": "K",
		"metadata": map[string]any{"name": "n", "resourceVersion": "7"},
		"spec":     spec,
	}}
}

func held() *obj {
	o := &obj{Skipped: "s", hidden: "h"}
	o.Name = "n"
	o.Spec.A = "mem"
	o.Spec.Map = map[string]string{"m": "mem"}
	o.Spec.List = []string{"mem"}
	return o
}

// ReplaceWith is what the typed client leaves in the object after a write:
// the answer and nothing else. A value the object held and the answer lacks is
// gone, a map is not merged, a list is replaced, and a field that no decoder
// reaches (json:"-", unexported) is zero.
func TestReplaceWithIsTheTypedClientsResult(t *testing.T) {
	o := held()
	if err := ReplaceWith(o, answer(map[string]any{"map": map[string]any{"s": "v"}, "list": []any{"x", "y"}, "big": int64(9007199254740993)})); err != nil {
		t.Fatal(err)
	}
	if o.Spec.A != "" {
		t.Errorf("a field the answer lacks: %q, want it gone", o.Spec.A)
	}
	if len(o.Spec.Map) != 1 || o.Spec.Map["s"] != "v" {
		t.Errorf("map %v, want the answer's", o.Spec.Map)
	}
	if len(o.Spec.List) != 2 || o.Spec.List[0] != "x" {
		t.Errorf("list %v, want the answer's", o.Spec.List)
	}
	if o.Spec.Big != 9007199254740993 {
		t.Errorf("big %d, want it exact", o.Spec.Big)
	}
	if o.Skipped != "" || o.hidden != "" {
		t.Errorf("fields no decoder reaches: %q %q, want zero", o.Skipped, o.hidden)
	}
	if o.ResourceVersion != "7" {
		t.Errorf("resourceVersion %q", o.ResourceVersion)
	}
	if o.APIVersion != "" || o.Kind != "" {
		t.Errorf("type metadata %q %q: the typed client clears it", o.APIVersion, o.Kind)
	}
}

// An error leaves the object as it was.
func TestReplaceWithErrorLeavesTheObject(t *testing.T) {
	o := held()
	if err := ReplaceWith(o, answer(map[string]any{"a": int64(5)})); err == nil {
		t.Fatal("want an error: a number for a string field")
	}
	if o.Spec.A != "mem" || o.ResourceVersion != "" || o.Skipped != "s" {
		t.Errorf("the object changed on an error: %+v", o)
	}
	if err := ReplaceWith(&unstructured.Unstructured{}, answer(nil)); err != nil {
		t.Errorf("an unstructured object: %v", err)
	}
}

// ReplaceWith makes the object what the answer holds and nothing else.
func TestReplaceWithLeavesNothingBehind(t *testing.T) {
	o := held()
	if err := ReplaceWith(o, answer(map[string]any{"a": "new"})); err != nil {
		t.Fatal(err)
	}
	if o.Spec.A != "new" || len(o.Spec.Map) != 0 || len(o.Spec.List) != 0 {
		t.Errorf("object %+v: want only the answer's fields", o.Spec)
	}
	if o.APIVersion != "" || o.Kind != "" {
		t.Errorf("type metadata %q %q", o.APIVersion, o.Kind)
	}
}
