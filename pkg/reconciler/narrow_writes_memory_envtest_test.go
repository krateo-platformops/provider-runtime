package reconciler

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/provider-runtime/pkg/resource"
)

func init() {
	nwExtra = append(nwExtra, (*nwLab).memoryDifferential)
}

// memObj has what a decoder treats differently: scalars, a pointer to a struct,
// a map, a list, an omitempty field, a field tagged json:"-" and an unexported
// one (the last two are never in a body: after a typed client.Update they are
// zero, because controller-runtime's REST client zeroes its target before it
// decodes the answer, and the library must leave the same).
type memObj struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              memSpec   `json:"spec,omitempty"`
	Status            memStatus `json:"status,omitempty"`
	Skipped           string    `json:"-"`
	hidden            string
}

type memSpec struct {
	Wanted string   `json:"wanted,omitempty"`
	Opt    string   `json:"opt,omitempty"`
	Tags   []string `json:"tags,omitempty"`
}

type memNested struct {
	A string `json:"a,omitempty"`
	B string `json:"b,omitempty"`
}

type memStatus struct {
	State  string            `json:"state,omitempty"`
	Nested *memNested        `json:"nested,omitempty"`
	Map    map[string]string `json:"map,omitempty"`
	List   []string          `json:"list,omitempty"`
}

func (o *memObj) DeepCopyObject() runtime.Object {
	out := &memObj{}
	b, _ := json.Marshal(o)
	_ = json.Unmarshal(b, out)
	out.Skipped, out.hidden = o.Skipped, o.hidden
	return out
}

type memObjList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []memObj `json:"items"`
}

func (l *memObjList) DeepCopyObject() runtime.Object {
	out := &memObjList{}
	b, _ := json.Marshal(l)
	_ = json.Unmarshal(b, out)
	return out
}

func memDump(o *memObj) string {
	c := o.DeepCopyObject().(*memObj)
	c.Name, c.UID, c.ResourceVersion, c.CreationTimestamp, c.Generation, c.ManagedFields = "", "", "", metav1.Time{}, 0, nil
	b, _ := json.Marshal(c)
	return fmt.Sprintf("%s skipped=%q hidden=%q", b, o.Skipped, o.hidden)
}

// memoryDifferential: after a write, what does the caller's object hold? Twins
// of one stored object, one written by a real typed client.Update, one by the
// library, with in-memory state of every kind, compared field by field. The
// stored object has no status, an empty status, other status fields, and the
// same fields as the memory holds.
func (l *nwLab) memoryDifferential() {
	t := l.t
	k := l.install("m", "a kind for the memory differential", false, nil, nwCRD("m", func(spec, status *apiextensionsv1.JSONSchemaProps) {
		spec.XPreserveUnknownFields = ptr.To(true)
	}))
	s := runtime.NewScheme()
	s.AddKnownTypeWithName(k.gvk, &memObj{})
	s.AddKnownTypeWithName(k.gvk.GroupVersion().WithKind("WidgetList"), &memObjList{})
	metav1.AddToGroupVersion(s, k.gvk.GroupVersion())

	var mu sync.Mutex
	var lastPut string
	cfg := rest.CopyConfig(l.admin)
	cfg.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return nwRT(func(req *http.Request) (*http.Response, error) {
			resp, err := rt.RoundTrip(req)
			if err == nil && req.Method == http.MethodPut && !strings.HasSuffix(req.URL.Path, "/status") {
				b, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				resp.Body = io.NopCloser(bytes.NewReader(b))
				mu.Lock()
				lastPut = string(b)
				mu.Unlock()
			}
			return resp, err
		})
	})
	c, err := client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		t.Fatal(err)
	}

	variants := []struct {
		name   string
		status map[string]any // nil: no status key at all
	}{
		{"stored without status", nil},
		{"stored with status {}", map[string]any{}},
		{"stored with other status fields", map[string]any{"other": "s", "state": "stored-state"}},
		{"stored with the same fields", map[string]any{"state": "stored-state", "nested": map[string]any{"b": "stored-b"}, "map": map[string]any{"s": "v"}, "list": []any{"s1", "s2"}}},
	}
	n := 0
	for _, v := range variants {
		mk := func() *memObj {
			n++
			name := fmt.Sprintf("mem%d", n)
			u := &unstructured.Unstructured{}
			u.SetGroupVersionKind(k.gvk)
			u.SetName(name)
			u.SetNamespace(nwNS)
			u.Object["spec"] = map[string]any{"wanted": "w0", "opt": "stored-opt", "tags": []any{"t"}}
			if err := c.Create(l.ctx, u); err != nil {
				t.Fatalf("create %s: %v", name, err)
			}
			if v.status != nil {
				u.Object["status"] = v.status
				if err := c.Status().Update(l.ctx, u); err != nil {
					t.Fatalf("status %s: %v", name, err)
				}
			}
			o := &memObj{}
			if err := c.Get(l.ctx, types.NamespacedName{Namespace: nwNS, Name: name}, o); err != nil {
				t.Fatal(err)
			}
			// state the pass holds in memory
			o.Status.State = "mem-state"
			o.Status.Nested = &memNested{A: "mem-a"}
			o.Status.Map = map[string]string{"m": "mem"}
			o.Status.List = []string{"mem"}
			o.Spec.Wanted = "changed"
			o.Spec.Opt = "" // omitempty: removes the stored one
			o.Annotations = map[string]string{"mem": "x"}
			o.Labels = map[string]string{"mem": "y"}
			o.Skipped, o.hidden = "skip", "hid"
			o.Finalizers = []string{nwFin}
			return o
		}
		a, b := mk(), mk()
		before := memDump(a)
		errA := c.Update(l.ctx, a)
		mu.Lock()
		put := lastPut
		mu.Unlock()
		errB := resource.UpdateKeepingUnknownFields(l.ctx, c, nil, b)
		da, db := memDump(a), memDump(b)
		l.emit(fmt.Sprintf("MEMDIFF|%s|before: %s|client.Update (%s): %s|library (%s): %s|equal: %v", v.name, before, nwOutcome(errA), da, nwOutcome(errB), db, da == db))
		l.emit(fmt.Sprintf("MEMPUT|%s|the PUT's answer body: %s", v.name, put))
		if errA != nil || errB != nil || da != db {
			t.Errorf("memory after the write, %s:\nbefore        %s\nclient.Update %s (%v)\nlibrary       %s (%v)", v.name, before, da, errA, db, errB)
		}
	}

	// A typed Get into a filled object, on a live client: the same zeroing
	// decoder, so nothing of the old object survives (no merge of maps, nothing
	// of the fields no decoder reaches).
	got := &memObj{}
	key := types.NamespacedName{Namespace: nwNS, Name: "mem1"} // stored without status
	got.Status.State = "old-state"
	got.Status.Nested = &memNested{A: "old"}
	got.Status.Map = map[string]string{"old": "x"}
	got.Status.List = []string{"old"}
	got.Spec.Opt = "old-opt"
	got.Skipped, got.hidden = "skip", "hid"
	if err := c.Get(l.ctx, key, got); err != nil {
		t.Fatal(err)
	}
	l.emit("GETZERO|a typed Get into a filled object: " + memDump(got))
	if got.Status.State != "" || got.Status.Nested != nil || got.Status.Map != nil || got.Status.List != nil ||
		got.Spec.Opt != "" || got.Skipped != "" || got.hidden != "" {
		t.Errorf("a typed Get into a filled object kept old values: %s", memDump(got))
	}
}
