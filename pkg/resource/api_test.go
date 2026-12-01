package resource

import (
	"context"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

const (
	oldName = "finalizer.managedresource.krateo.io"
	newName = "managedresource.krateo.io/finalizer"
)

// finalizerWorld is a fake server holding one ConfigMap, that counts the
// Updates sent to it.
type finalizerWorld struct {
	t       *testing.T
	c       client.Client
	updates int
}

func newFinalizerWorld(t *testing.T, finalizers ...string) *finalizerWorld {
	t.Helper()
	w := &finalizerWorld{t: t}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "x", Namespace: "ns", Finalizers: finalizers}}
	w.c = interceptor.NewClient(clientfake.NewClientBuilder().WithObjects(cm).Build(), interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			w.updates++
			return c.Update(ctx, obj, opts...)
		},
	})
	return w
}

func (w *finalizerWorld) get() *corev1.ConfigMap {
	w.t.Helper()
	cm := &corev1.ConfigMap{}
	if err := w.c.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "x"}, cm); err != nil {
		w.t.Fatal(err)
	}
	return cm
}

// The states of the finalizer list a runtime meets, and what each finalizer
// must do with them.
var finalizerStates = map[string][]string{
	"none":           nil,
	"old":            {oldName},
	"new":            {newName},
	"both":           {oldName, newName},
	"both, reversed": {newName, oldName},
	"old and other":  {"other.example.com/f", oldName},
	"other, new":     {"other.example.com/f", newName},
	"all three":      {oldName, "other.example.com/f", newName},
	"other only":     {"other.example.com/f"},
}

func without(l []string, drop ...string) []string {
	var out []string
	for _, f := range l {
		if !slices.Contains(drop, f) {
			out = append(out, f)
		}
	}
	return out
}

// Test 2 and 3 of docs/design-qualified-finalizer.md §5: RemoveFinalizer
// strips each of the old, the new and both, keeps every other finalizer in
// order, does it in one write, and writes nothing when there is nothing of
// its own to remove. A remove that left the new name would hang a deletion.
func TestMultiNameRemoveFinalizer(t *testing.T) {
	for name, have := range finalizerStates {
		t.Run(name, func(t *testing.T) {
			w := newFinalizerWorld(t, have...)
			f := NewMultiNameAPIFinalizer(w.c, oldName, oldName, newName)
			obj := w.get()
			if err := f.RemoveFinalizer(context.Background(), obj); err != nil {
				t.Fatal(err)
			}
			want := without(have, oldName, newName)
			if got := w.get().Finalizers; !slices.Equal(got, want) {
				t.Errorf("finalizers = %v, want %v", got, want)
			}
			wantWrites := 1
			if slices.Equal(want, have) {
				wantWrites = 0
			}
			if w.updates != wantWrites {
				t.Errorf("%d writes, want %d", w.updates, wantWrites)
			}
			// A second remove on the result writes nothing, so a pass can't loop.
			before := w.updates
			if err := f.RemoveFinalizer(context.Background(), w.get()); err != nil {
				t.Fatal(err)
			}
			if w.updates != before {
				t.Errorf("a second RemoveFinalizer wrote")
			}
		})
	}
}

// Test 4: "present" is either name. An object that carries the new name only
// gets no old name added; one that carries neither gets the name the finalizer
// adds, and nothing else.
func TestMultiNameAddFinalizer(t *testing.T) {
	for name, have := range finalizerStates {
		t.Run(name, func(t *testing.T) {
			w := newFinalizerWorld(t, have...)
			f := NewMultiNameAPIFinalizer(w.c, oldName, oldName, newName)
			if err := f.AddFinalizer(context.Background(), w.get()); err != nil {
				t.Fatal(err)
			}
			want := have
			wantWrites := 0
			if !slices.Contains(have, oldName) && !slices.Contains(have, newName) {
				want = append(slices.Clone(have), oldName)
				wantWrites = 1
			}
			if got := w.get().Finalizers; !slices.Equal(got, want) {
				t.Errorf("finalizers = %v, want %v", got, want)
			}
			if w.updates != wantWrites {
				t.Errorf("%d writes, want %d", w.updates, wantWrites)
			}
		})
	}
}

// The release that writes the new name adds it, and an old-only object is
// then present too: the same rule from the other side, and what keeps two
// releases from writing against each other.
func TestMultiNameAddsTheNameItIsGiven(t *testing.T) {
	w := newFinalizerWorld(t, oldName)
	f := NewMultiNameAPIFinalizer(w.c, newName, oldName, newName)
	if err := f.AddFinalizer(context.Background(), w.get()); err != nil {
		t.Fatal(err)
	}
	if w.updates != 0 {
		t.Errorf("an old-only object was written %d times", w.updates)
	}
	w = newFinalizerWorld(t)
	f = NewMultiNameAPIFinalizer(w.c, newName, oldName, newName)
	if err := f.AddFinalizer(context.Background(), w.get()); err != nil {
		t.Fatal(err)
	}
	if got := w.get().Finalizers; !slices.Equal(got, []string{newName}) {
		t.Errorf("finalizers = %v, want only %s", got, newName)
	}
}

// With one accepted name, a MultiNameAPIFinalizer makes the same writes as
// an APIFinalizer, in every state: the guarantee v1.27.0 rests on.
func TestMultiNameWithOneNameIsAPIFinalizer(t *testing.T) {
	for name, have := range finalizerStates {
		for _, op := range []string{"add", "remove"} {
			t.Run(name+"/"+op, func(t *testing.T) {
				run := func(f func(c client.Client) Finalizer) (*finalizerWorld, []string) {
					w := newFinalizerWorld(t, have...)
					fin := f(w.c)
					var err error
					if op == "add" {
						err = fin.AddFinalizer(context.Background(), w.get())
					} else {
						err = fin.RemoveFinalizer(context.Background(), w.get())
					}
					if err != nil {
						t.Fatal(err)
					}
					return w, w.get().Finalizers
				}
				wa, ga := run(func(c client.Client) Finalizer { return NewAPIFinalizer(c, oldName) })
				wm, gm := run(func(c client.Client) Finalizer { return NewMultiNameAPIFinalizer(c, oldName) })
				if !slices.Equal(ga, gm) || wa.updates != wm.updates {
					t.Errorf("APIFinalizer: %v in %d writes; MultiNameAPIFinalizer: %v in %d writes", ga, wa.updates, gm, wm.updates)
				}
			})
		}
	}
}

func TestMultiNameNames(t *testing.T) {
	f := NewMultiNameAPIFinalizer(nil, oldName, newName, oldName, newName)
	if f.FinalizerName() != oldName {
		t.Errorf("FinalizerName = %q, want the name it adds", f.FinalizerName())
	}
	if got := f.FinalizerNames(); !slices.Equal(got, []string{oldName, newName}) {
		t.Errorf("FinalizerNames = %v, want the added name first, no duplicates", got)
	}
	// A copy: a caller can't change what the finalizer accepts.
	f.FinalizerNames()[0] = "changed"
	if f.FinalizerNames()[0] != oldName {
		t.Error("FinalizerNames returned the finalizer's own slice")
	}
	// The name added is accepted even if the caller left it out.
	if got := NewMultiNameAPIFinalizer(nil, newName, oldName).FinalizerNames(); !slices.Equal(got, []string{newName, oldName}) {
		t.Errorf("FinalizerNames = %v, want the added name included", got)
	}
}
