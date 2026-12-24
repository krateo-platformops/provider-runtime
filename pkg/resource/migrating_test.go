package resource

import (
	"context"
	"fmt"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// The v1.28.0 finalizer of docs/design-qualified-finalizer.md: it adds the
// new name, swaps the old one for it on a live object, and removes both.

const otherName = "other.example.com/f"

func migrating(c client.Client) *MultiNameAPIFinalizer {
	return NewMigratingAPIFinalizer(c, newName, oldName)
}

// Test 5: the swap is one Update that puts the new name where the old one
// was, keeps every other finalizer in order, and leaves an object that has
// the new name alone. Nothing but a swap or an add ever writes.
func TestMigratingAddFinalizer(t *testing.T) {
	cases := map[string]struct {
		have, want []string
		writes     int
	}{
		"none":                      {nil, []string{newName}, 1},
		"old":                       {[]string{oldName}, []string{newName}, 1},
		"old, other":                {[]string{oldName, otherName}, []string{newName, otherName}, 1},
		"other, old":                {[]string{otherName, oldName}, []string{otherName, newName}, 1},
		"other, old, other":         {[]string{otherName, oldName, "z.example.com/f"}, []string{otherName, newName, "z.example.com/f"}, 1},
		"both":                      {[]string{oldName, newName}, []string{newName}, 1},
		"new, other, old":           {[]string{newName, otherName, oldName}, []string{newName, otherName}, 1},
		"new":                       {[]string{newName}, []string{newName}, 0},
		"other, new":                {[]string{otherName, newName}, []string{otherName, newName}, 0},
		"other only":                {[]string{otherName}, []string{otherName, newName}, 1},
		"old twice":                 {[]string{oldName, otherName, oldName}, []string{newName, otherName}, 1},
		"old, other, new, old":      {[]string{oldName, otherName, newName, oldName}, []string{otherName, newName}, 1},
		"the swap keeps the order":  {[]string{"a.example.com/f", oldName, "b.example.com/f"}, []string{"a.example.com/f", newName, "b.example.com/f"}, 1},
		"a second old name's place": {[]string{oldName, otherName, newName}, []string{otherName, newName}, 1},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			w := newFinalizerWorld(t, tc.have...)
			if err := migrating(w.c).AddFinalizer(context.Background(), w.get()); err != nil {
				t.Fatal(err)
			}
			if got := w.get().Finalizers; !slices.Equal(got, tc.want) {
				t.Errorf("finalizers = %v, want %v", got, tc.want)
			}
			if w.updates != tc.writes {
				t.Errorf("%d writes, want %d", w.updates, tc.writes)
			}
			// Idempotent: a second pass writes nothing more.
			before := w.updates
			if err := migrating(w.c).AddFinalizer(context.Background(), w.get()); err != nil {
				t.Fatal(err)
			}
			if w.updates != before {
				t.Error("a second AddFinalizer wrote")
			}
		})
	}
}

// The swap happens in the middle of a pass, so it must leave the object the
// pass holds as it was, but for the finalizers and the resourceVersion: an
// Update overwrites its argument with the stored object, which would drop
// what the pass set in memory and hasn't written (the conditions Observe sets).
// The fake server here answers an Update by overwriting the argument's Data,
// as a real one overwrites the status of what it was sent.
func TestMigratingSwapKeepsTheObjectThePassHolds(t *testing.T) {
	w := newFinalizerWorld(t, oldName)
	raw := clientfake.NewClientBuilder().WithObjects(w.get()).Build()
	w.c = raw
	c := interceptor.NewClient(raw, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			err := c.Update(ctx, obj, opts...)
			// The write may reach a client wrapper as the typed object or, from
			// UpdateKeepingUnknownFields, as an unstructured one.
			switch o := obj.(type) {
			case *corev1.ConfigMap:
				o.Data = map[string]string{"from": "the server"}
			case *unstructured.Unstructured:
				_ = unstructured.SetNestedField(o.Object, map[string]any{"from": "the server"}, "data")
			}
			return err
		},
	})
	cm := w.get()
	before := cm.ResourceVersion
	cm.Data = map[string]string{"from": "the pass"}
	if err := migrating(c).AddFinalizer(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
	if cm.Data["from"] != "the pass" {
		t.Errorf("the pass's object was overwritten with the server's answer: %v", cm.Data)
	}
	if cm.ResourceVersion == before || cm.ResourceVersion != w.get().ResourceVersion {
		t.Errorf("resourceVersion = %q, want the stored one %q (it was %q)", cm.ResourceVersion, w.get().ResourceVersion, before)
	}
	if !slices.Equal(cm.Finalizers, []string{newName}) {
		t.Errorf("finalizers = %v, want %v", cm.Finalizers, []string{newName})
	}
	// A later write of the same object goes through: no conflict.
	cm.Labels = map[string]string{"l": "1"}
	if err := w.c.Update(context.Background(), cm); err != nil {
		t.Errorf("a write after the swap: %v", err)
	}
}

// Test 5, the other half: an object that is being deleted is never written
// by AddFinalizer, whatever it carries. The API server refuses a finalizer
// added to it (ValidateNoNewFinalizers), and removal is the only thing a
// deletion pass does.
func TestMigratingNeverTouchesADeletingObject(t *testing.T) {
	for name, have := range map[string][]string{
		"old":        {oldName},
		"old, other": {oldName, otherName},
		"both":       {oldName, newName},
		"new":        {newName},
		"other only": {otherName},
	} {
		t.Run(name, func(t *testing.T) {
			w := newFinalizerWorld(t, have...)
			cm := w.get()
			now := metav1.Now()
			cm.DeletionTimestamp = &now
			if err := migrating(w.c).AddFinalizer(context.Background(), cm); err != nil {
				t.Fatal(err)
			}
			if w.updates != 0 {
				t.Errorf("%d writes on a deleting object", w.updates)
			}
			if !slices.Equal(cm.Finalizers, have) {
				t.Errorf("the object was changed in memory: %v, was %v", cm.Finalizers, have)
			}
		})
	}
}

// Test 2 and 3 for the v1.28.0 finalizer: removal strips both names, as
// v1.27.0's does, and writes nothing when there is none.
func TestMigratingRemoveFinalizer(t *testing.T) {
	for name, have := range finalizerStates {
		t.Run(name, func(t *testing.T) {
			w := newFinalizerWorld(t, have...)
			if err := migrating(w.c).RemoveFinalizer(context.Background(), w.get()); err != nil {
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
		})
	}
}

func TestMigratingNames(t *testing.T) {
	f := migrating(nil)
	if f.FinalizerName() != newName {
		t.Errorf("FinalizerName = %q, want the name it adds", f.FinalizerName())
	}
	if got := f.FinalizerNames(); !slices.Equal(got, []string{newName, oldName}) {
		t.Errorf("FinalizerNames = %v, want the added name first", got)
	}
	// Legacy names that repeat, or repeat the added name, are one each.
	g := NewMigratingAPIFinalizer(nil, newName, oldName, oldName, newName)
	if !slices.Equal(g.legacy, []string{oldName}) || !slices.Equal(g.FinalizerNames(), []string{newName, oldName}) {
		t.Errorf("legacy %v, names %v", g.legacy, g.FinalizerNames())
	}
}

// Test 6: the mixed fleet. Two pods of different releases serve one object, in
// every order of their passes. v1.27.0 recognises both names and adds the old
// one; v1.28.0 swaps. Whatever the interleaving, from an object that starts
// with the old name, the new one, both, or neither:
//   - the object never ends a pass with neither name (it can't be orphaned of
//     its finalizer by a swap, and so can't be deleted past an external
//     resource);
//   - the writes are bounded: the swap is at most one, and the v1.27.0 pod
//     writes only to an object with neither;
//   - when a v1.28.0 pass has run, the object carries the new name and not the
//     old one, and no v1.27.0 pass changes that;
//   - removal by either release then strips every runtime name.
func TestMixedFleetV127AndV128(t *testing.T) {
	type pod struct {
		name string
		f    func(client.Client) *MultiNameAPIFinalizer
	}
	pods := []pod{
		{"v1.27", func(c client.Client) *MultiNameAPIFinalizer {
			return NewMultiNameAPIFinalizer(c, oldName, oldName, newName)
		}},
		{"v1.28", migrating},
	}
	const passes = 6
	for sname, have := range finalizerStates {
		for mask := 0; mask < 1<<passes; mask++ {
			var seq []string
			for i := range passes {
				seq = append(seq, pods[(mask>>i)&1].name)
			}
			t.Run(fmt.Sprintf("%s/%v", sname, seq), func(t *testing.T) {
				w := newFinalizerWorld(t, have...)
				had := slices.Contains(have, oldName) || slices.Contains(have, newName)
				swapped := false
				for i := range passes {
					p := pods[(mask>>i)&1]
					if err := p.f(w.c).AddFinalizer(context.Background(), w.get()); err != nil {
						t.Fatal(err)
					}
					got := w.get().Finalizers
					if !slices.Contains(got, oldName) && !slices.Contains(got, newName) {
						t.Fatalf("after pass %d (%s) the object has neither name: %v", i, p.name, got)
					}
					swapped = swapped || p.name == "v1.28"
					if swapped && (slices.Contains(got, oldName) || !slices.Contains(got, newName)) {
						t.Fatalf("after pass %d (%s), a v1.28 pass having run, finalizers = %v", i, p.name, got)
					}
				}
				// One write for the swap or the first add, and at most one more for
				// the v1.27 pod adding the old name to an object that had neither
				// before the v1.28 pod's first pass.
				bound := 1
				if !had {
					bound = 2
				}
				if w.updates > bound {
					t.Errorf("%d writes over %d passes, want at most %d", w.updates, passes, bound)
				}
				for _, p := range pods {
					ww := newFinalizerWorld(t, w.get().Finalizers...)
					if err := p.f(ww.c).RemoveFinalizer(context.Background(), ww.get()); err != nil {
						t.Fatal(err)
					}
					if got := ww.get().Finalizers; slices.Contains(got, oldName) || slices.Contains(got, newName) {
						t.Errorf("%s's removal left %v", p.name, got)
					}
				}
			})
		}
	}
}

// The one hole of the design (§4, Option B (a)): a v1.25.0 pod, which adds
// the old name to an object that doesn't carry it, beside a v1.28.0 pod, which
// removes it. They write against each other, one write per pass, for as long
// as both run. The test pins that the loop is the whole effect (nothing is
// orphaned) so that the release note's "don't skip v1.27.0" has its evidence.
func TestMixedFleetWithV125Loops(t *testing.T) {
	w := newFinalizerWorld(t, oldName)
	v125 := NewAPIFinalizer(w.c, oldName)
	const rounds = 5
	for range rounds {
		if err := migrating(w.c).AddFinalizer(context.Background(), w.get()); err != nil {
			t.Fatal(err)
		}
		if got := w.get().Finalizers; !slices.Equal(got, []string{newName}) {
			t.Fatalf("after the v1.28 pass: %v", got)
		}
		if err := v125.AddFinalizer(context.Background(), w.get()); err != nil {
			t.Fatal(err)
		}
		if got := w.get().Finalizers; !slices.Equal(got, []string{newName, oldName}) {
			t.Fatalf("after the v1.25 pass: %v", got)
		}
	}
	if w.updates != 2*rounds {
		t.Errorf("%d writes over %d rounds, want %d: one per pass", w.updates, rounds, 2*rounds)
	}
}
