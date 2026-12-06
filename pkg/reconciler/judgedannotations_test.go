package reconciler

import (
	"testing"

	"github.com/krateo-platformops/plumbing/conditions"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

// The digest vector the judged-annotations contract pins: a reader in another
// repository computes the same bytes.
func TestJudgedAnnotationsDigestPinnedVector(t *testing.T) {
	const want = "sha256:5407d171b458e79b79028d73f58f5892d81061bf3f1f4ebbc0370d9eb9386a8b"
	if got := conditions.JudgedAnnotationsDigest(map[string]string{"krateo.io/paused": "true"}); got != want {
		t.Fatalf("digest of {krateo.io/paused: true} = %q, want %q", got, want)
	}
}

func objWith(anns map[string]string) client.Object {
	return &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: "o", Annotations: anns}}
}

func TestJudgedAnnotationsChangedPredicate(t *testing.T) {
	p := JudgedAnnotationsChangedPredicate
	const judged = "krateo.io/paused"

	update := func(o, n map[string]string) bool {
		return p.Update(event.UpdateEvent{ObjectOld: objWith(o), ObjectNew: objWith(n)})
	}

	t.Run("Create, Delete and Generic pass", func(t *testing.T) {
		if !p.Create(event.CreateEvent{Object: objWith(nil)}) {
			t.Error("Create filtered")
		}
		if !p.Delete(event.DeleteEvent{Object: objWith(nil)}) {
			t.Error("Delete filtered")
		}
		if !p.Generic(event.GenericEvent{Object: objWith(nil)}) {
			t.Error("Generic filtered")
		}
	})
	t.Run("Update: a judged annotation added passes", func(t *testing.T) {
		if !update(nil, map[string]string{judged: "true"}) {
			t.Error("filtered")
		}
	})
	t.Run("Update: a judged annotation removed passes", func(t *testing.T) {
		if !update(map[string]string{judged: "true"}, nil) {
			t.Error("filtered")
		}
	})
	t.Run("Update: a judged annotation's value changed passes", func(t *testing.T) {
		if !update(map[string]string{judged: "true"}, map[string]string{judged: "false"}) {
			t.Error("filtered")
		}
	})
	t.Run("Update: present with an empty value differs from absent", func(t *testing.T) {
		if !update(nil, map[string]string{judged: ""}) {
			t.Error("filtered")
		}
	})
	t.Run("Update: an unlisted annotation changed is filtered", func(t *testing.T) {
		if update(map[string]string{"example.com/x": "1"}, map[string]string{"example.com/x": "2"}) {
			t.Error("passed")
		}
		if update(nil, map[string]string{"example.com/x": "1"}) {
			t.Error("passed an unlisted annotation added")
		}
	})
	t.Run("Update: a judged annotation unchanged beside an unlisted change is filtered", func(t *testing.T) {
		if update(map[string]string{judged: "true", "example.com/x": "1"}, map[string]string{judged: "true", "example.com/x": "2"}) {
			t.Error("passed")
		}
	})
	t.Run("Update: no annotations at all is filtered", func(t *testing.T) {
		if update(nil, map[string]string{}) {
			t.Error("passed")
		}
	})
	t.Run("Update: every key of the plumbing list passes, none by name here", func(t *testing.T) {
		list := conditions.JudgedAnnotations()
		if len(list) == 0 {
			t.Fatal("premise: plumbing's list is empty")
		}
		for _, a := range list {
			if !update(nil, map[string]string{a.Key: "v"}) {
				t.Errorf("an edit of %s was filtered", a.Key)
			}
		}
	})
	t.Run("ORed with a predicate that drops annotation-only updates, the edit still passes", func(t *testing.T) {
		or := predicate.Or(predicate.GenerationChangedPredicate{}, p)
		o, n := objWith(map[string]string{judged: "true"}), objWith(nil) // same generation
		if !or.Update(event.UpdateEvent{ObjectOld: o, ObjectNew: n}) {
			t.Error("filtered")
		}
		if (predicate.GenerationChangedPredicate{}).Update(event.UpdateEvent{ObjectOld: o, ObjectNew: n}) {
			t.Error("premise: GenerationChangedPredicate should drop an annotation-only update")
		}
	})
	t.Run("Update with a nil object passes", func(t *testing.T) {
		if !p.Update(event.UpdateEvent{}) {
			t.Error("filtered")
		}
	})
}
