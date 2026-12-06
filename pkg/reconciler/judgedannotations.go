package reconciler

import (
	"github.com/krateo-platformops/plumbing/conditions"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

// JudgedAnnotationsChangedPredicate passes an Update event when any annotation
// in plumbing's conditions.JudgedAnnotations (a closed list: the annotations a
// Ready verdict depends on) differs between the old and the new object: added,
// removed, or its value changed. It filters every other Update. Create, Delete
// and Generic events pass.
//
// An annotation edit doesn't bump metadata.generation, so a kind whose For
// predicate drops annotation-only updates (GenerationChangedPredicate, say)
// never re-judges after one, and a kind that implements
// resource.AnnotationsDigestObserver never re-stamps
// status.observedAnnotationsDigest: its readers wait on the stale stamp until
// they time out. OR this predicate into the kind's own, so that it only adds
// events, never removes any:
//
//	ctrl.NewControllerManagedBy(mgr).
//		For(&v1.Widget{}, builder.WithPredicates(
//			predicate.Or(predicate.GenerationChangedPredicate{}, reconciler.JudgedAnnotationsChangedPredicate)))
//
// Since v1.31.0.
var JudgedAnnotationsChangedPredicate predicate.Predicate = judgedAnnotationsChanged{}

// judgedAnnotationsChanged embeds predicate.Funcs for the three events that
// always pass.
type judgedAnnotationsChanged struct{ predicate.Funcs }

// Update passes when a judged annotation differs.
func (judgedAnnotationsChanged) Update(e event.UpdateEvent) bool {
	if e.ObjectOld == nil || e.ObjectNew == nil {
		// Can't compare: let it through rather than hide an edit.
		return true
	}
	oldAnns, newAnns := e.ObjectOld.GetAnnotations(), e.ObjectNew.GetAnnotations()
	for _, j := range conditions.JudgedAnnotations() {
		o, oOK := oldAnns[j.Key]
		n, nOK := newAnns[j.Key]
		if oOK != nOK || o != n {
			return true
		}
	}
	return false
}
