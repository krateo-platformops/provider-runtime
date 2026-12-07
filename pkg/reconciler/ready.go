package reconciler

import (
	prv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
	"github.com/krateo-platformops/provider-runtime/pkg/errors"
	"github.com/krateo-platformops/provider-runtime/pkg/meta"
	"github.com/krateo-platformops/provider-runtime/pkg/resource"
)

// readyAssessedError marks an error returned by an ExternalClient that set the
// Ready condition itself before returning it. See ReadyAssessed.
type readyAssessedError struct {
	err error
}

func (e *readyAssessedError) Error() string { return e.err.Error() }

func (e *readyAssessedError) Unwrap() error { return e.err }

// ReadyAssessed marks err, returned by Connect or Observe, as one that does not
// concern readiness: the provider set the Ready condition itself during this
// call, and the error is about something else (for example a write that
// failed after the external resource was read). The runtime then leaves Ready
// as the provider set it, instead of setting it to NotObserved. Synced still
// reports err as a ReconcileError. See the Ready contract on
// ExternalClient.Observe.
//
// On an Observe error, the pass is also judged (v1.34.0): for a kind that
// records observedGeneration or the annotations digest, the runtime reads
// ResourceUpToDate and GenerationNotObserved from the observation returned with
// the error (its other fields are ignored), stamps the digest, and records the
// generation under the usual rule; an empty observation records it only when
// Ready is not True. No Create, Update or Delete runs. A Connect error returns
// no observation and stays unjudged.
//
// Wrapping without setting Ready on that call now also records the generation
// and stamps the digest beside a Ready that may be stale: one more reason to wrap
// only when Ready was set. On a deleting path an empty observation records the
// generation too (Ready isn't True); a kind that promises not to advance its
// generation while deleting must set GenerationNotObserved on it.
//
// Wrap only when the provider really set Ready on this call. An error that
// means "I could not tell" must not be wrapped: there Ready=NotObserved is the
// truthful answer.
//
// The message of the returned error is err's, and errors.Is, errors.As and
// errors.Unwrap see through it to err. ReadyAssessed(nil) returns nil, so
//
//	return obs, reconciler.ReadyAssessed(err)
//
// is safe whether or not err is nil.
func ReadyAssessed(err error) error {
	if err == nil {
		return nil
	}
	return &readyAssessedError{err: err}
}

// IsReadyAssessed reports whether err, or any error it wraps, was marked with
// ReadyAssessed. It is false for a nil error.
func IsReadyAssessed(err error) bool {
	var target *readyAssessedError
	return errors.As(err, &target)
}

// markNotObserved sets Ready after Connect or Observe failed with err:
//   - the provider assessed Ready itself (ReadyAssessed): Ready is left as the
//     provider set it;
//   - the resource is being deleted (it has a deletion timestamp, or Ready
//     already reads Deleting): Ready is Deleting, which is true whatever the
//     external system answers, so the runtime writes it rather than relying on
//     every provider to set it before an error on its deletion path (v1.8.2);
//   - otherwise: Ready is NotObserved.
func markNotObserved(mg resource.Managed, err error) {
	if IsReadyAssessed(err) {
		return
	}
	if meta.WasDeleted(mg) || mg.GetCondition(prv1.TypeReady).Reason == prv1.ReasonDeleting {
		mg.SetConditions(prv1.Deleting())
		return
	}
	mg.SetConditions(prv1.NotObserved())
}

// retractStaleRuntimeReady resets Ready to the NotObserved marker when its
// reason is one the runtime wrote itself for a cause that is gone: it runs on a
// pass that is not paused and whose management and deletion policies both
// parse (the caller has passed the pause check), and the reasons are
// ReconcilePaused, ManagementPolicyInvalid and DeletionPolicyInvalid. Ready
// changes without a verdict, so the digest is cleared by writeStatus unless
// Observe sets Ready. The caller runs it after the governor's pristine copy is
// taken and after every write that can replace the object (see reconcile), so a
// deferral still writes the reset and nothing drops it. It must run after the
// pristine block; see the invariant there.
func retractStaleRuntimeReady(managed resource.Managed) {
	switch managed.GetCondition(prv1.TypeReady).Reason {
	case prv1.ReasonReconcilePaused, prv1.ReasonManagementPolicyInvalid, prv1.ReasonDeletionPolicyInvalid:
	default:
		return
	}
	if d := meta.ManagementDecision(managed); d.Policy.Invalid != "" || d.DeletionInvalid != "" {
		return
	}
	managed.SetConditions(prv1.NotObserved())
}

// readyNotSetAfterObserve reports whether a successful Observe left Ready at
// the NotObserved marker an earlier failure set, which breaks the Ready
// contract.
func readyNotSetAfterObserve(mg resource.Managed) bool {
	return mg.GetCondition(prv1.TypeReady).Reason == prv1.ReasonNotObserved
}
