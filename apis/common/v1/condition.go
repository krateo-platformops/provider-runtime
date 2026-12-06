package v1

import (
	"sort"

	"github.com/krateo-platformops/plumbing/managementpolicy"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// A ConditionType represents a condition a resource could be in.
type ConditionType string

// Condition types.
const (
	// TypeReady resources are believed to be ready to handle work.
	TypeReady ConditionType = "Ready"

	// TypeSynced resources are believed to be in sync with the
	// Kubernetes resources that manage their lifecycle.
	TypeSynced ConditionType = "Synced"
)

// A ConditionReason represents the reason a resource is in a condition.
type ConditionReason string

// Reasons a resource is or is not ready.
const (
	ReasonAvailable   ConditionReason = "Available"
	ReasonUnavailable ConditionReason = "Unavailable"
	ReasonCreating    ConditionReason = "Creating"
	ReasonDeleting    ConditionReason = "Deleting"

	// ReasonNotObserved means the runtime could not observe the external
	// resource (Connect or Observe failed), so it cannot vouch for the Ready
	// the provider last reported. The error is on the Synced condition.
	// Readers match this value by equality; do not change it.
	ReasonNotObserved ConditionReason = "NotObserved"

	// ReasonCreateWithheldByPolicy (Ready=False) means the external resource
	// is absent and krateo.io/management-policy withholds create, so only a
	// human changes it (unstructured-runtime#110, D4). The reconciler sets it.
	ReasonCreateWithheldByPolicy ConditionReason = managementpolicy.ReasonCreateWithheld

	// ReasonUpdateWithheldByPolicy (Ready=True) means the external resource
	// exists and is healthy, but differs from the desired state, and
	// krateo.io/management-policy withholds update, so the drift is not
	// corrected (D4). The reconciler sets it in place of a healthy Ready
	// only; an unhealthy Ready keeps its reason.
	ReasonUpdateWithheldByPolicy ConditionReason = managementpolicy.ReasonUpdateWithheld
)

// Reasons a resource is or is not synced.
const (
	ReasonReconcileSuccess ConditionReason = "ReconcileSuccess"
	ReasonReconcileError   ConditionReason = "ReconcileError"
	ReasonReconcilePaused  ConditionReason = "ReconcilePaused"

	// ReasonReconcileDeferred means the runtime chose not to call the
	// provider this pass: an endpoint the object's calls belong to is
	// rate-limited, or the controller is saturated. Nothing about the external
	// resource was learned, so Ready is left as it was; the message says why
	// and, when the server named one, until when.
	//
	// The string is a consumer contract, shared with unstructured-runtime's
	// condition.ReasonReconcileDeferred: readers match it by equality, and two
	// runtimes deferring against one endpoint must report it in the same word.
	// Do not change it. See TestReasonReconcileDeferredIsAConsumerContract.
	ReasonReconcileDeferred ConditionReason = "ReconcileDeferred"

	// ReasonManagementPolicyInvalid (Synced=False) means
	// krateo.io/management-policy does not parse, so the reconciler acts on
	// nothing (D2). It replaces the pass's ReconcileSuccess or ReconcileError:
	// fixing the annotation is what changes the outcome.
	ReasonManagementPolicyInvalid ConditionReason = managementpolicy.ReasonInvalid

	// ReasonDeletionPolicyInvalid (Synced=False) means krateo.io/deletion-policy
	// is neither delete nor orphan, so the external resource will be kept. It
	// is reported on every pass while the value is set, not only on deletion.
	ReasonDeletionPolicyInvalid ConditionReason = managementpolicy.ReasonDeletionPolicyInvalid
)

// A Condition that may apply to a resource.
type Condition struct {
	// Type of this condition. At most one of each condition type may apply to
	// a resource at any point in time.
	Type ConditionType `json:"type"`

	// Status of this condition; is it currently True, False, or Unknown?
	Status metav1.ConditionStatus `json:"status"`

	// LastTransitionTime is the last time this condition transitioned from one
	// status to another.
	LastTransitionTime metav1.Time `json:"lastTransitionTime"`

	// A Reason for this condition's last transition from one status to another.
	Reason ConditionReason `json:"reason"`

	// A Message containing details about this condition's last transition from
	// one status to another, if any.
	// +optional
	Message string `json:"message,omitempty"`
}

// Equal returns true if the condition is identical to the supplied condition,
// ignoring the LastTransitionTime.
func (c Condition) Equal(other Condition) bool {
	return c.Type == other.Type &&
		c.Status == other.Status &&
		c.Reason == other.Reason &&
		c.Message == other.Message
}

// WithMessage returns a condition by adding the provided message to existing
// condition.
func (c Condition) WithMessage(msg string) Condition {
	c.Message = msg
	return c
}

// Conditions are implemented as a slice rather than a map to comply
// with Kubernetes API conventions. Ideally we'd comply by using a map that
// marshalled to a JSON array, but doing so confuses the CRD schema generator.
// https://github.com/kubernetes/community/blob/9bf8cd/contributors/devel/sig-architecture/api-conventions.md#lists-of-named-subobjects-preferred-over-maps

// Do not manipulate Conditions directly. Use the Set method.

// A ConditionedStatus reflects the observed status of a resource. Only
// one condition of each type may exist.
type ConditionedStatus struct {
	// Conditions of the resource.
	// +optional
	Conditions []Condition `json:"conditions,omitempty"`
}

// NewConditionedStatus returns a stat with the supplied conditions set.
func NewConditionedStatus(c ...Condition) *ConditionedStatus {
	s := &ConditionedStatus{}
	s.SetConditions(c...)
	return s
}

// GetCondition returns the condition for the given ConditionType if exists,
// otherwise returns nil
func (s *ConditionedStatus) GetCondition(ct ConditionType) Condition {
	for _, c := range s.Conditions {
		if c.Type == ct {
			return c
		}
	}

	return Condition{Type: ct, Status: metav1.ConditionUnknown}
}

// SetConditions sets the supplied conditions, replacing any existing conditions
// of the same type. This is a no-op if all supplied conditions are identical,
// ignoring the last transition time, to those already set.
func (s *ConditionedStatus) SetConditions(c ...Condition) {
	for _, new := range c {
		exists := false
		for i, existing := range s.Conditions {
			if existing.Type != new.Type {
				continue
			}

			if existing.Equal(new) {
				exists = true
				continue
			}

			s.Conditions[i] = new
			exists = true
		}
		if !exists {
			s.Conditions = append(s.Conditions, new)
		}
	}
}

// Equal returns true if the status is identical to the supplied status,
// ignoring the LastTransitionTimes and order of statuses.
func (s *ConditionedStatus) Equal(other *ConditionedStatus) bool {
	if s == nil || other == nil {
		return s == nil && other == nil
	}

	if len(other.Conditions) != len(s.Conditions) {
		return false
	}

	sc := make([]Condition, len(s.Conditions))
	copy(sc, s.Conditions)

	oc := make([]Condition, len(other.Conditions))
	copy(oc, other.Conditions)

	// We should not have more than one condition of each type.
	sort.Slice(sc, func(i, j int) bool { return sc[i].Type < sc[j].Type })
	sort.Slice(oc, func(i, j int) bool { return oc[i].Type < oc[j].Type })

	for i := range sc {
		if !sc[i].Equal(oc[i]) {
			return false
		}
	}

	return true
}

// Creating returns a condition that indicates the resource is currently
// being created.
func Creating() Condition {
	return Condition{
		Type:               TypeReady,
		Status:             metav1.ConditionFalse,
		LastTransitionTime: metav1.Now(),
		Reason:             ReasonCreating,
	}
}

// Deleting returns a condition that indicates the resource is currently
// being deleted.
func Deleting() Condition {
	return Condition{
		Type:               TypeReady,
		Status:             metav1.ConditionFalse,
		LastTransitionTime: metav1.Now(),
		Reason:             ReasonDeleting,
	}
}

// Available returns a condition that indicates the resource is
// currently observed to be available for use.
func Available() Condition {
	return Condition{
		Type:               TypeReady,
		Status:             metav1.ConditionTrue,
		LastTransitionTime: metav1.Now(),
		Reason:             ReasonAvailable,
	}
}

// Unavailable returns a condition that indicates the resource is not
// currently available for use. Unavailable should be set only when Crossplane
// expects the resource to be available but knows it is not, for example
// because its API reports it is unhealthy.
func Unavailable() Condition {
	return Condition{
		Type:               TypeReady,
		Status:             metav1.ConditionFalse,
		LastTransitionTime: metav1.Now(),
		Reason:             ReasonUnavailable,
	}
}

// messageNotObserved is the message of the NotObserved condition. It is
// deliberately constant: the error that prevented the observation is reported
// on the Synced condition, so a repeated failure with a different error text
// does not rewrite Ready or move its LastTransitionTime.
const messageNotObserved = "The external resource could not be observed; see the Synced condition for the error."

// NotObserved returns a condition that indicates the external resource could
// not be observed, so whether it is ready is unknown. The runtime sets it when
// Connect or Observe fails; providers do not set it themselves. A successful
// Observe replaces it with the Ready the provider reports.
func NotObserved() Condition {
	return Condition{
		Type:               TypeReady,
		Status:             metav1.ConditionUnknown,
		LastTransitionTime: metav1.Now(),
		Reason:             ReasonNotObserved,
		Message:            messageNotObserved,
	}
}

// ReconcileSuccess returns a condition indicating that the provider successfully
// completed the most recent reconciliation of the resource.
func ReconcileSuccess() Condition {
	return Condition{
		Type:               TypeSynced,
		Status:             metav1.ConditionTrue,
		LastTransitionTime: metav1.Now(),
		Reason:             ReasonReconcileSuccess,
	}
}

// ReconcileError returns a condition indicating that the provider encountered an
// error while reconciling the resource. This could mean that the provider was
// unable to update the resource to reflect its desired state, or that
// was unable to determine the current actual state of the resource.
func ReconcileError(err error) Condition {
	return Condition{
		Type:               TypeSynced,
		Status:             metav1.ConditionFalse,
		LastTransitionTime: metav1.Now(),
		Reason:             ReasonReconcileError,
		Message:            err.Error(),
	}
}

// ReconcileDeferred returns a Synced condition for a pass the runtime chose
// not to make, with msg saying why (for example "reconciliation deferred:
// api.github.com is rate-limited by the server; next attempt
// 2026-11-05T10:00:31Z"). Synced is False: nothing is converging the object
// right now. It does not touch Ready, and callers must not either.
func ReconcileDeferred(msg string) Condition {
	return Condition{
		Type:               TypeSynced,
		Status:             metav1.ConditionFalse,
		LastTransitionTime: metav1.Now(),
		Reason:             ReasonReconcileDeferred,
		Message:            msg,
	}
}

// CreateWithheldByPolicy returns a Ready=False condition for an absent
// external resource that the management policy doesn't let the reconciler
// create; msg names the policy.
func CreateWithheldByPolicy(msg string) Condition {
	return Condition{
		Type:               TypeReady,
		Status:             metav1.ConditionFalse,
		LastTransitionTime: metav1.Now(),
		Reason:             ReasonCreateWithheldByPolicy,
		Message:            msg,
	}
}

// UpdateWithheldByPolicy returns a Ready=True condition for a healthy
// external resource whose drift the management policy doesn't let the
// reconciler correct; msg names the policy.
func UpdateWithheldByPolicy(msg string) Condition {
	return Condition{
		Type:               TypeReady,
		Status:             metav1.ConditionTrue,
		LastTransitionTime: metav1.Now(),
		Reason:             ReasonUpdateWithheldByPolicy,
		Message:            msg,
	}
}

// ManagementPolicyInvalid returns a Synced=False condition for an object
// whose krateo.io/management-policy doesn't parse; msg says why.
func ManagementPolicyInvalid(msg string) Condition {
	return Condition{
		Type:               TypeSynced,
		Status:             metav1.ConditionFalse,
		LastTransitionTime: metav1.Now(),
		Reason:             ReasonManagementPolicyInvalid,
		Message:            msg,
	}
}

// DeletionPolicyInvalid returns a Synced=False condition for an object whose
// krateo.io/deletion-policy is neither delete nor orphan; msg says why.
func DeletionPolicyInvalid(msg string) Condition {
	return Condition{
		Type:               TypeSynced,
		Status:             metav1.ConditionFalse,
		LastTransitionTime: metav1.Now(),
		Reason:             ReasonDeletionPolicyInvalid,
		Message:            msg,
	}
}

// ReadyManagementPolicyInvalid returns a Ready=False condition for an object
// whose krateo.io/management-policy doesn't parse; msg says why. The reconciler
// writes it, beside the Synced report, only for a kind that implements
// resource.AnnotationsDigestObserver (since v1.31.0). It clears by editing the
// annotation, which doesn't bump metadata.generation: readers pair it with
// status.observedAnnotationsDigest.
func ReadyManagementPolicyInvalid(msg string) Condition {
	return Condition{
		Type:               TypeReady,
		Status:             metav1.ConditionFalse,
		LastTransitionTime: metav1.Now(),
		Reason:             ReasonManagementPolicyInvalid,
		Message:            msg,
	}
}

// ReadyDeletionPolicyInvalid returns a Ready=False condition for an object
// whose krateo.io/deletion-policy is neither delete nor orphan; msg says why.
// Written under the same rule as ReadyManagementPolicyInvalid (since v1.31.0).
func ReadyDeletionPolicyInvalid(msg string) Condition {
	return Condition{
		Type:               TypeReady,
		Status:             metav1.ConditionFalse,
		LastTransitionTime: metav1.Now(),
		Reason:             ReasonDeletionPolicyInvalid,
		Message:            msg,
	}
}

// ReadyPaused returns a Ready=Unknown condition for a paused object whose spec
// changed since its Ready was decided: the pause is that spec's verdict, and
// Ready can say nothing about it. The reconciler writes it only for a kind that
// implements resource.AnnotationsDigestObserver, and only when a spec change is
// pending (since v1.31.0); otherwise a paused pass keeps Ready as it was.
func ReadyPaused() Condition {
	return Condition{
		Type:               TypeReady,
		Status:             metav1.ConditionUnknown,
		LastTransitionTime: metav1.Now(),
		Reason:             ReasonReconcilePaused,
	}
}

// ReconcilePaused returns a condition that indicates reconciliation on
// the managed resource is paused via the pause annotation.
func ReconcilePaused() Condition {
	return Condition{
		Type:               TypeSynced,
		Status:             metav1.ConditionFalse,
		LastTransitionTime: metav1.Now(),
		Reason:             ReasonReconcilePaused,
	}
}
