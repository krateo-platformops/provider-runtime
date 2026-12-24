package liveconflict

import (
	"errors"
	"fmt"
	"testing"

	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// The error is the API conflict for everything that asks, and carries the
// object that was read for whoever knows to ask.
func TestTheErrorIsAConflictThatCarriesTheRead(t *testing.T) {
	gvk := schema.GroupVersionKind{Group: "g", Version: "v1", Kind: "K"}
	live := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"resourceVersion": "7"}}}
	cause := errors.New("the object has been modified")
	err := error(New(gvk, "n", live, cause))
	wrapped := fmt.Errorf("outer: %w", err)

	plain := kerrors.NewConflict(schema.GroupResource{Group: "g", Resource: "K"}, "n", cause)
	if err.Error() != plain.Error() {
		t.Errorf("text %q, want the conflict's %q", err.Error(), plain.Error())
	}
	if !kerrors.IsConflict(err) || !kerrors.IsConflict(wrapped) {
		t.Error("IsConflict is false")
	}
	var se *kerrors.StatusError
	if !errors.As(wrapped, &se) || se.Status().Reason != plain.Status().Reason {
		t.Errorf("errors.As to *StatusError: %v", se)
	}
	var st kerrors.APIStatus
	if !errors.As(wrapped, &st) {
		t.Error("not an APIStatus")
	}
	var lc *Error
	if !errors.As(wrapped, &lc) || lc.Live != live {
		t.Errorf("the read object is not carried: %v", lc)
	}
}
