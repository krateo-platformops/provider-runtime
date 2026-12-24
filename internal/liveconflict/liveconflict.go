// Package liveconflict is the conflict that UpdateKeepingUnknownFields and
// UpdateStatusKeepingUnknownFields return when the object they have just read
// is not the one the caller holds: the same API conflict the server gives, with
// the object that was read, so that whoever explains the conflict does not read
// it a second time.
package liveconflict

import (
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Error is a conflict API status that carries the stored object read when the
// conflict was found. Its text, its status and its reason are the conflict's.
type Error struct {
	*kerrors.StatusError
	// Live is the stored object that was read.
	Live *unstructured.Unstructured
}

// Unwrap gives the conflict the error is.
func (e *Error) Unwrap() error { return e.StatusError }

// New is a conflict on the resource of kind gvk named name, with the stored
// object that was read and the reason the caller's object is not it.
func New(gvk schema.GroupVersionKind, name string, live *unstructured.Unstructured, cause error) *Error {
	se := kerrors.NewConflict(schema.GroupResource{Group: gvk.Group, Resource: gvk.Kind}, name, cause)
	return &Error{StatusError: se, Live: live}
}
