package resource_test

import (
	"errors"
	"fmt"

	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/krateo-platformops/plumbing/kubeutil/errortext"
)

var errNotOurs = errortext.New("the object belongs to somebody else")

func forbidden() error {
	return kerrors.NewForbidden(schema.GroupResource{Resource: "widgets"}, "a", errors.New("no"))
}

// Words of your own that name objects (docs/usage.md, "Naming objects").
func Example_namingObjects() {
	err := forbidden()
	widget := errortext.Object{Group: "example.org", Kind: "Widget", Namespace: "default", Name: "a"}

	fmt.Println(errortext.Newf("waiting for {}", errortext.Of(widget)))
	fmt.Println(errortext.Withf(err, "reading {} on the target", errortext.Of(widget)))
	fmt.Println(errNotOurs.Withf(nil, "adopting {}", errortext.Of(types.NamespacedName{Namespace: "default", Name: "a"})))

	owned := errNotOurs.Withf(err, "reading {}", errortext.Of(widget))
	fmt.Println(owned)
	fmt.Println(errors.Is(owned, errNotOurs), errors.Is(owned, err))

	// A missing or empty argument is "?".
	fmt.Println(errortext.Newf("{} of {}", errortext.Of(types.NamespacedName{})))

	// A number is an argument too.
	fmt.Println(errortext.Withf(err, "reading page {} of the list", errortext.Of(3)))

	// Output:
	// waiting for Widget default/a
	// reading Widget default/a on the target: 403 Forbidden, widgets
	// the object belongs to somebody else: adopting default/a
	// the object belongs to somebody else: reading Widget default/a: 403 Forbidden, widgets
	// true true
	// ? of ?
	// reading page 3 of the list: 403 Forbidden, widgets
}

// The object and the step go inside, your words outside.
func Example_objectAndStep() {
	err := forbidden()
	widget := errortext.Object{Kind: "Widget", Namespace: "default", Name: "a"}

	fmt.Println(errortext.With(errortext.Wrap(err, widget, "get"), "cannot read the widget"))
	// An error that has a public text keeps it: Wrap adds nothing here.
	fmt.Println(errortext.Wrap(errortext.With(err, "cannot read the widget"), widget, "get"))
	fmt.Println(errortext.Wrap(err, widget, "list things!"))
	fmt.Println(errortext.Wrap(err, widget, ""))

	// Output:
	// cannot read the widget: get Widget default/a failed: 403 Forbidden
	// cannot read the widget: 403 Forbidden, widgets
	// list?things? Widget default/a failed: 403 Forbidden
	// Widget default/a failed: 403 Forbidden
}

type hiddenCause struct{ cause error }

func (hiddenCause) Error() string { return "no quota" }

// A type without Unwrap: nothing below it is read.
func Example_withoutUnwrap() {
	cause := forbidden()
	err := errortext.With(hiddenCause{cause}, "cannot reach the vendor API")

	fmt.Println(err)
	fmt.Println(errors.Is(err, cause))

	// Output:
	// cannot reach the vendor API: resource_test.hiddenCause (its text is not shown here)
	// false
}

var errListPage = errortext.New("cannot list the widgets")

type pageError struct {
	page  int
	cause error // for the provider's own code; Unwrap does not return it
}

func (e *pageError) Error() string { return errListPage.Error() }
func (e *pageError) Unwrap() error { return errListPage }

// An error type of your own, with a public text (docs/usage.md).
func Example_ownErrorType() {
	cause := kerrors.NewNotFound(schema.GroupResource{Resource: "widgets"}, "a")
	// What the runtime does with an error of the provider's.
	err := errortext.Wrap(&pageError{page: 3, cause: cause}, errortext.Object{}, "")

	fmt.Println(err)
	var own *pageError
	found := errors.As(err, &own)
	fmt.Println(found, own.page)
	fmt.Println(errors.Is(err, errListPage), errors.Is(err, cause))

	// The cause is a 404, and the error does not say so. The control: the same
	// check on the cause, wrapped the same way, is true.
	fmt.Println(kerrors.IsNotFound(err))
	fmt.Println(kerrors.IsNotFound(errortext.Wrap(cause, errortext.Object{}, "")))

	// Output:
	// cannot list the widgets
	// true 3
	// true false
	// false
	// true
}
