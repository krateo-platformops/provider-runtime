package reconciler

import (
	"github.com/krateo-platformops/plumbing/kubeutil/errortext"

	"github.com/krateo-platformops/provider-runtime/pkg/resource/fake"
)

// entered is what the entrance makes of an error of the provider's code: its
// public text, built for a request the runtime does not know the object of.
func entered(err error) error {
	return errortext.Wrap(err, errortext.Object{}, "")
}

// ownReq is what the runtime makes of the error of its own request about the
// fake managed resource of the tests, read with an empty request.
func ownReq(err error, step string) error {
	gvk := fake.GVK(&fake.Managed{})
	return errortext.Wrap(err, errortext.Object{Group: gvk.Group, Kind: gvk.Kind}, step)
}

// enteredText is the public text of an error of the provider's code.
func enteredText(err error) string { return entered(err).Error() }

// ownWidgetText is the public text of the error of a request of the runtime's
// own about the widget demo/w of the tracing tests.
func ownWidgetText(err error, step string) string {
	return errortext.Wrap(err, errortext.Object{Group: widgetGVK.Group, Kind: widgetGVK.Kind, Namespace: "demo", Name: "w"}, step).Error()
}
