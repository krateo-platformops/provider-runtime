package resource

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/krateo-platformops/plumbing/kubeutil/errortext"

	commonv1 "github.com/krateo-platformops/provider-runtime/apis/common/v1"
)

// The credential readers' errors have a public text: the object the request
// was about, and the server's answer by its code and reason. Nothing else of
// the server's message, and the error is still an API error underneath.
func TestTheReadersErrorsHaveAPublicText(t *testing.T) {
	const marker = "MARK-31c0d5aa"
	refused := &kerrors.StatusError{ErrStatus: metav1.Status{
		Status: metav1.StatusFailure, Code: 403, Reason: metav1.StatusReasonForbidden, Message: "refused " + marker,
	}}
	kube := interceptor.NewClient(clientfake.NewClientBuilder().Build(), interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return refused
		},
	})

	_, err := GetConfigMapValue(context.Background(), kube, &commonv1.ConfigMapKeySelector{Name: "settings", Namespace: "ns", Key: "k"})
	want := "cannot get the referenced configmap: get ConfigMap ns/settings failed: 403 Forbidden"
	if err == nil || err.Error() != want {
		t.Errorf("GetConfigMapValue error = %v, want %q", err, want)
	}
	if !kerrors.IsForbidden(err) || !IsAPIErrorWrapped(err) || !errors.Is(err, refused) {
		t.Errorf("the API error is not under %v", err)
	}

	_, err = GetSecret(context.Background(), kube, &commonv1.SecretKeySelector{Name: "creds", Namespace: "ns", Key: "k"})
	want = "cannot get the referenced secret: get Secret ns/creds failed: 403 Forbidden"
	if err == nil || err.Error() != want || strings.Contains(err.Error(), marker) {
		t.Errorf("GetSecret error = %v, want %q", err, want)
	}

	if _, err := GetConfigMapValue(context.Background(), kube, nil); err == nil || err.Error() != "no configmap referenced" {
		t.Errorf("no ConfigMap: %v", err)
	}
	if _, err := GetSecret(context.Background(), kube, nil); err == nil || err.Error() != "no credentials secret referenced" {
		t.Errorf("no Secret: %v", err)
	}
}

type missingRef struct{}

func (missingRef) Error() string          { return "a reference is missing" }
func (missingRef) MissingReference() bool { return true }

// IsAPIError and IsMissingReference look through wrappers, with errors.As:
// also through an error that the runtime made public.
func TestTheChecksLookThroughWrappers(t *testing.T) {
	api := kerrors.NewNotFound(schema.GroupResource{Resource: "widgets"}, "w")
	public := errortext.Wrap(api, errortext.Object{}, "")
	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"nil":                       {nil, false},
		"an API error":              {api, true},
		"wrapped by fmt":            {fmt.Errorf("outer: %w", api), true},
		"made public":               {public, true},
		"made public, then wrapped": {fmt.Errorf("outer: %w", public), true},
		"another error":             {errors.New("x"), false},
		"another one, made public":  {errortext.Wrap(errors.New("x"), errortext.Object{}, ""), false},
		"fixed words":               {errortext.New("fixed"), false},
	} {
		if got := IsAPIError(tc.err); got != tc.want {
			t.Errorf("IsAPIError(%s) = %v, want %v", name, got, tc.want)
		}
		if got := IsAPIErrorWrapped(tc.err); got != tc.want {
			t.Errorf("IsAPIErrorWrapped(%s) = %v, want %v", name, got, tc.want)
		}
	}
	if !IsMissingReference(missingRef{}) || !IsMissingReference(fmt.Errorf("outer: %w", missingRef{})) ||
		!IsMissingReference(errortext.Wrap(missingRef{}, errortext.Object{}, "")) {
		t.Error("IsMissingReference is false for an error that is one, wrapped or made public")
	}
	if IsMissingReference(nil) || IsMissingReference(errors.New("x")) {
		t.Error("IsMissingReference is true for an error that is not one")
	}
}
