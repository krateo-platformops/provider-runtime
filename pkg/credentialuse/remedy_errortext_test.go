package credentialuse

import (
	"errors"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// An error that tells a person what to do keeps those words in its public text,
// beside the code and reason of the server's answer, and none of the server's
// own words: the grant to add, the object to check, the process to restart.
func TestTheRemedyOfAnErrorSurvivesItsPublicText(t *testing.T) {
	const marker = "MARK-91c3d2e8"
	denied := apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "cu-index", errors.New(marker))
	missing := apierrors.NewNotFound(schema.GroupResource{Resource: "widgets"}, "w")

	policy := &index{namespace: "idx", name: "cu-x", onPolicyConfig: func(error) {}}
	params := apierrors.NewInvalid(schema.GroupKind{Kind: "ConfigMap"}, "cu-x", nil)
	params.ErrStatus.Message = "ValidatingAdmissionPolicy '" + policyName + "' with binding 'b' denied request: failed to configure binding: no params found " + marker
	if !policyParamsMissing(params) {
		t.Fatal("the control's error isn't one the index recognises")
	}

	for name, c := range map[string]struct {
		err  error
		want []string
	}{
		"the index's policy has no parameters": {policy.writeErr("creating", params), []string{"cu-policy-params", "creating the index"}},
		"the index's own write":                {policy.writeErr("adding to", denied), []string{"adding to the index", "403 Forbidden"}},
		"a kind the CRD check can't read":      {unread(missing, "whether its CRD is gone", "get on the CRD widgets.x", denied), []string{"grant get on the CRD widgets.x", "403 Forbidden", "404 NotFound"}},
		"an informer the server forbids":       {forbiddenAt("the protected informer of Secret", denied), []string{"grant list and watch", "403 Forbidden"}},
		"a check of an access review":          {instruct("credential-use: cannot run the Secret informer: grant list and watch on secrets", denied), []string{"grant list and watch on secrets", "403 Forbidden"}},
	} {
		got := c.err.Error()
		for _, w := range c.want {
			if !strings.Contains(got, w) {
				t.Errorf("%s: %q doesn't say %q", name, got, w)
			}
		}
		if strings.Contains(got, marker) {
			t.Errorf("%s: %q has the server's own words", name, got)
		}
	}
	if err := forbiddenAt("the informer", denied); !errors.Is(err, errForbidden) || !errors.Is(err, denied) {
		t.Errorf("forbiddenAt lost what errors.Is finds: %v", err)
	}
	if err := unread(missing, "x", "y", denied); !errors.Is(err, missing) || !errors.Is(err, denied) {
		t.Errorf("unread lost what errors.Is finds: %v", err)
	}
}
