package credentialuse

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// An error of the API server shows its code and reason in every text this
// package writes, and none of the server's words, including the errors a
// batch of writes joins and what an event or a log line quotes of them.
func TestTheTextsOfErrorsAreThePublicText(t *testing.T) {
	const marker = "MARK-5b9e02d7"
	refused := &apierrors.StatusError{ErrStatus: metav1.Status{
		Status: metav1.StatusFailure, Code: 403, Reason: metav1.StatusReasonForbidden,
		Message: "refused " + marker,
	}}
	wrapped := fmt.Errorf("credential-use: reading %s: %w", marker, refused)

	for name, got := range map[string]string{
		"publicText":          publicText(wrapped),
		"errorSample":         errorSample(batchErrors{wrapped, refused}),
		"the batch's Error()": batchErrors{wrapped, refused}.Error(),
	} {
		if strings.Contains(got, marker) {
			t.Errorf("%s shows the server's words: %q", name, got)
		}
		if !strings.Contains(got, "403 Forbidden") {
			t.Errorf("%s = %q, want the code and reason", name, got)
		}
	}
	// shortError was a class already, and stays one.
	if got := shortError(wrapped); got != "forbidden" {
		t.Errorf("shortError = %q, want forbidden", got)
	}
	if got := publicText(errors.New(marker)); strings.Contains(got, marker) {
		t.Errorf("publicText of an error of another kind shows it: %q", got)
	}
}

// The library's own sentinels are fixed words: their public text is their
// text, wherever words of a wrapper are around them, and errors.Is finds them.
func TestTheSentinelsAreFixedWords(t *testing.T) {
	for name, s := range map[string]error{
		"ErrHolderConflict":     ErrHolderConflict,
		"ErrNotHeld":            ErrNotHeld,
		"ErrNoEpoch":            ErrNoEpoch,
		"ErrNothingToClean":     ErrNothingToClean,
		"ErrReleaseRejected":    ErrReleaseRejected,
		"ErrHolderCRDExists":    ErrHolderCRDExists,
		"ErrChainsNotSupported": ErrChainsNotSupported,
		"errChainTooDeep":       errChainTooDeep,
		"errNextNeedsContent":   errNextNeedsContent,
		"errNoAnswer":           errNoAnswer,
		"errKindGone":           errKindGone,
		"errIndexFull":          errIndexFull,
		"errNamespaceSync":      errNamespaceSync,
	} {
		wrapped := fmt.Errorf("around a value 8c1d: %w", s)
		if !errors.Is(wrapped, s) {
			t.Errorf("%s: errors.Is is false through a wrapper", name)
		}
		if got := publicText(wrapped); got != s.Error() || strings.Contains(got, "8c1d") {
			t.Errorf("%s: public text %q, want %q", name, got, s.Error())
		}
	}
}
