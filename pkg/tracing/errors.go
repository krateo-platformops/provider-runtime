package tracing

import (
	"reflect"
	"unicode/utf8"

	"github.com/krateo-platformops/plumbing/kubeutil/errortext"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// MaxErrorText bounds the status description and the exception.message
// attribute. The SDK bounds neither: SetStatus keeps the whole description, and
// event attributes are cut by count, not length. Error text often embeds an
// HTTP body (docs/design-tracing.md §7).
const MaxErrorText = 4096

// RecordError records err on span as an exception event and sets the span's
// status to Error, both with the error text cut to MaxErrorText bytes on a rune
// boundary. A nil err records nothing.
func RecordError(span trace.Span, err error) {
	if err == nil {
		return
	}
	msg := Truncate(err.Error())
	span.AddEvent("exception", trace.WithAttributes(
		attribute.String("exception.type", errorType(err)),
		attribute.String("exception.message", msg),
	))
	span.SetStatus(codes.Error, msg)
}

// Truncate cuts s to at most MaxErrorText bytes, without splitting a rune.
func Truncate(s string) string {
	if len(s) <= MaxErrorText {
		return s
	}
	cut := MaxErrorText
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// errorType names err's type the way the SDK's RecordError does. An error that
// is one of errortext's, which the runtime made from the provider's error at the
// entrance, gives the type of the original error: exception.type is what it was
// before the texts were made public. Only the top of err is looked through, as
// the SDK looks only at the top.
func errorType(err error) string {
	for i := 0; i < 8; i++ {
		e, ok := err.(*errortext.Error) //nolint:errorlint // only the error itself, as the SDK
		if !ok {
			break
		}
		orig := e.Unwrap()
		if orig == nil {
			break
		}
		err = orig
	}
	t := reflect.TypeOf(err)
	if t.PkgPath() == "" && t.Name() == "" {
		return t.String()
	}
	return t.PkgPath() + "." + t.Name()
}
