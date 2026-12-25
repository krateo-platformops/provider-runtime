package tracing

import (
	"context"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/codes"

	"github.com/krateo-platformops/plumbing/kubeutil/errortext"
)

// Truncate never exceeds MaxErrorText and never splits a rune.
func TestTruncate(t *testing.T) {
	short := "fine"
	if Truncate(short) != short {
		t.Errorf("Truncate(%q) changed it", short)
	}
	ascii := strings.Repeat("a", MaxErrorText+10)
	if got := Truncate(ascii); len(got) != MaxErrorText {
		t.Errorf("len = %d, want %d", len(got), MaxErrorText)
	}
	// "é" is two bytes: MaxErrorText-1 ASCII bytes then "é" puts a rune across
	// the boundary.
	across := strings.Repeat("a", MaxErrorText-1) + "é" + "tail"
	got := Truncate(across)
	if len(got) > MaxErrorText || !utf8.ValidString(got) {
		t.Errorf("Truncate across a rune: len %d, valid %v", len(got), utf8.ValidString(got))
	}
	if got != strings.Repeat("a", MaxErrorText-1) {
		t.Error("Truncate should cut before the split rune")
	}
}

type typedError struct{ msg string }

func (e *typedError) Error() string { return e.msg }

// RecordError adds the exception event and sets Error, both cut to
// MaxErrorText, with the error's type as the SDK names it.
func TestRecordError(t *testing.T) {
	tp, rec := recorder(t)
	_, span := StartReconcile(context.Background(), tp, obj, Decision{}, time.Now())
	long := strings.Repeat("x", MaxErrorText*2)
	RecordError(span, &typedError{msg: long})
	RecordError(span, nil)
	span.End()

	s := onlySpan(t, rec)
	if s.Status().Code != codes.Error || len(s.Status().Description) != MaxErrorText {
		t.Errorf("status = %v with a %d-byte description, want Error with %d", s.Status().Code, len(s.Status().Description), MaxErrorText)
	}
	events := s.Events()
	if len(events) != 1 || events[0].Name != "exception" {
		t.Fatalf("events = %v, want one exception", events)
	}
	attrs := map[string]string{}
	for _, kv := range events[0].Attributes {
		attrs[string(kv.Key)] = kv.Value.AsString()
	}
	if len(attrs["exception.message"]) != MaxErrorText {
		t.Errorf("exception.message is %d bytes, want %d", len(attrs["exception.message"]), MaxErrorText)
	}
	// The SDK's RecordError names a pointer type by its String form.
	if attrs["exception.type"] != "*tracing.typedError" {
		t.Errorf("exception.type = %q, want *tracing.typedError", attrs["exception.type"])
	}
}

// An error that the runtime made public (errortext) is recorded with its public
// text, and with the type of the original error: exception.type is what it was
// before the texts were made public.
func TestRecordErrorGivesTheTypeOfTheOriginal(t *testing.T) {
	tp, rec := recorder(t)
	_, span := StartReconcile(context.Background(), tp, obj, Decision{}, time.Now())
	original := &typedError{msg: "a text with a value 4f1c"}
	public := errortext.Wrap(original, errortext.Object{}, "")
	RecordError(span, public)
	// An error of ours made of fixed words has no original: it is its own type.
	RecordError(span, errortext.New("fixed words"))
	span.End()

	events := onlySpan(t, rec).Events()
	if len(events) != 2 {
		t.Fatalf("events = %v, want two exceptions", events)
	}
	for i, want := range []struct{ typ, msg string }{
		{"*tracing.typedError", public.Error()},
		{"*errortext.Error", "fixed words"},
	} {
		attrs := map[string]string{}
		for _, kv := range events[i].Attributes {
			attrs[string(kv.Key)] = kv.Value.AsString()
		}
		if attrs["exception.type"] != want.typ || attrs["exception.message"] != want.msg {
			t.Errorf("event %d: type %q message %q, want %q and %q", i, attrs["exception.type"], attrs["exception.message"], want.typ, want.msg)
		}
		if strings.Contains(attrs["exception.message"], "4f1c") {
			t.Errorf("event %d shows the original text: %q", i, attrs["exception.message"])
		}
	}
}

// SetTracerProvider and TracerProvider round-trip, and nil turns tracing off.
func TestTracerProviderRegistry(t *testing.T) {
	t.Cleanup(func() { SetTracerProvider(nil) })
	if TracerProvider() != nil {
		t.Fatal("tracing must start off")
	}
	tp, _ := recorder(t)
	SetTracerProvider(tp)
	if TracerProvider() != tp {
		t.Error("TracerProvider() didn't return the provider set")
	}
	SetTracerProvider(nil)
	if TracerProvider() != nil {
		t.Error("SetTracerProvider(nil) didn't turn tracing off")
	}
}
