package logging

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/krateo-platformops/plumbing/kubeutil/errortext"
	"go.opentelemetry.io/otel/trace"
)

// recorder is a slog.Handler in place of the OTLP bridge: it keeps what it was given. The handlers that
// WithAttrs and WithGroup derive from it record into the same lists, so the first one sees everything.
type recorder struct {
	attrs  *[]slog.Attr // from WithAttrs
	groups []string
	recs   *[]slog.Record
	ctxs   *[]context.Context
}

func newRecorder() *recorder {
	return &recorder{attrs: &[]slog.Attr{}, recs: &[]slog.Record{}, ctxs: &[]context.Context{}}
}

func (r *recorder) Enabled(context.Context, slog.Level) bool { return true }
func (r *recorder) Handle(ctx context.Context, rec slog.Record) error {
	*r.recs = append(*r.recs, rec)
	*r.ctxs = append(*r.ctxs, ctx)
	return nil
}
func (r *recorder) WithAttrs(a []slog.Attr) slog.Handler {
	*r.attrs = append(*r.attrs, a...)
	return r
}
func (r *recorder) WithGroup(n string) slog.Handler {
	c := *r
	c.groups = append(append([]string(nil), r.groups...), n)
	return &c
}

// seen is everything the recorder got, as text: its attributes, its records' attributes and message.
func (r *recorder) seen() string {
	var sb strings.Builder
	for _, a := range *r.attrs {
		fmt.Fprintf(&sb, "with:%s=%v\n", a.Key, a.Value)
	}
	for _, rec := range *r.recs {
		fmt.Fprintf(&sb, "%s %s %s\n", rec.Time.Format("15:04:05.000000000"), rec.Level, rec.Message)
		rec.Attrs(func(a slog.Attr) bool {
			fmt.Fprintf(&sb, "  %s=%v\n", a.Key, a.Value)
			return true
		})
	}
	return sb.String()
}

const sampleText = "THE-FULL-TEXT-4c1e"

func TestTheFieldNameIsTheFullTextField(t *testing.T) {
	if fullTextField != errortext.FullTextField {
		t.Errorf("fullTextField = %q, want %q", fullTextField, errortext.FullTextField)
	}
}

// The field is dropped from the bridge at every depth and in every way it can be given, and the
// program's own stream still has it.
func TestFullTextIsNotExportedOverOTLPButIsOnStderr(t *testing.T) {
	for name, log := range map[string]func(*slog.Logger){
		"top level": func(l *slog.Logger) { l.Info("m", "a", 1, fullTextField, sampleText, "b", 2) },
		"WithAttrs": func(l *slog.Logger) { l.With(fullTextField, sampleText, "a", 1).Info("m", "b", 2) },
		"a group":   func(l *slog.Logger) { l.Info("m", slog.Group("g", "a", 1, fullTextField, sampleText)) },
		"a nested group": func(l *slog.Logger) {
			l.Info("m", slog.Group("g", slog.Group("h", fullTextField, sampleText, "a", 1), "b", 2))
		},
		"after WithGroup":              func(l *slog.Logger) { l.WithGroup("g").Info("m", fullTextField, sampleText, "a", 1) },
		"WithAttrs after WithGroup":    func(l *slog.Logger) { l.WithGroup("g").With(fullTextField, sampleText).Info("m", "a", 1) },
		"a group in WithAttrs":         func(l *slog.Logger) { l.With(slog.Group("g", fullTextField, sampleText)).Info("m", "a", 1) },
		"a value that resolves to one": func(l *slog.Logger) { l.Info("m", "a", groupValuer{}) },
	} {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			rec := newRecorder()
			log(slog.New(newOTelTee(slog.LevelDebug, &buf, "svc", rec)))
			if strings.Contains(rec.seen(), sampleText) || strings.Contains(rec.seen(), fullTextField) {
				t.Errorf("the bridge got the field:\n%s", rec.seen())
			}
			if !strings.Contains(buf.String(), sampleText) {
				t.Errorf("the stream lost the field: %s", buf.String())
			}
			if len(*rec.recs) != 1 {
				t.Errorf("%d records, want 1", len(*rec.recs))
			}
			if !strings.Contains(rec.seen(), "a=1") && !strings.Contains(rec.seen(), "a=[x=7]") { // the second for the value that resolves
				t.Errorf("the other attributes are gone:\n%s", rec.seen())
			}
		})
	}
}

// groupValuer resolves to a group that holds the field.
type groupValuer struct{}

func (groupValuer) LogValue() slog.Value {
	return slog.GroupValue(slog.String(fullTextField, sampleText), slog.Int("x", 7))
}

// countingValuer counts how many times it is resolved.
type countingValuer struct{ n *int }

func (c countingValuer) LogValue() slog.Value { *c.n++; return slog.StringValue("v") }

// Everything but the field stays: the order, the level, the time, the message, the trace ids.
func TestEverythingElseIsPassedOnAsItWas(t *testing.T) {
	rec := newRecorder()
	var buf bytes.Buffer
	h := newOTelTee(slog.LevelDebug, &buf, "svc", rec)
	tid, _ := trace.TraceIDFromHex("0102030405060708090a0b0c0d0e0f10")
	sid, _ := trace.SpanIDFromHex("0102030405060708")
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: tid, SpanID: sid, TraceFlags: trace.FlagsSampled}))
	slog.New(h).Warn("hello", "a", 1, fullTextField, sampleText, "b", "two", slog.Group("g", "c", 3))
	_ = h.Handle(ctx, slog.NewRecord(slog.Record{}.Time, slog.LevelError, "traced", 0))
	if len(*rec.recs) != 2 {
		t.Fatalf("%d records", len(*rec.recs))
	}
	r := (*rec.recs)[0]
	var keys []string
	r.Attrs(func(a slog.Attr) bool { keys = append(keys, a.Key); return true })
	if fmt.Sprint(keys) != "[a b g]" || r.Level != slog.LevelWarn || r.Message != "hello" {
		t.Errorf("record = %v %v %q", keys, r.Level, r.Message)
	}
	if got := trace.SpanContextFromContext((*rec.ctxs)[1]); got.TraceID() != tid || got.SpanID() != sid {
		t.Errorf("trace ids lost: %v", got)
	}
	if !strings.Contains(buf.String(), `"trace_id":"`+tid.String()+`"`) {
		t.Errorf("the stream has no trace id: %s", buf.String())
	}
}

// A record without the field and without a value to resolve is handed on as it is: the same attributes
// of the same record.
func TestARecordWithoutTheFieldIsNotCopied(t *testing.T) {
	var got slog.Record
	next := &captureHandler{f: func(r slog.Record) { got = r }}
	d := &dropFieldHandler{Handler: next, name: fullTextField}
	in := slog.NewRecord(slog.Record{}.Time, slog.LevelInfo, "m", 0)
	in.AddAttrs(slog.Int("a", 1), slog.Group("g", slog.String("b", "x")))
	_ = d.Handle(context.Background(), in)
	if got.NumAttrs() != 2 || got.Message != "m" {
		t.Errorf("record = %v", got)
	}
	// and the handler behind WithAttrs without the field is the same attributes
	if h, ok := d.WithAttrs([]slog.Attr{slog.Int("a", 1)}).(*dropFieldHandler); !ok || h.Handler == nil {
		t.Error("WithAttrs lost the handler")
	}
}

type captureHandler struct{ f func(slog.Record) }

func (c *captureHandler) Enabled(context.Context, slog.Level) bool { return true }
func (c *captureHandler) Handle(_ context.Context, r slog.Record) error {
	c.f(r)
	return nil
}
func (c *captureHandler) WithAttrs([]slog.Attr) slog.Handler { return c }
func (c *captureHandler) WithGroup(string) slog.Handler      { return c }

// A value that resolves is resolved once: by the handler, which hands on what it resolved.
func TestAValueIsResolvedOnce(t *testing.T) {
	n := 0
	rec := newRecorder()
	d := &dropFieldHandler{Handler: rec, name: fullTextField}
	l := slog.New(d)
	l.Info("m", "a", countingValuer{&n}, slog.Group("g", "b", countingValuer{&n}))
	if n != 2 {
		t.Errorf("resolved %d times for 2 values", n)
	}
}

func BenchmarkARecordWithoutTheField(b *testing.B) {
	d := &dropFieldHandler{Handler: &captureHandler{f: func(slog.Record) {}}, name: fullTextField}
	rec := slog.NewRecord(slog.Record{}.Time, slog.LevelInfo, "m", 0)
	rec.AddAttrs(slog.Int("a", 1), slog.String("b", "x"), slog.Group("g", slog.Int("c", 3)))
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = d.Handle(ctx, rec)
	}
}
