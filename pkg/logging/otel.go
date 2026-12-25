// OpenTelemetry-aligned logging for provider-runtime consumers.
//
// This is the single shared home for the OTel log model that core-provider (and every other
// provider-runtime consumer) previously duplicated: one JSON object per line in the OTel log model
// — `timestamp` RFC3339Nano UTC, the slog level (SeverityText) plus a sibling SeverityNumber, the
// `service`/`service.name` resource attributes, and trace_id/span_id whenever a span is in the
// record's context. NewOTelHandler additionally tees each record to the global OTel LoggerProvider
// (via the otelslog bridge), so when the binary installs an OTLP LoggerProvider (the SDK + exporter
// setup belongs in main, next to the trace/metric setup), logs become a first-class OTLP signal
// alongside traces and metrics — while the stderr JSON stream keeps working for log scrapers.
//
// This package deliberately depends only on the OTel log API + the otelslog bridge (not the log
// SDK), so consumers that never export via OTLP pull no SDK.
package logging

import (
	"context"
	"io"
	"log/slog"
	"os"
	"time"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

// otelSeverityNumber maps an slog.Level to the OpenTelemetry SeverityNumber
// (TRACE=1, DEBUG=5, INFO=9, WARN=13, ERROR=17).
func otelSeverityNumber(l slog.Level) int {
	switch {
	case l < slog.LevelDebug:
		return 1
	case l < slog.LevelInfo:
		return 5
	case l < slog.LevelWarn:
		return 9
	case l < slog.LevelError:
		return 13
	default:
		return 17
	}
}

// NewOTelJSONHandler returns a slog.Handler that writes one JSON object per line to w (defaulting to
// os.Stderr when nil) in the OTel log model: `timestamp` RFC3339Nano UTC, the level (SeverityText)
// plus a sibling SeverityNumber, the supplied persistent attrs (e.g. service.name), and
// trace_id/span_id whenever a span is present in the record's context.
func NewOTelJSONHandler(level slog.Leveler, w io.Writer, attrs ...slog.Attr) slog.Handler {
	if w == nil {
		w = os.Stderr
	}
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level:     level,
		AddSource: false,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			// Only rewrite the top-level time field, not nested attributes sharing the key.
			if len(groups) == 0 && a.Key == slog.TimeKey {
				return slog.String("timestamp", a.Value.Time().UTC().Format(time.RFC3339Nano))
			}
			return a
		},
	})
	var base slog.Handler = h
	if len(attrs) > 0 {
		base = h.WithAttrs(attrs)
	}
	return &otelHandler{Handler: base}
}

// otelHandler enriches each record with SeverityNumber and, when a span is in context,
// trace_id/span_id — without polluting the Body.
type otelHandler struct {
	slog.Handler
}

func (o *otelHandler) Handle(ctx context.Context, rec slog.Record) error {
	rec.AddAttrs(slog.Int("SeverityNumber", otelSeverityNumber(rec.Level)))
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		rec.AddAttrs(
			slog.String("trace_id", sc.TraceID().String()),
			slog.String("span_id", sc.SpanID().String()),
		)
	}
	return o.Handler.Handle(ctx, rec)
}

func (o *otelHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &otelHandler{Handler: o.Handler.WithAttrs(attrs)}
}

func (o *otelHandler) WithGroup(name string) slog.Handler {
	return &otelHandler{Handler: o.Handler.WithGroup(name)}
}

// ServiceNameAttr is the persistent OTel resource attribute pair to pass to NewOTelHandler /
// NewOTelJSONHandler for a given service name.
func ServiceNameAttr(serviceName string) []slog.Attr {
	return []slog.Attr{
		slog.String("service.name", serviceName),
		// `service` kept alongside the OTel `service.name` during the log-scraper transition.
		slog.String("service", serviceName),
	}
}

// NewOTelHandler returns the recommended slog.Handler for a service: it tees each record to (a) the
// OTel-model JSON stream on w (stderr by default, for log scrapers) and (b) the OTel LoggerProvider
// via the otelslog bridge, so records are exported over OTLP once the binary's main has installed
// an OTLP LoggerProvider with go.opentelemetry.io/otel.SetLoggerProvider. This package
// installs none (see the note at the end of this file). With no LoggerProvider installed the bridge
// is a no-op and only the JSON stream is written, so this is always safe to use.
//
// Both sides take the trace and span ids from the record's context: the JSON stream stamps
// trace_id/span_id, and the bridge hands the context to the LoggerProvider, whose SDK sets the OTLP
// record's trace context from it. So log through a Logger bound with WithContext (NewSlogLogger
// over this handler) for the records to correlate with the trace.
func NewOTelHandler(level slog.Leveler, w io.Writer, serviceName string) slog.Handler {
	bridge := otelslog.NewHandler(serviceName, otelslog.WithLoggerProvider(otel.GetLoggerProvider()))
	return newOTelTee(level, w, serviceName, bridge)
}

// fullTextField is the field of the full text of an error (errortext.FullTextField, which a test
// compares it with): kept here so that this package does not import the Kubernetes API types.
const fullTextField = "error_full"

// newOTelTee is NewOTelHandler over a given bridge: the OTel-model JSON stream, and the bridge behind a
// handler that drops the field of the full text of an error (fullTextField), so that it is
// written to the program's own log stream and never exported over OTLP.
func newOTelTee(level slog.Leveler, w io.Writer, serviceName string, bridge slog.Handler) slog.Handler {
	jsonH := NewOTelJSONHandler(level, w, ServiceNameAttr(serviceName)...)
	return &teeHandler{handlers: []slog.Handler{jsonH, &dropFieldHandler{Handler: bridge, name: fullTextField}}}
}

// dropFieldHandler passes every record to its handler without the attribute called name: at the top
// level, in WithAttrs, inside groups (a group value, or after WithGroup) at any depth. Everything else
// (the order of the attributes, the level, the time, the message, the program counter) is as it was, and
// so is the context, which carries the trace ids. A record that has neither the field nor a value that
// resolves (slog.LogValuer) is passed on as it is, without a copy, because this runs for every line.
// A LogValuer is resolved once, here, and the resolved value is passed on, so that the handler behind
// does not resolve it again; the record is rebuilt then.
type dropFieldHandler struct {
	slog.Handler
	name string
}

// touches reports an attribute that this handler would change: the field itself, a value to resolve, or a
// group that holds either.
func (d *dropFieldHandler) touches(a slog.Attr) bool {
	if a.Key == d.name {
		return true
	}
	switch a.Value.Kind() {
	case slog.KindLogValuer:
		return true
	case slog.KindGroup:
		for _, c := range a.Value.Group() {
			if d.touches(c) {
				return true
			}
		}
	}
	return false
}

// clean is a without the field, with its values resolved; keep is false for the field itself.
func (d *dropFieldHandler) clean(a slog.Attr) (out slog.Attr, keep bool) {
	if a.Key == d.name {
		return a, false
	}
	v := a.Value.Resolve()
	if v.Kind() == slog.KindGroup {
		var kept []slog.Attr
		for _, c := range v.Group() {
			if cc, ok := d.clean(c); ok {
				kept = append(kept, cc)
			}
		}
		return slog.Attr{Key: a.Key, Value: slog.GroupValue(kept...)}, true
	}
	return slog.Attr{Key: a.Key, Value: v}, true
}

func (d *dropFieldHandler) Handle(ctx context.Context, rec slog.Record) error {
	touched := false
	rec.Attrs(func(a slog.Attr) bool {
		touched = d.touches(a)
		return !touched
	})
	if !touched {
		return d.Handler.Handle(ctx, rec)
	}
	out := slog.NewRecord(rec.Time, rec.Level, rec.Message, rec.PC)
	rec.Attrs(func(a slog.Attr) bool {
		if c, ok := d.clean(a); ok {
			out.AddAttrs(c)
		}
		return true
	})
	return d.Handler.Handle(ctx, out)
}

func (d *dropFieldHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	touched := false
	for _, a := range attrs {
		if d.touches(a) {
			touched = true
			break
		}
	}
	if touched {
		kept := make([]slog.Attr, 0, len(attrs))
		for _, a := range attrs {
			if c, ok := d.clean(a); ok {
				kept = append(kept, c)
			}
		}
		attrs = kept
	}
	return &dropFieldHandler{Handler: d.Handler.WithAttrs(attrs), name: d.name}
}

func (d *dropFieldHandler) WithGroup(name string) slog.Handler {
	return &dropFieldHandler{Handler: d.Handler.WithGroup(name), name: d.name}
}

// teeHandler fans a record out to every sub-handler (JSON stream + OTLP bridge).
type teeHandler struct {
	handlers []slog.Handler
}

func (t *teeHandler) Enabled(ctx context.Context, l slog.Level) bool {
	for _, h := range t.handlers {
		if h.Enabled(ctx, l) {
			return true
		}
	}
	return false
}

func (t *teeHandler) Handle(ctx context.Context, rec slog.Record) error {
	var firstErr error
	for _, h := range t.handlers {
		if !h.Enabled(ctx, rec.Level) {
			continue
		}
		if err := h.Handle(ctx, rec.Clone()); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (t *teeHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := make([]slog.Handler, len(t.handlers))
	for i, h := range t.handlers {
		next[i] = h.WithAttrs(attrs)
	}
	return &teeHandler{handlers: next}
}

func (t *teeHandler) WithGroup(name string) slog.Handler {
	next := make([]slog.Handler, len(t.handlers))
	for i, h := range t.handlers {
		next[i] = h.WithGroup(name)
	}
	return &teeHandler{handlers: next}
}

// The OTLP LoggerProvider (SDK + exporter) is installed by the BINARY next to its trace/metric
// setup: build the LoggerProvider with go.opentelemetry.io/otel/sdk/log + an otlplog exporter and
// register it with go.opentelemetry.io/otel.SetLoggerProvider. This package
// intentionally does not import the log SDK, keeping non-exporting consumers SDK-free.
//
// The order of the first install and NewOTelHandler does not matter. Before any SetLoggerProvider,
// the global provider is a delegating default, and the bridge's logger from it forwards nothing.
// The first SetLoggerProvider points that default, and every logger it handed out, at the new
// provider in place, so a handler built earlier starts exporting from then on. Records logged
// before the install are not exported. A later SetLoggerProvider only replaces the global: a
// handler built before it keeps the provider it already reaches, so build the handler after the
// final install if the binary ever replaces one.
