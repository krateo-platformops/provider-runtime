package ratelimit

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/krateo-platformops/provider-runtime/pkg/logging"
)

type ctxMarker struct{}

// Report hands the sink the very context it was called with, so a sink can
// correlate (log, trace) with the reconcile that reported.
func TestReportPassesItsContextToTheSink(t *testing.T) {
	sink := &recordingSink{}
	ctx := context.WithValue(WithSink(context.Background(), sink), ctxMarker{}, "reconcile-1")

	Report(ctx, Signal{Key: "h", Throttled: true})

	if len(sink.ctxs) != 1 {
		t.Fatalf("sink saw %d calls, want 1", len(sink.ctxs))
	}
	if got := sink.ctxs[0].Value(ctxMarker{}); got != "reconcile-1" {
		t.Errorf("the sink's ctx carries %v, want the value set on the ctx passed to Report", got)
	}
}

// The ctx is for correlation only: a provider reports on error paths, often
// after a timeout, and that signal must still count.
func TestGovernorAppliesASignalOnACancelledContext(t *testing.T) {
	g, _ := testGovernor(t, Options{MaxConcurrentReconciles: 4})

	cancelled, cancel := context.WithCancel(WithSink(context.Background(), g))
	cancel()
	Report(cancelled, Signal{Key: "h", Throttled: true, RetryAfter: time.Minute})
	if _, d := g.Acquire(context.Background(), "h"); d == nil || d.Reason != DeferThrottled {
		t.Errorf("Acquire after a throttle reported on a cancelled ctx = %+v, want a throttled deferral", d)
	}

	expired, cancel2 := context.WithDeadline(WithSink(context.Background(), g), time.Now().Add(-time.Hour))
	defer cancel2()
	Report(expired, Signal{Key: "z", RetryAfter: time.Second})
	if got := g.Capacity("z"); got >= 4 {
		t.Errorf("capacity after an advisory reported past the deadline = %d, want it lowered from 4", got)
	}
}

// The log the Governor writes inside Observe carries the reconcile's trace ids
// with a slog-backed Logger.
func TestObserveLogCarriesTheTraceID(t *testing.T) {
	const traceID, spanID = "0102030405060708090a0b0c0d0e0f10", "0102030405060708"
	tid, err := trace.TraceIDFromHex(traceID)
	if err != nil {
		t.Fatal(err)
	}
	sid, err := trace.SpanIDFromHex(spanID)
	if err != nil {
		t.Fatal(err)
	}
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: tid, SpanID: sid, TraceFlags: trace.FlagsSampled,
	}))

	var buf bytes.Buffer
	log := logging.NewSlogLogger(*slog.New(logging.NewOTelJSONHandler(slog.LevelDebug, &buf)))
	g, _ := testGovernor(t, Options{MaxConcurrentReconciles: 4, Logger: log})

	// A far deadline is cut to MaxHold, which is the record Observe logs.
	g.Observe(ctx, Signal{Key: "a", Throttled: true, RetryAfter: 24 * time.Hour})

	var found bool
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if !strings.Contains(line, "maximum hold") {
			continue
		}
		found = true
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("not a JSON line: %v\n%s", err, line)
		}
		if rec["trace_id"] != traceID || rec["span_id"] != spanID {
			t.Errorf("record has trace_id %v, span_id %v; want %s, %s", rec["trace_id"], rec["span_id"], traceID, spanID)
		}
	}
	if !found {
		t.Fatalf("no clamp record was logged:\n%s", buf.String())
	}
}
