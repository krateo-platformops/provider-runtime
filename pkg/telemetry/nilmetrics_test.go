package telemetry

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/krateo-platformops/provider-runtime/pkg/credentialuse"
)

// Setup returns a nil *Metrics when metrics are disabled, and consumers hand
// it on as a recorder (reconciler.WithMetrics, credentialuse). So every
// exported method of *Metrics must be a no-op on a nil receiver, the
// credential-use ones included.

// nilReceiverExempt lists the exported methods that can't be called on a nil
// receiver with zero-value arguments, each with its reason. There are none.
var nilReceiverExempt = map[string]string{}

func TestNilMetricsMethodsAreNoOps(t *testing.T) {
	var m *Metrics
	rv := reflect.ValueOf(m)
	rt := rv.Type()
	if rt.NumMethod() == 0 {
		t.Fatal("*Metrics has no exported methods: the test would check nothing")
	}
	ctxType := reflect.TypeOf((*context.Context)(nil)).Elem()
	for i := 0; i < rt.NumMethod(); i++ {
		method := rt.Method(i)
		if reason, ok := nilReceiverExempt[method.Name]; ok {
			t.Logf("%s is exempt: %s", method.Name, reason)
			continue
		}
		t.Run(method.Name, func(t *testing.T) {
			mt := rv.Method(i).Type()
			args := make([]reflect.Value, mt.NumIn())
			for j := range args {
				if mt.In(j) == ctxType {
					args[j] = reflect.ValueOf(context.Background())
					continue
				}
				args[j] = reflect.Zero(mt.In(j))
			}
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("(*Metrics)(nil).%s panicked: %v", method.Name, r)
				}
			}()
			if mt.IsVariadic() {
				rv.Method(i).CallSlice(args)
			} else {
				rv.Method(i).Call(args)
			}
		})
	}
}

// The real path: Setup with metrics off, its *Metrics held as the
// credential-use recorder.
func TestSetupDisabledMetricsIsACredentialUseRecorder(t *testing.T) {
	ctx := context.Background()
	m, shutdown, err := Setup(ctx, nil, Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = shutdown(ctx) })
	if m != nil {
		t.Fatalf("Setup with metrics off returned %v, not a nil *Metrics", m)
	}
	// A nil *Metrics held in an interface is a non-nil interface, so
	// credentialuse's nil check can't replace it with NopMetrics.
	var r credentialuse.MetricsRecorder = m
	const kind = "Repo.git.krateo.io"
	calls := map[string]func(){
		"HeldObjects":      func() { r.HeldObjects(kind, 1) },
		"WaitingObjects":   func() { r.WaitingObjects(kind, 1) },
		"IndexFillRatio":   func() { r.IndexFillRatio(kind, 0.5) },
		"Degraded":         func() { r.Degraded(kind, "Deleting") },
		"RefsNotHeld":      func() { r.RefsNotHeld(kind) },
		"RefsConflicting":  func() { r.RefsConflicting(kind, "hold") },
		"ConsentWithdrawn": func() { r.ConsentWithdrawn(kind) },
		"RefsReadDenied":   func() { r.RefsReadDenied(kind) },
		"IndexTampered":    func() { r.IndexTampered(kind) },
		"UnrecordedReads":  func() { r.UnrecordedReads(kind) },
		"AdmissionDenied":  func() { r.AdmissionDenied(kind) },
		"ReleaseRejected":  func() { r.ReleaseRejected(kind) },
		"CRDWriteStarved":  func() { r.CRDWriteStarved(kind) },
		"DisownUnreadable": func() { r.DisownUnreadable(kind, 1) },
		"RefusedHolders":   func() { r.RefusedHolders(kind, 1) },
		"IndexReadDenied":  func() { r.IndexReadDenied(kind) },
		"DisownRestarts":   func() { r.DisownRestarts(kind) },
	}
	// Every method of the interface is called: a new one fails here until it
	// is listed.
	it := reflect.TypeOf((*credentialuse.MetricsRecorder)(nil)).Elem()
	for i := 0; i < it.NumMethod(); i++ {
		name := it.Method(i).Name
		call, ok := calls[name]
		if !ok {
			t.Errorf("credentialuse.MetricsRecorder.%s isn't called by this test: add it", name)
			continue
		}
		func() {
			defer func() {
				if p := recover(); p != nil {
					t.Errorf("%s on Setup's nil *Metrics panicked: %v", name, fmt.Sprint(p))
				}
			}()
			call()
		}()
	}
}
