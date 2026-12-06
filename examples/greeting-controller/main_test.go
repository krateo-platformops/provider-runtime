package main

import (
	"context"
	"testing"

	"github.com/krateo-platformops/provider-runtime/pkg/logging"
	"github.com/krateo-platformops/provider-runtime/pkg/meta"
	"github.com/krateo-platformops/provider-runtime/pkg/reconciler/reconcilertest"
)

// Every success path of Observe must set Ready (the provider-runtime Ready
// contract). One case per path, so a new path without a case stands out in
// review and a path that stops setting Ready fails here.
func TestObserveSetsReady(t *testing.T) {
	cases := map[string]struct {
		store        externalStore
		externalName string
		message      string
	}{
		"NotCreatedYet":  {store: externalStore{}},
		"GoneExternally": {store: externalStore{}, externalName: "hello", message: "hi"},
		"OutOfDate":      {store: externalStore{"hello": "old"}, externalName: "hello", message: "hi"},
		"UpToDate":       {store: externalStore{"hello": "hi"}, externalName: "hello", message: "hi"},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			g := &Greeting{Spec: GreetingSpec{Message: tc.message}}
			if tc.externalName != "" {
				meta.SetExternalName(g, tc.externalName)
			}
			e := &external{log: logging.NewNopLogger(), store: tc.store}

			_, _ = reconcilertest.AssertObserveSetsReady(t, context.Background(), e, g)
		})
	}
}

// DeepCopyObject keeps the status's own fields: the cache hands the reconciler
// a copy, and one that lost observedGeneration would make every paused pass
// read as a spec change pending.
func TestDeepCopyKeepsTheStatusFields(t *testing.T) {
	g := &Greeting{}
	g.Status.ObservedGeneration = 7
	g.SetObservedAnnotationsDigest("sha256:x")
	c, ok := g.DeepCopyObject().(*Greeting)
	if !ok {
		t.Fatal("DeepCopyObject is not a *Greeting")
	}
	if c.GetObservedGeneration() != 7 || c.GetObservedAnnotationsDigest() != "sha256:x" {
		t.Fatalf("copy has observedGeneration %d, digest %q; want 7 and sha256:x", c.GetObservedGeneration(), c.GetObservedAnnotationsDigest())
	}
}
