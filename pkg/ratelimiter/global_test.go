package ratelimiter

import (
	"context"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// deferrals runs n successful passes of one object through New with l and returns how long each was put off.
func deferrals(t *testing.T, l workqueue.TypedRateLimiter[any], n int) []time.Duration {
	t.Helper()
	passes := 0
	r := New("test", reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
		passes++
		return reconcile.Result{}, nil
	}), l)
	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: "busy"}}
	out := make([]time.Duration, n)
	for i := range out {
		res, err := r.Reconcile(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		out[i] = res.RequeueAfter
		if res.RequeueAfter > 0 { // it comes back, and then passes
			if _, err := r.Reconcile(context.Background(), req); err != nil {
				t.Fatal(err)
			}
		}
	}
	if passes != n {
		t.Fatalf("%d passes ran, want %d", passes, n)
	}
	return out
}

// An object that changes often and never fails is not slowed by a total limit that has tokens.
func TestNewGlobalDoesNotSlowSuccessfulPasses(t *testing.T) {
	for i, d := range deferrals(t, NewGlobal(1000), 200) {
		if d != 0 {
			t.Fatalf("pass %d of one object was put off by %s", i+1, d)
		}
	}
}

// What NewGlobalExponential's comment says: every pass counts, so the same object waits longer and longer although nothing fails.
func TestNewGlobalExponentialCountsSuccessfulPasses(t *testing.T) {
	want := []time.Duration{1, 2, 4, 8, 16, 32, 60, 60}
	for i, d := range deferrals(t, NewGlobalExponential(time.Second, time.Minute), len(want)) {
		if d != want[i]*time.Second {
			t.Fatalf("pass %d was put off by %s, want %s", i+1, d, want[i]*time.Second)
		}
	}
}
