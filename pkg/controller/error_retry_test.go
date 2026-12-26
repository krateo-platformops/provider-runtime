package controller

import (
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/krateo-platformops/provider-runtime/pkg/logging"
)

type errorCounter struct {
	logging.Logger
	errors *int
}

func (e errorCounter) Error(error, string, ...any) { *e.errors++ }

// waits is what the queue of a controller built from o waits for one object, failure after failure.
func waits(o Options, n int) []time.Duration {
	l := o.ForControllerRuntime().RateLimiter
	out := make([]time.Duration, n)
	for i := range out {
		out[i] = l.When(reconcile.Request{})
	}
	return out
}

func TestForControllerRuntimeErrorRetryIntervals(t *testing.T) {
	s := func(d ...float64) []time.Duration {
		out := make([]time.Duration, len(d))
		for i, v := range d {
			out[i] = time.Duration(v * float64(time.Second))
		}
		return out
	}
	defaults := s(1, 2, 4, 8, 16, 32, 60, 60)
	for name, c := range map[string]struct {
		min, max time.Duration
		want     []time.Duration
		invalid  bool
	}{
		"unset":                         {want: defaults},
		"both":                          {min: 2 * time.Second, max: 10 * time.Second, want: s(2, 4, 8, 10, 10)},
		"the minimum only":              {min: 20 * time.Second, want: s(20, 40, 60)},
		"the maximum only":              {max: 3 * time.Second, want: s(1, 2, 3)},
		"equal":                         {min: 5 * time.Second, max: 5 * time.Second, want: s(5, 5)},
		"a negative minimum":            {min: -time.Second, want: defaults, invalid: true},
		"a negative maximum":            {max: -time.Second, want: defaults, invalid: true},
		"the minimum above the maximum": {min: 9 * time.Second, max: 3 * time.Second, want: defaults, invalid: true},
		"the minimum above the default": {min: 2 * time.Minute, want: defaults, invalid: true},
		"the maximum below the default": {max: 500 * time.Millisecond, want: defaults, invalid: true},
	} {
		t.Run(name, func(t *testing.T) {
			logged := 0
			got := waits(Options{Logger: errorCounter{logging.NewNopLogger(), &logged}, MinErrorRetryInterval: c.min, MaxErrorRetryInterval: c.max}, len(c.want))
			for i := range c.want {
				if got[i] != c.want[i] {
					t.Fatalf("waits %v, want %v", got, c.want)
				}
			}
			if (logged > 0) != c.invalid {
				t.Errorf("%d errors logged, invalid: %t", logged, c.invalid)
			}
		})
	}
}

func TestForControllerRuntimeErrorRetryWithoutALogger(t *testing.T) {
	if got := waits(Options{MinErrorRetryInterval: -1}, 1)[0]; got != DefaultMinErrorRetryInterval {
		t.Errorf("wait %s", got)
	}
}

func TestForControllerRuntimeErrorRetryStartsOverAfterForget(t *testing.T) {
	l := Options{MinErrorRetryInterval: 2 * time.Second}.ForControllerRuntime().RateLimiter
	l.When(reconcile.Request{})
	l.When(reconcile.Request{})
	l.Forget(reconcile.Request{})
	if got := l.When(reconcile.Request{}); got != 2*time.Second {
		t.Errorf("after Forget the wait is %s, want the minimum again", got)
	}
}
