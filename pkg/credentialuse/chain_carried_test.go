package credentialuse

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// §6.7: when the owner finalizer is written, each ref of the record has been
// written by an A2 after the record named it, or found absent by a live read
// after the pass's last A2. A1 announces before A2 holds, so a record can name
// a ref that nothing holds (a pass that ended between its A1 and its A2), and a
// pass with an unfollowed hop keeps the record's refs without meeting them
// (§9.1). BeforeEstablish reads each such ref, and holds it if it exists.

// carriedRig is a chain rig whose holder h (not established) has had a pass
// that named Target t0, and a second that names Target t2, which is Missing,
// so keeps the record. before runs between the two. It returns the second
// pass's Acquired.
func carriedRig(t *testing.T, r *rig, established bool, before func(r *rig)) Acquired {
	t.Helper()
	ctx := context.Background()
	h := r.holder(t, "h", established)
	if _, err := r.p.acquire(ctx, h, []Ref{targetRef("t0")}); err != nil {
		t.Fatal(err)
	}
	if before != nil {
		before(r)
	}
	r.srv.calls = nil
	a, err := r.p.acquire(ctx, r.get(t, widgetKey("ns", "h")), []Ref{targetRef("t2")})
	if err != nil || a.MustNotConnect || len(a.Unheld) != 1 || a.Unheld[0].Reason != ReasonMissing {
		t.Fatalf("the unfollowed pass: acquire = %+v, %v", a, err)
	}
	return a
}

func TestBeforeEstablishHoldsACarriedRef(t *testing.T) {
	ctx := context.Background()
	t0ID := targetID("t0")

	t.Run("announced by a pass that held nothing, and it exists now: it is held", func(t *testing.T) {
		r, fc := chainRig(t)
		a := carriedRig(t, r, false, func(r *rig) { r.target(fc, "t0", "Secret", "s0") })
		if !slices.Contains(a.carried, t0ID) {
			t.Fatalf("carried = %v, want %v", a.carried, t0ID)
		}
		if hasFinalizer(r.get(t, targetKey("t0")), fNS) {
			t.Fatal("the unfollowed pass held it itself")
		}
		if err := r.p.beforeEstablish(ctx, r.get(t, widgetKey("ns", "h")), a); err != nil {
			t.Fatalf("beforeEstablish = %v, want no error: holding is enough, with no refusal", err)
		}
		if !hasFinalizer(r.get(t, targetKey("t0")), fNS) {
			t.Error("the carried ref that exists isn't held before the holder establishes")
		}
		if got := chainRecord(t, r, "h"); !slices.Contains(got, t0ID) {
			t.Errorf("record = %v lost the carried ref", got)
		}
	})

	t.Run("already held by an earlier pass: it stays held, with no error", func(t *testing.T) {
		r, fc := chainRig(t)
		r.target(fc, "t0", "Secret", "s0")
		must(r.m.Create(secretKey("ns", "s0"), metav1.ObjectMeta{}))
		a := carriedRig(t, r, false, nil)
		if !slices.Contains(a.carried, t0ID) {
			t.Fatalf("carried = %v, want %v", a.carried, t0ID)
		}
		if err := r.p.beforeEstablish(ctx, r.get(t, widgetKey("ns", "h")), a); err != nil {
			t.Fatalf("beforeEstablish = %v", err)
		}
		for _, k := range []string{"t0"} {
			if !hasFinalizer(r.get(t, targetKey(k)), fNS) {
				t.Errorf("%s isn't held", k)
			}
		}
		if !hasFinalizer(r.get(t, secretKey("ns", "s0")), fNS) {
			t.Error("the Secret behind the carried hop isn't held")
		}
	})

	t.Run("absent: the holder establishes, and the record keeps it", func(t *testing.T) {
		r, _ := chainRig(t)
		a := carriedRig(t, r, false, nil)
		if err := r.p.beforeEstablish(ctx, r.get(t, widgetKey("ns", "h")), a); err != nil {
			t.Fatalf("beforeEstablish = %v", err)
		}
		if got := chainRecord(t, r, "h"); !slices.Contains(got, t0ID) {
			t.Errorf("record = %v lost the carried ref", got)
		}
		if n := countCalls(r.srv.calls, "patch Target/t0"); n != 0 {
			t.Errorf("%d A2s on an absent ref", n)
		}
	})

	t.Run("of a kind the Disown switch covers: not held", func(t *testing.T) {
		r, fc := chainRig(t)
		disowned := false
		r.p.disowned = func(gk schema.GroupKind) bool { return disowned && gk == targetGK }
		h := r.holder(t, "h", false)
		if _, err := r.p.acquire(ctx, h, []Ref{targetRef("t0")}); err != nil {
			t.Fatal(err)
		}
		r.target(fc, "t0", "Secret", "s0")
		disowned = true
		r.srv.calls = nil
		a, err := r.p.acquire(ctx, r.get(t, widgetKey("ns", "h")), []Ref{targetRef("t2")})
		if err != nil || a.MustNotConnect {
			t.Fatalf("acquire = %+v, %v", a, err)
		}
		if err := r.p.beforeEstablish(ctx, r.get(t, widgetKey("ns", "h")), a); err != nil {
			t.Fatalf("beforeEstablish = %v", err)
		}
		if n := countCalls(r.srv.calls, "patch Target/t0"); n != 0 || hasFinalizer(r.get(t, targetKey("t0")), fNS) {
			t.Errorf("a Disowned ref was held: %d A2s", n)
		}
	})

	// §6.7: a ref found absent is read after the pass's last A2. Here the
	// Missing hop t0 is read first, then the carried t2 is held, and the A2 is
	// later than that read: t0 is read again.
	t.Run("a ref found absent is read again after a later hold", func(t *testing.T) {
		r, fc := chainRig(t)
		h := r.holder(t, "h", false)
		if _, err := r.p.acquire(ctx, h, []Ref{targetRef("t2")}); err != nil {
			t.Fatal(err)
		}
		r.target(fc, "t2", "Secret", "s2")
		r.srv.calls = nil
		a, err := r.p.acquire(ctx, r.get(t, widgetKey("ns", "h")), []Ref{targetRef("t0")})
		if err != nil || a.MustNotConnect || len(a.Unheld) != 1 || a.Unheld[0].Reason != ReasonMissing {
			t.Fatalf("acquire = %+v, %v", a, err)
		}
		if !slices.Contains(a.carried, targetID("t2")) {
			t.Fatalf("carried = %v, want t2", a.carried)
		}
		r.srv.calls = nil
		if err := r.p.beforeEstablish(ctx, r.get(t, widgetKey("ns", "h")), a); err != nil {
			t.Fatalf("beforeEstablish = %v", err)
		}
		lastGet, lastPatch := -1, -1
		for i, c := range r.srv.calls {
			switch c {
			case "get Target/t0":
				lastGet = i
			case "patch Target/t2":
				lastPatch = i
			}
		}
		if lastPatch < 0 || lastGet < lastPatch {
			t.Errorf("calls %v: the absent t0 was not read after the last A2 (patch at %d, get at %d)", r.srv.calls, lastPatch, lastGet)
		}
		if !hasFinalizer(r.get(t, targetKey("t2")), fNS) {
			t.Error("the carried t2 isn't held")
		}
	})

	t.Run("a carried ref that is Deleting: recorded, never refused, not held", func(t *testing.T) {
		r, _ := chainRig(t)
		a := carriedRig(t, r, false, func(r *rig) {
			must(r.m.Create(targetKey("t0"), metav1.ObjectMeta{Finalizers: []string{"example.com/keep"}}))
			must(r.m.Delete(targetKey("t0")))
		})
		if !slices.Contains(a.carried, t0ID) {
			t.Fatalf("carried = %v, want %v", a.carried, t0ID)
		}
		if err := r.p.beforeEstablish(ctx, r.get(t, widgetKey("ns", "h")), a); err != nil {
			t.Fatalf("beforeEstablish = %v, want none: a Terminating ref stuck on another finalizer must not block a holder", err)
		}
		if hasFinalizer(r.get(t, targetKey("t0")), fNS) {
			t.Error("a Deleting ref was held")
		}
		if got := chainRecord(t, r, "h"); !slices.Contains(got, t0ID) {
			t.Errorf("record = %v lost the carried ref", got)
		}
	})

	t.Run("a carried ref that goes between the read and the A2: recorded, never refused", func(t *testing.T) {
		r, fc := chainRig(t)
		a := carriedRig(t, r, false, func(r *rig) { r.target(fc, "t0", "Secret", "s0") })
		r.srv.before = func(op, kind, name string) error {
			if op == "patch" && kind == "Target" && name == "t0" {
				return apierrors.NewNotFound(schema.GroupResource{Group: targetGK.Group, Resource: "targets"}, "t0")
			}
			return nil
		}
		if err := r.p.beforeEstablish(ctx, r.get(t, widgetKey("ns", "h")), a); err != nil {
			t.Fatalf("beforeEstablish = %v, want none: the ref went, so there is nothing to hold", err)
		}
		if got := chainRecord(t, r, "h"); !slices.Contains(got, t0ID) {
			t.Errorf("record = %v lost the carried ref", got)
		}
	})

	t.Run("a carried ref whose A2 fails otherwise: the error stays", func(t *testing.T) {
		r, fc := chainRig(t)
		a := carriedRig(t, r, false, func(r *rig) { r.target(fc, "t0", "Secret", "s0") })
		r.srv.before = func(op, kind, name string) error {
			if op == "patch" && kind == "Target" && name == "t0" {
				return errors.New("refused")
			}
			return nil
		}
		if err := r.p.beforeEstablish(ctx, r.get(t, widgetKey("ns", "h")), a); err == nil {
			t.Fatal("beforeEstablish = nil, want the A2's error")
		}
	})

	// BeforeEstablish is reached only through reconciler.go's gate, which
	// runs it while IsEstablished is false (IsEstablished is pinned in
	// decide_test.go). This pins the other half, at acquire: a pass of an
	// established holder reads and writes nothing of a ref that was carried.
	t.Run("an established holder's acquire makes no calls on the carried ref", func(t *testing.T) {
		r, fc := chainRig(t)
		carriedRig(t, r, true, func(r *rig) { r.target(fc, "t0", "Secret", "s0") })
		for _, c := range r.srv.calls {
			if strings.Contains(c, "Target/t0") {
				t.Errorf("a pass of an established holder called %q", c)
			}
		}
		if hasFinalizer(r.get(t, targetKey("t0")), fNS) {
			t.Error("a pass of an established holder held a carried ref")
		}
	})
}

// A carried ref in another namespace whose consent is withdrawn isn't held
// (§11.3): the gate of the record's refs drops it, and BeforeEstablish holds
// only on a live yes.
func TestBeforeEstablishDoesNotHoldACarriedRefWithoutConsent(t *testing.T) {
	ctx := context.Background()
	r, fc := chainRig(t)
	must(r.m.Create(nsKey("other"), metav1.ObjectMeta{}))
	r.p.namespaceViews = modelNamespaces{m: r.m}
	r.p.backoff = newConsentBackoff(0)
	r.p.reported = newReportedSet()
	r.p.unheldReads = newSharedReads(rigClock{r})
	r.p.enqueueBatch = func(ID, string) {}
	must(r.m.Create(secretKey("other", "s"), metav1.ObjectMeta{}))
	// The record names other/s from a pass that never held it (no consent yet).
	h := r.holder(t, "h", false)
	if _, err := r.p.acquire(ctx, h, []Ref{otherSecret()}); err != nil {
		t.Fatal(err)
	}
	if hasFinalizer(r.get(t, secretKey("other", "s")), fNS) {
		t.Fatal("held without consent")
	}
	r.srv.calls = nil
	a, err := r.p.acquire(ctx, r.get(t, widgetKey("ns", "h")), []Ref{targetRef("t2")})
	_ = fc
	if err != nil || a.MustNotConnect {
		t.Fatalf("acquire = %+v, %v", a, err)
	}
	if err := r.p.beforeEstablish(ctx, r.get(t, widgetKey("ns", "h")), a); err != nil {
		t.Fatalf("beforeEstablish = %v", err)
	}
	if hasFinalizer(r.get(t, secretKey("other", "s")), fNS) || countCalls(r.srv.calls, "patch Secret/s") != 0 {
		t.Errorf("a ref without consent was held: calls %v", r.srv.calls)
	}
}
