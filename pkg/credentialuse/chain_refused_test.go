package credentialuse

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clienttesting "k8s.io/client-go/testing"

	"github.com/krateo-platformops/provider-runtime/pkg/credentialuse/internal/apimodel"
	"github.com/krateo-platformops/provider-runtime/pkg/logging"
)

// Chains are refused in this release (§9, "Not in this release"; the user's
// decision of 2026-11-24): the tests of the refusal. The chain code's own
// tests set followChains.

// noContents fails the test on any read of content: nothing but following a
// chain reads it.
type noContents struct{ t *testing.T }

func (n noContents) Content(_ context.Context, gk schema.GroupKind, ns, name string) (*unstructured.Unstructured, error) {
	n.t.Errorf("content of %s %s/%s was read", gk, ns, name)
	return nil, errors.New("no content here")
}

type noContentCache struct{ t *testing.T }

func (n noContentCache) Content(id ID) (*unstructured.Unstructured, bool) {
	n.t.Errorf("cached content of %s was read", id)
	return nil, false
}

// refusingRig is a rig as production builds a protocol: it doesn't follow
// chains, though every part that would is there.
func refusingRig(t *testing.T) (*rig, *disownSet) {
	r, set := disownRig(t)
	r.p.contentKinds = map[schema.GroupKind]bool{targetGK: true}
	r.p.contents = noContents{t}
	r.p.contentCache = noContentCache{t}
	r.p.listers = map[schema.GroupKind]Lister{targetGK: func(ns, name string) (*unstructured.Unstructured, error) {
		t.Errorf("the lister read Target %s/%s", ns, name)
		return nil, errors.New("no lister here")
	}}
	return r, set
}

// TestAcquireRefusesAChainBeforeAnyWrite: a ref with a Next anywhere in the
// list is ErrChainsNotSupported, and the refs cause no call: no A1, no A2, not
// even a read, and no report but the degraded one. (The holders record
// nothing: TestARefusedPassGatesWhatTheRecordNames has those that do.) A new
// holder must not connect;
// an established one, deleting or not, is Degraded and proceeds (§8).
func TestAcquireRefusesAChainBeforeAnyWrite(t *testing.T) {
	ctx := context.Background()
	next := func(*unstructured.Unstructured) ([]Ref, error) {
		t.Error("a Next was called")
		return nil, nil
	}
	chain := func(r Ref) Ref { r.Next = next; return r }
	guaranteed := func(r Ref) Ref { r.Guaranteed = true; return r }
	direct := SecretRef("ns", "direct")
	refs := map[string]struct {
		refs   []Ref
		named  ID // the ref the error names
		disown string
	}{
		"the only ref":                     {refs: []Ref{chain(targetRef("kt"))}, named: targetID("kt")},
		"after a direct ref":               {refs: []Ref{direct, chain(targetRef("kt"))}, named: targetID("kt")},
		"before a direct ref":              {refs: []Ref{chain(targetRef("kt")), direct}, named: targetID("kt")},
		"on a Secret":                      {refs: []Ref{direct, chain(SecretRef("ns", "outer"))}, named: SecretRef("ns", "outer").ID()},
		"on a Guaranteed ref":              {refs: []Ref{direct, chain(guaranteed(targetRef("cd")))}, named: targetID("cd")},
		"in another namespace":             {refs: []Ref{direct, chain(otherSecret())}, named: otherSecretID()},
		"on the second ref to one object":  {refs: []Ref{direct, chain(direct)}, named: direct.ID()},
		"on a Guaranteed second ref to it": {refs: []Ref{direct, chain(guaranteed(direct))}, named: direct.ID()},
		"on a ref with no name":            {refs: []Ref{chain(Ref{GroupKind: targetGK, Namespace: "ns"})}, named: ID{Group: targetGK.Group, Kind: targetGK.Kind, Namespace: "ns"}},
		"on a kind the switch covers":      {refs: []Ref{direct, chain(targetRef("kt"))}, named: targetID("kt"), disown: "all"},
	}
	holders := map[string]struct {
		established, deleting bool
	}{
		"new":                      {},
		"established":              {established: true},
		"established and deleting": {established: true, deleting: true},
	}
	for rn, rc := range refs {
		for hn, hc := range holders {
			t.Run(rn+", "+hn, func(t *testing.T) {
				r, set := refusingRig(t)
				*set = parseDisown(rc.disown)
				for _, k := range []apimodel.Key{targetKey("kt"), targetKey("cd"), secretKey("ns", "direct"), secretKey("ns", "outer"), secretKey("other", "s")} {
					must(r.m.Create(k, metav1.ObjectMeta{}))
				}
				h := r.holder(t, "h", hc.established)
				if hc.deleting {
					must(r.m.Delete(widgetKey("ns", "h")))
					h = r.get(t, widgetKey("ns", "h"))
				}
				before := h.DeepCopy()
				r.srv.calls = nil
				a, err := r.p.acquire(ctx, h, rc.refs)
				if err != nil {
					t.Fatalf("acquire's error = %v; the refusal goes in Acquired.Err", err)
				}
				if !errors.Is(a.Err, ErrChainsNotSupported) {
					t.Fatalf("Err = %v, want ErrChainsNotSupported", a.Err)
				}
				// the words say what to do, and no ref is in them: the first ref met is in the error's struct,
				// for the log line
				if !strings.Contains(a.Err.Error(), "without a Next") {
					t.Errorf("Err = %q, want it to say what to do", a.Err)
				}
				if strings.Contains(a.Err.Error(), rc.named.Name) && !strings.Contains(ErrChainsNotSupported.Error(), rc.named.Name) {
					t.Errorf("Err = %q, want no name of a ref", a.Err)
				}
				var refused chainRefused
				if !errors.As(a.Err, &refused) || refused.id != rc.named {
					t.Errorf("Err = %v, want it to hold the first ref met, %v, for the log", a.Err, rc.named)
				}
				if a.MustNotConnect == hc.established || a.Degraded != hc.established {
					t.Errorf("MustNotConnect %v, Degraded %v for a holder with established %v", a.MustNotConnect, a.Degraded, hc.established)
				}
				if len(a.Held) != 0 || len(a.Unheld) != 0 || a.RetryAfter != 0 || a.Reread || len(a.resolved) != 0 {
					t.Errorf("acquire = %+v, want nothing but the refusal", a)
				}
				if len(r.srv.calls) != 0 {
					t.Errorf("calls = %v, want none: no ref is read, or written for", r.srv.calls)
				}
				if len(r.rep.notHeld) != 0 || len(r.rep.withdrawn) != 0 {
					t.Errorf("reports %+v, want only the degraded one", r.rep)
				}
				want := []string(nil)
				if hc.established {
					// Its own reason, which no other failure has (§12).
					want = []string{"ChainsNotSupported"}
				}
				if !slices.Equal(r.rep.degraded, want) {
					t.Errorf("degraded reports = %v, want %v", r.rep.degraded, want)
				}
				if !equality.Semantic.DeepEqual(h, before) || !equality.Semantic.DeepEqual(r.get(t, widgetKey("ns", "h")), before) {
					t.Error("the holder changed")
				}
			})
		}
	}
}

// TestARefusedPassGatesWhatTheRecordNames: the gate of recorded refs runs in a
// refused pass too (§11.3), and is all of it: it asks about what the record
// names in another namespace, never about the refs, and the one write it may
// make drops a withdrawn one. So a holder that records no such ref calls
// nothing (TestAcquireRefusesAChainBeforeAnyWrite).
func TestARefusedPassGatesWhatTheRecordNames(t *testing.T) {
	ctx := context.Background()
	home, away := SecretRef("ns", "home"), SecretRef("other", "away")
	// The refs gained a chain, beside those the record names; one more, in
	// another namespace, isn't recorded.
	refused := func(t *testing.T) []Ref {
		c := targetRef("kt")
		c.Next = func(*unstructured.Unstructured) ([]Ref, error) {
			t.Error("a Next was called")
			return nil, nil
		}
		a := Ref{GroupKind: targetGK, Namespace: "other", Name: "chained", Next: c.Next}
		return []Ref{home, otherSecret(), c, a, SecretRef("other", "unrecorded")}
	}
	start := func(t *testing.T, established bool) *rig {
		t.Helper()
		r, _ := refusingRig(t)
		r.p.gateTurns = newGateTurns()
		must(r.m.Create(secretKey("ns", "home"), metav1.ObjectMeta{}))
		for _, name := range []string{"s", "away", "unrecorded"} {
			must(r.m.Create(secretKey("other", name), metav1.ObjectMeta{Annotations: map[string]string{AnnotationAllowHoldersFrom: "ns"}}))
		}
		must(r.m.Create(targetKey("kt"), metav1.ObjectMeta{}))
		if a, err := r.p.acquire(ctx, r.holder(t, "h", established), []Ref{home, otherSecret(), away}); err != nil || len(a.Held) != 3 {
			t.Fatalf("the direct pass: acquire = %+v, %v", a, err)
		}
		r.srv.calls = nil
		return r
	}
	pass := func(t *testing.T, r *rig, established bool) Acquired {
		t.Helper()
		r.srv.calls = nil
		a, err := r.p.acquire(ctx, r.get(t, widgetKey("ns", "h")), refused(t))
		if err != nil || !errors.Is(a.Err, ErrChainsNotSupported) || a.Degraded != established || a.MustNotConnect == established || len(a.Held) != 0 {
			t.Fatalf("acquire = %+v, %v; want it refused", a, err)
		}
		return a
	}
	all := SortedIDs([]ID{home.ID(), otherSecretID(), away.ID()})
	reads := []string{"get Namespace/other", "get Secret/away", "get Secret/s"}
	for _, established := range []bool{true, false} {
		t.Run(fmt.Sprintf("established %v", established), func(t *testing.T) {
			r := start(t, established)
			a := pass(t, r, established)
			if got := slices.Sorted(slices.Values(r.srv.calls)); !slices.Equal(got, reads) || len(a.Unheld) != 0 {
				t.Errorf("with consent: calls %v, unheld %+v; want only the recorded refs' reads", got, a.Unheld)
			}
			if got := chainRecord(t, r, "h"); !slices.Equal(got, all) {
				t.Errorf("with consent: record %v, want %v", got, all)
			}

			setConsent(t, r, secretKey("other", "s"), "")
			a = pass(t, r, established)
			if got := slices.Sorted(slices.Values(r.srv.calls)); !slices.Equal(got, append(slices.Clone(reads), "patch Widget/h")) {
				t.Errorf("withdrawn: calls %v; want the recorded refs' reads, and one write to the holder", got)
			}
			if want := SortedIDs([]ID{home.ID(), away.ID()}); !slices.Equal(chainRecord(t, r, "h"), want) {
				t.Errorf("withdrawn: record %v, want %v", chainRecord(t, r, "h"), want)
			}
			if u := unheldOf(t, r, "h"); len(u) != 1 || u[0].Ref != unheldRef(otherSecretID()) || u[0].Reason != UnheldConsentWithdrawn {
				t.Errorf("withdrawn: unheld list %+v", u)
			}
			if len(a.Unheld) != 1 || a.Unheld[0].Ref.ID() != otherSecretID() || a.Unheld[0].Reason != ReasonConsentWithdrawn {
				t.Errorf("withdrawn: Unheld = %+v", a.Unheld)
			}
			if !slices.Equal(r.rep.withdrawn, []ID{otherSecretID()}) || len(r.rep.notHeld) != 0 {
				t.Errorf("withdrawn %v and not held %v were reported", r.rep.withdrawn, r.rep.notHeld)
			}
			if _, err := r.p.release(ctx, "ns", all); err != nil {
				t.Fatal(err)
			}
			for k, want := range map[apimodel.Key]bool{secretKey("other", "s"): false, secretKey("other", "away"): true, secretKey("ns", "home"): true, targetKey("kt"): false} {
				if got := hasFinalizer(r.get(t, k), fNS); got != want {
					t.Errorf("%s held %v after a release, want %v", k, got, want)
				}
			}
			// And it is dropped once.
			pass(t, r, established)
			if countCalls(r.srv.calls, "patch Widget/h") != 0 {
				t.Errorf("the next pass: calls %v, want no write", r.srv.calls)
			}
		})
	}
	t.Run("a cached yes costs nothing", func(t *testing.T) {
		r := start(t, true)
		r.views = cacheOf{m: r.m}
		r.p.namespaceViews = modelNamespaces{m: r.m, known: true}
		if pass(t, r, true); len(r.srv.calls) != 0 {
			t.Errorf("calls %v, want none", r.srv.calls)
		}
	})
	t.Run("a holder that records no ref in another namespace", func(t *testing.T) {
		r := start(t, false)
		rec, err := EncodeRecord([]ID{home.ID()})
		if err != nil {
			t.Fatal(err)
		}
		data := []byte(fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`, AnnotationRefs, rec))
		if _, err := r.m.Patch(widgetKey("ns", "h"), types.MergePatchType, data); err != nil {
			t.Fatal(err)
		}
		if pass(t, r, false); len(r.srv.calls) != 0 {
			t.Errorf("calls %v, want none", r.srv.calls)
		}
	})
	t.Run("a forged record's reads are the gate's, whatever the refs name", func(t *testing.T) {
		r := start(t, false)
		forgeRecord(t, r, manySecrets("other", 200))
		pass(t, r, false)
		gets := 0
		for _, c := range r.srv.calls {
			if c != "get Namespace/other" && !strings.HasPrefix(c, "get Secret/s0") {
				t.Errorf("call %q is of neither the Namespace nor a forged ref", c)
			}
			gets++
		}
		if gets != maxGateReads+1 {
			t.Errorf("%d calls, want %d reads of Secrets and one of their Namespace", gets, maxGateReads)
		}
	})
	t.Run("the gate's write conflicts", func(t *testing.T) {
		r := start(t, true)
		setConsent(t, r, secretKey("other", "s"), "")
		stale := r.get(t, widgetKey("ns", "h"))
		if _, err := r.m.Patch(widgetKey("ns", "h"), types.MergePatchType, []byte(`{"metadata":{"labels":{"a":"b"}}}`)); err != nil {
			t.Fatal(err)
		}
		if _, err := r.p.acquire(ctx, stale, refused(t)); !errors.Is(err, ErrHolderConflict) {
			t.Errorf("acquire = %v, want ErrHolderConflict, as any A1's", err)
		}
	})
	for established, reasons := range map[bool][]string{true: {"Announce", "ChainsNotSupported"}, false: nil} {
		t.Run(fmt.Sprintf("the gate's write fails, established %v", established), func(t *testing.T) {
			r := start(t, established)
			setConsent(t, r, secretKey("other", "s"), "")
			r.rep.degraded = nil
			r.srv.before = func(op, kind, _ string) error {
				if op == "patch" && kind == "Widget" {
					return apierrors.NewServiceUnavailable("down")
				}
				return nil
			}
			a := pass(t, r, established)
			if !strings.Contains(a.Err.Error(), "down") || !slices.Equal(r.rep.degraded, reasons) {
				t.Errorf("Err %v, degraded reports %v; want both errors, and %v", a.Err, r.rep.degraded, reasons)
			}
			if !slices.Equal(chainRecord(t, r, "h"), all) {
				t.Errorf("record %v, want it as it was", chainRecord(t, r, "h"))
			}
		})
	}
}

// TestDirectRefsAreNotRefused is the control: the same rig takes a list with
// no Next, Guaranteed refs included, which stay neither recorded, held nor
// read.
func TestDirectRefsAreNotRefused(t *testing.T) {
	r, _ := refusingRig(t)
	must(r.m.Create(secretKey("ns", "direct"), metav1.ObjectMeta{}))
	must(r.m.Create(targetKey("cd"), metav1.ObjectMeta{}))
	g := Ref{GroupKind: targetGK, Namespace: "ns", Name: "cd", Guaranteed: true}
	a, err := r.p.acquire(context.Background(), r.holder(t, "h", false), []Ref{SecretRef("ns", "direct"), g})
	if err != nil || a.Err != nil || a.MustNotConnect || len(a.Held) != 1 || len(a.Unheld) != 0 {
		t.Fatalf("acquire = %+v, %v; want the Secret held", a, err)
	}
	if got := chainRecord(t, r, "h"); !slices.Equal(got, []ID{SecretRef("ns", "direct").ID()}) {
		t.Errorf("record = %v, want the Secret only", got)
	}
	if hasFinalizer(r.get(t, targetKey("cd")), fNS) {
		t.Error("the Guaranteed ref was held")
	}
}

// TestNoRefsPastTheFirstLevelWithoutANext: a ref is found inside another only
// by calling a Next, so a list that passes the refusal is the whole chain:
// over random lists of every kind of direct ref, nothing is resolved, no
// content is read, and the record, the held and the unheld refs are all from
// the list.
func TestNoRefsPastTheFirstLevelWithoutANext(t *testing.T) {
	rng := rand.New(rand.NewSource(1)) // #nosec G404 -- a test's reproducible choices
	pool := []Ref{
		SecretRef("ns", "here"), SecretRef("ns", "missing"), SecretRef("ns", "deleting"),
		SecretRef("other", "s"), SecretRef("other", "consents"), SecretRef("other", "missing"),
		{GroupKind: targetGK, Namespace: "ns", Name: "kt"},
		{GroupKind: targetGK, Namespace: "ns", Name: "cd", Guaranteed: true},
		{GroupKind: targetGK, Namespace: "other", Name: "away"},
	}
	for i := range 200 {
		r, set := refusingRig(t)
		if rng.Intn(4) == 0 {
			*set = parseDisown(targetGK.Kind + "." + targetGK.Group)
		}
		for _, k := range []apimodel.Key{secretKey("ns", "here"), secretKey("other", "s"), targetKey("kt"), targetKey("cd")} {
			must(r.m.Create(k, metav1.ObjectMeta{}))
		}
		must(r.m.Create(secretKey("other", "consents"), metav1.ObjectMeta{Annotations: map[string]string{AnnotationAllowHoldersFrom: "ns"}}))
		must(r.m.Create(secretKey("ns", "deleting"), metav1.ObjectMeta{Finalizers: []string{"example.com/keep"}}))
		must(r.m.Delete(secretKey("ns", "deleting")))
		var refs []Ref
		named := map[ID]bool{}
		for range 1 + rng.Intn(6) {
			ref := pool[rng.Intn(len(pool))]
			refs = append(refs, ref)
			named[ref.ID()] = true
		}
		h := r.holder(t, "h", rng.Intn(2) == 0)
		a, err := r.p.acquire(context.Background(), h, refs)
		if err != nil || errors.Is(a.Err, ErrChainsNotSupported) {
			t.Fatalf("list %d %v: acquire = %+v, %v", i, refs, a, err)
		}
		got := slices.Clone(chainRecord(t, r, "h"))
		for _, ref := range a.Held {
			got = append(got, ref.ID())
		}
		for _, u := range a.Unheld {
			got = append(got, u.Ref.ID())
		}
		for _, id := range got {
			if !named[id] {
				t.Errorf("list %d %v: %s isn't in it", i, refs, id)
			}
		}
		if len(a.resolved) != 0 {
			t.Errorf("list %d %v: %d objects resolved", i, refs, len(a.resolved))
		}
	}
}

// TestARefusedChainKeepsWhatItHeld: a holder that holds refs, through a chain
// under an older build or directly before its refs gained one, keeps its
// record, so a release keeps both objects; its deletion still ends in Forget
// and releases both; and once its refs have no Next, a pass writes the exact
// record again.
func TestARefusedChainKeepsWhatItHeld(t *testing.T) {
	ctx := context.Background()
	ids := SortedIDs([]ID{targetID("kt"), SecretRef("ns", "kubeconfig").ID()})
	setup := func(t *testing.T, established bool) *rig {
		r, fc := chainRig(t)
		r.target(fc, "kt", "Secret", "kubeconfig")
		must(r.m.Create(secretKey("ns", "kubeconfig"), metav1.ObjectMeta{}))
		if a, err := r.p.acquire(ctx, r.holder(t, "h", established), []Ref{targetRef("kt")}); err != nil || len(a.Held) != 2 {
			t.Fatalf("the older build's pass: acquire = %+v, %v", a, err)
		}
		r.p.followChains = false
		r.p.contents = noContents{t}
		return r
	}
	release := func(t *testing.T, r *rig) (target, secret bool) {
		t.Helper()
		if _, err := r.p.release(ctx, "ns", ids); err != nil {
			t.Fatal(err)
		}
		return hasFinalizer(r.get(t, targetKey("kt")), fNS), hasFinalizer(r.get(t, secretKey("ns", "kubeconfig")), fNS)
	}
	held := func(t *testing.T, r *rig, when string) {
		t.Helper()
		if got := chainRecord(t, r, "h"); !slices.Equal(got, ids) {
			t.Errorf("%s: record = %v, want %v as it was", when, got, ids)
		}
		if target, secret := release(t, r); !target || !secret {
			t.Errorf("%s: the Target held %v, the Secret %v; a release took what the record names", when, target, secret)
		}
	}
	t.Run("established, then deleted", func(t *testing.T) {
		r := setup(t, true)
		for range 2 {
			a, err := r.p.acquire(ctx, r.get(t, widgetKey("ns", "h")), []Ref{targetRef("kt")})
			if err != nil || !a.Degraded || a.MustNotConnect || !errors.Is(a.Err, ErrChainsNotSupported) {
				t.Fatalf("acquire = %+v, %v", a, err)
			}
			held(t, r, "after a refused pass")
		}
		must(r.m.Delete(widgetKey("ns", "h")))
		h := r.get(t, widgetKey("ns", "h"))
		a, err := r.p.acquire(ctx, h, []Ref{targetRef("kt")})
		if err != nil || !a.Degraded || a.MustNotConnect {
			t.Fatalf("the deletion pass: acquire = %+v, %v; want it to proceed", a, err)
		}
		held(t, r, "while deleting")
		if !r.p.forget(h) {
			t.Fatal("Forget changed nothing")
		}
		if _, err := r.m.Patch(widgetKey("ns", "h"), types.MergePatchType, finalizerPatch(h, false)); err != nil {
			t.Fatal(err)
		}
		if target, secret := release(t, r); target || secret {
			t.Errorf("after the deletion: the Target held %v, the Secret %v, want both released", target, secret)
		}
	})
	t.Run("not established yet", func(t *testing.T) {
		r := setup(t, false)
		a, err := r.p.acquire(ctx, r.get(t, widgetKey("ns", "h")), []Ref{targetRef("kt")})
		if err != nil || !a.MustNotConnect || a.Degraded {
			t.Fatalf("acquire = %+v, %v", a, err)
		}
		held(t, r, "after a refused pass")
		// It never got its finalizer, so its deletion is immediate.
		must(r.m.Delete(widgetKey("ns", "h")))
		if target, secret := release(t, r); target || secret {
			t.Errorf("after the deletion: the Target held %v, the Secret %v, want both released", target, secret)
		}
	})
	t.Run("the refs name the Secret directly", func(t *testing.T) {
		r := setup(t, true)
		a, err := r.p.acquire(ctx, r.get(t, widgetKey("ns", "h")), []Ref{SecretRef("ns", "kubeconfig")})
		if err != nil || a.Err != nil || len(a.Held) != 1 {
			t.Fatalf("acquire = %+v, %v", a, err)
		}
		if got := chainRecord(t, r, "h"); !slices.Equal(got, []ID{SecretRef("ns", "kubeconfig").ID()}) {
			t.Errorf("record = %v, want the Secret only", got)
		}
		if target, secret := release(t, r); target || !secret {
			t.Errorf("the Target held %v, the Secret %v; want the Target released and the Secret kept", target, secret)
		}
	})
}

// TestBeforeEstablishRefusesAChain: BeforeEstablish never establishes a
// holder whose pass was refused, nor holds a Missing ref with a Next an
// Acquired built by hand names.
func TestBeforeEstablishRefusesAChain(t *testing.T) {
	ctx := context.Background()
	t.Run("after a refused pass", func(t *testing.T) {
		r, _ := refusingRig(t)
		h := r.holder(t, "h", false)
		a, err := r.p.acquire(ctx, h, []Ref{targetRef("kt")})
		if err != nil {
			t.Fatal(err)
		}
		if err := r.p.beforeEstablish(ctx, h, a); !errors.Is(err, ErrChainsNotSupported) {
			t.Errorf("beforeEstablish = %v, want ErrChainsNotSupported", err)
		}
		if len(r.srv.calls) != 0 {
			t.Errorf("calls = %v, want none", r.srv.calls)
		}
	})
	t.Run("an Acquired built by hand", func(t *testing.T) {
		r, _ := refusingRig(t)
		must(r.m.Create(secretKey("ns", "s"), metav1.ObjectMeta{}))
		must(r.m.Create(targetKey("kt"), metav1.ObjectMeta{}))
		h := r.holder(t, "h", false)
		r.srv.calls = nil
		a := Acquired{Unheld: []Unheld{{Ref: SecretRef("ns", "s"), Reason: ReasonMissing}, {Ref: targetRef("kt"), Reason: ReasonMissing}}}
		if err := r.p.beforeEstablish(ctx, h, a); !errors.Is(err, ErrChainsNotSupported) {
			t.Errorf("beforeEstablish = %v, want ErrChainsNotSupported", err)
		}
		if len(r.srv.calls) != 0 {
			t.Errorf("calls = %v, want none", r.srv.calls)
		}
	})
	t.Run("control: a direct Missing ref that appeared is held", func(t *testing.T) {
		r, _ := refusingRig(t)
		h := r.holder(t, "h", false)
		a, err := r.p.acquire(ctx, h, []Ref{SecretRef("ns", "s")})
		if err != nil || len(a.Unheld) != 1 {
			t.Fatalf("acquire = %+v, %v", a, err)
		}
		must(r.m.Create(secretKey("ns", "s"), metav1.ObjectMeta{}))
		if err := r.p.beforeEstablish(ctx, h, a); err != nil {
			t.Fatal(err)
		}
		if !hasFinalizer(r.get(t, secretKey("ns", "s")), fNS) {
			t.Error("the Secret that appeared isn't held")
		}
	})
}

// TestTheTrackerRefusesChains: a Tracker as Track builds it refuses a chain
// with no API call, records CredentialUseDegraded on an established holder,
// and takes the holder out of the missing-ref prober, which would otherwise
// enqueue it every tick for a ref no pass of it can hold.
func TestTheTrackerRefusesChains(t *testing.T) {
	ctx := context.Background()
	holder := holderObject("ns", "h")
	r := newFakeRig(t, holder, namespaceObject("ns"))
	tr := r.track(t, widgetGK)
	r.setRefs("h", SecretRef("ns", "gone"))
	if a, err := tr.Acquire(ctx, r.currentHolder(t)); err != nil || len(a.Unheld) != 1 {
		t.Fatalf("a direct pass: Acquire = %+v, %v", a, err)
	}
	later := r.clk.Now().Add(time.Hour)
	if len(tr.missing.due(later)) != 1 {
		t.Fatal("the prober doesn't wait for the Missing ref")
	}
	r.takeEvents()

	chained := SecretRef("ns", "outer")
	chained.Next = func(*unstructured.Unstructured) ([]Ref, error) {
		t.Error("the Next was called")
		return nil, nil
	}
	r.setRefs("h", SecretRef("ns", "gone"), chained)
	r.md.ClearActions()
	r.dyn.ClearActions()
	before := r.currentHolder(t)
	a, err := tr.Acquire(ctx, before.DeepCopy())
	if err != nil || !a.Degraded || a.MustNotConnect || !errors.Is(a.Err, ErrChainsNotSupported) {
		t.Fatalf("Acquire = %+v, %v; want Degraded with ErrChainsNotSupported", a, err)
	}
	if got := append(r.md.Actions(), r.dyn.Actions()...); len(got) != 0 {
		t.Errorf("API calls %v, want none", got)
	}
	if !ReadRecord(before).Names(SecretRef("ns", "gone").ID()) || !equality.Semantic.DeepEqual(r.currentHolder(t), before) {
		t.Errorf("the holder is now %v, want it as it was, its record with it", r.currentHolder(t).Annotations)
	}
	if strings.Contains(ErrChainsNotSupported.Error(), "outer") {
		t.Fatal("control: the fixed words hold the name the test looks for")
	}
	if got := r.takeEvents(); len(got) != 1 || !strings.Contains(got[0], EventDegraded) || !strings.Contains(got[0], "without a Next") || strings.Contains(got[0], "outer") {
		t.Errorf("events = %q, want one %s with the fixed words of the refusal and no ref", got, EventDegraded)
	}
	if due := tr.missing.due(later); len(due) != 0 {
		t.Errorf("the prober still waits for %v", due)
	}
}

// TestARefusedChainIsReportedOnce: the refusal lasts until the provider or the
// object changes, so its event and its log line are recorded once per holder,
// not every time the event throttle lets one through, until a pass of it isn't
// degraded, or it is forgotten; the counter counts every pass. Another failure
// before it doesn't hide it, and another after it is reported as ever.
func TestARefusedChainIsReportedOnce(t *testing.T) {
	ctx := context.Background()
	r := newFakeRig(t, holderObject("ns", "h"), namespaceObject("ns"))
	log := &warnCount{Logger: logging.NewNopLogger()}
	chained := SecretRef("ns", "outer")
	chained.Next = func(*unstructured.Unstructured) ([]Ref, error) { return nil, nil }
	var refs []Ref
	var refsErr error
	o := r.options(widgetGK)
	o.Logger = log
	o.Refs = func(metav1.Object) ([]Ref, error) { return refs, refsErr }
	tr, err := r.s.Track(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	degraded := 0
	pass := func(what string, names []Ref, namesErr error, events int, lines int64) {
		t.Helper()
		refs, refsErr = names, namesErr
		a, err := tr.Acquire(ctx, r.currentHolder(t))
		if err != nil {
			t.Fatal(err)
		}
		if a.Degraded {
			degraded++
		}
		if got := r.takeEvents(); len(got) != events {
			t.Errorf("%s: events %q, want %d", what, got, events)
		}
		if got := log.n.Load(); got != lines {
			t.Errorf("%s: %d log lines in all, want %d", what, got, lines)
		}
		r.clk.Step(2 * eventThrottle)
	}
	list := []Ref{chained}
	pass("another failure", nil, errors.New("boom"), 1, 1)
	pass("refused", list, nil, 1, 2)
	for range 3 {
		pass("still refused, past the throttle", list, nil, 0, 2)
	}
	pass("another failure again, past the throttle", nil, errors.New("boom"), 1, 2)
	pass("refused still, since no pass was whole", list, nil, 0, 2)
	pass("a whole pass", nil, nil, 0, 2)
	pass("refused again", list, nil, 1, 3)
	tr.Forget(r.currentHolder(t))
	pass("refused after Forget", list, nil, 1, 4)
	if got := r.metrics.count("degraded " + kindLabel(widgetGK)); got != degraded || degraded != 9 {
		t.Errorf("%d degraded passes counted, of %d", got, degraded)
	}
	holderHandler{tr}.OnDelete(holderObject("ns", "h"))
	tr.refused.mu.Lock()
	defer tr.refused.mu.Unlock()
	if len(tr.refused.m) != 0 {
		t.Errorf("%v is still remembered after the holder went", tr.refused.m)
	}
}

// TestARefusedChainsGateFailureIsReported: a refusal alone is reported once,
// and a gate that fails in a refused pass is reported as any failure, however
// long ago the refusal was: a Secret stays held against its owner meanwhile.
func TestARefusedChainsGateFailureIsReported(t *testing.T) {
	ctx := context.Background()
	secret := plainSecret("other", "s")
	secret.Annotations = map[string]string{AnnotationAllowHoldersFrom: "ns"}
	r := newFakeRig(t, holderObject("ns", "h", otherSecretID()), namespaceObject("ns"), namespaceObject("other"), secret)
	failing := false
	r.md.PrependReactor("patch", "widgets", func(clienttesting.Action) (bool, runtime.Object, error) {
		if failing {
			return true, nil, apierrors.NewServiceUnavailable("the A1 is down")
		}
		return false, nil, nil
	})
	log := &warnCount{Logger: logging.NewNopLogger()}
	chained := SecretRef("ns", "outer")
	chained.Next = func(*unstructured.Unstructured) ([]Ref, error) { return nil, nil }
	o := r.options(widgetGK)
	o.Logger = log
	o.Refs = func(metav1.Object) ([]Ref, error) { return []Ref{chained}, nil }
	tr, err := r.s.Track(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	// pass is one pass, its events, which each say every one of says, and the
	// reasons it counted.
	pass := func(what string, events int, lines int64, reasons []string, says ...string) {
		t.Helper()
		r.metrics.mu.Lock()
		r.metrics.reasons = nil
		r.metrics.mu.Unlock()
		a, err := tr.Acquire(ctx, r.currentHolder(t))
		if err != nil || !a.Degraded || !errors.Is(a.Err, ErrChainsNotSupported) {
			t.Fatalf("%s: Acquire = %+v, %v; want it refused", what, a, err)
		}
		got := r.takeEvents()
		degraded := slices.DeleteFunc(slices.Clone(got), func(e string) bool { return !strings.Contains(e, EventDegraded) })
		if len(degraded) != events {
			t.Errorf("%s: events %q, want %d of %s", what, got, events, EventDegraded)
		}
		for _, e := range degraded {
			for _, s := range says {
				if !strings.Contains(e, s) {
					t.Errorf("%s: event %q doesn't say %q", what, e, s)
				}
			}
			if strings.Contains(e, "outer") || strings.Contains(e, "the A1 is down") {
				t.Errorf("%s: event %q shows the ref or the server's own words", what, e)
			}
		}
		if n := log.n.Load(); n != lines {
			t.Errorf("%s: %d log lines in all, want %d", what, n, lines)
		}
		r.metrics.mu.Lock()
		defer r.metrics.mu.Unlock()
		if !slices.Equal(r.metrics.reasons, reasons) {
			t.Errorf("%s: counted %v, want %v", what, r.metrics.reasons, reasons)
		}
	}
	recorded := func() bool { return ReadRecord(r.currentHolder(t)).Names(otherSecretID()) }
	alone, both := []string{"ChainsNotSupported"}, []string{"Announce", "ChainsNotSupported"}

	pass("Monday, refused", 1, 1, alone, "without a Next")
	r.clk.Step(24 * time.Hour)
	pass("later, refused", 0, 1, alone)

	withdrawn := plainSecret("other", "s")
	if err := r.md.Tracker().Update(secretsGVR, withdrawn, "other"); err != nil {
		t.Fatal(err)
	}
	failing = true
	pass("Tuesday, the gate's A1 fails", 1, 2, both, "503 ServiceUnavailable", "without a Next")
	pass("again, within the throttle", 0, 2, both)
	for range 3 {
		r.clk.Step(2 * eventThrottle)
		pass("again, past the throttle", 1, 2, both, "503 ServiceUnavailable")
	}
	if !recorded() {
		t.Fatal("the withdrawn ref was dropped though its A1 failed: the case shows nothing")
	}

	failing = false
	r.clk.Step(2 * eventThrottle)
	pass("the A1 goes through", 0, 2, alone)
	if recorded() {
		t.Error("the withdrawn ref is still recorded")
	}
	r.clk.Step(2 * eventThrottle)
	pass("refused still", 0, 2, alone)
}

// TestARefusalOfALongName: the ref may have a long name. The refusal's event is
// recorded once, so its note must fit: at most 1,024 bytes, or the API server
// refuses it and the holder never says why. The note has the fixed words of the
// refusal and nothing of the ref's name, and the log line has the ref whole. A
// gate that failed too is said beside it, by its code and reason.
func TestARefusalOfALongName(t *testing.T) {
	const noteMax = 1024
	ctx := context.Background()
	for what, name := range map[string]string{
		"a name that fits":       "outer",
		"900 bytes":              strings.Repeat("n", 900),
		"250,000 bytes":          strings.Repeat("n", 250_000),
		"more bytes than runes":  strings.Repeat("é", 900),
		"lines, and 4,000 bytes": strings.Repeat("a\nb", 1500),
	} {
		for _, gateFails := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, the gate fails %v", what, gateFails), func(t *testing.T) {
				r := newFakeRig(t, holderObject("ns", "h", otherSecretID()), namespaceObject("ns"), namespaceObject("other"), plainSecret("other", "s"))
				if gateFails {
					r.md.PrependReactor("patch", "widgets", func(clienttesting.Action) (bool, runtime.Object, error) {
						return true, nil, apierrors.NewServiceUnavailable("the A1 is down")
					})
				}
				log := &warnings{}
				chained := SecretRef("ns", name)
				chained.Next = func(*unstructured.Unstructured) ([]Ref, error) { return nil, nil }
				o := r.options(widgetGK)
				o.Logger = log
				o.Refs = func(metav1.Object) ([]Ref, error) { return []Ref{chained}, nil }
				tr, err := r.s.Track(ctx, o)
				if err != nil {
					t.Fatal(err)
				}
				a, err := tr.Acquire(ctx, r.currentHolder(t))
				if err != nil || !a.Degraded || !errors.Is(a.Err, ErrChainsNotSupported) {
					t.Fatalf("Acquire = Degraded %v, %v; want it refused", a.Degraded, err)
				}
				var notes []string
				for _, e := range r.takeEvents() {
					if note, ok := strings.CutPrefix(e, "Warning "+EventDegraded+" "); ok {
						notes = append(notes, note)
					}
				}
				if len(notes) != 1 {
					t.Fatalf("%d events of %s, want one", len(notes), EventDegraded)
				}
				note := notes[0]
				if len(note) > noteMax {
					t.Errorf("a note of %d bytes, over the API server's %d", len(note), noteMax)
				}
				// the probe is the start of the name: ten runes of it, which the fixed words don't hold
				probe := string([]rune(name)[:min(10, len([]rune(name)))])
				if strings.Contains(ErrChainsNotSupported.Error(), probe) {
					t.Fatalf("control: the fixed words hold %q, the probe for the name", probe)
				}
				if !strings.Contains(note, "without a Next") {
					t.Errorf("the note %.600q doesn't say what to do", note)
				}
				if strings.Contains(note, probe) || strings.Contains(note, "/Secret/ns/") {
					t.Errorf("the note %.600q shows the ref", note)
				}
				if strings.Contains(note, "\n") { // one line: the joined errors are separated by a semicolon
					t.Errorf("the note %.600q has a line break", note)
				}
				if gateFails && (!strings.Contains(note, "503 ServiceUnavailable") || strings.Contains(note, "the A1 is down")) {
					t.Errorf("the note %.600q doesn't say by code and reason why the gate failed, or shows the server's words", note)
				}
				if len(log.got) != 1 || !strings.Contains(log.got[0], chained.ID().String()) {
					t.Errorf("%d log lines, or one that cuts the ref", len(log.got))
				}
			})
		}
	}
}

// refusedGauge keeps credentialuse_refused_holders' last value.
type refusedGauge struct {
	NopMetrics
	mu  sync.Mutex
	got []int
}

func (g *refusedGauge) RefusedHolders(_ string, n int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.got = append(g.got, n)
}

func (g *refusedGauge) last() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.got) == 0 {
		return -1
	}
	return g.got[len(g.got)-1]
}

// TestTheRefusedHoldersGauge: credentialuse_refused_holders counts the holders
// whose last pass was refused, new or established, once each (§12; decided
// 2026-11-25). A pass that isn't refused, a failed one included, Forget and the
// holder's deletion take one off.
func TestTheRefusedHoldersGauge(t *testing.T) {
	ctx := context.Background()
	h1, h2, h3 := holderObject("ns", "h1"), holderObject("ns", "h2"), holderObject("ns", "h3")
	h3.Finalizers = nil // a new holder
	r := newFakeRig(t, h1, h2, h3, namespaceObject("ns"))
	g := &refusedGauge{}
	failing := map[string]bool{}
	o := r.options(widgetGK)
	o.Metrics = g
	o.Refs = func(obj metav1.Object) ([]Ref, error) {
		if failing[obj.GetName()] {
			return nil, errors.New("boom")
		}
		return r.refsOf(obj)
	}
	tr, err := r.s.Track(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	chained := SecretRef("ns", "outer")
	chained.Next = func(*unstructured.Unstructured) ([]Ref, error) { return nil, nil }
	get := func(name string) *metav1.PartialObjectMetadata {
		t.Helper()
		obj, err := r.md.Tracker().Get(widgetsGVR, "ns", name)
		if err != nil {
			t.Fatal(err)
		}
		return obj.(*metav1.PartialObjectMetadata).DeepCopy()
	}
	pass := func(name string, refused bool, want int) {
		t.Helper()
		if refused {
			r.setRefs(name, SecretRef("ns", "direct"), chained)
		} else {
			r.setRefs(name)
		}
		if _, err := tr.Acquire(ctx, get(name)); err != nil {
			t.Fatal(err)
		}
		if got := g.last(); got != want {
			t.Errorf("after %s's pass (refused %v): gauge %d, want %d", name, refused, got, want)
		}
	}
	pass("h1", true, 1)
	pass("h1", true, 1)
	pass("h2", true, 2)
	pass("h3", true, 3)
	pass("h1", false, 2)
	failing["h2"] = true
	pass("h2", false, 1)
	failing["h2"] = false
	pass("h2", true, 2)
	tr.Forget(get("h2"))
	if got := g.last(); got != 1 {
		t.Errorf("after Forget: gauge %d, want 1", got)
	}
	holderHandler{tr}.OnDelete(get("h3"))
	if got := g.last(); got != 0 {
		t.Errorf("after the deletion: gauge %d, want 0", got)
	}
}

// TestTheRefusedHoldersGaugeOfAReplacedHolder: a holder deleted and created
// again under its name in a watch's gap comes as an update to a new UID, with
// no deletion: the old UID is forgotten there too, so it counts once. And a
// Track that rebinds the sinks gives the new metrics the gauge at once.
func TestTheRefusedHoldersGaugeOfAReplacedHolder(t *testing.T) {
	ctx := context.Background()
	old := holderObject("ns", "h")
	r := newFakeRig(t, old, namespaceObject("ns"))
	g := &refusedGauge{}
	o := r.options(widgetGK)
	o.Metrics = g
	tr, err := r.s.Track(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	chained := SecretRef("ns", "outer")
	chained.Next = func(*unstructured.Unstructured) ([]Ref, error) { return nil, nil }
	r.setRefs("h", chained)
	if _, err := tr.Acquire(ctx, old.DeepCopy()); err != nil || g.last() != 1 {
		t.Fatalf("Acquire: %v; gauge %d, want 1", err, g.last())
	}
	replaced := holderObject("ns", "h")
	replaced.UID = "w-ns-h-again"
	if err := r.md.Tracker().Update(widgetsGVR, replaced, "ns"); err != nil {
		t.Fatal(err)
	}
	holderHandler{tr}.OnUpdate(old, replaced)
	if got := g.last(); got != 0 {
		t.Errorf("after the update to a new UID: gauge %d, want 0", got)
	}
	if !tr.refused.first(consentKey{holder: old.UID}) || !tr.degradedLogged.first(consentKey{holder: old.UID}) {
		t.Error("the old UID's reports are still remembered")
	}
	if _, err := tr.Acquire(ctx, replaced.DeepCopy()); err != nil || g.last() != 1 {
		t.Errorf("the new holder's refused pass: %v; gauge %d, want 1", err, g.last())
	}

	rebound := &refusedGauge{}
	o.Metrics = rebound
	if again, err := r.s.Track(ctx, o); err != nil || again != tr {
		t.Fatalf("a second Track = %v, %v; want the same tracker", again, err)
	}
	if got := rebound.last(); got != 1 {
		t.Errorf("the rebound metrics' gauge %d, want 1 at once", got)
	}
}

// TestARefusedPassOverAnUnparseableRecord: a refused pass writes nothing, so a
// record that can't be parsed stays so, and keeps what it held, as for a paused
// holder (§4, §11.3): only a pass that reaches its last A1 writes a valid one.
func TestARefusedPassOverAnUnparseableRecord(t *testing.T) {
	ctx := context.Background()
	r, _ := refusingRig(t)
	must(r.m.Create(secretKey("ns", "s"), metav1.ObjectMeta{Finalizers: []string{fNS}, Annotations: map[string]string{fNS: "epoch-x"}}))
	must(r.m.Create(widgetKey("ns", "h"), metav1.ObjectMeta{Finalizers: ownerFinalizers, Annotations: map[string]string{AnnotationRefs: "oops"}}))
	chained := SecretRef("ns", "s")
	chained.Next = func(*unstructured.Unstructured) ([]Ref, error) { return nil, nil }
	for range 2 {
		r.srv.calls = nil
		a, err := r.p.acquire(ctx, r.get(t, widgetKey("ns", "h")), []Ref{chained})
		if err != nil || !a.Degraded || !errors.Is(a.Err, ErrChainsNotSupported) {
			t.Fatalf("acquire = %+v, %v; want it refused", a, err)
		}
		if len(r.srv.calls) != 0 {
			t.Errorf("calls %v, want none: the record names nothing to ask about", r.srv.calls)
		}
		if got := r.get(t, widgetKey("ns", "h")).Annotations[AnnotationRefs]; got != "oops" {
			t.Errorf("record %q, want it as it was", got)
		}
	}
	if _, err := r.p.release(ctx, "ns", []ID{SecretRef("ns", "s").ID()}); err != nil {
		t.Fatal(err)
	}
	if !hasFinalizer(r.get(t, secretKey("ns", "s")), fNS) {
		t.Error("a release took what the unparseable record counts as used")
	}
}

// TestFollowChainsReachesTheTracker: the switch the chain tests set is the
// only difference between a tracker that refuses a chain and one that follows
// it, here through a Guaranteed ref's lister.
func TestFollowChainsReachesTheTracker(t *testing.T) {
	ctx := context.Background()
	for _, follow := range []bool{false, true} {
		t.Run(fmt.Sprintf("follow %v", follow), func(t *testing.T) {
			reads := 0
			cm := schema.GroupKind{Kind: "ConfigMap"}
			r := newFakeRigWith(t, SharedOptions{Listers: map[schema.GroupKind]Lister{cm: func(ns, name string) (*unstructured.Unstructured, error) {
				reads++
				u := &unstructured.Unstructured{Object: map[string]any{}}
				u.SetNamespace(ns)
				u.SetName(name)
				return u, nil
			}}}, holderObject("ns", "h"), namespaceObject("ns"))
			if follow {
				r.s.FollowChains()
			}
			tr := r.track(t, widgetGK)
			ref := Ref{GroupKind: cm, Namespace: "ns", Name: "config", Guaranteed: true, Next: func(*unstructured.Unstructured) ([]Ref, error) {
				return []Ref{SecretRef("ns", "behind")}, nil
			}}
			r.setRefs("h", ref)
			a, err := tr.Acquire(ctx, r.currentHolder(t))
			if err != nil {
				t.Fatal(err)
			}
			_, ok := Resolved(WithResolved(ctx, a), ref)
			names := ReadRecord(r.currentHolder(t)).Names(SecretRef("ns", "behind").ID())
			if refused := errors.Is(a.Err, ErrChainsNotSupported); refused == follow || ok != follow || names != follow || (reads > 0) != follow {
				t.Errorf("refused %v, resolved %v, recorded %v, reads %d, with the switch %v", refused, ok, names, reads, follow)
			}
		})
	}
}

// TestNothingInProductionFollowsChains: no non-test file of this package, or
// of reconcilertest, turns its switch on. The switches are unexported, so
// nothing outside the two packages can; inside, the one place that sets one
// copies the tests' hook, whose zero value refuses.
func TestNothingInProductionFollowsChains(t *testing.T) {
	var names []string
	for _, dir := range []string{".", "../reconciler/reconcilertest"} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), ".go") && !strings.HasSuffix(e.Name(), "_test.go") {
				names = append(names, filepath.Join(dir, e.Name()))
			}
		}
	}
	fset := token.NewFileSet()
	src := func(n ast.Node) string {
		var b strings.Builder
		_ = printer.Fprint(&b, fset, n)
		return b.String()
	}
	isSwitch := func(e ast.Expr) bool {
		switch e := e.(type) {
		case *ast.Ident:
			return e.Name == "followChains"
		case *ast.SelectorExpr:
			return e.Sel.Name == "followChains"
		}
		return false
	}
	copies, fields, vars := 0, 0, 0
	for _, name := range names {
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.Field:
				for _, name := range n.Names {
					if name.Name == "followChains" {
						fields++
					}
				}
			case *ast.ValueSpec:
				for _, name := range n.Names {
					if name.Name == "followChains" {
						vars++
						if len(n.Values) != 0 {
							t.Errorf("%s: %s", fset.Position(n.Pos()), src(n))
						}
					}
				}
			case *ast.AssignStmt:
				for _, l := range n.Lhs {
					if isSwitch(l) {
						t.Errorf("%s: %s", fset.Position(n.Pos()), src(n))
					}
				}
			case *ast.UnaryExpr:
				if n.Op == token.AND && isSwitch(n.X) {
					t.Errorf("%s: %s", fset.Position(n.Pos()), src(n))
				}
			case *ast.KeyValueExpr:
				if !isSwitch(n.Key) {
					break
				}
				copies++
				if v := src(n.Value); v != "s.hooks.followChains" {
					t.Errorf("%s: %s, want the tests' hook", fset.Position(n.Pos()), src(n))
				}
			}
			return true
		})
	}
	if copies != 1 || fields != 2 || vars != 1 {
		t.Errorf("%d copies of the hook, %d fields and %d variables, want 1, 2 and 1: the check no longer sees the code it guards", copies, fields, vars)
	}
}
