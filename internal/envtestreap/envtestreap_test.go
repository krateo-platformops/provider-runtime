// The first test is copied from krateo-platformops/core-provider@1a52a40d
// go/core-provider/internal/envtestreap, with its bystander reaped so that the
// test observes a real death; the second replaces core-provider's site check
// with one for this module.

package envtestreap

import (
	"go/ast"
	"go/types"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/tools/go/packages"
)

func pidAlive(pid int) bool { return syscall.Kill(pid, 0) == nil }

// bystander is a process the reaper must never touch.
func bystander(t *testing.T) *exec.Cmd {
	t.Helper()
	c := exec.Command("sleep", "600")
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Process.Kill(); _ = c.Wait() })
	return c
}

// TestReaperIgnoresRecycledPID: a target whose start time no longer matches
// (a recycled PID) is not signalled.
//
// The bystander is reaped by a goroutine, so its death is observed through
// Wait returning, not through kill(pid, 0): a killed but unreaped child stays
// a zombie, and a zombie still answers kill(pid, 0) and still shows a start
// time, which would let a reaper that signals a recycled PID pass this test.
func TestReaperIgnoresRecycledPID(t *testing.T) {
	by := bystander(t)
	exited := make(chan struct{})
	go func() { _ = by.Wait(); close(exited) }()

	tg := target{pid: by.Process.Pid, start: "Thu Jan  1 00:00:00 1970"}
	terminate([]target{tg})
	select {
	case <-exited:
		t.Fatal("terminate signalled a PID whose start time did not match")
	case <-time.After(time.Second):
	}

	real := target{pid: by.Process.Pid, start: startTime(by.Process.Pid)}
	if real.start == "" {
		t.Fatal("cannot read start time")
	}
	terminate([]target{real})
	select {
	case <-exited:
	case <-time.After(10 * time.Second):
		t.Fatal("terminate did not stop a matching target")
	}
}

const (
	envtestPkg = "sigs.k8s.io/controller-runtime/pkg/envtest"
	// envtestInternal is the prefix of controller-runtime's internal control
	// plane packages (ControlPlane, APIServer, Etcd and their process state).
	envtestInternal = "sigs.k8s.io/controller-runtime/pkg/internal/testing/"
)

// TestEverySiteUsesTheHelper: no Go file of this module outside
// internal/envtestreap uses the Start or Stop method of an envtest.Environment
// or of one of controller-runtime's internal control-plane types (ControlPlane,
// APIServer, Etcd, ...), whether it is called or taken as a method value. They
// must call envtestreap.Start / envtestreap.Stop, or a killed test run leaves a
// kube-apiserver and etcd behind.
//
// It is type-checked: the whole module is loaded with its tests, so a receiver
// declared in another file or package, returned by a function, reached through
// a field, or imported under an alias or dot is still found. Build tags that
// hide a file from the default build are listed in buildTags.
func TestEverySiteUsesTheHelper(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	helperDir := filepath.Join(root, "internal", "envtestreap") + string(filepath.Separator)

	cfg := &packages.Config{
		Dir:        root,
		Tests:      true,
		BuildFlags: []string{"-tags=" + strings.Join(buildTags, ",")},
		Mode:       packages.NeedName | packages.NeedFiles | packages.NeedSyntax | packages.NeedTypes | packages.NeedTypesInfo | packages.NeedImports | packages.NeedDeps,
	}
	pkgs, err := packages.Load(cfg, "./...")
	if err != nil {
		t.Fatal(err)
	}

	found := map[string]bool{} // "file:line:col: what", deduplicated across test variants
	sites := 0                 // Start/Stop uses of a control-plane type seen anywhere, the helper included
	for _, p := range pkgs {
		for _, e := range p.Errors {
			t.Errorf("loading %s: %v", p.PkgPath, e)
		}
		for _, f := range p.Syntax {
			ast.Inspect(f, func(n ast.Node) bool {
				sel, ok := n.(*ast.SelectorExpr)
				if !ok || (sel.Sel.Name != "Start" && sel.Sel.Name != "Stop") {
					return true
				}
				s := p.TypesInfo.Selections[sel]
				if s == nil || !controlPlaneMethod(s) {
					return true
				}
				pos := p.Fset.Position(sel.Pos())
				sites++
				if !strings.HasPrefix(pos.Filename, helperDir) {
					found[pos.String()+": "+types.ExprString(sel)] = true
				}
				return true
			})
		}
	}
	if sites == 0 {
		t.Fatal("found no Start/Stop of an envtest control-plane type: the walk is vacuous")
	}
	var msgs []string
	for m := range found {
		msgs = append(msgs, m)
	}
	sort.Strings(msgs)
	for _, m := range msgs {
		t.Errorf("%s: direct Start/Stop on an envtest type; use envtestreap.Start/Stop", m)
	}
}

// buildTags are the build tags this module uses to hide Go files from the
// default build and that can hold an envtest site (hack/envtest-up: smoke).
var buildTags = []string{"smoke"}

// controlPlaneMethod reports whether the selection is a method of an
// envtest.Environment or of a controller-runtime internal control-plane type,
// by its receiver type, by the type that declares the method (a promoted
// method of an embedded field), or by the type's element or pointer base.
func controlPlaneMethod(s *types.Selection) bool {
	if s.Kind() != types.MethodVal && s.Kind() != types.MethodExpr {
		return false
	}
	if namedInControlPlane(s.Recv()) {
		return true
	}
	if fn, ok := s.Obj().(*types.Func); ok {
		if sig, ok := fn.Type().(*types.Signature); ok && sig.Recv() != nil && namedInControlPlane(sig.Recv().Type()) {
			return true
		}
	}
	return false
}

func namedInControlPlane(t types.Type) bool {
	if p, ok := types.Unalias(t).(*types.Pointer); ok {
		t = p.Elem()
	}
	n, ok := types.Unalias(t).(*types.Named)
	if !ok || n.Obj().Pkg() == nil {
		return false
	}
	path := n.Obj().Pkg().Path()
	return (path == envtestPkg && n.Obj().Name() == "Environment") || strings.HasPrefix(path, envtestInternal)
}
