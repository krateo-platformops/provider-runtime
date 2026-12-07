// The first test is copied from krateo-platformops/core-provider@ab41534c
// go/core-provider/internal/envtestreap; the second replaces core-provider's
// site check with one for this module.

package envtestreap

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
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
func TestReaperIgnoresRecycledPID(t *testing.T) {
	by := bystander(t)
	tg := target{pid: by.Process.Pid, start: "Thu Jan  1 00:00:00 1970"}
	terminate([]target{tg})
	if !pidAlive(by.Process.Pid) {
		t.Fatal("terminate signalled a PID whose start time did not match")
	}
	real := target{pid: by.Process.Pid, start: startTime(by.Process.Pid)}
	if real.start == "" {
		t.Fatal("cannot read start time")
	}
	terminate([]target{real})
	_ = by.Wait()
	if pidAlive(by.Process.Pid) {
		t.Fatal("terminate did not stop a matching target")
	}
}

const envtestImport = "sigs.k8s.io/controller-runtime/pkg/envtest"

// TestEverySiteUsesTheHelper: no Go file of this module outside
// internal/envtestreap calls Start or Stop directly on an
// envtest.Environment; they must call envtestreap.Start / envtestreap.Stop,
// or a killed test run leaves a kube-apiserver and etcd behind.
//
// Files are parsed, so build tags do not hide a site. Without type
// information, a receiver counts as an envtest.Environment when its name (a
// variable, parameter, struct field or the last element of a selector) is
// declared with type envtest.Environment or *envtest.Environment, or assigned
// an envtest.Environment literal, anywhere in the same file.
func TestEverySiteUsesTheHelper(t *testing.T) {
	root := filepath.Join("..", "..")
	files, sites := 0, 0
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".claude", ".git", "vendor", "node_modules":
				return filepath.SkipDir
			case "envtestreap":
				if filepath.Base(filepath.Dir(p)) == "internal" {
					return filepath.SkipDir
				}
			}
			return nil
		}
		if filepath.Ext(p) != ".go" {
			return nil
		}
		files++
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, p, nil, 0)
		if err != nil {
			return err
		}
		n, bad := rawEnvtestCalls(f)
		sites += n
		for _, pos := range bad {
			t.Errorf("%s: direct Start/Stop on an envtest.Environment; use envtestreap.Start/Stop", fset.Position(pos))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if files == 0 {
		t.Fatal("found no Go file: the walk is vacuous")
	}
	if sites == 0 {
		t.Fatal("found no envtest.Environment declaration: the walk is vacuous")
	}
}

// rawEnvtestCalls returns how many names of f are envtest.Environment, and the
// positions of the Start/Stop calls made directly on them.
func rawEnvtestCalls(f *ast.File) (declared int, bad []token.Pos) {
	local := ""
	for _, im := range f.Imports {
		if path, _ := strconv.Unquote(im.Path.Value); path != envtestImport {
			continue
		}
		local = "envtest"
		if im.Name != nil {
			local = im.Name.Name
		}
	}
	if local == "" {
		return 0, nil
	}
	// isEnv: expression is envtest.Environment, *envtest.Environment or an
	// (address of a) literal of it.
	var isEnv func(ast.Expr) bool
	isEnv = func(e ast.Expr) bool {
		switch x := e.(type) {
		case *ast.StarExpr:
			return isEnv(x.X)
		case *ast.UnaryExpr:
			return isEnv(x.X)
		case *ast.CompositeLit:
			return isEnv(x.Type)
		case *ast.SelectorExpr:
			id, ok := x.X.(*ast.Ident)
			return ok && id.Name == local && x.Sel.Name == "Environment"
		}
		return false
	}
	names := map[string]bool{}
	ast.Inspect(f, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.Field: // struct fields, parameters, results
			if isEnv(x.Type) {
				for _, id := range x.Names {
					names[id.Name] = true
				}
			}
		case *ast.ValueSpec:
			if x.Type != nil && isEnv(x.Type) {
				for _, id := range x.Names {
					names[id.Name] = true
				}
			}
			for i, v := range x.Values {
				if isEnv(v) && i < len(x.Names) {
					names[x.Names[i].Name] = true
				}
			}
		case *ast.AssignStmt:
			for i, v := range x.Rhs {
				if !isEnv(v) || i >= len(x.Lhs) {
					continue
				}
				switch l := x.Lhs[i].(type) {
				case *ast.Ident:
					names[l.Name] = true
				case *ast.SelectorExpr:
					names[l.Sel.Name] = true
				}
			}
		}
		return true
	})
	declared = len(names)
	ast.Inspect(f, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || (sel.Sel.Name != "Start" && sel.Sel.Name != "Stop") {
			return true
		}
		switch r := sel.X.(type) {
		case *ast.Ident:
			if names[r.Name] {
				bad = append(bad, call.Pos())
			}
		case *ast.SelectorExpr:
			if names[r.Sel.Name] {
				bad = append(bad, call.Pos())
			}
		}
		return true
	})
	return declared, bad
}
