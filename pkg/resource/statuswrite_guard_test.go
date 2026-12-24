package resource

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// statusWritesIn lists where the sources call Status().Update or
// Status().Patch, with the function each is in.
func statusWritesIn(srcs map[string]string) (sites []string) {
	fset := token.NewFileSet()
	for name, src := range srcs {
		file, err := parser.ParseFile(fset, name, src, 0)
		if err != nil {
			return []string{err.Error()}
		}
		for _, d := range file.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok {
				continue
			}
			ast.Inspect(fd, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || (sel.Sel.Name != "Update" && sel.Sel.Name != "Patch") {
					return true
				}
				if inner, ok := sel.X.(*ast.CallExpr); ok {
					if isel, ok := inner.Fun.(*ast.SelectorExpr); ok && isel.Sel.Name == "Status" && len(inner.Args) == 0 {
						sites = append(sites, filepath.Base(name)+":"+fd.Name.Name)
					}
				}
				return true
			})
		}
	}
	return sites
}

// The package writes the status in one place: the write closure of
// updateKeeping, which both UpdateKeepingUnknownFields and
// UpdateStatusKeepingUnknownFields use.
func TestTheStatusIsWrittenInOnePlace(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	srcs := map[string]string{}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		srcs[f] = string(b)
	}
	if len(srcs) < 3 {
		t.Fatalf("premise: scanned %d files", len(srcs))
	}
	got := statusWritesIn(srcs)
	if len(got) != 1 || got[0] != "updatekeeping.go:updateKeeping" {
		t.Errorf("status writes at %v: want exactly one, in updateKeeping's write closure", got)
	}
}

func TestTheStatusWriteGuardCatchesAViolation(t *testing.T) {
	ok := map[string]string{"u.go": "package p\nfunc updateKeeping() { _ = func() error { return w.Status().Update(ctx, o) } }\n"}
	if got := statusWritesIn(ok); len(got) != 1 {
		t.Fatalf("premise: %v", got)
	}
	bad := map[string]string{
		"u.go": ok["u.go"],
		"x.go": "package p\nfunc other() { w.Status().Update(ctx, o) }\n",
	}
	if got := statusWritesIn(bad); len(got) != 2 {
		t.Errorf("a second status write went unseen: %v", got)
	}
	patch := map[string]string{"u.go": "package p\nfunc other() { w.Status().Patch(ctx, o, p) }\n"}
	if got := statusWritesIn(patch); len(got) != 1 {
		t.Errorf("a status Patch went unseen: %v", got)
	}
}
