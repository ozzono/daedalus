package activities

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestNoVariadicExportedActivities is the class guard behind the digest
// probe's dispatch fix: the Temporal SDK worker cannot dispatch a variadic
// activity at all — its decoder packs the variadic tail as one slice value
// and executeFunction binds it with reflect.Call, which refuses a packed
// slice at the variadic position ("reflect: cannot use []string as type
// string in Call", verified live on daedalus-freshness-wedge 2026-12-18).
// Every exported function whose name ends in "Activity" is a dispatch
// candidate (the registration convention this package's worker follows),
// so any one of them carrying a variadic parameter ships an activity no
// real worker can ever execute — the round dies on its first dispatch.
// Plain functions (diffDigest stays variadic) are never dispatched through
// the SDK and are not this pin's subject. The pin bites on the exact
// revert: DiffDigestActivity's pre-fix signature
// (ctx, worktreePath string, anchor ...string) fails here.
func TestNoVariadicExportedActivities(t *testing.T) {
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("package dir: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read package dir: %v", err)
	}
	fset := token.NewFileSet()
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil {
				continue
			}
			if !ast.IsExported(fn.Name.Name) || !strings.HasSuffix(fn.Name.Name, "Activity") {
				continue
			}
			if fn.Type.Params == nil {
				continue
			}
			for _, param := range fn.Type.Params.List {
				if _, variadic := param.Type.(*ast.Ellipsis); variadic {
					position := fset.Position(param.Pos())
					t.Errorf("%s: exported activity %s carries a variadic parameter at %s — the SDK worker cannot dispatch it (packed-slice reflect.Call refusal); give the activity a slice parameter like DiffDigestActivity's anchors []string",
						name, fn.Name.Name, position)
				}
			}
		}
	}
}
