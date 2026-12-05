package tierfold

import (
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const leafPath = "github.com/full-chaos/dev-health-ops/internal/platform/tierfold"

func TestApplyIsAuthsTierRule(t *testing.T) {
	for _, c := range []struct {
		tier, managed, source, intentTier, intentManaged string
		wantTier, wantManaged                            string
	}{
		{"team", "stripe", SourceStripe, "enterprise", "", "enterprise", "stripe"},
		{"team", "manual", SourceStripe, "community", "", "team", "manual"},
		{"team", "", SourceStripe, "community", "", "community", ""},
		{"team", "manual", SourceAdmin, "community", "stripe", "community", "stripe"},
		{"community", "stripe", SourceAdmin, "team", "manual", "team", "manual"},
	} {
		tier, managed := Apply(c.tier, c.managed, c.source, c.intentTier, c.intentManaged)
		if tier != c.wantTier || managed != c.wantManaged {
			t.Errorf("Apply(%+v) = %s/%s, want %s/%s", c, tier, managed, c.wantTier, c.wantManaged)
		}
	}
}

// The leaf imports nothing, so both services can import it without an edge between them.
func TestLeafImportsNothing(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	pkg, err := build.ImportDir(filepath.Join(root, "internal", "platform", "tierfold"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(pkg.GoFiles) == 0 {
		t.Fatal("no non-test Go files: the guard measured nothing")
	}
	if len(pkg.Imports) != 0 {
		t.Fatalf("the leaf imports %v; it must import nothing", pkg.Imports)
	}
}

// tierFoldCallers lists, over every non-test Go file under cmd and internal, the functions that call tierfold.Apply
// ("file|func"), and the functions among them that spell the literal "manual" (a copy of the rule beside the call).
func tierFoldCallers(t *testing.T, root string) (callers, manual []string) {
	t.Helper()
	walked := 0
	for _, top := range []string{"cmd", "internal"} {
		err := filepath.WalkDir(filepath.Join(root, top), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if name := d.Name(); name == "testdata" || strings.HasPrefix(name, ".") {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			walked++
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			local := ""
			for _, spec := range file.Imports {
				if p, _ := strconv.Unquote(spec.Path.Value); p == leafPath {
					local = "tierfold"
					if spec.Name != nil {
						local = spec.Name.Name
					}
				}
			}
			if local == "" {
				return nil
			}
			rel, _ := filepath.Rel(root, path)
			for _, decl := range file.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok || fn.Body == nil {
					continue
				}
				calls, spells := false, false
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					switch n := n.(type) {
					case *ast.SelectorExpr:
						if x, ok := n.X.(*ast.Ident); ok && x.Name == local && n.Sel.Name == "Apply" {
							calls = true
						}
					case *ast.BasicLit:
						spells = spells || n.Value == `"manual"`
					}
					return true
				})
				name := fn.Name.Name
				if fn.Recv != nil && len(fn.Recv.List) == 1 {
					recv := fn.Recv.List[0].Type
					if star, ok := recv.(*ast.StarExpr); ok {
						recv = star.X
					}
					if id, ok := recv.(*ast.Ident); ok {
						name = id.Name + "." + name
					}
				}
				if calls {
					callers = append(callers, filepath.ToSlash(rel)+"|"+name)
					if spells {
						manual = append(manual, filepath.ToSlash(rel)+"|"+name)
					}
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if walked < 1000 {
		t.Fatalf("walked %d Go files: the census measured nothing", walked)
	}
	sort.Strings(callers)
	return callers, manual
}

// One definition (chris: no same logic in two services): auth-service's tier apply and go-api's pending-intent fold
// both call tierfold.Apply, nothing else does, and neither spells the rule's "manual" beside the call.
func TestTheTierRuleHasOneDefinition(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	callers, manual := tierFoldCallers(t, root)
	want := []string{"internal/api/tierintent/tierintent.go|Begin", "internal/auth/org/admin.go|Store.ApplyTier"}
	if strings.Join(callers, ",") != strings.Join(want, ",") {
		t.Errorf("tierfold.Apply callers %v, want exactly %v", callers, want)
	}
	if len(manual) != 0 {
		t.Errorf("a caller spells \"manual\" beside the call (a copy of the rule): %v", manual)
	}
}
