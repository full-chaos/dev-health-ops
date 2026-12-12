package pepgate

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const importPath = "github.com/full-chaos/dev-health-ops/internal/queryapi/pepgate"

// scopeRule counts the production calls of any pepgate function (Organization, Allowlist and Legacy are the listed
// ones), and a reference to one of its exported functions held as a value, outside the pepgate package.
var scopeRule = astcensus.Rule{
	Dirs:     []string{"internal", "cmd"},
	Skip:     func(rel string) bool { return strings.HasPrefix(rel, "internal/queryapi/pepgate/") },
	MinFiles: 2600,
	Match:    matchScopeCall,
}

// packageFuncs is every exported package-level func of pepgate: the names a dot-import file calls bare.
var packageFuncs = sync.OnceValue(func() map[string]bool {
	files, err := filepath.Glob("*.go")
	if err != nil {
		panic(err)
	}
	funcs := map[string]bool{}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		if err != nil {
			panic(err)
		}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && fn.Name.IsExported() {
				funcs[fn.Name.Name] = true
			}
		}
	}
	return funcs
})

// isCallee reports whether the node on top of stack is the callee of a call, through parentheses.
func isCallee(stack []ast.Node) bool {
	use := stack[len(stack)-1]
	for i := len(stack) - 2; i >= 0; i-- {
		switch p := stack[i].(type) {
		case *ast.ParenExpr:
			use = p
			continue
		case *ast.CallExpr:
			return p.Fun == use
		}
		return false
	}
	return false
}

// isNameNotReference is true for an identifier that is a declared name, the Sel of a selector or a keyed field.
func isNameNotReference(stack []ast.Node, id *ast.Ident) bool {
	switch p := stack[len(stack)-2].(type) {
	case *ast.SelectorExpr:
		return p.Sel == id
	case *ast.FuncDecl:
		return p.Name == id
	case *ast.Field:
		return slices.Contains(p.Names, id)
	case *ast.ValueSpec:
		return slices.Contains(p.Names, id)
	case *ast.KeyValueExpr:
		return p.Key == id
	}
	return false
}

// matchScopeCall counts each reference once: a selector of an import name (any name when called, an exported function
// name when held as a value), or a bare function name of a dot import (called or held as a value). A type or a constant
// of the package (Scope, KindNone) is no site.
func matchScopeCall(f *ast.File, stack []ast.Node) []string {
	switch n := stack[len(stack)-1].(type) {
	case *ast.SelectorExpr:
		pkg, ok := ast.Unparen(n.X).(*ast.Ident)
		if !ok {
			return nil
		}
		if names, _ := astcensus.ImportNames(f, importPath); slices.Contains(names, pkg.Name) && (isCallee(stack) || packageFuncs()[n.Sel.Name]) {
			return []string{"call pepgate." + n.Sel.Name}
		}
	case *ast.Ident:
		if _, dot := astcensus.ImportNames(f, importPath); dot && packageFuncs()[n.Name] && !isNameNotReference(stack, n) {
			return []string{"call pepgate." + n.Name}
		}
	}
	return nil
}

// scopeSites is the closed list of production call sites that build a scope, one row per enclosing function and
// constructor with its call count. An enforced scope (Organization, Allowlist) comes from the PDP decision alone; a
// Legacy scope from the gate's not-enforced answer, legacyClaims (the exempt credential classes), withLegacyScope (the
// GraphQL ingresses) and the superuser org rebind. A new site, or a second call in a listed function, fails here.
var scopeSites = map[string]astcensus.Row{
	astcensus.Key("internal/queryapi/graph/operation_org_guard.go", "OperationOrgGuard.InterceptOperation", "call pepgate.Legacy"): {
		Count: 1, Why: "moves the legacy scope to the org a superuser names",
	},
	astcensus.Key("internal/queryapi/pdp/operation.go", "Gate.AuthorizeOperation", "call pepgate.Legacy"): {
		Count: 2, Why: "a GraphQL operation the gate does not decide (the legacy closure) and the roots of a decided operation that are not enforced",
	},
	astcensus.Key("internal/queryapi/pdp/operation.go", "mergeScopes", "call pepgate.Allowlist"): {
		Count: 1, Why: "an enforced scope comes from the PDP decision alone",
	},
	astcensus.Key("internal/queryapi/pdp/pdp.go", "Gate.Authorize", "call pepgate.Legacy"): {
		Count: 3, Why: "a route not enforced (nil gate, cell off) and an enforced row asked with no organization (only a superuser passes, product rule 1)",
	},
	astcensus.Key("internal/queryapi/pdp/pdp.go", "Gate.scopeOf", "call pepgate.Allowlist"): {
		Count: 1, Why: "an enforced scope comes from the PDP decision alone",
	},
	astcensus.Key("internal/queryapi/pdp/pdp.go", "Gate.scopeOf", "call pepgate.Organization"): {
		Count: 3, Why: "an enforced scope comes from the PDP decision alone",
	},
	astcensus.Key("internal/queryapi/server/ingress_scope.go", "withLegacyScope", "call pepgate.Legacy"): {
		Count: 1, Why: "every accepted caller of a GraphQL ingress",
	},
	astcensus.Key("internal/queryapi/server/rest_access.go", "legacyClaims", "call pepgate.Legacy"): {
		Count: 1, Why: "an accepted caller the PDP does not decide (HS256 and edge tokens)",
	},
}

func TestOnlyTheListedFilesBuildAScope(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	trackRepoHere(t)
	astcensus.Check(t, root, scopeRule, scopeSites)
}

func TestLegacyCensusNamesAPlantedSite(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "internal", "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	src := "package x\n\nimport \"" + importPath + "\"\n\nfunc Planted() { pepgate.Organization() }\n"
	if err := os.WriteFile(filepath.Join(root, "internal", "x", "x.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	rule := scopeRule
	rule.Dirs = []string{"internal/x"}
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := astcensus.Key("internal/x/x.go", "Planted", "call pepgate.Organization")
	if len(problems) != 1 || !strings.Contains(problems[0], key) {
		t.Fatalf("problems = %q, want exactly one naming %q", problems, key)
	}
}

// The package is a leaf: it imports the standard library only, so every layer can carry a Scope.
func TestScopeCensusNamesAnUnknownConstructor(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "internal", "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	src := "package x\n\nimport \"" + importPath + "\"\n\nfunc Planted() { pepgate.Other() }\n"
	if err := os.WriteFile(filepath.Join(root, "internal", "x", "x.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	rule := scopeRule
	rule.Dirs = []string{"internal/x"}
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := astcensus.Key("internal/x/x.go", "Planted", "call pepgate.Other")
	if len(problems) != 1 || !strings.Contains(problems[0], key) {
		t.Fatalf("problems = %q, want exactly one naming %q", problems, key)
	}
}

// A dot import calls a constructor bare and a second import name calls it through that name: both build a scope.
func TestScopeCensusNamesADotImportAndASecondImportName(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "internal", "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	sources := map[string]string{
		"dot.go":    "package x\n\nimport . \"" + importPath + "\"\n\nfunc local() {}\n\nfunc Dotted() {\n\tLegacy(\"o\")\n\tlocal()\n}\n",
		"second.go": "package x\n\nimport (\n\t\"" + importPath + "\"\n\tscope \"" + importPath + "\"\n)\n\nfunc Second() {\n\tpepgate.Organization(\"o\")\n\tscope.Allowlist(\"o\", nil)\n}\n",
	}
	for name, src := range sources {
		if err := os.WriteFile(filepath.Join(root, "internal", "x", name), []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rule := scopeRule
	rule.Dirs = []string{"internal/x"}
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{
		astcensus.Key("internal/x/dot.go", "Dotted", "call pepgate.Legacy"),
		astcensus.Key("internal/x/second.go", "Second", "call pepgate.Organization"),
		astcensus.Key("internal/x/second.go", "Second", "call pepgate.Allowlist"),
	}
	if len(problems) != len(keys) {
		t.Fatalf("problems = %q, want exactly %d (the bare call of local is no scope)", problems, len(keys))
	}
	for _, key := range keys {
		found := false
		for _, problem := range problems {
			found = found || strings.Contains(problem, key)
		}
		if !found {
			t.Errorf("no problem names %q in %q", key, problems)
		}
	}
}

func TestPackageImportsTheStandardLibraryOnly(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, spec := range file.Imports {
			path, _ := strconv.Unquote(spec.Path.Value)
			if first, _, _ := strings.Cut(path, "/"); strings.Contains(first, ".") {
				t.Errorf("%s imports %s", name, path)
			}
		}
	}
}

func TestScopeCensusSeesThroughParentheses(t *testing.T) {
	for _, tc := range []struct {
		name string
		call string
		want int
	}{
		{"plain control", "pepgate.Legacy()", 1},
		{"callee", "(pepgate.Legacy)()", 1},
		{"receiver", "(pepgate).Legacy()", 1},
		{"callee and receiver", "((pepgate).Legacy)()", 1},
		{"other receiver control", "(other).Legacy()", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.MkdirAll(filepath.Join(root, "internal", "x"), 0o755); err != nil {
				t.Fatal(err)
			}
			src := "package x\n\nimport \"" + importPath + "\"\n\nfunc Planted() { " + tc.call + " }\n"
			if err := os.WriteFile(filepath.Join(root, "internal", "x", "x.go"), []byte(src), 0o644); err != nil {
				t.Fatal(err)
			}
			rule := scopeRule
			rule.Dirs = []string{"internal/x"}
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			key := astcensus.Key("internal/x/x.go", "Planted", "call pepgate.Legacy")
			if len(problems) != tc.want || (tc.want == 1 && !strings.Contains(problems[0], key)) {
				t.Fatalf("problems = %q, want %d naming %q", problems, tc.want, key)
			}
		})
	}
}

func TestScopeCensusNamesEveryReferenceForm(t *testing.T) {
	const plain = "import \"" + importPath + "\""
	const dot = "import . \"" + importPath + "\""
	const second = "import (\n\t\"" + importPath + "\"\n\tscope \"" + importPath + "\"\n)"
	for _, tc := range []struct {
		name   string
		header string
		body   string
		kind   string
		found  int
	}{
		{"method value", plain, "f := pepgate.Legacy\n\tf(\"o\")", "call pepgate.Legacy", 1},
		{"passed value", plain, "use(pepgate.Legacy)", "call pepgate.Legacy", 1},
		{"call and value in one function", plain, "pepgate.Legacy(\"o\")\n\tuse(pepgate.Legacy)", "call pepgate.Legacy", 2},
		{"Organization value", plain, "use(pepgate.Organization)", "call pepgate.Organization", 1},
		{"Allowlist value", plain, "use(pepgate.Allowlist)", "call pepgate.Allowlist", 1},
		{"second import name value", second, "use(scope.Legacy)", "call pepgate.Legacy", 1},
		{"unknown name called", plain, "pepgate.Other()", "call pepgate.Other", 1},
		{"dot import method value", dot, "f := Legacy\n\tf(\"o\")", "call pepgate.Legacy", 1},
		{"dot import passed value", dot, "use(Organization)", "call pepgate.Organization", 1},
		{"dot import call and value", dot, "Legacy(\"o\")\n\tuse(Legacy)", "call pepgate.Legacy", 2},
		{"type reference control", plain, "var _ pepgate.Scope", "", 0},
		{"constant value control", plain, "_ = pepgate.KindNone\n\tuse(pepgate.KindLegacy)", "", 0},
		{"method expression control", plain, "use(pepgate.Scope.Restricted)", "", 0},
		{"other receiver control", plain, "use(other.Legacy)", "", 0},
		{"dot import type and constant control", dot, "var _ Scope\n\tuse(KindNone)", "", 0},
		{"dot import local function control", dot, "use(local)", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.MkdirAll(filepath.Join(root, "internal", "x"), 0o755); err != nil {
				t.Fatal(err)
			}
			src := "package x\n\n" + tc.header + "\n\nfunc Planted() {\n\t" + tc.body + "\n}\n"
			if err := os.WriteFile(filepath.Join(root, "internal", "x", "x.go"), []byte(src), 0o644); err != nil {
				t.Fatal(err)
			}
			rule := scopeRule
			rule.Dirs = []string{"internal/x"}
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.found == 0 {
				if len(problems) != 0 {
					t.Fatalf("problems = %q, want none", problems)
				}
				return
			}
			want := astcensus.Key("internal/x/x.go", "Planted", tc.kind) + ": found " + strconv.Itoa(tc.found) + ", no row"
			if len(problems) != 1 || problems[0] != want {
				t.Fatalf("problems = %q, want exactly %q", problems, want)
			}
		})
	}
}
