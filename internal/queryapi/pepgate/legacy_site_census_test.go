package pepgate

import (
	"go/ast"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const legacyKind = "call pepgate.Legacy"

// legacyRule counts the production calls of pepgate.Legacy under internal, outside the pepgate package.
var legacyRule = astcensus.Rule{
	Dirs:     []string{"internal"},
	Skip:     func(rel string) bool { return strings.HasPrefix(rel, "internal/queryapi/pepgate/") },
	MinFiles: 2500,
	Match:    matchLegacyCall,
}

func matchLegacyCall(f *ast.File, stack []ast.Node) []string {
	call, ok := stack[len(stack)-1].(*ast.CallExpr)
	if !ok {
		return nil
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Legacy" {
		return nil
	}
	pkg, ok := sel.X.(*ast.Ident)
	if !ok {
		return nil
	}
	if local := astcensus.ImportName(f, importPath); local == "" || pkg.Name != local {
		return nil
	}
	return []string{legacyKind}
}

// legacySites is the closed list of production call sites of pepgate.Legacy, one row per enclosing function with its call
// count. A new site, or a second call in a listed function, fails here.
var legacySites = map[string]astcensus.Row{
	astcensus.Key("internal/queryapi/graph/operation_org_guard.go", "OperationOrgGuard.InterceptOperation", legacyKind): {
		Count: 1, Why: "moves the legacy scope to the org a superuser names",
	},
	astcensus.Key("internal/queryapi/pdp/operation.go", "Gate.AuthorizeOperation", legacyKind): {
		Count: 2, Why: "a GraphQL operation the gate does not decide (the legacy closure) and the roots of a decided operation that are not enforced",
	},
	astcensus.Key("internal/queryapi/pdp/pdp.go", "Gate.Authorize", legacyKind): {
		Count: 3, Why: "a route not enforced (nil gate, cell off) and an enforced row asked with no organization (only a superuser passes, product rule 1)",
	},
	astcensus.Key("internal/queryapi/server/ingress_scope.go", "withLegacyScope", legacyKind): {
		Count: 1, Why: "every accepted caller of a GraphQL ingress",
	},
	astcensus.Key("internal/queryapi/server/rest_access.go", "legacyClaims", legacyKind): {
		Count: 1, Why: "an accepted caller the PDP does not decide (HS256 and edge tokens)",
	},
}

func TestLegacyScopeIsBuiltAtTheListedSitesOnly(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	trackRepoHere(t)
	astcensus.Check(t, root, legacyRule, legacySites)
}

func TestLegacyCensusNamesAPlantedSite(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "internal", "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	src := "package x\n\nimport \"" + importPath + "\"\n\nfunc Planted() { pepgate.Legacy() }\n"
	if err := os.WriteFile(filepath.Join(root, "internal", "x", "x.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	rule := legacyRule
	rule.Dirs = []string{"internal/x"}
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := astcensus.Key("internal/x/x.go", "Planted", legacyKind)
	if len(problems) != 1 || !strings.Contains(problems[0], key) {
		t.Fatalf("problems = %q, want exactly one naming %q", problems, key)
	}
}
