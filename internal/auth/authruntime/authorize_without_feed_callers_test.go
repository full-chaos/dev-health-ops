package authruntime

import (
	"go/ast"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const (
	authplaneDir           = "internal/testsupport/authplane"
	namesWithoutFeed       = "names AuthorizeRoutesWithoutFeed"
	callsAuthorizeWithWrap = "calls authorizeRoutes with a wrap"
)

// withoutFeedRule reads every non-test Go file of the module but vendored third-party code, fixtures and dot dirs.
var withoutFeedRule = astcensus.Rule{
	Dirs:     []string{"."},
	SkipDir:  skipWithoutFeedDir,
	MinFiles: 2000,
	Match:    matchWithoutFeed,
}

func skipWithoutFeedDir(rel string) bool {
	if rel == "." {
		return false
	}
	switch base := path.Base(rel); {
	case strings.HasPrefix(base, "."):
		return true
	case base == "third_party", base == "vendor", base == "node_modules":
		return true
	}
	return false
}

// matchWithoutFeed finds every use of the name AuthorizeRoutesWithoutFeed but its declaration (a call, a qualified or
// unqualified reference, a method value) and, in package authruntime, an authorizeRoutes call that passes a wrap
// outside AuthorizeRoutesWithoutFeed: there the seam is authorizeRoutes' wrap argument, and auth-service passes six.
func matchWithoutFeed(f *ast.File, stack []ast.Node) []string {
	switch n := stack[len(stack)-1].(type) {
	case *ast.Ident:
		if n.Name != "AuthorizeRoutesWithoutFeed" {
			return nil
		}
		if decl, ok := stack[len(stack)-2].(*ast.FuncDecl); ok && decl.Recv == nil && decl.Name == n {
			return nil
		}
		return []string{namesWithoutFeed}
	case *ast.CallExpr:
		id, ok := ast.Unparen(n.Fun).(*ast.Ident)
		if !ok || id.Name != "authorizeRoutes" || len(n.Args) <= 6 || f.Name.Name != "authruntime" {
			return nil
		}
		if decl, ok := stack[1].(*ast.FuncDecl); ok && decl.Recv == nil && decl.Name.Name == "AuthorizeRoutesWithoutFeed" {
			return nil
		}
		return []string{callsAuthorizeWithWrap}
	}
	return nil
}

var withoutFeedSites = map[string]astcensus.Row{
	astcensus.Key(authplaneDir+"/authorize.go", "StartAuthorize", namesWithoutFeed): {
		Count: 1, Why: "the test decision point builds its routes with a planted wrap",
	},
}

// AuthorizeRoutesWithoutFeed takes a wrap of the decision state: a seam for a planted defect. No production package
// may reach it; the test decision point is its one caller.
func TestAuthorizeRoutesWithoutFeedHasNoProductionCaller(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, withoutFeedRule, withoutFeedSites)
}

func TestWithoutFeedCensusNamesAPlantedCaller(t *testing.T) {
	const reference = "package x\n\nvar planted = authruntime.AuthorizeRoutesWithoutFeed\n"
	root := plantCensusTree(t, map[string]string{
		authruntimeDir + "/authorize.go": "package authruntime\n\nfunc AuthorizeRoutesWithoutFeed(wrap int) {\n\tauthorizeRoutes(1, 2, 3, 4, 5, 6, wrap)\n}\n\nfunc plantedWrap() {\n\tauthorizeRoutes(1, 2, 3, 4, 5, 6, 7)\n}\n\nfunc plantedNoWrap() {\n\tauthorizeRoutes(1, 2, 3, 4, 5, 6)\n}\n",
		authplaneDir + "/authorize.go":   "package authplane\n\nfunc StartAuthorize() {\n\tauthruntime.AuthorizeRoutesWithoutFeed(1)\n}\n",
		"internal/x/x.go":                reference,
		"internal/x/m.go":                "package x\n\nfunc (s S) AuthorizeRoutesWithoutFeed() {}\n\nfunc plantedOther() {\n\tauthorizeRoutes(1, 2, 3, 4, 5, 6, 7)\n}\n",
		"internal/x/x_test.go":           reference,
		"internal/x/testdata/t.go":       reference,
		".git/g/g.go":                    reference,
		"web/.next/n/n.go":               reference,
		"vendor/v/v.go":                  reference,
		"internal/third_party/p/p.go":    reference,
		"web/node_modules/n/n.go":        reference,
	})
	rule := withoutFeedRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, withoutFeedSites)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		astcensus.Key(authruntimeDir+"/authorize.go", "plantedWrap", callsAuthorizeWithWrap) + ": found 1, no row",
		astcensus.Key("internal/x/m.go", "S.AuthorizeRoutesWithoutFeed", namesWithoutFeed) + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "<decl>", namesWithoutFeed) + ": found 1, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

func TestWithoutFeedCensusLooksThroughParentheses(t *testing.T) {
	for _, tc := range []struct {
		name, body, kind string
		found            int
	}{
		{"parenthesized authorizeRoutes callee with a wrap", "(authorizeRoutes)(1, 2, 3, 4, 5, 6, 7)", callsAuthorizeWithWrap, 1},
		{"doubly parenthesized authorizeRoutes callee with a wrap", "((authorizeRoutes))(1, 2, 3, 4, 5, 6, 7)", callsAuthorizeWithWrap, 1},
		{"plain authorizeRoutes call with a wrap control", "authorizeRoutes(1, 2, 3, 4, 5, 6, 7)", callsAuthorizeWithWrap, 1},
		{"parenthesized authorizeRoutes callee without a wrap control", "(authorizeRoutes)(1, 2, 3, 4, 5, 6)", "", 0},
		{"parenthesized AuthorizeRoutesWithoutFeed callee", "(AuthorizeRoutesWithoutFeed)(1)", namesWithoutFeed, 1},
		{"parenthesized qualified AuthorizeRoutesWithoutFeed callee", "(authruntime.AuthorizeRoutesWithoutFeed)(1)", namesWithoutFeed, 1},
		{"parenthesized other callee control", "(other)(1, 2, 3, 4, 5, 6, 7)", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := plantCensusTree(t, map[string]string{
				authruntimeDir + "/x.go": "package authruntime\n\nfunc planted() {\n\t" + tc.body + "\n}\n",
			})
			rule := withoutFeedRule
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			var want []string
			if tc.found > 0 {
				want = []string{astcensus.Key(authruntimeDir+"/x.go", "planted", tc.kind) + ": found 1, no row"}
			}
			if !slices.Equal(problems, want) {
				t.Fatalf("problems = %q, want exactly %q", problems, want)
			}
		})
	}
}
