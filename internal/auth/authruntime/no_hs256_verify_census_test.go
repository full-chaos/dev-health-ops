package authruntime

import (
	"go/ast"
	"go/token"
	"path"
	"slices"
	"strconv"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const (
	declaresCheckClaims = "declares CheckClaims"
	callsCheckClaims    = "calls CheckClaims"
	acceptsHS256        = "accepts HS256 in WithValidMethods"
)

var hs256VerifyRule = astcensus.Rule{
	Dirs:     []string{"internal", "cmd"},
	SkipDir:  func(rel string) bool { return path.Base(rel) == "testsupport" },
	MinFiles: 2000,
	Match:    matchHS256Verify,
}

func matchHS256Verify(_ *ast.File, stack []ast.Node) []string {
	switch n := stack[len(stack)-1].(type) {
	case *ast.FuncDecl:
		if n.Name.Name == "CheckClaims" {
			return []string{declaresCheckClaims}
		}
	case *ast.SelectorExpr:
		call := calleeOf(stack)
		switch name := n.Sel.Name; {
		case name == "CheckClaims":
			return []string{callsCheckClaims}
		case name == "WithValidMethods" && (call == nil || namesHS256(call)):
			return []string{acceptsHS256}
		}
	}
	return nil
}

// calleeOf is the call whose callee is the node on top of stack, through the parentheses around it; nil when the node is
// held as a value.
func calleeOf(stack []ast.Node) *ast.CallExpr {
	top := len(stack) - 1
	for top > 0 {
		if _, ok := stack[top-1].(*ast.ParenExpr); !ok {
			break
		}
		top--
	}
	if top == 0 {
		return nil
	}
	if call, ok := stack[top-1].(*ast.CallExpr); ok && call.Fun == stack[top] {
		return call
	}
	return nil
}

// hs256VerifySites is the one production verify that may accept HS256: the GitHub App install state, not an access
// token.
var hs256VerifySites = map[string]astcensus.Row{
	astcensus.Key("internal/api/githubapp/state.go", "Signer.Verify", acceptsHS256): {
		Count: 1, Why: "GitHub App install state JWT, not an access token",
	},
}

// No production file verifies an HS256 access token (the HS256 token package internal/auth/edgetoken is deleted): no
// file declares or calls CheckClaims (the users-row half of the HS256 access verify), and no
// file accepts HS256 in jwt.WithValidMethods but a hs256VerifySites row.
func TestNoProductionFileVerifiesAnHS256AccessToken(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, hs256VerifyRule, hs256VerifySites)
}

func TestHS256VerifyCensusNamesAPlantedVerify(t *testing.T) {
	const verify = "func plantedVerify(v verifier) {\n\tv.CheckClaims()\n\tjwt.WithValidMethods([]string{\"HS256\"})\n}\n"
	root := plantCensusTree(t, map[string]string{
		"internal/api/githubapp/state.go": "package githubapp\n\nfunc (s Signer) Verify() {\n\tjwt.WithValidMethods([]string{\"HS256\"})\n}\n",
		"internal/a/a.go":                 "package a\n\nfunc CheckClaims() {}\n\n" + verify,
		"internal/a/b.go":                 "package a\n\nfunc plantedClean() {\n\tCheckClaims()\n\tjwt.WithValidMethods([]string{\"EdDSA\"})\n\tjwt.WithValidMethods(methods)\n}\n",
		"cmd/c/c.go":                      "package main\n\n" + verify,
		"internal/a/a_test.go":            "package a\n\n" + verify,
		"internal/testsupport/t.go":       "package testsupport\n\n" + verify,
		"internal/a/testsupport/t.go":     "package testsupport\n\n" + verify,
		"internal/a/testdata/t.go":        "package t\n\n" + verify,
		"api/z.go":                        "package z\n\n" + verify,
	})
	rule := hs256VerifyRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, hs256VerifySites)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		astcensus.Key("cmd/c/c.go", "plantedVerify", acceptsHS256) + ": found 1, no row",
		astcensus.Key("cmd/c/c.go", "plantedVerify", callsCheckClaims) + ": found 1, no row",
		astcensus.Key("internal/a/a.go", "CheckClaims", declaresCheckClaims) + ": found 1, no row",
		astcensus.Key("internal/a/a.go", "plantedVerify", acceptsHS256) + ": found 1, no row",
		astcensus.Key("internal/a/a.go", "plantedVerify", callsCheckClaims) + ": found 1, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

func namesHS256(call *ast.CallExpr) bool {
	found := false
	ast.Inspect(call, func(node ast.Node) bool {
		if literal, ok := node.(*ast.BasicLit); ok && literal.Kind == token.STRING {
			if value, _ := strconv.Unquote(literal.Value); value == "HS256" {
				found = true
			}
		}
		return !found
	})
	return found
}

func TestHS256VerifyCensusNamesEveryReferenceForm(t *testing.T) {
	const hs = "[]string{\"HS256\"}"
	for _, tc := range []struct {
		name, body, kind string
		found            int
	}{
		{"CheckClaims method value", "f := v.CheckClaims\n\tf()", callsCheckClaims, 1},
		{"CheckClaims passed value", "use(v.CheckClaims)", callsCheckClaims, 1},
		{"CheckClaims call and value", "v.CheckClaims()\n\tuse(v.CheckClaims)", callsCheckClaims, 2},
		{"WithValidMethods method value", "opt := jwt.WithValidMethods\n\topt(" + hs + ")", acceptsHS256, 1},
		{"WithValidMethods passed value", "use(jwt.WithValidMethods)", acceptsHS256, 1},
		{"WithValidMethods HS256 call and value", "jwt.WithValidMethods(" + hs + ")\n\tuse(jwt.WithValidMethods)", acceptsHS256, 2},
		{"WithValidMethods EdDSA call and value", "jwt.WithValidMethods([]string{\"EdDSA\"})\n\tuse(jwt.WithValidMethods)", acceptsHS256, 1},
		{"WithValidMethods EdDSA call control", "jwt.WithValidMethods([]string{\"EdDSA\"})", "", 0},
		{"unqualified CheckClaims control", "CheckClaims()\n\tuse(CheckClaims)", "", 0},
		{"other method value control", "use(v.Check)", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := plantCensusTree(t, map[string]string{
				"internal/a/a.go": "package a\n\nfunc planted(v verifier) {\n\t" + tc.body + "\n}\n",
			})
			rule := hs256VerifyRule
			rule.Dirs = []string{"internal"}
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
			want := astcensus.Key("internal/a/a.go", "planted", tc.kind) + ": found " + strconv.Itoa(tc.found) + ", no row"
			if len(problems) != 1 || problems[0] != want {
				t.Fatalf("problems = %q, want exactly %q", problems, want)
			}
		})
	}
}

func TestHS256VerifyCensusLooksThroughParentheses(t *testing.T) {
	const hs = "[]string{\"HS256\"}"
	const eddsa = "[]string{\"EdDSA\"}"
	for _, tc := range []struct {
		name, body, kind string
		found            int
	}{
		{"parenthesized CheckClaims callee", "(v.CheckClaims)()", callsCheckClaims, 1},
		{"parenthesized CheckClaims receiver", "(v).CheckClaims()", callsCheckClaims, 1},
		{"parenthesized WithValidMethods HS256 call", "(jwt.WithValidMethods)(" + hs + ")", acceptsHS256, 1},
		{"doubly parenthesized WithValidMethods HS256 call", "((jwt.WithValidMethods))(" + hs + ")", acceptsHS256, 1},
		{"parenthesized WithValidMethods EdDSA call control", "(jwt.WithValidMethods)(" + eddsa + ")", "", 0},
		{"doubly parenthesized WithValidMethods EdDSA call control", "((jwt.WithValidMethods))(" + eddsa + ")", "", 0},
		{"parenthesized unqualified CheckClaims control", "(CheckClaims)()", "", 0},
		{"parenthesized other method control", "(v.Check)()", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := plantCensusTree(t, map[string]string{
				"internal/a/a.go": "package a\n\nfunc planted(v verifier) {\n\t" + tc.body + "\n}\n",
			})
			rule := hs256VerifyRule
			rule.Dirs = []string{"internal"}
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
			want := astcensus.Key("internal/a/a.go", "planted", tc.kind) + ": found " + strconv.Itoa(tc.found) + ", no row"
			if len(problems) != 1 || problems[0] != want {
				t.Fatalf("problems = %q, want exactly %q", problems, want)
			}
		})
	}
}
