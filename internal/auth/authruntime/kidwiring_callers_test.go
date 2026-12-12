package authruntime

import (
	"go/ast"
	"slices"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const callsNewAccessIssuer = "calls newAccessIssuer"

var newAccessIssuerRule = astcensus.Rule{
	Dirs:     []string{authruntimeDir},
	SkipDir:  func(rel string) bool { return rel != authruntimeDir },
	MinFiles: 20,
	Match:    matchNewAccessIssuerCall,
}

func matchNewAccessIssuerCall(_ *ast.File, stack []ast.Node) []string {
	call, ok := stack[len(stack)-1].(*ast.CallExpr)
	if !ok {
		return nil
	}
	if id, ok := ast.Unparen(call.Fun).(*ast.Ident); !ok || id.Name != "newAccessIssuer" {
		return nil
	}
	return []string{callsNewAccessIssuer}
}

var newAccessIssuerSites = map[string]astcensus.Row{
	astcensus.Key(authruntimeDir+"/kidwiring.go", "newRecordingIssuer", callsNewAccessIssuer): {
		Count: 1, Why: "the one builder; it adds the kid recorder",
	},
}

// newAccessIssuer builds an issuer with no kid recorder. Its one caller in
// this package must be newRecordingIssuer, so no runtime path can mint around
// the recorder.
func TestNewAccessIssuerHasOneCallerNewRecordingIssuer(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, newAccessIssuerRule, newAccessIssuerSites)
}

func TestNewAccessIssuerCensusNamesAPlantedCaller(t *testing.T) {
	root := plantCensusTree(t, map[string]string{
		authruntimeDir + "/kidwiring.go": "package authruntime\n\nfunc newRecordingIssuer() {\n\t_, _ = newAccessIssuer(1, 2)\n}\n",
		authruntimeDir + "/x.go":         "package authruntime\n\nvar plantedAtInit, _ = newAccessIssuer(1, 2)\n\nfunc plantedMint() {\n\t_, _ = newAccessIssuer(1, 2)\n}\n",
		authruntimeDir + "/y.go":         "package authruntime\n\nvar plantedValue = newAccessIssuer\n\nfunc (s srv) plantedMethod() {\n\t_, _ = s.newAccessIssuer(1, 2)\n}\n",
		authruntimeDir + "/x_test.go":    "package authruntime\n\nfunc plantedTest() {\n\t_, _ = newAccessIssuer(1, 2)\n}\n",
		authruntimeDir + "/sub/s.go":     "package sub\n\nfunc skipped() {\n\t_, _ = newAccessIssuer(1, 2)\n}\n",
	})
	rule := newAccessIssuerRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, newAccessIssuerSites)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		astcensus.Key(authruntimeDir+"/x.go", "<decl>", callsNewAccessIssuer) + ": found 1, no row",
		astcensus.Key(authruntimeDir+"/x.go", "plantedMint", callsNewAccessIssuer) + ": found 1, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

func TestNewAccessIssuerCensusLooksThroughParentheses(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		found      int
	}{
		{"parenthesized callee", "_, _ = (newAccessIssuer)(1, 2)", 1},
		{"doubly parenthesized callee", "_, _ = ((newAccessIssuer))(1, 2)", 1},
		{"plain call control", "_, _ = newAccessIssuer(1, 2)", 1},
		{"parenthesized method callee control", "_, _ = (s.newAccessIssuer)(1, 2)", 0},
		{"parenthesized other callee control", "_, _ = (other)(1, 2)", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := plantCensusTree(t, map[string]string{
				authruntimeDir + "/x.go": "package authruntime\n\nfunc planted() {\n\t" + tc.body + "\n}\n",
			})
			rule := newAccessIssuerRule
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			var want []string
			if tc.found > 0 {
				want = []string{astcensus.Key(authruntimeDir+"/x.go", "planted", callsNewAccessIssuer) + ": found 1, no row"}
			}
			if !slices.Equal(problems, want) {
				t.Fatalf("problems = %q, want exactly %q", problems, want)
			}
		})
	}
}
