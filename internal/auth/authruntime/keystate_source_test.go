package authruntime

import (
	"go/ast"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const (
	authruntimeDir          = "internal/auth/authruntime"
	declaresKeyStateSource  = "declares keyStateSource"
	assignsKeyStateSource   = "assigns keyStateSource"
	addressesKeyStateSource = "takes &keyStateSource"
)

var keyStateSourceRule = astcensus.Rule{
	Dirs:     []string{authruntimeDir},
	SkipDir:  func(rel string) bool { return rel != authruntimeDir },
	MinFiles: 20,
	Match:    matchKeyStateSource,
}

func matchKeyStateSource(_ *ast.File, stack []ast.Node) []string {
	var kinds []string
	switch n := stack[len(stack)-1].(type) {
	case *ast.ValueSpec:
		for _, ident := range n.Names {
			if ident.Name == "keyStateSource" {
				kinds = append(kinds, declaresKeyStateSource)
			}
		}
	case *ast.AssignStmt:
		for _, lhs := range n.Lhs {
			if ident, ok := ast.Unparen(lhs).(*ast.Ident); ok && ident.Name == "keyStateSource" {
				kinds = append(kinds, assignsKeyStateSource)
			}
		}
	case *ast.UnaryExpr:
		if ident, ok := ast.Unparen(n.X).(*ast.Ident); ok && n.Op == token.AND && ident.Name == "keyStateSource" {
			kinds = append(kinds, addressesKeyStateSource)
		}
	}
	return kinds
}

var keyStateSourceSites = map[string]astcensus.Row{
	astcensus.Key(authruntimeDir+"/runtime.go", "<decl>", declaresKeyStateSource): {
		Count: 1, Why: "the one declaration; only _test.go files replace it",
	},
}

// TestKeyStateSourceIsAssignedOnlyByTests: keyStateSource is unexported and
// no production file of this package assigns it, so no env var, flag or
// config value can swap the key state source of a production binary; only
// _test.go files replace it.
func TestKeyStateSourceIsAssignedOnlyByTests(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, keyStateSourceRule, keyStateSourceSites)
}

func TestKeyStateSourceCensusNamesAPlantedAssign(t *testing.T) {
	root := plantCensusTree(t, map[string]string{
		authruntimeDir + "/runtime.go":    "package authruntime\n\nvar keyStateSource = 1\n",
		authruntimeDir + "/x.go":          "package authruntime\n\nfunc plantedSwap() {\n\tkeyStateSource = 2\n\t_ = &keyStateSource\n}\n",
		authruntimeDir + "/y.go":          "package authruntime\n\nfunc plantedRead() int {\n\tother := keyStateSource\n\treturn other\n}\n",
		authruntimeDir + "/x_test.go":     "package authruntime\n\nfunc init() { keyStateSource = 3 }\n",
		authruntimeDir + "/sub/s.go":      "package sub\n\nfunc skipped() { keyStateSource = 4 }\n",
		authruntimeDir + "/testdata/t.go": "package t\n\nfunc skipped() { keyStateSource = 5 }\n",
	})
	rule := keyStateSourceRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, keyStateSourceSites)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		astcensus.Key(authruntimeDir+"/x.go", "plantedSwap", assignsKeyStateSource) + ": found 1, no row",
		astcensus.Key(authruntimeDir+"/x.go", "plantedSwap", addressesKeyStateSource) + ": found 1, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

func plantCensusTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for rel, source := range files {
		full := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(source), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func TestKeyStateSourceCensusLooksThroughParentheses(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		want       []string
	}{
		{"parenthesized assign target", "(keyStateSource) = 2", []string{assignsKeyStateSource}},
		{"doubly parenthesized assign target", "((keyStateSource)) = 2", []string{assignsKeyStateSource}},
		{"parenthesized target in a tuple", "(keyStateSource), other = 1, 2", []string{assignsKeyStateSource}},
		{"parenthesized address operand", "_ = &(keyStateSource)", []string{addressesKeyStateSource}},
		{"parenthesized address", "_ = (&keyStateSource)", []string{addressesKeyStateSource}},
		{"parenthesized read control", "other := (keyStateSource)", nil},
		{"parenthesized other target control", "(other) = 2", nil},
		{"parenthesized other address control", "_ = &(other)", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := plantCensusTree(t, map[string]string{
				authruntimeDir + "/x.go": "package authruntime\n\nfunc planted() {\n\t" + tc.body + "\n}\n",
			})
			rule := keyStateSourceRule
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			var want []string
			for _, kind := range tc.want {
				want = append(want, astcensus.Key(authruntimeDir+"/x.go", "planted", kind)+": found 1, no row")
			}
			if !slices.Equal(problems, want) {
				t.Fatalf("problems = %q, want exactly %q", problems, want)
			}
		})
	}
}
