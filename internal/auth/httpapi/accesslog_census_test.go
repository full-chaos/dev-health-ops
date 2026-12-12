package httpapi

import (
	"go/ast"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const writesAccessLine = "writes the \"http request\" line"

// accessLineRule reads the whole auth tree, testdata too; only a literal in a function body counts.
var accessLineRule = astcensus.Rule{
	Dirs:         []string{"internal/auth"},
	MinFiles:     400,
	Match:        matchAccessLine,
	KeepTestdata: true,
}

func matchAccessLine(_ *ast.File, stack []ast.Node) []string {
	lit, ok := stack[len(stack)-1].(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return nil
	}
	if value, err := strconv.Unquote(lit.Value); err != nil || value != "http request" {
		return nil
	}
	for i, node := range stack[:len(stack)-1] {
		if fn, ok := node.(*ast.FuncDecl); ok {
			if fn.Body != nil && stack[i+1] == fn.Body {
				return []string{writesAccessLine}
			}
			return nil
		}
	}
	return nil
}

var accessLineSites = map[string]astcensus.Row{
	astcensus.Key("internal/auth/httpapi/accesslog.go", "accessObserver.observe", writesAccessLine): {
		Count: 1, Why: "the one access-line emitter of every auth listener",
	},
}

// The access line is written in one place only, so every field the observer
// adds reaches every access line of every auth listener.
func TestTheAccessLineHasOneEmitterInTheAuthTree(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, accessLineRule, accessLineSites)
}

func TestAccessLineCensusNamesAPlantedEmitter(t *testing.T) {
	const line = "\tlog(\"http request\")\n"
	root := plantCensusTree(t, map[string]string{
		"internal/auth/httpapi/accesslog.go": "package httpapi\n\nfunc (o *accessObserver) observe() {\n" + line + "}\n",
		"internal/auth/x/x.go":               "package x\n\nfunc planted() {\n" + line + "\tgo func() {\n\t" + line + "\t}()\n}\n",
		"internal/auth/x/testdata/t.go":      "package t\n\nfunc plantedData() {\n" + line + "}\n",
		"internal/auth/x/decl.go":            "package x\n\nvar notABody = \"http request\"\n\nvar alsoNot = func() string { return \"http request\" }\n\nfunc tag(v struct {\n\tA int \"http request\"\n}) {\n\tlog(\"http request \")\n}\n",
		"internal/auth/x/x_test.go":          "package x\n\nfunc plantedTest() {\n" + line + "}\n",
		"internal/other/o.go":                "package other\n\nfunc outside() {\n" + line + "}\n",
	})
	rule := accessLineRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, accessLineSites)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		astcensus.Key("internal/auth/x/testdata/t.go", "plantedData", writesAccessLine) + ": found 1, no row",
		astcensus.Key("internal/auth/x/x.go", "planted", writesAccessLine) + ": found 2, no row",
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
