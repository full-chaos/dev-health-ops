package authruntime

import (
	"errors"
	"go/ast"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const (
	edgetokenDir        = "internal/auth/edgetoken"
	importsRetiredHS256 = "imports the retired HS256 token package"
)

var hs256KeyRule = astcensus.Rule{
	Dirs:        []string{"internal", "cmd", "deploy"},
	MinFiles:    10000,
	Match:       matchRetiredHS256Import,
	KeepTests:   true,
	ImportsOnly: true,
}

func matchRetiredHS256Import(_ *ast.File, stack []ast.Node) []string {
	spec, ok := stack[len(stack)-1].(*ast.ImportSpec)
	if !ok {
		return nil
	}
	if value, _ := strconv.Unquote(spec.Path.Value); value == "github.com/full-chaos/dev-health-ops/"+edgetokenDir {
		return []string{importsRetiredHS256}
	}
	return nil
}

// The HS256 token package is gone: its directory does not exist and no Go file, test or not, imports it. auth-service
// and go-api verify no HS256 token, and the token lifetimes and the retired alg are named where they are used.
func TestNoGoFileImportsTheRetiredHS256TokenPackage(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, edgetokenDir)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("%s still exists (stat error %v)", edgetokenDir, err)
	}
	astcensus.Check(t, root, hs256KeyRule, nil)
}

func TestHS256KeyCensusNamesAPlantedImport(t *testing.T) {
	const retired = "\"github.com/full-chaos/dev-health-ops/" + edgetokenDir + "\""
	root := plantCensusTree(t, map[string]string{
		"internal/a/x.go":          "package a\n\nimport _ " + retired + "\n",
		"internal/a/x_test.go":     "package a\n\nimport (\n\t\"testing\"\n\n\tet " + retired + "\n)\n\nfunc TestX(t *testing.T) { et.F() }\n",
		"cmd/c/c.go":               "package main\n\nimport . " + retired + "\n",
		"deploy/d/d_test.go":       "package d\n\nimport _ " + retired + "\n",
		"internal/a/y.go":          "package a\n\nimport _ \"github.com/full-chaos/dev-health-ops/internal/auth/edgetokenx\"\n",
		"internal/a/testdata/t.go": "package t\n\nimport _ " + retired + "\n",
		"api/z.go":                 "package z\n\nimport _ " + retired + "\n",
	})
	rule := hs256KeyRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		astcensus.Key("cmd/c/c.go", "<decl>", importsRetiredHS256) + ": found 1, no row",
		astcensus.Key("deploy/d/d_test.go", "<decl>", importsRetiredHS256) + ": found 1, no row",
		astcensus.Key("internal/a/x.go", "<decl>", importsRetiredHS256) + ": found 1, no row",
		astcensus.Key("internal/a/x_test.go", "<decl>", importsRetiredHS256) + ": found 1, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}
