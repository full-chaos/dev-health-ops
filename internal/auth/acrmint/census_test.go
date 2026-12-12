package acrmint

import (
	"encoding/json"
	"go/ast"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/auth/contracts"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
)

const (
	acrmintImportPath = "github.com/full-chaos/dev-health-ops/internal/auth/acrmint"
	acrmintDir        = "internal/auth/acrmint"
	referencesNew     = "references acrmint.New"
)

// newReferenceRule reads every non-test Go file of the module but this package's own (its subdirs are read), and
// MinFiles keeps an empty answer from being a walk that saw nothing. A selector catches a function value as well as a
// call, under whatever name the file imports the package.
var newReferenceRule = astcensus.Rule{
	Dirs:     []string{"."},
	Skip:     func(rel string) bool { return path.Dir(rel) == acrmintDir },
	SkipDir:  skipNonModuleDir,
	MinFiles: 1000,
	Match:    matchNewReference,
}

func skipNonModuleDir(rel string) bool {
	switch path.Base(rel) {
	case ".git", "node_modules", "vendor", ".venv", "third_party":
		return true
	}
	return false
}

func matchNewReference(f *ast.File, stack []ast.Node) []string {
	switch n := stack[len(stack)-1].(type) {
	case *ast.ImportSpec:
		if n.Name != nil && n.Name.Name == "." && importsACRMint(n) {
			return []string{referencesNew}
		}
	case *ast.SelectorExpr:
		x, ok := ast.Unparen(n.X).(*ast.Ident)
		if ok && n.Sel.Name == "New" && slices.Contains(acrmintNames(f), x.Name) {
			return []string{referencesNew}
		}
	}
	return nil
}

// acrmintNames is every name the file can call the package by; a dot import is a reference by itself.
func acrmintNames(f *ast.File) []string {
	var names []string
	for _, spec := range f.Imports {
		if !importsACRMint(spec) {
			continue
		}
		switch {
		case spec.Name == nil:
			names = append(names, path.Base(acrmintImportPath))
		case spec.Name.Name != "_" && spec.Name.Name != ".":
			names = append(names, spec.Name.Name)
		}
	}
	return names
}

func importsACRMint(spec *ast.ImportSpec) bool {
	got, err := strconv.Unquote(spec.Path.Value)
	return err == nil && got == acrmintImportPath
}

func plantModule(t *testing.T, files map[string]string) string {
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

func plantedProblems(t *testing.T, root string) []string {
	t.Helper()
	rule := newReferenceRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	return problems
}

// The census counts a call, a function value and an aliased import, and an import
// of the package with no reference to New is not one: O3 imports it for
// PGImpersonation.
func TestTheCensusFindsEveryFormOfAReferenceToNew(t *testing.T) {
	found := []string{astcensus.Key("internal/p/p.go", "<decl>", referencesNew) + ": found 1, no row"}
	for name, tc := range map[string]struct {
		source string
		want   []string
	}{
		"a call":           {`package p; import "` + acrmintImportPath + `"; var _, _ = acrmint.New(acrmint.Config{})`, found},
		"a function value": {`package p; import "` + acrmintImportPath + `"; var f = acrmint.New`, found},
		"an alias":         {`package p; import m "` + acrmintImportPath + `"; var f = m.New`, found},
		"a blank first":    {`package p; import (_ "` + acrmintImportPath + `"; "` + acrmintImportPath + `"); var f = acrmint.New`, found},
		"two aliases":      {`package p; import (a "` + acrmintImportPath + `"; b "` + acrmintImportPath + `"); var f = b.New`, found},
		"a dot import":     {`package p; import . "` + acrmintImportPath + `"; var f = New`, found},
		"the checker":      {`package p; import "` + acrmintImportPath + `"; var c = acrmint.PGImpersonation{}`, nil},
		"another New":      {`package p; import "errors"; var e = errors.New("x")`, nil},
	} {
		root := plantModule(t, map[string]string{"internal/p/p.go": tc.source})
		if got := plantedProblems(t, root); !slices.Equal(got, tc.want) {
			t.Errorf("%s: problems %q, want exactly %q", name, got, tc.want)
		}
	}
}

func TestTheACRMintCensusNamesAPlantedReference(t *testing.T) {
	planted := func(pkg string) string {
		return "package " + pkg + "\n\nimport \"" + acrmintImportPath + "\"\n\nfunc Planted() any {\n\treturn acrmint.New\n}\n"
	}
	root := plantModule(t, map[string]string{
		"internal/x/x.go":                planted("x"),
		"internal/x/x_test.go":           planted("x"),
		"internal/x/testdata/t.go":       planted("t"),
		"internal/auth/acrmint/own.go":   planted("acrmint"),
		"internal/auth/acrmint/sub/s.go": planted("sub"),
		".git/g/g.go":                    planted("g"),
		"web/node_modules/n/n.go":        planted("n"),
		"vendor/v/v.go":                  planted("v"),
		"tools/.venv/e/e.go":             planted("e"),
		"internal/third_party/p/p.go":    planted("p"),
	})
	want := []string{
		astcensus.Key("internal/auth/acrmint/sub/s.go", "Planted", referencesNew) + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "Planted", referencesNew) + ": found 1, no row",
	}
	if got := plantedProblems(t, root); !slices.Equal(got, want) {
		t.Fatalf("problems %q, want exactly %q", got, want)
	}
}

// TestTheACRMintIsDarkAndItsClassStaysUnconsumed is acp's condition 6 on the O2 plan,
// as restated on the O3 plan (Q5): before O4, no production file references
// acrmint.New and the user_access_token class row stays "unconsumed". O4's token
// endpoint changes both, and this census, in one change: a reference alone, or a
// status flip alone, fails here. O3 imports the package for the actor check, so an
// import is not a reference.
func TestTheACRMintIsDarkAndItsClassStaysUnconsumed(t *testing.T) {
	root, err := contracts.RepoRoot(".")
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, newReferenceRule, nil)
	raw, err := os.ReadFile(filepath.Join(contracts.ContractsDir(root), "credential-classes.json"))
	if err != nil {
		t.Fatal(err)
	}
	var registry struct {
		Classes []struct {
			ClassID string `json:"class_id"`
			Status  string `json:"status"`
		} `json:"classes"`
	}
	if err := json.Unmarshal(raw, &registry); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, class := range registry.Classes {
		if class.ClassID == contracts.UserAccessTokenClass {
			found = true
			if class.Status != "unconsumed" {
				t.Errorf("user_access_token status %q before O4; want unconsumed", class.Status)
			}
		}
	}
	if !found {
		t.Fatal("the registry has no user_access_token row")
	}
}

// A parenthesized package name is the same reference as the bare one.
func TestTheACRMintCensusLooksThroughParentheses(t *testing.T) {
	found := []string{astcensus.Key("internal/p/p.go", "<decl>", referencesNew) + ": found 1, no row"}
	for name, tc := range map[string]struct {
		source string
		want   []string
	}{
		"a parenthesized package":         {`package p; import "` + acrmintImportPath + `"; var f = (acrmint).New`, found},
		"a doubly parenthesized package":  {`package p; import "` + acrmintImportPath + `"; var f = ((acrmint)).New`, found},
		"a parenthesized alias":           {`package p; import m "` + acrmintImportPath + `"; var f = (m).New`, found},
		"a parenthesized selector call":   {`package p; import "` + acrmintImportPath + `"; var _, _ = (acrmint.New)(acrmint.Config{})`, found},
		"a parenthesized other package":   {`package p; import "errors"; var e = (errors).New("x")`, nil},
		"a parenthesized unrelated alias": {`package p; import "` + acrmintImportPath + `"; var e = (other).New`, nil},
	} {
		root := plantModule(t, map[string]string{"internal/p/p.go": tc.source})
		if got := plantedProblems(t, root); !slices.Equal(got, tc.want) {
			t.Errorf("%s: problems %q, want exactly %q", name, got, tc.want)
		}
	}
}
