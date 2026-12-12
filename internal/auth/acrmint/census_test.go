package acrmint

import (
	"encoding/json"
	"go/ast"
	"os"
	"path"
	"path/filepath"
	"slices"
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
	selector, ok := stack[len(stack)-1].(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != "New" {
		return nil
	}
	x, ok := selector.X.(*ast.Ident)
	if !ok {
		return nil
	}
	if local := astcensus.ImportName(f, acrmintImportPath); local == "" || x.Name != local {
		return nil
	}
	return []string{referencesNew}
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
