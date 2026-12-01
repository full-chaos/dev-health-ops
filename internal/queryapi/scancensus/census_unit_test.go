package scancensus

import (
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/tools/go/packages"
)

func TestNeutralizeKeepsSelectListTypes(t *testing.T) {
	got := Neutralize("SELECT sum(x) AS n FROM t WHERE org_id = {org_id:String} AND d >= {d:Date} %s\nLIMIT %d")[0]
	for _, want := range []string{"defaultValueOfTypeName('String')", "defaultValueOfTypeName('Date')", "LIMIT 1"} {
		if !strings.Contains(got, want) {
			t.Errorf("neutralized statement lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "%s") || strings.Contains(got, "{") {
		t.Errorf("neutralized statement keeps a placeholder:\n%s", got)
	}
}

func TestNeutralizeKeepsALiteralPercent(t *testing.T) {
	if got := Neutralize("SELECT 1 FROM t WHERE p LIKE '100%%'")[0]; !strings.Contains(got, "'100%'") {
		t.Errorf("a literal percent was lost: %s", got)
	}
}

func TestSelectListSplices(t *testing.T) {
	cases := []struct {
		statement string
		want      bool
	}{
		{"SELECT a, %s AS value FROM t", true},
		{"SELECT a, coalesce(%s, '') FROM t", true},
		{"SELECT a, sum(b) FROM t WHERE x = 1 %s", false},
		{"SELECT a, (SELECT count() FROM u WHERE k = 1 AND %s) AS n FROM t", false},
		{"SELECT a, (%s) AS n FROM t", true},
		{"SELECT a, 'FROM %s' FROM t", true},
		{"SELECT (SELECT count() FROM u WHERE k = 1) AS c, %s AS n FROM t", true},
		{"SELECT (SELECT count() FROM u WHERE k = 1) AS c, (SELECT 1 FROM v WHERE %s) AS d FROM t", false},
		{"SELECT (SELECT max(x) FROM u WHERE k = 1), coalesce(%s, 0) AS n FROM t", true},
	}
	for _, c := range cases {
		if got := SelectListSplices(c.statement); got != c.want {
			t.Errorf("SelectListSplices(%q) = %v, want %v", c.statement, got, c.want)
		}
	}
}

// A reader that declares its own narrow interface is a reader: the census finds
// a scanner by method set, not by the name of its type.
func TestHasScanMethodFindsAScannerByMethodSet(t *testing.T) {
	const src = `package p
type localRows interface {
	Next() bool
	Scan(dest ...any) error
}
type named struct{}
func (named) Scan(dest ...any) error { return nil }
type wrongArgs struct{}
func (wrongArgs) Scan(dest any) error { return nil }
type wrongResult struct{}
func (wrongResult) Scan(dest ...any) bool { return false }
type typed struct{}
func (typed) Scan(dest ...string) error { return nil }
`
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "p.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	pkg, err := (&types.Config{Importer: importer.Default()}).Check("p", fset, []*ast.File{file}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]bool{"localRows": true, "named": true, "wrongArgs": false, "wrongResult": false, "typed": false} {
		if got := hasScanMethod(pkg.Scope().Lookup(name).Type(), pkg); got != want {
			t.Errorf("hasScanMethod(%s) = %v, want %v", name, got, want)
		}
	}
}

func TestDiffPinsNeverClearsAChangedOrNewSite(t *testing.T) {
	a := "internal/queryapi/x/a.go|read|*string,*float64|aaaaaaaaaaaa|spliced-select-list"
	aEdited := "internal/queryapi/x/a.go|read|*string,*float64|bbbbbbbbbbbb|spliced-select-list"
	b := "internal/queryapi/x/b.go|other|*uint64|cccccccccccc|not-describable"
	c := "internal/queryapi/x/c.go|fresh|*uint64|dddddddddddd|not-describable"

	changed, added, stale := diffPins([]string{a, b}, []string{a, b})
	if len(changed)+len(added)+len(stale) != 0 {
		t.Errorf("identical sets differ: %v %v %v", changed, added, stale)
	}
	// A planted SQL edit at a pinned site changes its digest: changed, never stale.
	changed, added, stale = diffPins([]string{a, b}, []string{aEdited, b})
	if len(changed) != 1 || changed[0] != aEdited || len(added) != 0 || len(stale) != 0 {
		t.Errorf("edited pin: changed=%v added=%v stale=%v", changed, added, stale)
	}
	// A new unverifiable site is never pinned by the tool.
	changed, added, stale = diffPins([]string{a, b}, []string{a, b, c})
	if len(added) != 1 || added[0] != c || len(changed) != 0 || len(stale) != 0 {
		t.Errorf("new site: changed=%v added=%v stale=%v", changed, added, stale)
	}
	// A site made verifiable (or deleted) leaves its pin stale; only that is removable.
	changed, added, stale = diffPins([]string{a, b}, []string{b})
	if len(stale) != 1 || stale[0] != a || len(changed) != 0 || len(added) != 0 {
		t.Errorf("verifiable site: changed=%v added=%v stale=%v", changed, added, stale)
	}
	if got := removePins([]string{a, b}, stale); len(got) != 1 || got[0] != b {
		t.Errorf("removePins = %v, want only %s", got, b)
	}
	// Edited and made verifiable at once cannot hide: the edited one is changed, the other stale.
	changed, _, stale = diffPins([]string{a, b}, []string{aEdited})
	if len(changed) != 1 || len(stale) != 1 || stale[0] != b {
		t.Errorf("mixed: changed=%v stale=%v", changed, stale)
	}
}

// siteDigestSource type-checks a one-file package and returns the siteSource of
// the function named fn.
func siteDigestSource(t *testing.T, src, fn string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "p.go")
	if err := os.WriteFile(path, []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	info := &types.Info{
		Types: map[ast.Expr]types.TypeAndValue{},
		Defs:  map[*ast.Ident]types.Object{},
		Uses:  map[*ast.Ident]types.Object{},
	}
	tp, err := (&types.Config{Importer: importer.Default()}).Check("p", fset, []*ast.File{file}, info)
	if err != nil {
		t.Fatal(err)
	}
	p := &packages.Package{Fset: fset, Syntax: []*ast.File{file}, Types: tp, TypesInfo: info}
	for _, d := range file.Decls {
		if fd, ok := d.(*ast.FuncDecl); ok && fd.Name.Name == fn {
			return siteSource(p, file, fd)
		}
	}
	t.Fatalf("function %s not found", fn)
	return ""
}

const siteDigestFixture = `package p
const readA = "SELECT a FROM t"
const readB = "SELECT b FROM u"
const other = "SELECT c FROM v"
func a() string { return readA }
func b() string { return readB }
func viaHelper() string { return helper() }
func helper() string { return readB }
`

func TestSiteDigestIgnoresAnUnrelatedConstantOfTheSameFile(t *testing.T) {
	base := siteDigestSource(t, siteDigestFixture, "a")
	edited := siteDigestSource(t, strings.Replace(siteDigestFixture, "SELECT c FROM v", "SELECT c, d FROM v", 1), "a")
	if base != edited {
		t.Errorf("an unrelated constant moved the digest source of a():\n%q\n%q", base, edited)
	}
	editedB := siteDigestSource(t, strings.Replace(siteDigestFixture, "SELECT b FROM u", "SELECT b, e FROM u", 1), "a")
	if base != editedB {
		t.Errorf("a constant a() does not name moved its digest source:\n%q\n%q", base, editedB)
	}
}

func TestSiteDigestMovesWhenAReferencedConstantChanges(t *testing.T) {
	base := siteDigestSource(t, siteDigestFixture, "a")
	edited := siteDigestSource(t, strings.Replace(siteDigestFixture, "SELECT a FROM t", "SELECT a, z FROM t", 1), "a")
	if base == edited {
		t.Error("a referenced constant changed and the digest source stayed")
	}
}

func TestSiteDigestMovesWhenAHelperConstantChanges(t *testing.T) {
	base := siteDigestSource(t, siteDigestFixture, "viaHelper")
	edited := siteDigestSource(t, strings.Replace(siteDigestFixture, "SELECT b FROM u", "SELECT b, e FROM u", 1), "viaHelper")
	if base == edited {
		t.Error("a constant of a reached helper changed and the digest source stayed")
	}
}
