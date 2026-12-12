package astcensus

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func plant(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for rel, text := range files {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func matchCalls(f *ast.File, stack []ast.Node) []string {
	call, ok := stack[len(stack)-1].(*ast.CallExpr)
	if !ok {
		return nil
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return nil
	}
	id, ok := sel.X.(*ast.Ident)
	if !ok {
		return nil
	}
	return []string{"call " + id.Name + "." + sel.Sel.Name}
}

func scanOf(t *testing.T, files map[string]string, r Rule) (map[string]int, int) {
	t.Helper()
	root := plant(t, files)
	if r.Match == nil {
		r.Match = matchCalls
	}
	found, n, err := Scan(root, r)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	return found, n
}

func wantCount(t *testing.T, found map[string]int, key string, want int) {
	t.Helper()
	if got := found[key]; got != want {
		t.Errorf("found[%q] = %d, want %d (found %v)", key, got, want, found)
	}
}

func parseSrc(t *testing.T, src string) *ast.File {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), "x.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestScanKeysASiteByFileAndFunction(t *testing.T) {
	found, _ := scanOf(t, map[string]string{"a/a.go": "package a\n\nfunc F() { pkg.F() }\n\ntype T struct{}\n\nfunc (t *T) M() { pkg.F() }\n\nfunc G() {\n\tfn := func() { pkg.F() }\n\tfn()\n}\n"}, Rule{Dirs: []string{"a"}})
	wantCount(t, found, Key("a/a.go", "F", "call pkg.F"), 1)
	wantCount(t, found, Key("a/a.go", "T.M", "call pkg.F"), 1)
	wantCount(t, found, Key("a/a.go", "G", "call pkg.F"), 1)
}

func TestScanKeysAPackageLevelSiteAsDecl(t *testing.T) {
	found, _ := scanOf(t, map[string]string{"a/a.go": "package a\n\nvar x = pkg.F()\n"}, Rule{Dirs: []string{"a"}})
	wantCount(t, found, Key("a/a.go", "<decl>", "call pkg.F"), 1)
}

func TestScanCountsTwoCallsInOneFunction(t *testing.T) {
	found, _ := scanOf(t, map[string]string{"a/a.go": "package a\n\nfunc F() {\n\tpkg.F()\n\tpkg.F()\n}\n"}, Rule{Dirs: []string{"a"}})
	wantCount(t, found, Key("a/a.go", "F", "call pkg.F"), 2)
}

func TestScanSkipsTestFilesAndTestdata(t *testing.T) {
	found, n := scanOf(t, map[string]string{
		"a/a.go":            "package a\n\nfunc F() { pkg.F() }\n",
		"a/a_test.go":       "package a\n\nfunc TestF() { pkg.F() }\n",
		"a/testdata/b/b.go": "package b\n\nfunc F() { pkg.F() }\n",
	}, Rule{Dirs: []string{"a"}})
	wantCount(t, found, Key("a/a.go", "F", "call pkg.F"), 1)
	wantCount(t, found, Key("a/a_test.go", "TestF", "call pkg.F"), 0)
	wantCount(t, found, Key("a/testdata/b/b.go", "F", "call pkg.F"), 0)
	if n != 1 {
		t.Errorf("files = %d, want 1", n)
	}
}

func TestScanAppliesSkip(t *testing.T) {
	found, n := scanOf(t, map[string]string{
		"a/a.go":   "package a\n\nfunc F() { pkg.F() }\n",
		"a/gen.go": "package a\n\nfunc G() { pkg.F() }\n",
	}, Rule{Dirs: []string{"a"}, Skip: func(rel string) bool { return strings.HasSuffix(rel, "gen.go") }})
	wantCount(t, found, Key("a/a.go", "F", "call pkg.F"), 1)
	wantCount(t, found, Key("a/gen.go", "G", "call pkg.F"), 0)
	if n != 1 {
		t.Errorf("files = %d, want 1", n)
	}
}

func TestMatchSeesTheAncestorStack(t *testing.T) {
	calls := 0
	rootIsFile := true
	deepEnough := true
	match := func(f *ast.File, stack []ast.Node) []string {
		if len(stack) == 0 {
			return nil
		}
		if _, ok := stack[len(stack)-1].(*ast.CallExpr); !ok {
			return nil
		}
		calls++
		if _, ok := stack[0].(*ast.File); !ok {
			rootIsFile = false
		}
		if len(stack) < 3 {
			deepEnough = false
		}
		return nil
	}
	scanOf(t, map[string]string{"a/a.go": "package a\n\nfunc F() { pkg.F() }\n"}, Rule{Dirs: []string{"a"}, Match: match})
	if calls == 0 {
		t.Fatal("Match saw no call")
	}
	if !rootIsFile {
		t.Error("stack[0] is not the *ast.File")
	}
	if !deepEnough {
		t.Error("stack has fewer than 3 nodes at a call")
	}
}

func TestProblemsReportsAnUnlistedSite(t *testing.T) {
	got := Problems(map[string]int{"a.go F|k": 1}, map[string]Row{})
	if len(got) != 1 || !strings.Contains(got[0], "a.go F|k") {
		t.Errorf("Problems = %q, want one line naming a.go F|k", got)
	}
}

func TestProblemsReportsACountDrift(t *testing.T) {
	got := Problems(map[string]int{"a.go F|k": 2}, map[string]Row{"a.go F|k": {Count: 1, Why: "reason"}})
	if len(got) != 1 || !strings.Contains(got[0], "a.go F|k") {
		t.Errorf("Problems = %q, want one line naming a.go F|k", got)
	}
}

func TestProblemsReportsAStaleRow(t *testing.T) {
	got := Problems(map[string]int{}, map[string]Row{"a.go F|k": {Count: 1, Why: "reason"}})
	if len(got) != 1 || !strings.Contains(got[0], "a.go F|k") {
		t.Errorf("Problems = %q, want one line naming a.go F|k", got)
	}
}

func TestProblemsReportsARowWithNoReason(t *testing.T) {
	got := Problems(map[string]int{"a.go F|k": 1}, map[string]Row{"a.go F|k": {Count: 1, Why: "  "}})
	if len(got) != 1 || !strings.Contains(got[0], "a.go F|k") {
		t.Errorf("Problems = %q, want one line naming a.go F|k", got)
	}
}

func TestProblemsIsEmptyWhenRowsMatch(t *testing.T) {
	got := Problems(map[string]int{"a.go F|k": 1}, map[string]Row{"a.go F|k": {Count: 1, Why: "reason"}})
	if len(got) != 0 {
		t.Errorf("Problems = %q, want none", got)
	}
}

func TestCheckProblemsRefusesAScanUnderMinFiles(t *testing.T) {
	root := plant(t, map[string]string{"a/a.go": "package a\n\nfunc F() {}\n"})
	got, err := CheckProblems(root, Rule{Dirs: []string{"a"}, MinFiles: 2, Match: matchCalls}, map[string]Row{})
	if err != nil {
		t.Fatalf("CheckProblems: %v", err)
	}
	if len(got) != 1 {
		t.Errorf("CheckProblems = %q, want one line for the file floor", got)
	}
}

func TestFuncNameNamesMethodsByReceiver(t *testing.T) {
	f := parseSrc(t, "package a\n\ntype T struct{}\n\ntype G[K any] struct{}\n\nfunc Plain() {}\n\nfunc (T) V() {}\n\nfunc (*T) P() {}\n\nfunc (g G[K]) Gen() {}\n\nfunc (g *G[K]) GenP() {}\n")
	want := []string{"Plain", "T.V", "T.P", "G.Gen", "G.GenP"}
	got := map[string]bool{}
	for _, d := range f.Decls {
		if fn, ok := d.(*ast.FuncDecl); ok {
			got[FuncName(fn)] = true
		}
	}
	for _, name := range want {
		if !got[name] {
			t.Errorf("FuncName never returned %q (got %v)", name, got)
		}
	}
}

func TestImportNamesReadsEveryLocalName(t *testing.T) {
	f := parseSrc(t, "package a\n\nimport (\n\t\"example.com/x/plain\"\n\tal \"example.com/x/aliased\"\n\t\"example.com/x/twice\"\n\tagain \"example.com/x/twice\"\n\t. \"example.com/x/dotted\"\n\t_ \"example.com/x/blank\"\n\t\"example.com/y/other\"\n)\n")
	for _, tc := range []struct {
		path  string
		names []string
		dot   bool
	}{
		{"example.com/x/plain", []string{"plain"}, false},
		{"example.com/x/aliased", []string{"al"}, false},
		{"example.com/x/twice", []string{"twice", "again"}, false},
		{"example.com/x/dotted", nil, true},
		{"example.com/x/blank", nil, false},
		{"example.com/y/other", []string{"other"}, false},
		{"example.com/x/absent", nil, false},
	} {
		names, dot := ImportNames(f, tc.path)
		if !slices.Equal(names, tc.names) || dot != tc.dot {
			t.Errorf("ImportNames(%q) = %q, %v; want %q, %v", tc.path, names, dot, tc.names, tc.dot)
		}
	}
}

func matchFuncs(f *ast.File, stack []ast.Node) []string {
	if _, ok := stack[len(stack)-1].(*ast.FuncDecl); ok {
		return []string{"func"}
	}
	return nil
}

func TestScanDoesNotOpenASkippedDir(t *testing.T) {
	root := plant(t, map[string]string{"internal/a/a.go": "package a\n\nfunc F() {}\n"})
	locked := filepath.Join(root, "internal", "skip", "locked")
	if err := os.MkdirAll(locked, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(locked, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
	if _, err := os.ReadDir(locked); err == nil {
		t.Fatalf("the locked dir opened (euid %d): this cell cannot prove the skip; run as a non-root user", os.Geteuid())
	}
	rule := Rule{
		Dirs:    []string{"internal"},
		SkipDir: func(rel string) bool { return rel == "internal/skip" },
		Match:   matchFuncs,
	}
	found, _, err := Scan(root, rule)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(found) != 1 || found[Key("internal/a/a.go", "F", "func")] != 1 {
		t.Errorf("found = %v, want only internal/a/a.go F|func once", found)
	}
}

func TestKeepTestdataReadsTestdataDirs(t *testing.T) {
	root := plant(t, map[string]string{
		"internal/a/a.go":          "package a\n\nfunc F() {}\n",
		"internal/a/testdata/t.go": "package t\n\nfunc G() {}\n",
	})
	rule := Rule{Dirs: []string{"internal"}, Match: matchFuncs}
	found, files, err := Scan(root, rule)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if files != 1 || len(found) != 1 || found[Key("internal/a/a.go", "F", "func")] != 1 {
		t.Errorf("default: files %d, found %v, want only a.go", files, found)
	}
	rule.KeepTestdata = true
	found, files, err = Scan(root, rule)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if files != 2 || found[Key("internal/a/a.go", "F", "func")] != 1 || found[Key("internal/a/testdata/t.go", "G", "func")] != 1 {
		t.Errorf("KeepTestdata: files %d, found %v, want a.go and testdata/t.go", files, found)
	}
}

func TestKeepTestsReadsTestFiles(t *testing.T) {
	root := plant(t, map[string]string{
		"internal/a/x.go":               "package a\n\nfunc F() {}\n",
		"internal/a/x_test.go":          "package a\n\nfunc TestF() {}\n",
		"internal/a/testdata/t_test.go": "package t\n\nfunc G() {}\n",
	})
	rule := Rule{Dirs: []string{"internal"}, Match: matchFuncs}
	found, files, err := Scan(root, rule)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if files != 1 || len(found) != 1 || found[Key("internal/a/x.go", "F", "func")] != 1 {
		t.Errorf("default: files %d, found %v, want only x.go", files, found)
	}
	rule.KeepTests = true
	found, files, err = Scan(root, rule)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if files != 2 || len(found) != 2 || found[Key("internal/a/x.go", "F", "func")] != 1 || found[Key("internal/a/x_test.go", "TestF", "func")] != 1 {
		t.Errorf("KeepTests: files %d, found %v, want x.go and x_test.go", files, found)
	}
	rule.KeepTestdata = true
	found, files, err = Scan(root, rule)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if files != 3 || len(found) != 3 || found[Key("internal/a/testdata/t_test.go", "G", "func")] != 1 {
		t.Errorf("KeepTests and KeepTestdata: files %d, found %v, want x.go, x_test.go and testdata/t_test.go", files, found)
	}
}

func matchImportsAndFuncs(_ *ast.File, stack []ast.Node) []string {
	switch stack[len(stack)-1].(type) {
	case *ast.ImportSpec:
		return []string{"import"}
	case *ast.FuncDecl:
		return []string{"func"}
	}
	return nil
}

func TestImportsOnlyParsesOnlyTheImports(t *testing.T) {
	root := plant(t, map[string]string{"internal/a/a.go": "package a\n\nimport \"fmt\"\n\nfunc F() { fmt.Println() }\n"})
	importKey, funcKey := Key("internal/a/a.go", "<decl>", "import"), Key("internal/a/a.go", "F", "func")
	rule := Rule{Dirs: []string{"internal"}, Match: matchImportsAndFuncs}
	found, files, err := Scan(root, rule)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if files != 1 || len(found) != 2 || found[importKey] != 1 || found[funcKey] != 1 {
		t.Errorf("default: files %d, found %v, want the import and F", files, found)
	}
	rule.ImportsOnly = true
	found, files, err = Scan(root, rule)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if files != 1 || len(found) != 1 || found[importKey] != 1 {
		t.Errorf("ImportsOnly: files %d, found %v, want only the import", files, found)
	}
}
