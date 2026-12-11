package clickhouse

import (
	"go/ast"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// clickhouse-go v2.51.0 conn_batch.go:76 and :306 pass the closeQuery error to
// the connection release and return success, so batchctx.go cannot name the
// bound a stalled server broke. batch.Close returns that error. A row's key is
// astcensus.Key of the file, the enclosing function and the kind.
var allowedCloseQueryBypassUses = map[string]astcensus.Row{}

var closeQueryBypassIdents = map[string]bool{
	"WithReleaseConnection": true,
	"WithCloseOnFlush":      true,
	"ReleaseConnection":     true,
	"CloseOnFlush":          true,
}

// closeQueryBypassRule counts every use of a driver option that drops the closeQuery error on release (clickhouse-go
// v2.51.0 conn_batch.go:76,306); use batch.Close(). It reads the whole module under root except vendor and
// node_modules paths and nested modules.
func closeQueryBypassRule(root string) astcensus.Rule {
	nestedDirs := map[string]bool{}
	return astcensus.Rule{
		Dirs: []string{"."},
		Skip: func(rel string) bool {
			dir := root
			segs := strings.Split(rel, "/")
			for _, seg := range segs[:len(segs)-1] {
				if seg == "vendor" || seg == "node_modules" {
					return true
				}
				dir = filepath.Join(dir, seg)
				nested, ok := nestedDirs[dir]
				if !ok {
					_, err := os.Stat(filepath.Join(dir, "go.mod"))
					nested = err == nil
					nestedDirs[dir] = nested
				}
				if nested {
					return true
				}
			}
			return false
		},
		MinFiles: 2000,
		Match:    matchCloseQueryBypass,
	}
}

func matchCloseQueryBypass(_ *ast.File, stack []ast.Node) []string {
	if id, ok := stack[len(stack)-1].(*ast.Ident); ok && closeQueryBypassIdents[id.Name] {
		return []string{"close-query bypass " + id.Name}
	}
	return nil
}

func TestNoProductionUseOfCloseQueryBypassOptions(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, closeQueryBypassRule(root), allowedCloseQueryBypassUses)
}

func plantCloseQueryTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	files["go.mod"] = "module planted\n"
	for name, src := range files {
		full := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func closeQueryPlantProblems(t *testing.T, root string) []string {
	t.Helper()
	rule := closeQueryBypassRule(root)
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(problems)
	return problems
}

func TestCloseQueryBypassScanRefusesPlantedUse(t *testing.T) {
	cases := []struct {
		name, src string
		want      []string
	}{
		{"flush call", "package p\nfunc f(c C){ c.PrepareBatch(ctx, q, driver.WithCloseOnFlush()) }", []string{astcensus.Key("planted.go", "f", "close-query bypass WithCloseOnFlush")}},
		{"release call", "package p\nfunc f(c C){ c.PrepareBatch(ctx, q, driver.WithReleaseConnection()) }", []string{astcensus.Key("planted.go", "f", "close-query bypass WithReleaseConnection")}},
		{"func value", "package p\nvar o = driver.WithCloseOnFlush", []string{astcensus.Key("planted.go", "<decl>", "close-query bypass WithCloseOnFlush")}},
		{"hand-written option", "package p\nvar o = func(x *driver.PrepareBatchOptions){ x.CloseOnFlush = true; x.ReleaseConnection = true }", []string{
			astcensus.Key("planted.go", "<decl>", "close-query bypass CloseOnFlush"),
			astcensus.Key("planted.go", "<decl>", "close-query bypass ReleaseConnection"),
		}},
		{"literal", "package p\nvar o = driver.PrepareBatchOptions{ReleaseConnection: true}", []string{astcensus.Key("planted.go", "<decl>", "close-query bypass ReleaseConnection")}},
		{"clean", "package p\nfunc f(c C){ b, _ := c.PrepareBatch(ctx, q); defer b.Close() }", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := plantCloseQueryTree(t, map[string]string{"planted.go": tc.src})
			var want []string
			for _, key := range tc.want {
				want = append(want, key+": found 1, no row")
			}
			sort.Strings(want)
			got := closeQueryPlantProblems(t, root)
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Fatalf("problems = %q, want %q", got, want)
			}
		})
	}
}

func TestCloseQueryBypassCensusNamesThePlantedFileAndFunction(t *testing.T) {
	src := "package p\n//line options.tmpl:100\nvar o = driver.WithCloseOnFlush\n"
	root := plantCloseQueryTree(t, map[string]string{"internal/p/planted.go": src})
	want := astcensus.Key("internal/p/planted.go", "<decl>", "close-query bypass WithCloseOnFlush") + ": found 1, no row"
	got := closeQueryPlantProblems(t, root)
	if len(got) != 1 || got[0] != want {
		t.Fatalf("problems = %q, want exactly %q", got, want)
	}
}

func TestCloseQueryBypassCensusReadsOnlyProductionGo(t *testing.T) {
	use := "package p\nvar o = driver.WithCloseOnFlush\n"
	root := plantCloseQueryTree(t, map[string]string{
		"a_test.go":           use,
		"a.txt":               use,
		"vendor/x/a.go":       use,
		"node_modules/x/a.go": use,
		"nested/go.mod":       "module nested\n",
		"nested/a.go":         use,
		"testdata/a.go":       use,
	})
	if got := closeQueryPlantProblems(t, root); len(got) != 0 {
		t.Fatalf("problems = %q, want none", got)
	}
	if err := os.MkdirAll(filepath.Join(root, "dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "dir", "a.go"), []byte(use), 0o644); err != nil {
		t.Fatal(err)
	}
	want := astcensus.Key("dir/a.go", "<decl>", "close-query bypass WithCloseOnFlush") + ": found 1, no row"
	got := closeQueryPlantProblems(t, root)
	if len(got) != 1 || got[0] != want {
		t.Fatalf("problems = %q, want exactly %q", got, want)
	}
}
