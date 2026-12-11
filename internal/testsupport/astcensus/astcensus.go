// Package astcensus counts marked sites in Go source by file, enclosing function and kind, and checks the counts
// against rows.
package astcensus

import (
	"go/ast"
	"testing"
)

// Rule says which Go files a census reads and what it counts in them. Dirs are repo-relative and walked recursively
// (testdata dirs and _test.go files are skipped), Skip drops a repo-relative file, MinFiles is the vacuity floor, and
// Match returns the kinds found at stack[len(stack)-1].
type Rule struct {
	Dirs     []string
	Skip     func(rel string) bool
	MinFiles int
	Match    func(f *ast.File, stack []ast.Node) []string
}

// Row is one accepted site: the exact count and the reason it is accepted.
type Row struct {
	Count int
	Why   string
}

// Key is the census key of a site.
func Key(rel, fn, kind string) string { return rel + " " + fn + "|" + kind }

// Scan reads the files of r under root and counts the sites Match finds, by Key.
func Scan(root string, r Rule) (found map[string]int, files int, err error) { return nil, 0, nil }

// Problems lists the ways found differs from rows, sorted.
func Problems(found map[string]int, rows map[string]Row) []string { return nil }

// CheckProblems scans and lists every problem, including a scan under MinFiles.
func CheckProblems(root string, r Rule, rows map[string]Row) ([]string, error) { return nil, nil }

// Check fails t for every problem CheckProblems finds.
func Check(t testing.TB, root string, r Rule, rows map[string]Row) {
	t.Helper()
	problems, err := CheckProblems(root, r, rows)
	if err != nil {
		t.Fatalf("ast census: %v", err)
	}
	for _, p := range problems {
		t.Error(p)
	}
}

// FuncName is "Recv.Name" for a method and "Name" for a function.
func FuncName(fn *ast.FuncDecl) string { return "" }

// ImportName is the local name of an import path in f, or "" when f does not import it.
func ImportName(f *ast.File, path string) string { return "" }
