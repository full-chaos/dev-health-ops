// Package astcensus counts marked sites in Go source by file, enclosing function and kind, and checks the counts
// against rows.
package astcensus

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// Rule says which Go files a census reads and what it counts in them. Dirs are repo-relative and walked recursively
// (_test.go files are skipped unless KeepTests, and testdata dirs unless KeepTestdata), Skip drops a repo-relative file,
// MinFiles is the vacuity floor, Match returns the kinds found at stack[len(stack)-1], and SkipDir prunes a repo-relative
// dir.
type Rule struct {
	Dirs     []string
	Skip     func(rel string) bool
	MinFiles int
	Match    func(f *ast.File, stack []ast.Node) []string
	// SkipDir drops a repo-relative dir under Dirs without opening it.
	SkipDir func(rel string) bool
	// KeepTestdata reads testdata dirs too.
	KeepTestdata bool
	// KeepTests reads _test.go files too.
	KeepTests bool
	// ImportsOnly parses only the package clause and imports.
	ImportsOnly bool
}

// Row is one accepted site: the exact count and the reason it is accepted.
type Row struct {
	Count int
	Why   string
}

// Key is the census key of a site.
func Key(rel, fn, kind string) string { return rel + " " + fn + "|" + kind }

// Scan reads the files of r under root and counts the sites Match finds, by Key.
func Scan(root string, r Rule) (found map[string]int, files int, err error) {
	found = map[string]int{}
	fset := token.NewFileSet()
	for _, dir := range r.Dirs {
		walk := func(full string, d fs.DirEntry, werr error) error {
			if werr != nil {
				return werr
			}
			if d.IsDir() {
				if d.Name() == "testdata" && !r.KeepTestdata {
					return filepath.SkipDir
				}
				if r.SkipDir != nil {
					relDir, rerr := filepath.Rel(root, full)
					if rerr != nil {
						return rerr
					}
					if r.SkipDir(filepath.ToSlash(relDir)) {
						return filepath.SkipDir
					}
				}
				return nil
			}
			name := d.Name()
			if !strings.HasSuffix(name, ".go") || (strings.HasSuffix(name, "_test.go") && !r.KeepTests) {
				return nil
			}
			relPath, rerr := filepath.Rel(root, full)
			if rerr != nil {
				return rerr
			}
			rel := filepath.ToSlash(relPath)
			if r.Skip != nil && r.Skip(rel) {
				return nil
			}
			mode := parser.SkipObjectResolution
			if r.ImportsOnly {
				mode |= parser.ImportsOnly
			}
			file, perr := parser.ParseFile(fset, full, nil, mode)
			if perr != nil {
				return perr
			}
			files++
			scanFile(file, rel, r.Match, found)
			return nil
		}
		if err := filepath.WalkDir(filepath.Join(root, filepath.FromSlash(dir)), walk); err != nil {
			return nil, 0, err
		}
	}
	return found, files, nil
}

func scanFile(file *ast.File, rel string, match func(*ast.File, []ast.Node) []string, found map[string]int) {
	var stack []ast.Node
	ast.Inspect(file, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		stack = append(stack, n)
		kinds := match(file, stack)
		if len(kinds) == 0 {
			return true
		}
		fn := "<decl>"
		for _, a := range stack {
			if decl, ok := a.(*ast.FuncDecl); ok {
				fn = FuncName(decl)
				break
			}
		}
		for _, kind := range kinds {
			found[Key(rel, fn, kind)]++
		}
		return true
	})
}

// Problems lists the ways found differs from rows, sorted.
func Problems(found map[string]int, rows map[string]Row) []string {
	var out []string
	for key, n := range found {
		row, ok := rows[key]
		switch {
		case !ok:
			out = append(out, fmt.Sprintf("%s: found %d, no row", key, n))
		case row.Count != n:
			out = append(out, fmt.Sprintf("%s: found %d, row says %d", key, n, row.Count))
		}
	}
	for key, row := range rows {
		if _, ok := found[key]; !ok {
			out = append(out, fmt.Sprintf("%s: row (%s) matches no site", key, row.Why))
		}
		if strings.TrimSpace(row.Why) == "" {
			out = append(out, fmt.Sprintf("%s: row has no reason", key))
		}
	}
	sort.Strings(out)
	return out
}

// CheckProblems scans and lists every problem, including a scan under MinFiles.
func CheckProblems(root string, r Rule, rows map[string]Row) ([]string, error) {
	found, files, err := Scan(root, r)
	if err != nil {
		return nil, err
	}
	var out []string
	if files < r.MinFiles {
		out = append(out, fmt.Sprintf("scanned %d files, want at least %d: the census would pass vacuously", files, r.MinFiles))
	}
	return append(out, Problems(found, rows)...), nil
}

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
func FuncName(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return fn.Name.Name
	}
	expr := fn.Recv.List[0].Type
	for {
		switch e := expr.(type) {
		case *ast.StarExpr:
			expr = e.X
		case *ast.ParenExpr:
			expr = e.X
		case *ast.IndexExpr:
			expr = e.X
		case *ast.IndexListExpr:
			expr = e.X
		case *ast.Ident:
			return e.Name + "." + fn.Name.Name
		default:
			return fn.Name.Name
		}
	}
}

// ImportNames is every local name f gives importPath, in source order (an unnamed import is path.Base); "_" is left
// out and a "." import sets dot.
func ImportNames(f *ast.File, importPath string) (names []string, dot bool) {
	for _, spec := range f.Imports {
		got, err := strconv.Unquote(spec.Path.Value)
		if err != nil || got != importPath {
			continue
		}
		switch {
		case spec.Name == nil:
			names = append(names, path.Base(got))
		case spec.Name.Name == ".":
			dot = true
		case spec.Name.Name != "_":
			names = append(names, spec.Name.Name)
		}
	}
	return names, dot
}
