package affected

import (
	"bytes"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// readCalls are the calls whose string arguments name a file or a directory the caller reads.
var readCalls = map[string]bool{
	"filepath.Join": true, "path.Join": true, "os.ReadFile": true, "os.ReadDir": true, "os.Open": true, "os.Stat": true,
	"os.Lstat": true, "os.DirFS": true, "filepath.WalkDir": true, "filepath.Walk": true, "filepath.Glob": true,
	"fs.WalkDir": true, "fs.Glob": true, "fs.ReadFile": true, "fs.ReadDir": true, "fs.Sub": true, "os.OpenFile": true,
}

// nameTests are the calls that test a name against a string argument and return only a bool: the name opens nothing.
var nameTests = map[string]bool{
	"strings.HasSuffix": true, "strings.HasPrefix": true, "strings.EqualFold": true, "strings.Contains": true,
}

// Kinds of Read: a path named or resolved (ReadPath), a read the tool cannot bound (ReadDyn), a walk of Root to Depth
// (ReadWalk), a run or load of the Go packages of Target (ReadEdge). dynreads.go finds the last three.
const (
	ReadPath = ""
	ReadDyn  = "dyn"
	ReadWalk = "walk"
	ReadEdge = "edge"
	// ReadOpaque: a file the call graph of reach.d cannot see through (go:linkname, cgo, plugin); its tables are
	// defective, so every plan is FULL.
	ReadOpaque = "opaque"
	// ReadPattern: a read whose path the tool cannot bound but whose code names a pattern a Markdown file can match
	// (Path: the pattern): an exec argument such as `*.md`, or a constant `.md` tail joined to an unbounded directory.
	ReadPattern = "pattern"
)

// Read is one place a package names a repository path, or reads, walks, runs or loads one.
type Read struct {
	Package string // directory of the package, relative to the repository root
	File    string // repository path of the Go file
	Line    int
	Test    bool   // the file is a _test.go file
	Kind    string // ReadPath, ReadDyn, ReadWalk or ReadEdge
	Path    string // ReadPath: the repository path named
	Root    string // ReadWalk: the directory walked, or unexpressed
	Depth   string // ReadWalk: tree or dir
	Filter  string // ReadWalk: the base-name glob of the files the walk acts on ("" = every file)
	Target  string // ReadEdge: the packages run or loaded (dir, dir/..., **/dir), or unexpressed
	Literal string
}

// filter is the walks.tsv filter column: the base-name suffixes its gate passes (`*.go`, `*.go|*.md`), else `*` for a
// walk that acts on every file and `-` for an unexpressed root.
func (r Read) filter() string {
	switch {
	case r.Filter != "":
		return r.Filter
	case r.Root == unexpressed:
		return "-"
	}
	return "*"
}

func (r Read) String() string {
	what := fmt.Sprintf("names %s (literal %q)", r.Path, r.Literal)
	switch r.Kind {
	case ReadDyn:
		what = fmt.Sprintf("reads a path the tool cannot bound (%s)", r.Literal)
	case ReadWalk:
		what = fmt.Sprintf("walks %s (%s, files %s; %s)", r.Root, r.Depth, r.filter(), r.Literal)
	case ReadEdge:
		what = fmt.Sprintf("runs or loads %s (%s)", r.Target, r.Literal)
	case ReadPattern:
		what = fmt.Sprintf("reads paths matching %s (%s)", r.Path, r.Literal)
	}
	return fmt.Sprintf("%s:%d %s", r.File, r.Line, what)
}

// topLevel is the repository's first-level entries, the only names a bare path segment is matched against.
func topLevel(root string, files []string) (map[string]bool, error) {
	out := map[string]bool{}
	if files != nil {
		for _, f := range files {
			out[strings.SplitN(f, "/", 2)[0]] = true
		}
		return out, nil
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if e.Name() != ".git" {
			out[e.Name()] = true
		}
	}
	return out, nil
}

// repoFiles is the tracked files of the git checkout at root (`git ls-files`), so a scan reads what CI checks out and
// never a local untracked or ignored file; nil when root is not a git checkout (a plain fixture tree is walked instead).
func repoFiles(root string) []string {
	if _, err := os.Stat(filepath.Join(root, ".git")); err != nil {
		return nil
	}
	out, err := exec.Command("git", "-C", root, "ls-files", "-z").Output()
	if err != nil {
		return nil
	}
	var files []string
	for _, f := range strings.Split(string(out), "\x00") {
		if f != "" {
			files = append(files, f)
		}
	}
	return files
}

// skippedGoDir: directories the source scan never enters below the root.
func skippedGoDir(name string) bool {
	return strings.HasPrefix(name, ".") || name == "testdata" || name == "vendor" || name == "node_modules"
}

// goSources is every Go file the scan reads, as repository paths.
func goSources(root string, files []string) ([]string, error) {
	var out []string
	if files != nil {
		for _, f := range files {
			if !strings.HasSuffix(f, ".go") {
				continue
			}
			segs := strings.Split(f, "/")
			skip := false
			for _, d := range segs[:len(segs)-1] {
				if skippedGoDir(d) {
					skip = true
				}
			}
			if !skip {
				if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(f))); err == nil {
					out = append(out, f)
				}
			}
		}
		return out, nil
	}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if p != root && skippedGoDir(d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(d.Name(), ".go") {
			rel, err := filepath.Rel(root, p)
			if err != nil {
				return err
			}
			out = append(out, filepath.ToSlash(rel))
		}
		return nil
	})
	return out, err
}

// normalizeRepoPath strips leading ./ and ../ and a trailing slash; "" when nothing is left.
func normalizeRepoPath(v string) string {
	for {
		switch {
		case strings.HasPrefix(v, "../"):
			v = v[3:]
		case strings.HasPrefix(v, "./"):
			v = v[2:]
		default:
			v = strings.TrimRight(v, "/")
			if v == ".." || v == "." || v == "" || strings.HasPrefix(v, "/") {
				return ""
			}
			return path.Clean(v)
		}
	}
}

// ScanReads returns every repository read of every Go package directory under root (testdata, vendor and dot
// directories skipped). A string literal is a read when it names a path under a first-level entry of the repository:
// a literal holding a slash whose first segment is such an entry, or a bare entry name passed to a read call.
func ScanReads(root string) ([]Read, error) {
	tracked := repoFiles(root)
	top, err := topLevel(root, tracked)
	if err != nil {
		return nil, err
	}
	sources, err := goSources(root, tracked)
	if err != nil {
		return nil, err
	}
	var reads []Read
	byDir := map[string][]*srcFile{}
	var dirs []string
	for _, rel := range sources {
		fset := token.NewFileSet()
		src, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			return nil, err
		}
		f, err := parser.ParseFile(fset, filepath.Join(root, filepath.FromSlash(rel)), src, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		reads = append(reads, opaqueReads(fset, f, rel, src)...)
		d := path.Dir(rel)
		if byDir[d] == nil {
			dirs = append(dirs, d)
		}
		byDir[d] = append(byDir[d], newSrcFile(rel, fset, f))
	}
	module := modulePath(root)
	programs := execProgramDirs(byDir, module)
	world := map[string]*dirGroup{}
	for _, d := range dirs {
		world[d] = newDirGroup(d, module, byDir[d])
		world[d].world = world
	}
	for _, d := range dirs {
		g := world[d]
		g.underProgram = programs[d]
		g.prebind()
		flow := newFlowGroup(byDir[d])
		flow.execInTemp = g.execInTemp
		flow.exprInTemp = g.exprInTemp
		flow.modulePure = g.modulePure
		for _, s := range byDir[d] {
			reads = append(reads, scanFile(s.fset, s.file, s.rel, top, g.chdir, flow)...)
		}
		reads = append(reads, g.analyze()...)
	}
	out := reads
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].File != out[j].File {
			return out[i].File < out[j].File
		}
		return out[i].Line < out[j].Line
	})
	return out, nil
}

var (
	linknameDirective = regexp.MustCompile(`(?m)^//go:linkname\s`)
	notIntegration    = regexp.MustCompile(`(?m)^//go:build .*!\s*integration\b`)
)

// opaqueReads names what in one file hides calls from the static call graph.
func opaqueReads(fset *token.FileSet, f *ast.File, rel string, src []byte) []Read {
	var out []Read
	add := func(line int, what string) {
		out = append(out, Read{Package: path.Dir(rel), File: rel, Line: line, Test: strings.HasSuffix(rel, "_test.go"), Kind: ReadOpaque, Literal: what})
	}
	if bytes.Contains(src, []byte("//go:linkname")) {
		if loc := linknameDirective.FindIndex(src); loc != nil {
			add(bytes.Count(src[:loc[0]], []byte("\n"))+1, "go:linkname")
		}
	}
	// reach.d loads the module with the integration tag only: an untagged build is a subset of that build unless a
	// file is built only without the tag.
	if bytes.Contains(src, []byte("integration")) {
		if loc := notIntegration.FindIndex(src); loc != nil {
			add(bytes.Count(src[:loc[0]], []byte("\n"))+1, "a build constraint on !integration")
		}
	}
	for _, im := range f.Imports {
		switch p, _ := strconv.Unquote(im.Path.Value); p {
		case "C":
			add(fset.Position(im.Pos()).Line, "cgo")
		case "plugin":
			add(fset.Position(im.Pos()).Line, "plugin")
		}
	}
	return out
}

func callName(e ast.Expr) string {
	switch f := e.(type) {
	case *ast.SelectorExpr:
		if x, ok := f.X.(*ast.Ident); ok {
			return x.Name + "." + f.Sel.Name
		}
		return f.Sel.Name
	case *ast.Ident:
		return f.Name
	}
	return ""
}

func scanFile(fset *token.FileSet, f *ast.File, rel string, top map[string]bool, chdir bool, flow *flowGroup) []Read {
	pkg := path.Dir(rel)
	test := strings.HasSuffix(rel, "_test.go")
	var out []Read
	add := func(pos token.Pos, p, lit string) {
		out = append(out, Read{Package: pkg, File: rel, Line: fset.Position(pos).Line, Test: test, Path: p, Literal: lit})
	}
	inReadCall := map[*ast.BasicLit]bool{}
	readArgLit := map[*ast.BasicLit]bool{} // a direct argument of a read call
	joinArg := map[*ast.BasicLit]bool{}    // a direct argument of a Join: joinLiterals decides it
	nameOnly := map[*ast.BasicLit]bool{}   // compared with a name, never opened: a case label, == / != or a strings test
	consumed := map[*ast.BasicLit]bool{}
	strLit := func(e ast.Expr) *ast.BasicLit {
		if lit, ok := ast.Unparen(e).(*ast.BasicLit); ok && lit.Kind == token.STRING {
			return lit
		}
		return nil
	}
	ast.Inspect(f, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.CaseClause:
			for _, e := range x.List {
				if lit := strLit(e); lit != nil {
					nameOnly[lit] = true
				}
			}
		case *ast.BinaryExpr:
			if x.Op == token.EQL || x.Op == token.NEQ {
				for _, e := range []ast.Expr{x.X, x.Y} {
					if lit := strLit(e); lit != nil {
						nameOnly[lit] = true
					}
				}
			}
		}
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		name := callName(call.Fun)
		join := name == "filepath.Join" || name == "path.Join"
		if join {
			joinLiterals(call, top, consumed, add, func(e ast.Expr) bool {
				sf := flow.fileOf[f]
				return flow.exprInTemp != nil && sf != nil && flow.exprInTemp(sf, e)
			})
		}
		for _, a := range call.Args {
			lit := strLit(a)
			switch {
			case lit == nil:
			case join:
				joinArg[lit] = true
			case nameTests[name] && !flow.shadowed(call):
				nameOnly[lit] = true
			case readCalls[name] && !strings.HasPrefix(name, "fs.") && !flow.shadowed(call):
				// the os and filepath calls open a relative name in the working directory (fs calls: in their fs.FS)
				readArgLit[lit] = true
			}
		}
		if readCalls[name] {
			for _, a := range call.Args {
				ast.Inspect(a, func(m ast.Node) bool {
					if lit, ok := m.(*ast.BasicLit); ok && lit.Kind == token.STRING {
						inReadCall[lit] = true
					}
					return true
				})
			}
		}
		return true
	})
	ast.Inspect(f, func(n ast.Node) bool {
		lit, ok := n.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING || consumed[lit] {
			return true
		}
		v, err := strconv.Unquote(lit.Value)
		if err != nil {
			return true
		}
		p := normalizeRepoPath(v)
		if p == "" || strings.ContainsAny(p, " \t\n:*?[{$%") {
			return true
		}
		first := strings.SplitN(p, "/", 2)[0]
		if !top[first] {
			return true
		}
		switch {
		case strings.Contains(p, "/"):
			add(lit.Pos(), p, v)
		case joinArg[lit] || nameOnly[lit]:
		case readArgLit[lit] && test && !chdir:
			// go test runs a package's tests in its directory: a relative name is read there
			if r := path.Clean(pkg + "/" + v); r != ".." && !strings.HasPrefix(r, "../") {
				add(lit.Pos(), r, v)
			} else {
				add(lit.Pos(), p, v)
			}
		case inReadCall[lit]:
			add(lit.Pos(), p, v) // a name handed on to a reader
		case strings.Contains(first, ".") && !strings.HasPrefix(first, ".") && flow.reaches(lit):
			// a root file name whose value can reach a read (a helper may join it to the root), or whose flow the scan
			// cannot follow
			add(lit.Pos(), p, v)
		}
		return true
	})
	return out
}

// guardResult is what the guard of the read tables finds: one line per defect, and the rows that fix them.
type guardResult struct {
	defects []string
	add     map[string]map[string]bool // table file -> rows to add
	replace map[string]bool            // reads.tsv rows to replace (`old -> new`)
}

// checkReads returns one line per defect: a read with no covering reads.tsv row, a code read declared only as test, a
// row for a package directory with no Go file, and a reach.d that does not place exactly the code-scope sites. A read of
// a path in no class needs no reads.tsv row: a change there is FULL.
func checkReads(root string, t *tables, reads []Read) guardResult {
	g := guardResult{add: map[string]map[string]bool{readsFile: {}}, replace: map[string]bool{}}
	add := g.add[readsFile]
	declared := map[string]map[string]string{} // package -> class -> scope
	for _, r := range t.reads {
		if declared[r.pkg] == nil {
			declared[r.pkg] = map[string]string{}
		}
		declared[r.pkg][r.class] = r.scope
	}
	seen := map[string]bool{}
	report := func(s string) {
		if !seen[s] {
			seen[s] = true
			g.defects = append(g.defects, s)
		}
	}
	for _, r := range reads {
		if r.Kind != ReadPath {
			continue
		}
		scope := scopeTest
		if !r.Test {
			scope = scopeCode
		}
		class := t.suggest(r.Path)
		if class == "" {
			continue
		}
		switch {
		case !t.covers(r.Path, declared[r.Package]):
			report(fmt.Sprintf("%s: undeclared reader: %s; add the reads.tsv row %s\t%s\t%s", r.Package, r, r.Package, scope, class))
			add[r.Package+"\t"+scope+"\t"+class] = true
		case scope == scopeCode && !t.covers(r.Path, codeOnly(declared[r.Package])):
			report(fmt.Sprintf("%s: %s is read by non-test code, so the row must be %s\t%s\t%s (its importers' tests read it too)", r.Package, r, r.Package, scopeCode, class))
			if declared[r.Package][class] == scopeTest {
				g.replace[r.Package+"\t"+scopeTest+"\t"+class+" -> "+r.Package+"\t"+scopeCode+"\t"+class] = true
			} else {
				add[r.Package+"\t"+scopeCode+"\t"+class] = true
			}
		}
	}
	for _, r := range t.reads {
		entries, err := os.ReadDir(filepath.Join(root, filepath.FromSlash(r.pkg)))
		hasGo := false
		for _, e := range entries {
			if !e.IsDir() && strings.HasSuffix(e.Name(), ".go") {
				hasGo = true
			}
		}
		if err != nil || !hasGo {
			report(fmt.Sprintf("reads.tsv:%d: package %s has no Go file", r.line, r.pkg))
		}
	}
	for row := range add {
		if pkg, class, ok := strings.Cut(row, "\t"+scopeTest+"\t"); ok && add[pkg+"\t"+scopeCode+"\t"+class] {
			delete(add, row) // the code row covers the tests' reads too
		}
	}
	// reach.d places every code-scope site and no other; its reachers are checked by plan-reads --reach. A plan that
	// reads a reach store (t.reachSel) does not read reach.d.
	sites := codeSites(reads)
	for _, k := range sortedKeys(sites) {
		if _, ok := t.reach[k]; !ok && t.reachSel == nil {
			pkg := strings.SplitN(k, "\t", 2)[0]
			report(fmt.Sprintf("%s: %s has no %s/%s row; run cigate plan-reads --root . --write", pkg, sites[k][0], reachDir, reachFileOf(pkg)))
		}
	}
	for _, row := range sortedKeys(t.reachRows) {
		f := strings.SplitN(row, "\t", 3)
		if _, ok := sites[f[0]+"\t"+f[1]]; !ok && t.reachSel == nil {
			report(fmt.Sprintf("%s: %s names no code-scope site the tool cannot bound; run cigate plan-reads --root . --write", t.reachRows[row], row))
		}
	}
	for _, r := range reads {
		if r.Kind == ReadOpaque {
			report(fmt.Sprintf("%s:%d: %s hides calls from the call graph of %s: every plan is FULL", r.File, r.Line, r.Literal, reachDir))
		}
	}
	return g
}

// checkReach recomputes reach.d and returns one defect per differing row.
func checkReach(root string, t *tables, reads []Read) ([]string, reachStats, error) {
	want, st, err := reachRows(root, reads)
	if err != nil {
		return nil, st, err
	}
	return reachDefects(t, want), st, nil
}

// reachDefects compares the reach rows the call graph calls for with the rows of reach.d.
func reachDefects(t *tables, want map[string]bool) []string {
	var defects []string
	for _, row := range sortedKeys(want) {
		if _, ok := t.reachRows[row]; !ok {
			defects = append(defects, fmt.Sprintf("%s/%s: missing row %s (run cigate plan-reads --root . --write)", reachDir, reachFileOf(strings.SplitN(row, "\t", 2)[0]), row))
		}
	}
	for _, row := range sortedKeys(t.reachRows) {
		if !want[row] {
			defects = append(defects, fmt.Sprintf("%s: %s is a row the call graph does not call for (run cigate plan-reads --root . --write)", t.reachRows[row], row))
		}
	}
	return defects
}

// generatedRows is the walks, dynreads, edges and patterns rows the reads call for, each with one sample read.
func generatedRows(reads []Read) map[string]map[string]string {
	out := map[string]map[string]string{walksFile: {}, dynReadsFile: {}, edgesFile: {}, patternsFile: {}}
	for _, r := range reads {
		site := path.Base(r.File)
		var file, row string
		switch r.Kind {
		case ReadWalk:
			file, row = walksFile, r.Package+"\t"+site+"\t"+r.Root+"\t"+r.Depth+"\t"+r.filter()
		case ReadDyn:
			file, row = dynReadsFile, r.Package+"\t"+site
		case ReadEdge:
			if r.Target == "" {
				continue
			}
			file, row = edgesFile, r.Package+"\t"+site+"\t"+r.Target
		case ReadPattern:
			file, row = patternsFile, r.Package+"\t"+site+"\t"+r.Path
		default:
			continue
		}
		if _, ok := out[file][row]; !ok {
			out[file][row] = r.String()
		}
	}
	return out
}

// printRows prints a heading and the rows under it, one exact TSV line each, sorted, ready to paste.
func printRows(w io.Writer, heading string, rows map[string]bool) {
	if len(rows) == 0 {
		return
	}
	sorted := make([]string, 0, len(rows))
	for r := range rows {
		sorted = append(sorted, r)
	}
	sort.Strings(sorted)
	fmt.Fprintln(w, heading)
	for _, r := range sorted {
		fmt.Fprintln(w, r)
	}
}

func codeOnly(classes map[string]string) map[string]string {
	out := map[string]string{}
	for c, scope := range classes {
		if scope == scopeCode {
			out[c] = scope
		}
	}
	return out
}

// PlanReads is the guard of the read tables: it fails, naming each one, when a Go package reads a path of a declared
// class without a reads.tsv row that covers it, or when reach.d does not place exactly the code-scope sites. The scan
// tables (walks, dynreads, edges, patterns) are made from the code on each run and are never files. With --write it
// writes reach.d from the code first. --reach-store-out writes the reach store of the tree (main push), and
// --reach-assert fails when the head's call graph finds a reacher outside the selection plan-verdict makes from a store.
func PlanReads(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("plan-reads", flag.ContinueOnError)
	fs.SetOutput(stderr)
	root := fs.String("root", "", "repository root")
	tablesDir := fs.String("tables", "", "directory of the read tables (default ROOT/internal/cigates/affected)")
	write := fs.Bool("write", false, "write reach.d/ from the code, then check")
	checkCallGraph := fs.Bool("reach", false, "also recompute reach.d/ from the call graph (go/packages, SSA, RTA) and fail on any difference")
	reachCache := fs.String("reach-cache", "", "with --reach: directory of a reach store; reuse the rows stored for an identical input hash, store them after a green computed run")
	reachFresh := fs.Bool("reach-cache-fresh", false, "with --reach-cache: never read the store; compute, and store a green result (merge queue and main pushes)")
	listSpreads := fs.Bool("list-unresolved-spreads", false, "print file:line of every exec whose spread arguments the scan cannot resolve, and exit; runs no check, so not with --write or --reach")
	printKey := fs.Bool("print-reach-key", false, "print the input hash of the call graph and exit; runs no check, so not with --write or --reach")
	printTables := fs.Bool("print-tables", false, "print the scan tables the code calls for (table<TAB>row, sorted: walks.tsv, dynreads.tsv, edges.tsv, patterns.tsv) and exit; runs no check, so not with --write or --reach")
	budget := fs.Int64("reach-budget-mib", reachBudgetMiB, "fail when a reach computation's peak RSS is over this many MiB")
	storeOut := fs.String("reach-store-out", "", "compute the reach rows of the tree (a clean checkout of a commit) and write them with the site fingerprints as DIR/"+reachStoreName+" (schema "+reachCacheSchema+"; main push)")
	assertStore := fs.String("reach-assert", "", "reach store file or directory: fail, one line per site, when a reacher the call graph of the head finds is outside the selection plan-verdict --reach-store makes from it (needs --reach-store-sha and --golist)")
	storeSHA := fs.String("reach-store-sha", "", "with --reach-assert: the commit the store was computed for")
	golistP := fs.String("golist", "", "with --reach-assert: go list -test -json output of the head")
	mergeBase := fs.String("merge-base", "", "with --reach-assert: the merge base the plan refuses the store against (default HEAD)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	// A diagnostic prints and exits before any check, and a cache flag acts only under --reach: a pair that would skip a
	// requested check or ignore a flag is a usage error.
	diag := ""
	switch {
	case *printTables:
		diag = "--print-tables"
	case *printKey:
		diag = "--print-reach-key"
	case *listSpreads:
		diag = "--list-unresolved-spreads"
	}
	if diag != "" && (*write || *checkCallGraph) {
		other := "--write"
		if !*write {
			other = "--reach"
		}
		fmt.Fprintf(stderr, "plan-reads: %s runs no check: drop %s, or run %s without %s\n", diag, other, other, diag)
		return 2
	}
	if (*reachCache != "" || *reachFresh) && !*checkCallGraph {
		fmt.Fprintln(stderr, "plan-reads: --reach-cache and --reach-cache-fresh need --reach")
		return 2
	}
	if *reachFresh && *reachCache == "" {
		fmt.Fprintln(stderr, "plan-reads: --reach-cache-fresh needs --reach-cache")
		return 2
	}
	if *root == "" {
		fmt.Fprintln(stderr, "plan-reads: --root is required")
		return 2
	}
	if *assertStore != "" && (*storeSHA == "" || *golistP == "") {
		fmt.Fprintln(stderr, "plan-reads: --reach-assert needs --reach-store-sha and --golist")
		return 2
	}
	absRoot, err := filepath.Abs(*root)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	*root = absRoot
	if *printKey {
		key, err := reachKey(*root)
		if err != nil {
			fmt.Fprintln(stderr, "plan-reads:", err)
			return 1
		}
		fmt.Fprintln(stdout, key)
		return 0
	}
	dir := *tablesDir
	if dir == "" {
		dir = filepath.Join(*root, "internal", "cigates", "affected")
	}
	reads, err := ScanReads(*root)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if *listSpreads {
		var sites []string
		for _, r := range reads {
			if r.Kind == ReadEdge && strings.HasSuffix(r.Literal, unresolvedSpreadLiteral) {
				sites = append(sites, fmt.Sprintf("%s:%d", r.File, r.Line))
			}
		}
		sort.Strings(sites)
		for _, s := range sites {
			fmt.Fprintln(stdout, s)
		}
		return 0
	}
	// fresh is the reach rows of the tree, computed at most once for --write, --reach, --reach-assert and --reach-store-out.
	var fresh map[string]bool
	compute := func() (map[string]bool, error) {
		if fresh == nil {
			rows, st, err := reachRows(*root, reads)
			if err != nil {
				return nil, err
			}
			printReachStats(stdout, st)
			if err := checkReachBudget(st, *budget); err != nil {
				return nil, err
			}
			fresh = rows
		}
		return fresh, nil
	}
	if *write {
		// --write keeps its order: the rows are written, then the stats are printed, then the budget is checked.
		rows, st, err := reachRows(*root, reads)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		if err := writeReach(dir, rows); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		printReachStats(stdout, st)
		if err := checkReachBudget(st, *budget); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		fresh = rows
	}
	t, err := loadTables(dir)
	if err == nil {
		err = t.setGenerated(reads)
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if *printTables {
		// Printed only after loadTables and setGenerated: a committed scan table or a row the planner refuses fails here too.
		gen := generatedRows(reads)
		for _, file := range generatedFiles {
			for _, row := range sortedKeys(gen[file]) {
				fmt.Fprintln(stdout, file+"\t"+row)
			}
		}
		return 0
	}
	g := checkReads(*root, t, reads)
	var rows map[string]bool // the reach rows of the tree: computed, or of a --reach-cache store of the same input hash
	if *checkCallGraph && !*write {
		defects, used, err := checkReachStored(*root, *reachCache, *reachFresh, t, reads, len(g.defects) == 0, stdout, compute)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		rows = used
		g.defects = append(g.defects, defects...)
	}
	if *assertStore != "" {
		defects, err := assertReach(*root, *assertStore, *storeSHA, *mergeBase, *golistP, reads, compute, stdout)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		g.defects = append(g.defects, defects...)
	}
	if *storeOut != "" {
		if err := writeStoreOut(*root, *storeOut, rows, reads, compute, stdout); err != nil {
			fmt.Fprintln(stderr, "plan-reads: --reach-store-out:", err)
			return 1
		}
	}
	for _, d := range g.defects {
		fmt.Fprintln(stdout, d)
	}
	if len(g.defects) > 0 {
		table := func(file string) string {
			p := filepath.ToSlash(filepath.Join(dir, file))
			if rel, err := filepath.Rel(*root, filepath.Join(dir, file)); err == nil && !strings.HasPrefix(rel, "..") {
				p = filepath.ToSlash(rel)
			}
			return p
		}
		printRows(stdout, "add these rows to "+table(readsFile)+":", g.add[readsFile])
		printRows(stdout, "replace these rows in "+table(readsFile)+":", g.replace)
		fmt.Fprintf(stdout, "plan-reads: %d defect(s) in the read tables\n", len(g.defects))
		return 1
	}
	fmt.Fprintf(stdout, "plan-reads: %d read(s) covered by %d reads, %d walks, %d dynreads, %d edges and %d reach row(s)\n", len(reads),
		len(t.reads), len(t.walks), len(t.dynReads), len(t.edges), len(t.reachRows))
	return 0
}

// checkReachStored is checkReach with the reach store of --reach-cache: a store of the same input hash stands in for the
// computation and is compared with reach.d like it; a green computed run stores its rows. Any doubt recomputes. It
// returns the rows it compared.
func checkReachStored(root, cacheDir string, fresh bool, t *tables, reads []Read, readsGreen bool, stdout io.Writer, compute func() (map[string]bool, error)) ([]string, map[string]bool, error) {
	key := ""
	if cacheDir != "" {
		k, err := reachKey(root)
		if err != nil {
			fmt.Fprintf(stdout, "plan-reads: reach: not reusable (%v): computed\n", err)
		} else {
			key = k
		}
	}
	if key != "" && !fresh {
		rows, reason, ok := loadReachStore(cacheDir, key)
		if ok {
			fmt.Fprintf(stdout, "plan-reads: reach: reused for input hash %s\n", key)
			return reachDefects(t, rows), rows, nil
		}
		if reason != "" {
			fmt.Fprintf(stdout, "plan-reads: reach: store refused (%s): computed\n", reason)
		}
	}
	want, err := compute()
	if err != nil {
		return nil, nil, err
	}
	defects := reachDefects(t, want)
	if key != "" {
		fmt.Fprintf(stdout, "plan-reads: reach: computed for input hash %s\n", key)
		if len(defects) == 0 && readsGreen {
			if err := writeReachStore(reachStoreFile(cacheDir, key), key, "-", want, siteFingerprints(reads)); err != nil {
				fmt.Fprintf(stdout, "plan-reads: reach: store not written: %v\n", err)
			}
		}
	}
	return defects, want, nil
}

// writeStoreOut writes the reach store of the tree at root (a clean checkout of a commit) as dir/reachStoreName: rows
// (computed when nil) and the fingerprint of every code-scope site.
func writeStoreOut(root, dir string, rows map[string]bool, reads []Read, compute func() (map[string]bool, error), stdout io.Writer) error {
	sha, err := storeCommit(root)
	if err != nil {
		return err
	}
	if rows == nil {
		if rows, err = compute(); err != nil {
			return err
		}
	}
	key, err := reachKey(root)
	if err != nil {
		fmt.Fprintf(stdout, "plan-reads: reach store: no input hash (%v)\n", err)
		key = "-"
	}
	sites := siteFingerprints(reads)
	file := filepath.Join(dir, reachStoreName)
	if err := writeReachStore(file, key, sha, rows, sites); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "plan-reads: reach store %s: wrote %s (%d row(s), %d site(s))\n", short12(sha), file, len(rows), len(sites))
	return nil
}

// assertReach is the pull request check of the reach store (CHAOS-15209): the reachers the call graph of the head finds
// for each code-scope site must be inside the selection plan-verdict makes from the store (selectReach): the stored
// reachers or a program that links a package of Δ, or, for a site that selects its closure, a program that links the
// site's package. It computes nothing when the store is not used (the plan selects every closure) or when no Go, module
// or compiled file differs between the store tree and the head.
func assertReach(root, storePath, sha, mergeBase, golistPath string, reads []Read, compute func() (map[string]bool, error), stdout io.Writer) ([]string, error) {
	golist, err := readGoList(golistPath)
	if err != nil {
		return nil, err
	}
	if mergeBase == "" {
		mergeBase = "HEAD"
	}
	dirs := buildDirs(root, golist)
	in := openReachStore(root, storePath, sha, mergeBase, dirs)
	fmt.Fprintf(stdout, "plan-reads: reach-assert: reach store %s: %s\n", short12(sha), in.status)
	if in.store == nil {
		fmt.Fprintln(stdout, "plan-reads: reach-assert: skipped: the plan selects the closure of every site")
		return nil, nil
	}
	names, err := gitDiffNames(root, sha, "HEAD")
	if err != nil {
		return nil, err
	}
	changed := false
	for _, p := range names {
		changed = changed || strings.HasSuffix(p, ".go") || moduleOrCompiled(p)
	}
	if !changed {
		fmt.Fprintf(stdout, "plan-reads: reach-assert: skipped: no Go, module or compiled file differs between %s and HEAD\n", short12(sha))
		return nil, nil
	}
	rows, err := compute()
	if err != nil {
		return nil, err
	}
	sel := selectReach(in.store, "", in.delta, reads)
	imp, links := goListLinks(root, golist)
	reachers := map[string]map[string]bool{}
	for row := range rows {
		f := strings.SplitN(row, "\t", 3)
		k := f[0] + "\t" + f[1]
		if reachers[k] == nil {
			reachers[k] = map[string]bool{}
		}
		reachers[k][f[2]] = true
	}
	// The plan selects over every site at once: the stored reachers of each site that uses the store, and the reverse
	// closure of each package whose site selects it and, when a site uses the store, of Δ. A head reacher of any site is
	// inside the plan when that whole selection holds it.
	stored := map[string]bool{}  // the reachers a stored row of some site selects
	closure := map[string]bool{} // the import paths whose reverse closure the plan selects
	for _, rs := range sel.stored {
		for r := range rs {
			stored[r] = true
		}
	}
	for k := range sel.closure {
		pkg, _, _ := strings.Cut(k, "\t")
		closure[imp(pkg)] = true
	}
	if sel.usesStore() {
		for _, d := range sel.delta {
			closure[imp(d)] = true
		}
	}
	var defects []string
	for _, k := range sortedKeys(reachers) {
		pkg, site, _ := strings.Cut(k, "\t")
		var missed []string
		for _, r := range sortedKeys(reachers[k]) {
			switch {
			case r == reachNone, stored[r]:
			case r == reachAny:
				if !closure[imp(pkg)] {
					missed = append(missed, r)
				}
			default:
				hit := false
				for p := range links[r] {
					hit = hit || closure[p]
				}
				if !hit {
					missed = append(missed, r)
				}
			}
		}
		if len(missed) > 0 {
			defects = append(defects, fmt.Sprintf("reach-assert: %s %s: reacher(s) %s of the head are outside the selection from the store of %s (stored reachers %v, closure of %d package(s))",
				pkg, site, strings.Join(missed, " "), short12(sha), sortedKeys(sel.stored[k]), len(closure)))
		}
	}
	return defects, nil
}

// goListLinks is, for each package directory of a go list output, the import paths its test binary or its package (a
// main program) links, itself included, and the import path of a directory.
func goListLinks(root string, golist []goListEntry) (func(dir string) string, map[string]map[string]bool) {
	module := ""
	dirOf := map[string]string{}
	for _, e := range golist {
		if strings.Contains(e.ImportPath, " ") || e.ForTest != "" || e.Dir == "" || strings.HasSuffix(e.ImportPath, ".test") {
			continue
		}
		if module == "" && e.Module != nil {
			module = e.Module.Path
		}
		if rel, err := filepath.Rel(root, e.Dir); err == nil {
			dirOf[e.ImportPath] = filepath.ToSlash(rel)
		}
	}
	links := map[string]map[string]bool{}
	for _, e := range golist {
		owner := e.ImportPath
		if strings.HasSuffix(owner, ".test") && !strings.Contains(owner, " ") {
			owner = strings.TrimSuffix(owner, ".test")
		} else if strings.Contains(owner, " ") || e.ForTest != "" {
			continue
		}
		d, ok := dirOf[owner]
		if !ok {
			continue
		}
		if links[d] == nil {
			links[d] = map[string]bool{owner: true}
		}
		for _, dep := range e.Deps {
			links[d][stripVariant(dep)] = true
		}
	}
	imp := func(dir string) string {
		if dir == "." {
			return module
		}
		return module + "/" + dir
	}
	return imp, links
}

// reachBudgetMiB is the peak RSS a reach computation may use (--reach-budget-mib). The static leg runs it in 16 GiB: a
// hosted runner, or on bigboy the host's capped.sh scope (MemoryMax 16G, GOMEMLIMIT 85% of it); a 10 GiB peak keeps
// >= 30% of that free for GC lag under host load. A run over it fails: cut the heap before raising the budget.
const reachBudgetMiB = 10 << 10

// checkReachBudget fails a reach computation whose own peak RSS is over budgetMiB.
func checkReachBudget(st reachStats, budgetMiB int64) error {
	if st.peakRSSMiB > budgetMiB {
		return fmt.Errorf("plan-reads: reach: peak RSS %d MiB is over the reach memory budget of %d MiB (reachBudgetMiB, internal/cigates/affected/scan.go): cut the reach heap before raising the budget", st.peakRSSMiB, budgetMiB)
	}
	return nil
}

func printReachStats(w io.Writer, st reachStats) {
	fmt.Fprintf(w, "plan-reads: reach.d over %d code-scope site file(s), %d program run(s) over %d tag set(s): %s wall, peak RSS %d MiB\n",
		st.sites, st.programs, len(reachTags), st.wall.Round(time.Second), st.peakRSSMiB)
}

// modulePath is the module path of ROOT/go.mod, "" when there is none.
func modulePath(root string) string {
	raw, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		return ""
	}
	for _, l := range strings.Split(string(raw), "\n") {
		if f := strings.Fields(l); len(f) >= 2 && f[0] == "module" {
			return strings.Trim(f[1], `"`)
		}
	}
	return ""
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// joinLiterals reads a Join whose string-literal arguments, from one naming a first-level entry on, spell one path:
// filepath.Join(root, "docs", "a.md") reads docs/a.md.
func joinLiterals(call *ast.CallExpr, top map[string]bool, consumed map[*ast.BasicLit]bool, add func(token.Pos, string, string), inTemp func(ast.Expr) bool) {
	var parts []string
	var lits []*ast.BasicLit
	var base ast.Expr // the argument before the literals, nil when they lead
	flush := func() {
		if len(parts) > 0 && base != nil && inTemp(base) {
			// the parts name files of a temp directory
			for _, l := range lits {
				consumed[l] = true
			}
		} else if len(parts) > 0 {
			p := normalizeRepoPath(path.Join(parts...))
			// One bare name joined to a base that names no root (filepath.Join(ContractsDir(root), "README.md")) is a
			// file of that base, not of the repository root: dynreads.go places it, or records it unbounded.
			bareUnderOther := base != nil && !strings.Contains(p, "/") && !namesRoot(base)
			if p != "" && top[strings.SplitN(p, "/", 2)[0]] && !bareUnderOther {
				for _, l := range lits {
					consumed[l] = true
				}
				add(lits[0].Pos(), p, strings.Join(parts, ", "))
			}
		}
		parts, lits = nil, nil
	}
	for _, a := range call.Args {
		lit, ok := a.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			flush()
			base = a
			continue
		}
		v, err := strconv.Unquote(lit.Value)
		if err != nil || v == "" {
			flush()
			base = a
			continue
		}
		if len(parts) == 0 && (v == ".." || v == ".") {
			continue
		}
		parts = append(parts, v)
		lits = append(lits, lit)
	}
	flush()
}

// namesRoot reports whether a Join base is named as a root: root, repoRoot(t), cfg.RepoRoot, testRoot(t).
func namesRoot(e ast.Expr) bool {
	switch x := ast.Unparen(e).(type) {
	case *ast.CallExpr:
		return namesRoot(x.Fun)
	case *ast.SelectorExpr:
		return strings.Contains(strings.ToLower(x.Sel.Name), "root")
	case *ast.Ident:
		return strings.Contains(strings.ToLower(x.Name), "root")
	}
	return false
}
