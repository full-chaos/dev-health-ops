package affected

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
)

// The declared-read tables of `cigate plan-reads`. classes.tsv names repository path classes (`class<TAB>glob`, a class
// may hold several globs). reads.tsv says which package reads which class (`package<TAB>scope<TAB>class`): scope test =
// the package's own tests name it, scope code = its non-test code names it.
const (
	classesFile = "classes.tsv"
	readsFile   = "reads.tsv"
	walksFile   = "walks.tsv"
	scopeTest   = "test"
	scopeCode   = "code"
)

type classGlob struct{ class, glob string }

type readRow struct {
	pkg, scope, class string
	line              int
}

type tables struct {
	globs    []classGlob
	reads    []readRow
	walks    []walkRow
	dynReads []siteRow
	edges    []edgeRow
	patterns []patternRow
	// reach: package<TAB>site -> the packages whose programs reach the site (reach.d)
	reach     map[string]map[string]bool
	reachRows map[string]string // reach.d row -> its file:line
	// reachSel: the plan reads a reach store (plan-verdict --reach-store): the stored reachers of the sites selectReach
	// allows, the closure of the rest; reach.d is then not read. nil: reach.d.
	reachSel *reachSelection
}

// reachOf is the reachers of a code-scope site, and whether they stand in for its reverse import closure: with a reach
// store, the stored reachers selectReach allows; else the reach.d rows of a site reach.d places (no `*` row).
func (t *tables) reachOf(pkg, site string) (map[string]bool, bool) {
	if t.reachSel != nil {
		rs, ok := t.reachSel.stored[pkg+"\t"+site]
		return rs, ok
	}
	rs, ok := t.reach[pkg+"\t"+site]
	if !ok || rs[reachAny] {
		return nil, false
	}
	return rs, true
}

func readTSV(file string, fields int) ([][]string, []int, error) {
	raw, err := os.ReadFile(file)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	var rows [][]string
	var lines []int
	sc := bufio.NewScanner(bytes.NewReader(raw))
	n := 0
	for sc.Scan() {
		n++
		l := sc.Text()
		if strings.TrimSpace(l) == "" || strings.HasPrefix(l, "#") {
			continue
		}
		f := strings.Split(l, "\t")
		if len(f) != fields {
			return nil, nil, fmt.Errorf("%s:%d: want %d tab-separated fields, got %d", file, n, fields, len(f))
		}
		for _, v := range f {
			if v == "" || strings.TrimSpace(v) != v {
				return nil, nil, fmt.Errorf("%s:%d: empty or padded field", file, n)
			}
		}
		rows = append(rows, f)
		lines = append(lines, n)
	}
	return rows, lines, sc.Err()
}

// loadTables reads classes.tsv and reads.tsv from dir. A missing file is an empty table.
func loadTables(dir string) (*tables, error) {
	t := &tables{}
	cls, _, err := readTSV(filepath.Join(dir, classesFile), 2)
	if err != nil {
		return nil, err
	}
	known := map[string]bool{}
	for _, r := range cls {
		if err := checkGlob(r[1]); err != nil {
			return nil, fmt.Errorf("%s: class %s: %w", classesFile, r[0], err)
		}
		t.globs = append(t.globs, classGlob{class: r[0], glob: r[1]})
		known[r[0]] = true
	}
	if t.reads, err = loadRows(dir, readsFile, known); err != nil {
		return nil, err
	}
	if err := loadGenerated(dir, t); err != nil {
		return nil, err
	}
	return t, nil
}

func loadRows(dir, file string, known map[string]bool) ([]readRow, error) {
	rows, lines, err := readTSV(filepath.Join(dir, file), 3)
	if err != nil {
		return nil, err
	}
	var out []readRow
	seen := map[string]bool{}
	for i, r := range rows {
		row := readRow{pkg: r[0], scope: r[1], class: r[2], line: lines[i]}
		if row.scope != scopeTest && row.scope != scopeCode {
			return nil, fmt.Errorf("%s:%d: scope %q is neither %s nor %s", file, row.line, row.scope, scopeTest, scopeCode)
		}
		if !known[row.class] {
			return nil, fmt.Errorf("%s:%d: class %q is not in %s", file, row.line, row.class, classesFile)
		}
		if path.Clean(row.pkg) != row.pkg || strings.HasPrefix(row.pkg, "/") || strings.HasPrefix(row.pkg, "../") {
			return nil, fmt.Errorf("%s:%d: package %q is not a clean repository path", file, row.line, row.pkg)
		}
		k := row.pkg + "\t" + row.class
		if seen[k] {
			return nil, fmt.Errorf("%s:%d: package %s already declares class %s", file, row.line, row.pkg, row.class)
		}
		seen[k] = true
		out = append(out, row)
	}
	return out, nil
}

func checkGlob(g string) error {
	if g == "" || strings.HasPrefix(g, "/") || strings.HasSuffix(g, "/") {
		return fmt.Errorf("glob %q must be a relative path pattern", g)
	}
	for _, seg := range strings.Split(g, "/") {
		if seg == "**" {
			continue
		}
		if strings.Contains(seg, "**") {
			return fmt.Errorf("glob %q: ** must be a whole segment", g)
		}
		if _, err := path.Match(seg, ""); err != nil {
			return fmt.Errorf("glob %q: %w", g, err)
		}
	}
	return nil
}

// globMatch matches a slash path against a glob whose `**` segment matches zero or more segments.
func globMatch(glob, p string) bool {
	return matchSegs(strings.Split(glob, "/"), strings.Split(p, "/"))
}

func matchSegs(g, p []string) bool {
	for len(g) > 0 {
		if g[0] == "**" {
			for i := 0; i <= len(p); i++ {
				if matchSegs(g[1:], p[i:]) {
					return true
				}
			}
			return false
		}
		if len(p) == 0 {
			return false
		}
		if ok, _ := path.Match(g[0], p[0]); !ok {
			return false
		}
		g, p = g[1:], p[1:]
	}
	return len(p) == 0
}

// covers reports whether a read of p (a file, or a directory the reader walks) is covered by one of the classes: a glob
// that matches p, or a glob X/** with p equal to X or under it.
func (t *tables) covers(p string, classes map[string]string) bool {
	for _, g := range t.globs {
		if _, ok := classes[g.class]; !ok {
			continue
		}
		if globMatch(g.glob, p) {
			return true
		}
		if dir, ok := strings.CutSuffix(g.glob, "/**"); ok && (globMatch(dir, p) || globMatch(dir+"/**", p)) {
			return true
		}
	}
	return false
}

// suggest is the anchored class of p's first-level entry, the row that always covers a read of p; "" when p is in no class.
func (t *tables) suggest(p string) string {
	first := strings.SplitN(p, "/", 2)[0]
	for _, g := range t.globs {
		if strings.HasPrefix(g.glob, "**") {
			continue
		}
		if globMatch(g.glob, p) || globMatch(g.glob, first) || strings.HasPrefix(g.glob, first+"/") {
			return g.class
		}
	}
	return ""
}

// The scan tables: plan-reads and plan-verdict make them from the code (dynreads.go) each time they run, and they are
// never files (`cigate plan-reads --print-tables` prints them), so a row is never narrower or wider than the code. The
// names below are the table names of those rows. site is the base name
// of the Go file: a _test.go site is a read of the package's own tests (the package alone is selected), any other site
// is a read of its non-test code (the packages whose programs reach the site in reach.d are selected: reach.go).
//
//	walks.tsv     package<TAB>site<TAB>root<TAB>depth<TAB>filter
//	                                                    the site walks root (`.` = the repository) to depth tree or dir
//	                                                    and acts only on the files whose base name matches filter (`*`
//	                                                    = every file, `*.go` = the callback's gate skips the rest);
//	                                                    root `unexpressed` (depth and filter `-`): a walk the tool
//	                                                    cannot bound
//	dynreads.tsv  package<TAB>site                      the site reads a path the tool cannot bound
//	edges.tsv     package<TAB>site<TAB>target           the site runs (go run/build/test/vet/list) or loads (go/packages)
//	                                                    the Go packages of target: dir, dir/... (a tree), ... (the
//	                                                    module), **/dir (any directory ending in dir: the command's
//	                                                    directory is not known), or unexpressed (any other program)
//	patterns.tsv  package<TAB>site<TAB>pattern          the site reads paths the tool cannot bound, but its code names a
//	                                                    pattern a Markdown file can match: an exec argument (`*.md`) or
//	                                                    a constant `.md` tail (`**/README.md`); a Markdown-only plan keeps
//	                                                    the site when the pattern matches a changed file
const (
	dynReadsFile = "dynreads.tsv"
	edgesFile    = "edges.tsv"
	patternsFile = "patterns.tsv"
)

var generatedFiles = []string{walksFile, dynReadsFile, edgesFile, patternsFile}

type siteRow struct {
	pkg, site string
	line      int
}

func (r siteRow) test() bool { return strings.HasSuffix(r.site, "_test.go") }

type walkRow struct {
	siteRow
	root, depth, filter string
}

type edgeRow struct {
	siteRow
	target string
}

type patternRow struct {
	siteRow
	pattern string
}

func cleanRel(p string) bool {
	return p != "" && path.Clean(p) == p && !strings.HasPrefix(p, "/") && p != ".." && !strings.HasPrefix(p, "../")
}

func loadSite(file string, line int, pkg, site string) (siteRow, error) {
	if !cleanRel(pkg) {
		return siteRow{}, fmt.Errorf("%s:%d: package %q is not a clean repository path", file, line, pkg)
	}
	if !strings.HasSuffix(site, ".go") || strings.Contains(site, "/") {
		return siteRow{}, fmt.Errorf("%s:%d: site %q is not a Go file base name", file, line, site)
	}
	return siteRow{pkg: pkg, site: site, line: line}, nil
}

// validTarget: a directory, a tree, the module, a directory pattern, or unexpressed.
func validTarget(t string) bool {
	switch {
	case t == unexpressed || t == "...":
		return true
	case strings.HasPrefix(t, "**/"):
		t = strings.TrimPrefix(t, "**/")
	}
	t = strings.TrimSuffix(t, "/...")
	return cleanRel(t) && !strings.Contains(t, "*")
}

// loadGenerated reads reach.d. The scan tables (walks, dynreads, edges, patterns) are no files: setGenerated makes them
// from the scan of the same tree, so a committed copy is refused.
func loadGenerated(dir string, t *tables) error {
	for _, file := range generatedFiles {
		if _, err := os.Lstat(filepath.Join(dir, file)); err == nil {
			return fmt.Errorf("%s: the scan tables are made from the code when the plan runs and are never committed: delete the file", file)
		}
	}
	t.reach, t.reachRows = map[string]map[string]bool{}, map[string]string{}
	if _, err := os.Lstat(filepath.Join(dir, reachLegacyFile)); err == nil {
		return fmt.Errorf("%s: the reach table is %s/, one file per package; run cigate plan-reads --root . --write", reachLegacyFile, reachDir)
	}
	names, err := reachFiles(dir)
	if err != nil {
		return err
	}
	for _, name := range names {
		file := reachDir + "/" + name
		rows, lines, err := readTSV(filepath.Join(dir, reachDir, name), 3)
		if err != nil {
			return err
		}
		for i, r := range rows {
			s, err := loadSite(file, lines[i], r[0], r[1])
			if err != nil {
				return err
			}
			if reachFileOf(s.pkg) != name {
				return fmt.Errorf("%s:%d: a row of package %s belongs in %s/%s", file, s.line, s.pkg, reachDir, reachFileOf(s.pkg))
			}
			if s.test() {
				return fmt.Errorf("%s:%d: site %q is a test file: only code-scope sites have reach rows", file, s.line, s.site)
			}
			if r[2] != reachAny && r[2] != reachNone && r[2] != "." && !cleanRel(r[2]) {
				return fmt.Errorf("%s:%d: reacher %q is not a clean repository directory, ., %s or %s", file, s.line, r[2], reachAny, reachNone)
			}
			k := r[0] + "\t" + r[1]
			if t.reach[k] == nil {
				t.reach[k] = map[string]bool{}
			}
			t.reach[k][r[2]] = true
			t.reachRows[strings.Join(r, "\t")] = fmt.Sprintf("%s:%d", file, s.line)
		}
	}
	return nil
}

// setGenerated sets walks, dynreads, edges and patterns to the rows the reads call for (generatedRows). A row is held to
// the form a table row had; line is the row's place in its sorted table.
func (t *tables) setGenerated(reads []Read) error {
	gen := generatedRows(reads)
	t.walks, t.dynReads, t.edges, t.patterns = nil, nil, nil, nil
	for _, file := range generatedFiles {
		fields := map[string]int{walksFile: 5, dynReadsFile: 2, edgesFile: 3, patternsFile: 3}[file]
		for i, row := range sortedKeys(gen[file]) {
			r := strings.Split(row, "\t")
			if len(r) != fields {
				return fmt.Errorf("%s:%d: want %d tab-separated fields, got %d (%s)", file, i+1, fields, len(r), gen[file][row])
			}
			for _, v := range r {
				if v == "" || strings.TrimSpace(v) != v {
					return fmt.Errorf("%s:%d: empty or padded field (%s)", file, i+1, gen[file][row])
				}
				// A table row was one line: a line feed in a field split it, and the loader refused the parts. A carriage
				// return inside a field stayed in its line (one at a field's end is padding, refused above).
				if strings.Contains(v, "\n") {
					return fmt.Errorf("%s:%d: a field holds a line break (%s)", file, i+1, gen[file][row])
				}
			}
			// The loader's bufio.Scanner refused a line (and its newline) over 64 KiB and skipped a line that began with "#".
			if len(row) >= bufio.MaxScanTokenSize {
				return fmt.Errorf("%s:%d: the row is over the %d-byte line limit of a table (%s)", file, i+1, bufio.MaxScanTokenSize-1, gen[file][row])
			}
			if strings.HasPrefix(row, "#") {
				return fmt.Errorf("%s:%d: the row begins with #, the comment mark of a table (%s)", file, i+1, gen[file][row])
			}
			s, err := loadSite(file, i+1, r[0], r[1])
			if err != nil {
				return err
			}
			switch file {
			case walksFile:
				w := walkRow{siteRow: s, root: r[2], depth: r[3], filter: r[4]}
				switch {
				case w.root == unexpressed:
					if w.depth != "-" || (w.filter != "-" && (w.filter == "*" || !validFilter(w.filter))) {
						return fmt.Errorf("%s:%d: an unexpressed root has depth - and filter - or *<suffix>", file, s.line)
					}
				case w.root != "." && !cleanRel(w.root):
					return fmt.Errorf("%s:%d: root %q is not ., a clean repository directory or %s", file, s.line, w.root, unexpressed)
				case w.depth != depthTree && w.depth != depthDir:
					return fmt.Errorf("%s:%d: depth %q is neither %s nor %s", file, s.line, w.depth, depthTree, depthDir)
				case !validFilter(w.filter):
					return fmt.Errorf("%s:%d: filter %q is neither * nor *<suffix>", file, s.line, w.filter)
				}
				t.walks = append(t.walks, w)
			case dynReadsFile:
				t.dynReads = append(t.dynReads, s)
			case edgesFile:
				if !validTarget(r[2]) {
					return fmt.Errorf("%s:%d: target %q is not a directory, dir/..., ..., **/dir or %s", file, s.line, r[2], unexpressed)
				}
				t.edges = append(t.edges, edgeRow{siteRow: s, target: r[2]})
			case patternsFile:
				t.patterns = append(t.patterns, patternRow{siteRow: s, pattern: r[2]})
			}
		}
	}
	return nil
}

// reachSelection is what the plan selects for each head code-scope site from a reach store (CHAOS-15209), the one rule
// of plan-verdict --reach-store and plan-reads --reach-assert. S is the store tree, H the head, Δ the package
// directories that own a .go file that differs between S and H. A site k of package P uses the stored reachers R_S(k)
// only when the store has a row for k, the row is not `*`, and the head reads of k are a subset of the stored ones by
// fingerprint; any other site selects closure(P). When any site uses R_S, closure(Δ) is selected too. A true head
// reacher D of k: (1) D's program links a package of Δ: closure(Δ) holds D; (2) no package of D's program changed: k's
// file and every read of k are as stored, so D is in R_S(k) (RTA soundness, as reach.d); (3) no row, `*`, or a new
// read: closure(P) holds every program that runs code of P. A store that is missing or refused selects closure(P)
// for every site (never FULL for that alone).
type reachSelection struct {
	stored  map[string]map[string]bool // site key -> stored reachers, for the sites that use the store
	closure map[string]string          // site key -> why the closure of its package is selected
	delta   []string                   // Δ, sorted
}

// selectReach applies the rule to the code-scope sites of the head reads. st is nil when unusable names a miss or a
// refusal of the store.
func selectReach(st *reachStore, unusable string, delta []string, headReads []Read) *reachSelection {
	sel := &reachSelection{stored: map[string]map[string]bool{}, closure: map[string]string{}, delta: delta}
	for k, rs := range codeSites(headReads) {
		why := unusable
		if st != nil {
			why = st.closureWhy(k, siteFingerprint(rs))
		}
		if why != "" {
			sel.closure[k] = why
			continue
		}
		sel.stored[k] = st.reach[k]
	}
	return sel
}

// closureWhy is why site k with head fingerprint fp must select its package closure; "" when its stored reachers stand.
func (st *reachStore) closureWhy(k string, fp []string) string {
	rs := st.reach[k]
	if len(rs) == 0 {
		return "the store has no row for the site"
	}
	if rs[reachAny] {
		return "the store does not place the site (`*`)"
	}
	stored := map[string]bool{}
	for _, f := range st.sites[k] {
		stored[f] = true
	}
	for _, f := range fp {
		if !stored[f] {
			return "the site has a read the store did not see"
		}
	}
	return ""
}

// usesStore reports whether some site uses stored reachers: the plan then selects closure(Δ).
func (s *reachSelection) usesStore() bool { return len(s.stored) > 0 }

// setReachStore makes the plan read the store instead of reach.d (selectReach over the head reads).
func (t *tables) setReachStore(st *reachStore, unusable string, delta []string, headReads []Read) {
	t.reachSel = selectReach(st, unusable, delta, headReads)
}

// validFilter: `*`, or `*` and a suffix with no slash and no other wildcard.
func validFilter(f string) bool {
	if f == "*" {
		return true
	}
	for _, part := range strings.Split(f, "|") {
		s, ok := strings.CutPrefix(part, "*")
		if !ok || s == "" || strings.ContainsAny(s, "/*?[\\|") {
			return false
		}
	}
	return true
}

// patternMatches reports whether a pattern of patterns.tsv can match repository path p. It errs on the side of a match:
// `**/x` matches x and any path ending in /x; a pattern without a slash matches the base name, and a pattern starting
// with `*` matches any path ending in its rest (git pathspecs let `*` cross a slash); a pattern with a slash matches any
// trailing run of p's segments.
func patternMatches(pat, p string) bool {
	s := strings.TrimPrefix(pat, "**/")
	if s == p || strings.HasSuffix(p, "/"+s) {
		return true
	}
	if rest, ok := strings.CutPrefix(s, "*"); ok && strings.HasSuffix(p, rest) {
		return true
	}
	if !strings.Contains(s, "/") {
		ok, _ := path.Match(s, path.Base(p))
		return ok
	}
	segs := strings.Split(p, "/")
	for i := range segs {
		if ok, _ := path.Match(s, strings.Join(segs[i:], "/")); ok {
			return true
		}
	}
	return false
}

// filterPasses reports whether a walk filter (`*`, or `*<suffix>` parts joined by `|`) lets the base name of p through.
func filterPasses(f, p string) bool {
	if f == "*" {
		return true
	}
	for _, part := range strings.Split(f, "|") {
		if strings.HasSuffix(path.Base(p), strings.TrimPrefix(part, "*")) {
			return true
		}
	}
	return false
}

// covers reports whether the walk reads repository path p.
func (w walkRow) covers(p string) bool {
	if w.root == unexpressed {
		return true
	}
	if !filterPasses(w.filter, p) {
		return false
	}
	if w.root == "." && w.depth == depthTree {
		return true
	}
	rel := p
	if w.root != "." {
		var ok bool
		if rel, ok = strings.CutPrefix(p, w.root+"/"); !ok {
			return false
		}
	}
	return w.depth == depthTree || !strings.Contains(rel, "/")
}

// matches reports whether an edge target names the package directory dir.
func (e edgeRow) matches(dir string) bool {
	t := e.target
	if t == "..." {
		return true
	}
	tree := strings.HasSuffix(t, "/...")
	t = strings.TrimSuffix(t, "/...")
	if globMatch(t, dir) {
		return true
	}
	return tree && globMatch(t+"/**", dir)
}

// classesOf is the classes of p, and whether one of them is anchored at a first-level entry (p is a known path).
func (t *tables) classesOf(p string) (map[string]bool, bool) {
	out := map[string]bool{}
	anchored := false
	for _, g := range t.globs {
		if globMatch(g.glob, p) {
			out[g.class] = true
			if !strings.HasPrefix(g.glob, "**") {
				anchored = true
			}
		}
	}
	return out, anchored
}
