// Package affected decides which Go test packages a change set can affect: one verdict for the integration plan job of
// go.yml and for the go-quality legs. A pull request whose every changed path is a .go file plans AFFECTED: the changed
// packages' reverse import closure. A non-Go path plans the packages that read it (reads.tsv by class, walks.tsv, dynreads.tsv
// and edges.tsv, generated from the code and checked by cigate plan-reads; a code-scope read the tool cannot bound plans
// the packages whose programs reach it, from the reach store of a main push), or NONE when no package reads it; a non-Go path
// in no declared class plans FULL, as do shared inputs and every push to main, merge group, schedule or manual run. Any
// doubt plans FULL.
package affected

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
)

var (
	sharedPrefixes = []string{"ci/", ".github/", "internal/testsupport/"}
	sharedFiles    = map[string]bool{"go.mod": true, "go.sum": true, "go.work": true, "go.work.sum": true}
	// Pure distribution tables: they move packages between CI shards and change no test, so a change to one is not a shared
	// change. The set is exact (a new ci/ file is FULL) and is matched against the path as written, never a cleaned one.
	bookkeepingFiles = map[string]bool{"ci/go_test_weights.tsv": true, "ci/go_providersync_race_weights.tsv": true, "ci/go_providersync_test_weights.tsv": true}
	bookkeepingDirs  = []string{"ci/go_race_weights.d/", "ci/venue_oracle_weights.d/"}
	// The planner's code and data, and the workflow steps that build and run it: a change here can steer the verdict of
	// this very change set, so it is FULL. Test files (outside testdata) are not inputs.
	plannerDirs  = []string{"cmd/cigate/", "internal/cigates/affected/"}
	plannerFiles = map[string]bool{".github/workflows/go.yml": true, ".github/workflows/go-quality.yml": true}
	// Events that judge a change set. Every other event (push, merge_group, schedule, workflow_dispatch) runs everything.
	judgedEvents = map[string]bool{"pull_request": true, "range": true}
	knownEvents  = map[string]bool{"pull_request": true, "range": true, "push": true, "merge_group": true, "schedule": true,
		"workflow_dispatch": true, "release": true}
)

type goListEntry struct {
	ImportPath      string
	Dir             string
	ForTest         string
	Deps            []string
	EmbedFiles      []string
	TestEmbedFiles  []string
	XTestEmbedFiles []string
	Module          *struct{ Path string }
}

func readGoList(p string) ([]goListEntry, error) {
	raw, err := os.ReadFile(p)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	var out []goListEntry
	for {
		var e goListEntry
		if err := dec.Decode(&e); err == io.EOF {
			return out, nil
		} else if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
}

func readChanged(p string) ([]string, error) {
	raw, err := os.ReadFile(p)
	if err != nil {
		return nil, err
	}
	var out []string
	if bytes.IndexByte(raw, 0) >= 0 {
		for _, part := range bytes.Split(raw, []byte{0}) {
			if len(part) > 0 {
				out = append(out, string(part))
			}
		}
		return out, nil
	}
	// Newline mode trims ASCII blanks only: a path made of non-ASCII space (U+00A0) is a real path, never a blank line.
	for _, part := range bytes.Split(raw, []byte{'\n'}) {
		if len(bytes.Trim(part, " \t\r")) > 0 {
			out = append(out, string(part))
		}
	}
	return out, nil
}

func stripVariant(p string) string {
	if i := strings.Index(p, " ["); i >= 0 {
		return p[:i]
	}
	return p
}

func inTestdata(p string) bool {
	parts := strings.Split(p, "/")
	for _, part := range parts[:len(parts)-1] {
		if part == "testdata" {
			return true
		}
	}
	return false
}

func ownerOfDataFile(p string, packages map[string]goListEntry) (string, bool) {
	dir := path.Dir(p)
	for dir != "" && dir != "." {
		if owner, ok := packages[dir]; ok {
			rel, err := filepath.Rel(dir, p)
			if err != nil {
				return "", false
			}
			rel = filepath.ToSlash(rel)
			if inTestdata(rel) {
				return owner.ImportPath, true
			}
			for _, list := range [][]string{owner.EmbedFiles, owner.TestEmbedFiles, owner.XTestEmbedFiles} {
				for _, f := range list {
					if f == rel {
						return owner.ImportPath, true
					}
				}
			}
			return "", false
		}
		next := path.Dir(dir)
		if next == dir {
			break
		}
		dir = next
	}
	return "", false
}

// alwaysTSV lists the packages every AFFECTED plan selects, one per line: their tests read or run files the import
// closure cannot see. It is compiled into the planner, so the list that judges a change set is the merge base's.
//
//go:embed always.tsv
var alwaysTSV string

func alwaysList() []string {
	var out []string
	for _, line := range strings.Split(alwaysTSV, "\n") {
		if line = strings.Trim(line, " \t\r"); line != "" && !strings.HasPrefix(line, "#") {
			out = append(out, line)
		}
	}
	return out
}

// Verdict is the plan for one change set: NONE (no .go path and no planned package reads a changed path), AFFECTED
// (Keys: the planned packages the change reaches) or FULL (Reason).
type Verdict struct {
	Kind   string
	Reason string
	Keys   []string
}

func full(reason string) Verdict { return Verdict{Kind: "FULL", Reason: reason} }

type planInput struct {
	event       string
	changed     []string
	golist      []goListEntry
	keys        []string
	root        string
	goFilesFull bool
	always      []string
	tables      *tables                  // the read tables; nil plans every non-Go path FULL
	guard       []string                 // defects of the read tables against the code (plan-reads): any one plans FULL
	guardFn     func() ([]string, error) // computes guard when the verdict reaches it; nil keeps guard
	// mdBounded: a pull request whose every changed path is a Markdown file outside testdata and no go:embed target
	// plans its bounded readers: reads.tsv readers by the exact paths their code names (markdownOnly, boundedReads), walks
	// and edges that cover the files, and the unbounded sites with Markdown evidence (a walk gate, patterns.tsv)
	mdBounded bool
	scanned   *[]Read   // the reads of the code the guard scanned; nil when no scan ran
	symlinks  []string  // repository paths tracked symlinks point at
	log       io.Writer // one line per selected package and why; nil discards
}

func hasAnyPrefix(p string, prefixes []string) bool {
	for _, pre := range prefixes {
		if strings.HasPrefix(p, pre) {
			return true
		}
	}
	return false
}

// selection is what the changed paths select: import paths whose reverse closure runs (changed), and import paths
// whose own tests run (direct), each with the first reason.
type selection struct {
	changed, direct map[string]string
}

func (s *selection) closure(imp, why string) {
	if _, ok := s.changed[imp]; !ok {
		s.changed[imp] = why
	}
}

func (s *selection) only(imp, why string) {
	if _, ok := s.direct[imp]; !ok {
		s.direct[imp] = why
	}
}

func (s *selection) reader(imp string, test bool, why string) {
	if test {
		s.only(imp, why)
	} else {
		s.closure(imp, why)
	}
}

func plan(in planInput) (Verdict, error) {
	if !judgedEvents[in.event] {
		return full("event " + in.event + ": main, merge groups, schedules and manual runs run everything"), nil
	}
	if len(in.changed) == 0 {
		return full("empty change set: a wrong base reads as no change"), nil
	}
	packages := map[string]goListEntry{}
	listed := map[string]bool{}
	binaries := map[string]map[string]bool{}
	deps := map[string]map[string]bool{}
	modulePath := ""
	for _, e := range in.golist {
		if strings.HasSuffix(e.ImportPath, ".test") && !strings.Contains(e.ImportPath, " ") {
			owner := strings.TrimSuffix(e.ImportPath, ".test")
			set := map[string]bool{owner: true}
			for _, d := range e.Deps {
				set[stripVariant(d)] = true
			}
			binaries[owner] = set
			continue
		}
		if strings.Contains(e.ImportPath, " ") || e.ForTest != "" || e.Dir == "" {
			continue
		}
		rel, err := filepath.Rel(in.root, e.Dir)
		if err != nil {
			return Verdict{}, err
		}
		packages[filepath.ToSlash(rel)] = e
		listed[e.ImportPath] = true
		set := map[string]bool{e.ImportPath: true}
		for _, d := range e.Deps {
			set[stripVariant(d)] = true
		}
		deps[e.ImportPath] = set
		if modulePath == "" && e.Module != nil {
			modulePath = e.Module.Path
		}
	}
	if len(packages) == 0 || modulePath == "" {
		return Verdict{}, errors.New("go list output holds no packages or no module path")
	}
	importPath := func(key string) string {
		if key == "." {
			return modulePath
		}
		return modulePath + "/" + key
	}
	t := in.tables
	sel := &selection{changed: map[string]string{}, direct: map[string]string{}}
	mdOnly := in.mdBounded && in.event == "pull_request" && markdownOnly(in.changed, packages)
	var goPaths, nonGo []string
	for _, raw := range in.changed {
		p := path.Clean(raw)
		if plannerFiles[p] || (hasAnyPrefix(p, plannerDirs) && !strings.HasSuffix(p, "_test.go") && !inTestdata(p)) {
			return full("planner input: " + p), nil
		}
		if !isBookkeepingTable(raw, p) && (sharedFiles[p] || hasAnyPrefix(p, sharedPrefixes)) {
			return full("shared change: " + p), nil
		}
		if goModFiles[path.Base(p)] {
			return full("Go module file: " + p), nil // a read of a module file in an unbounded directory has no row
		}
		if strings.HasSuffix(p, ".go") {
			goPaths = append(goPaths, p)
			if inTestdata(p) {
				owner, ok := ownerOfDataFile(p, packages)
				if !ok {
					return full("Go fixture with no owning package: " + p), nil
				}
				sel.closure(owner, "its Go fixture "+p+" changed")
				continue
			}
			owner, ok := packages[path.Dir(p)]
			if !ok {
				return full("Go file outside any listed package: " + p), nil
			}
			sel.closure(owner.ImportPath, p+" changed")
			continue
		}
		if t == nil {
			return full("non-Go file: " + p), nil
		}
		if strings.HasSuffix(p, ".py") {
			return full("non-Go file is Python source: " + p), nil
		}
		classes, anchored := t.classesOf(p)
		if !anchored {
			// testdata, data files beside a package, and every path outside the classed first-level entries: the literal
			// scan does not resolve a read of them.
			return full("non-Go file in no declared class: " + p), nil
		}
		for _, target := range in.symlinks {
			if p == target || strings.HasPrefix(p, target+"/") || target == "." {
				return full("non-Go file a tracked symlink points at: " + p), nil
			}
		}
		nonGo = append(nonGo, p)
		for _, r := range t.reads {
			if classes[r.class] && !mdOnly {
				sel.reader(importPath(r.pkg), r.scope == scopeTest, "reads.tsv "+r.pkg+" "+r.scope+" "+r.class+" ("+p+")")
			}
		}
		// The package directories that hold p: their own-directory reads, embeds and data files.
		for dir := path.Dir(p); ; dir = path.Dir(dir) {
			if e, ok := packages[dir]; ok {
				sel.closure(e.ImportPath, "its directory holds "+p)
			}
			if dir == "." {
				break
			}
		}
	}
	if in.goFilesFull && len(goPaths) > 0 {
		return full("Go source in the change set: every package runs"), nil
	}
	guard := in.guard
	if in.guardFn != nil {
		var err error
		if guard, err = in.guardFn(); err != nil {
			return Verdict{}, err
		}
	}
	if len(guard) > 0 {
		return full("the read tables differ from the code (cigate plan-reads): " + guard[0]), nil
	}
	if t == nil {
		t = &tables{}
	}
	if mdOnly {
		var scanned []Read
		if in.scanned != nil {
			scanned = *in.scanned
		}
		boundedReads(t, scanned, nonGo, sel, importPath)
	}
	changedPaths := append(append([]string{}, goPaths...), nonGo...)
	// storeUsed: a site used the stored reachers of a reach store, so the packages that changed since the store
	// (closure of Δ, selectReach) are selected below.
	storeUsed := false
	// A code-scope site the tool cannot bound runs only in the programs that reach it (the reach store of --reach-store:
	// selectReach): their packages are selected (and every key that runs one). A site the store does not place selects
	// its reverse import closure. Without a store, a code-scope site is a guard defect (FULL, noStoreDefects).
	// A Markdown-only pull request drops the unbounded sites (the merge queue runs the full plan) but keeps those
	// with positive Markdown evidence: a walk whose gate passes a changed file, a pattern that matches one (patterns.tsv).
	var unboundedAll func(r siteRow, why string)
	unbounded := func(r siteRow, why string) {
		if !mdOnly {
			unboundedAll(r, why)
		}
	}
	unboundedAll = func(r siteRow, why string) {
		if r.test() {
			sel.only(importPath(r.pkg), why)
			return
		}
		rs, ok := t.reachOf(r.pkg, r.site)
		if !ok {
			sel.closure(importPath(r.pkg), why)
			return
		}
		storeUsed = true
		for _, p := range sortedKeys(rs) {
			if p != reachNone {
				sel.only(importPath(p), why+", reached from "+p+" (reach store)")
			}
		}
	}
	for _, w := range t.walks {
		if w.root == unexpressed {
			if mdOnly && w.filter != "-" && w.filter != "*" {
				for _, p := range changedPaths {
					if filterPasses(w.filter, p) {
						unboundedAll(w.siteRow, "walks.tsv "+w.pkg+" "+w.site+" walks an unbounded root for "+w.filter+" ("+p+")")
						break
					}
				}
				continue
			}
			unbounded(w.siteRow, "walks.tsv "+w.pkg+" "+w.site+" walks an unbounded root")
			continue
		}
		for _, p := range changedPaths {
			if w.covers(p) {
				sel.reader(importPath(w.pkg), w.test(), "walks.tsv "+w.pkg+" "+w.site+" walks "+w.root+" ("+p+")")
				break
			}
		}
	}
	// The packages each expressed edge runs or loads; an edge that names no listed package is unbounded.
	type ran struct {
		row  edgeRow
		pkgs []string
	}
	var edges []ran
	for _, e := range t.edges {
		var pkgs []string
		if e.target != unexpressed {
			for dir, entry := range packages {
				if e.matches(dir) {
					pkgs = append(pkgs, entry.ImportPath)
				}
			}
			sort.Strings(pkgs)
		}
		if len(pkgs) == 0 {
			if e.target == unexpressed {
				unbounded(e.siteRow, "edges.tsv "+e.pkg+" "+e.site+" runs "+e.target)
			} else if !mdOnly {
				// it runs Go packages outside the listed module (a fixture module)
				sel.reader(importPath(e.pkg), e.test(), "edges.tsv "+e.pkg+" "+e.site+" runs "+e.target)
			}
			continue
		}
		edges = append(edges, ran{e, pkgs})
	}
	// An unbounded read may name a changed Go file as well as a data file: every change set selects its readers.
	for _, d := range t.dynReads {
		unbounded(d, "dynreads.tsv "+d.pkg+" "+d.site+" reads an unbounded path")
	}
	if mdOnly {
		for _, pr := range t.patterns {
			for _, p := range nonGo {
				if patternMatches(pr.pattern, p) {
					unboundedAll(pr.siteRow, "patterns.tsv "+pr.pkg+" "+pr.site+" reads "+pr.pattern+" ("+p+")")
					break
				}
			}
		}
	}
	if storeUsed {
		for _, d := range t.reachSel.delta {
			sel.closure(importPath(d), "reach store: "+d+" differs from the store tree (closure of Δ)")
		}
	}
	always := map[string]bool{}
	for _, k := range in.always {
		always[k] = true
	}
	why := map[string]string{}
	var affected []string
	for _, key := range in.keys {
		imp := importPath(key)
		closure, ok := binaries[imp]
		if !ok && !(in.goFilesFull && listed[imp]) {
			return full("integration package without a test binary: " + key), nil
		}
		if !ok {
			// a package with no test file: go test and go vet only build it
			closure = deps[imp]
		}
		// A binary that runs or loads other packages (edges.tsv) reads their source and runs their code: their closure
		// joins its own, and a package whose own tests a change selects selects the binary that runs it.
		cl := map[string]bool{}
		for p := range closure {
			cl[p] = true
		}
		runs := map[string]bool{}
		for grew := true; grew; {
			grew = false
			for _, e := range edges {
				owner := importPath(e.row.pkg)
				if !(e.row.test() && owner == imp) && !(!e.row.test() && cl[owner]) {
					continue
				}
				for _, p := range e.pkgs {
					if runs[p] {
						continue
					}
					runs[p], grew = true, true
					for d := range deps[p] {
						cl[d] = true
					}
					for d := range binaries[p] {
						cl[d] = true
					}
				}
			}
		}
		reason := ""
		if r, ok := sel.direct[imp]; ok {
			reason = r
		}
		for p := range runs {
			if r, ok := sel.direct[p]; ok && reason == "" {
				reason = "runs " + p + ": " + r
			}
		}
		if reason == "" {
			for _, p := range sortedKeys(cl) {
				if r, ok := sel.changed[p]; ok {
					reason = "links " + p + ": " + r
					break
				}
			}
		}
		if reason == "" && always[key] && (len(goPaths) > 0 || len(sel.changed)+len(sel.direct) > 0) {
			reason = "always.tsv"
		}
		if reason != "" {
			affected = append(affected, key)
			why[key] = reason
		}
	}
	sort.Strings(affected)
	if in.log != nil {
		for _, k := range affected {
			fmt.Fprintf(in.log, "plan: %s selected: %s\n", k, why[k])
		}
	}
	if len(goPaths) == 0 && len(affected) == 0 {
		return Verdict{Kind: "NONE"}, nil
	}
	return Verdict{Kind: "AFFECTED", Keys: affected}, nil
}

// markdownOnly reports whether every changed path is a Markdown file (.md) with no testdata segment that no package
// embeds (go:embed of a package, its tests or its external tests).
func markdownOnly(changed []string, packages map[string]goListEntry) bool {
	embedded := map[string]bool{}
	for dir, e := range packages {
		for _, list := range [][]string{e.EmbedFiles, e.TestEmbedFiles, e.XTestEmbedFiles} {
			for _, f := range list {
				embedded[path.Join(dir, f)] = true
			}
		}
	}
	for _, raw := range changed {
		p := path.Clean(raw)
		if p != raw || !strings.HasSuffix(p, ".md") || embedded[p] || slices.Contains(strings.Split(p, "/"), "testdata") {
			return false
		}
	}
	return len(changed) > 0
}

// boundedReads selects the reads.tsv readers of the changed Markdown files by the exact paths the scan found their
// code naming: a reader whose named path is the file or a directory above it. A reads.tsv row whose package names no
// path of that class in the scan (a read the scan does not see, such as one through another package's helper) still
// selects, as in every other plan.
func boundedReads(t *tables, scanned []Read, changed []string, sel *selection, importPath func(string) string) {
	for _, p := range changed {
		classes, _ := t.classesOf(p)
		for _, r := range t.reads {
			if !classes[r.class] {
				continue
			}
			named, hit, code := false, "", false
			for _, x := range scanned {
				if x.Kind != ReadPath || x.Package != r.pkg || !t.covers(x.Path, map[string]string{r.class: r.scope}) {
					continue
				}
				named = true
				if x.Path == p || strings.HasPrefix(p, x.Path+"/") {
					hit = x.Path
					code = code || !x.Test
				}
			}
			switch {
			case !named:
				sel.reader(importPath(r.pkg), r.scope == scopeTest, "reads.tsv "+r.pkg+" "+r.scope+" "+r.class+" names no exact path ("+p+")")
			case hit != "":
				sel.reader(importPath(r.pkg), !code, "reads.tsv "+r.pkg+" "+r.scope+" "+r.class+" names "+hit+" ("+p+")")
			}
		}
	}
}

// PlanVerdict prints the plan verdict of a change set: NONE, `AFFECTED <n>` and one key per line, or `FULL <reason>`.
// It returns the exit code: 0 with a verdict, 1 on a read, table or event error, 2 on a usage error.
func PlanVerdict(args []string, stdout, stderr io.Writer) int {
	return planVerdictFrom(ScanReads, args, stdout, stderr)
}

func planVerdictFrom(scan func(root string) ([]Read, error), args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("plan-verdict", flag.ContinueOnError)
	fs.SetOutput(stderr)
	event := fs.String("event", "", "GitHub event name: pull_request (or range, a push-range check for an informational job) judges the change set; any other event is FULL")
	changedP := fs.String("changed", "", "changed-file list (NUL- or newline-separated)")
	golistP := fs.String("golist", "", "go list -test -json output")
	keysP := fs.String("keys", "", "planned package keys, one per line, relative to the module root")
	root := fs.String("root", "", "repository root (the head tree: its Go sources are scanned for reads)")
	fs.String("base", "", "base sha of the change set (kept for the callers; the verdict reads no file at the base)")
	goFilesFull := fs.Bool("go-files-full", false, "a change set with any .go file is FULL (the go-quality legs then run no package subset)")
	mdBounded := fs.Bool("md-bounded", false, "a pull_request whose every changed path is a Markdown file (no testdata, no go:embed target) plans only the bounded readers of those files and the unbounded sites with Markdown evidence")
	storeP := fs.String("reach-store", "", "reach store file, or a directory holding "+reachStoreName+" (plan-reads --reach-store-out of a main push): the code-scope sites use its rows (selectReach); missing or unreadable: the closure of every site; not given: a code-scope site plans FULL")
	storeSHA := fs.String("reach-store-sha", "", "with --reach-store: the commit the store was computed for (S)")
	mergeBase := fs.String("merge-base", "", "with --reach-store: the merge base of the change set (B); the store is refused when go.mod, go.sum, go.work* or a compiled non-Go file differs between S and B")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	storeMode := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "reach-store" || f.Name == "reach-store-sha" || f.Name == "merge-base" {
			storeMode = true
		}
	})
	if *event == "" || *changedP == "" || *golistP == "" || *keysP == "" || *root == "" {
		fmt.Fprintln(stderr, "plan-verdict: --event, --changed, --golist, --keys and --root are required")
		return 2
	}
	if !knownEvents[*event] {
		fmt.Fprintf(stderr, "plan-verdict: unknown event %q\n", *event)
		return 1
	}
	changed, err := readChanged(*changedP)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	keyRaw, err := os.ReadFile(*keysP)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	var keys []string
	for _, k := range strings.Split(string(keyRaw), "\n") {
		if k = strings.TrimSpace(k); k != "" {
			keys = append(keys, k)
		}
	}
	golist, err := readGoList(*golistP)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	in := planInput{event: *event, changed: changed, golist: golist, keys: keys, root: *root, goFilesFull: *goFilesFull,
		always: alwaysList(), log: stderr, mdBounded: *mdBounded}
	// A root that does not exist (a synthetic go list) has no code to scan: no tables, so every non-Go path is FULL and
	// a .go plan is the import closure and always.tsv.
	if _, statErr := os.Stat(*root); judgedEvents[*event] && len(changed) > 0 && statErr == nil {
		// The read tables of the head tree and the guard over its code: the committed tables are planner inputs (a change
		// to them is FULL), so they are the merge base's whenever they matter. The scan tables are made from the head's
		// code by this (merge-base) planner when the guard runs.
		dir := filepath.Join(*root, filepath.FromSlash(plannerDirs[1]))
		tb, err := loadTables(dir)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		var store reachStoreInput
		if storeMode {
			store = openReachStore(*root, *storeP, *storeSHA, *mergeBase, buildDirs(*root, golist))
			fmt.Fprintf(stderr, "reach store %s: %s\n", short12(*storeSHA), store.status)
		}
		// The scan is the cost of the call (parsing every Go source): it runs only for a verdict that reaches the guard.
		var scanned []Read
		in.scanned = &scanned
		in.tables, in.guardFn = tb, func() ([]string, error) {
			reads, err := scan(*root)
			if err != nil {
				return nil, fmt.Errorf("scan the Go sources for reads: %w", err)
			}
			scanned = reads
			if err := tb.setGenerated(reads); err != nil {
				return nil, err
			}
			defects := checkReads(*root, tb, reads).defects
			if !storeMode {
				return append(defects, noStoreDefects(reads)...), nil
			}
			tb.setReachStore(store.store, store.unusable, store.delta, reads)
			return defects, nil
		}
		if in.symlinks, err = symlinkTargets(*root); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
	}
	v, err := plan(in)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	switch v.Kind {
	case "NONE":
		fmt.Fprintln(stdout, "NONE")
	case "AFFECTED":
		fmt.Fprintf(stdout, "AFFECTED %d\n", len(v.Keys))
		for _, k := range v.Keys {
			fmt.Fprintln(stdout, k)
		}
	default:
		// A path may hold a newline (git diff -z keeps it); the verdict is line-oriented, so the reason stays on one line.
		fmt.Fprintln(stdout, "FULL "+strings.NewReplacer("\n", `\n`, "\r", `\r`).Replace(v.Reason))
	}
	return 0
}

// reachStoreInput is a reach store opened for a head tree: the store, or why it is not used (a miss or a refusal), Δ,
// and the tail of the `reach store <sha12>:` line (exact, ancestor+Δ <n>, miss (<why>) or refused (<why>)).
type reachStoreInput struct {
	store    *reachStore
	unusable string
	delta    []string
	status   string
}

// compiledExts are the non-Go files the go command compiles or links into a package (go list CFiles, CXXFiles, MFiles,
// HFiles, FFiles, SFiles, SwigFiles, SwigCXXFiles, SysoFiles): a change hides calls from the scan of the Go sources.
var compiledExts = map[string]bool{".s": true, ".S": true, ".sx": true, ".c": true, ".h": true, ".hh": true, ".hpp": true,
	".hxx": true, ".cc": true, ".cpp": true, ".cxx": true, ".m": true, ".f": true, ".F": true, ".for": true, ".f90": true,
	".swig": true, ".swigcxx": true, ".syso": true}

// moduleOrCompiled reports whether p is a module file (go.mod, go.sum, go.work*) or a compiled non-Go file.
func moduleOrCompiled(p string) bool {
	base := path.Base(p)
	return goModFiles[base] || strings.HasPrefix(base, "go.work") || compiledExts[path.Ext(base)]
}

// openReachStore reads the store at storePath (a file, or a directory holding reachStoreName) computed for commit sha and
// checks it against the head tree root and the merge base: the store is refused when its header (schema, digest, sha)
// does not hold, or when a module or compiled file differs between S and B; Δ is the package directories the head builds
// (built: buildDirs of its go list) that own a .go file differing between S and HEAD. A .go file under testdata that no
// such package holds adds nothing; any other .go file outside them (a deleted package too) refuses the store.
func openReachStore(root, storePath, sha, mergeBase string, built map[string]bool) reachStoreInput {
	miss := func(why string) reachStoreInput {
		return reachStoreInput{unusable: "miss", status: "miss (" + why + ")"}
	}
	refuse := func(why string) reachStoreInput {
		return reachStoreInput{unusable: "refused", status: "refused (" + why + ")"}
	}
	if storePath == "" {
		return miss("no store given")
	}
	if sha == "" {
		return miss("no store commit given")
	}
	file := storePath
	if fi, err := os.Stat(storePath); err == nil && fi.IsDir() {
		file = filepath.Join(storePath, reachStoreName)
	}
	raw, err := os.ReadFile(file)
	if err != nil {
		return miss("no readable store")
	}
	st, why := parseReachStore(raw)
	if st == nil {
		return refuse(why)
	}
	if st.sha != sha {
		return refuse("the store was written for commit " + short12(st.sha) + ", not " + short12(sha))
	}
	if mergeBase == "" {
		return refuse("no merge base given")
	}
	if why := firstParentRefusal(root, sha, mergeBase); why != "" {
		return refuse(why)
	}
	sb, err := gitDiffNames(root, sha, mergeBase)
	if err != nil {
		return refuse("cannot diff the store tree and the merge base: " + err.Error())
	}
	for _, p := range sb {
		if moduleOrCompiled(p) {
			return refuse(p + " differs between the store tree and the merge base")
		}
	}
	sh, err := gitDiffNames(root, sha, "HEAD")
	if err != nil {
		return refuse("cannot diff the store tree and the head: " + err.Error())
	}
	delta := map[string]bool{}
	for _, p := range sh {
		if !strings.HasSuffix(p, ".go") {
			continue
		}
		d := path.Dir(p)
		if built[d] {
			delta[d] = true
			continue
		}
		if inTestdata(p) {
			continue // a source under testdata that no package of the head builds
		}
		// No package of the head builds it (a deleted package, the old side of a rename): who ran it is unknown.
		return refuse(p + " differs between the store tree and the head and is in no listed package")
	}
	in := reachStoreInput{store: st, delta: sortedKeys(delta), status: fmt.Sprintf("ancestor+Δ %d", len(delta))}
	if a, b := gitRevParse(root, sha), gitRevParse(root, mergeBase); a != "" && a == b {
		in.status = "exact"
	}
	return in
}

// gitDiffNames is every path that differs between two commits of the checkout at root (renames as a delete and an add).
func gitDiffNames(root, from, to string) ([]string, error) {
	out, err := exec.Command("git", "-C", root, "diff", "--no-renames", "--name-only", "-z", from, to, "--").Output()
	if err != nil {
		return nil, fmt.Errorf("git diff %s %s: %w", short12(from), short12(to), err)
	}
	var paths []string
	for _, p := range strings.Split(string(out), "\x00") {
		if p != "" {
			paths = append(paths, p)
		}
	}
	return paths, nil
}

// gitRevParse is the commit rev names in the checkout at root, "" when it names none.
// firstParentRefusal is why the store of commit sha cannot stand for merge base mb (CHAOS-15336), "" when it can: sha must
// be mb or a commit of mb's first-parent chain; a newer commit or a side-branch commit merged into main is another tree's
// reach. The walk is bounded: git rev-list --first-parent sha..mb lists only the first-parent commits that sha does not
// hold (an ancestor sha is checked first), and the last of them must have sha as its first parent.
func firstParentRefusal(root, sha, mb string) string {
	s, m := gitRevParse(root, sha), gitRevParse(root, mb)
	if s == "" || m == "" {
		return "cannot resolve the store commit " + short12(sha) + " or the merge base " + short12(mb)
	}
	if s == m {
		return ""
	}
	if err := exec.Command("git", "-C", root, "merge-base", "--is-ancestor", s, m).Run(); err != nil {
		return "the store commit " + short12(s) + " is not an ancestor of the merge base " + short12(m)
	}
	out, err := exec.Command("git", "-C", root, "rev-list", "--first-parent", s+".."+m).Output()
	if err != nil {
		return "cannot walk the first-parent chain from " + short12(m) + " to " + short12(s)
	}
	walked := strings.Fields(string(out))
	if len(walked) == 0 || gitRevParse(root, walked[len(walked)-1]+"^1") != s {
		return "the store commit " + short12(s) + " is not on the first-parent chain of the merge base " + short12(m)
	}
	return ""
}

func gitRevParse(root, rev string) string {
	out, err := exec.Command("git", "-C", root, "rev-parse", "--verify", "--quiet", rev+"^{commit}").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// storeCommit is the commit a store computed from the tree at root is for: HEAD, when no Go, module or compiled file of
// the tree differs from it (tracked or untracked).
func storeCommit(root string) (string, error) {
	sha := gitRevParse(root, "HEAD")
	if sha == "" {
		return "", fmt.Errorf("%s is not a git checkout with a HEAD commit", root)
	}
	out, err := exec.Command("git", "-C", root, "status", "--porcelain", "-z", "--untracked-files=all").Output()
	if err != nil {
		return "", fmt.Errorf("git status: %w", err)
	}
	for _, rec := range strings.Split(string(out), "\x00") {
		p := rec
		if len(rec) > 3 && rec[2] == ' ' {
			p = rec[3:]
		}
		if p != "" && (strings.HasSuffix(p, ".go") || moduleOrCompiled(p)) {
			return "", fmt.Errorf("%s differs from HEAD: the store would not be the tree of a commit", p)
		}
	}
	return sha, nil
}

// buildDirs is the repository directory of every package a go list output builds: each listed package, and each package
// of the module that a listed package or test binary links (a testdata package a test imports included).
func buildDirs(root string, golist []goListEntry) map[string]bool {
	out := map[string]bool{}
	module := ""
	for _, e := range golist {
		if module == "" && e.Module != nil {
			module = e.Module.Path
		}
		if strings.Contains(e.ImportPath, " ") || e.ForTest != "" || e.Dir == "" || strings.HasSuffix(e.ImportPath, ".test") {
			continue
		}
		if rel, err := filepath.Rel(root, e.Dir); err == nil {
			out[filepath.ToSlash(rel)] = true
		}
	}
	if module == "" {
		return out
	}
	for _, e := range golist {
		for _, dep := range e.Deps {
			dep = stripVariant(dep)
			if dep == module {
				out["."] = true
			} else if rel, ok := strings.CutPrefix(dep, module+"/"); ok {
				out[rel] = true
			}
		}
	}
	return out
}

func short12(sha string) string {
	if sha == "" {
		return "-"
	}
	if len(sha) > 12 {
		return sha[:12]
	}
	return sha
}

// symlinkTargets is the repository path every tracked symlink points at ("." for one that leaves the repository or
// cannot be read): a change there is a change to the link's path too.
func symlinkTargets(root string) ([]string, error) {
	var links []string
	if _, err := os.Stat(filepath.Join(root, ".git")); err == nil {
		out, err := exec.Command("git", "-C", root, "ls-files", "-s", "-z").Output()
		if err != nil {
			return nil, fmt.Errorf("git ls-files -s: %w", err)
		}
		for _, rec := range strings.Split(string(out), "\x00") {
			if meta, p, ok := strings.Cut(rec, "\t"); ok && strings.HasPrefix(meta, "120000 ") {
				links = append(links, p)
			}
		}
	} else {
		err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.Type()&fs.ModeSymlink != 0 {
				rel, err := filepath.Rel(root, p)
				if err != nil {
					return err
				}
				links = append(links, filepath.ToSlash(rel))
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	var out []string
	for _, l := range links {
		target, err := os.Readlink(filepath.Join(root, filepath.FromSlash(l)))
		r := "."
		if err == nil && !filepath.IsAbs(target) {
			r = path.Clean(path.Dir(l) + "/" + filepath.ToSlash(target))
			if r == ".." || strings.HasPrefix(r, "../") {
				r = "."
			}
		}
		out = append(out, r)
	}
	return out, nil
}

// isBookkeepingTable reports whether the changed path is a pure distribution table: raw is the path as the diff names
// it and must already be canonical, so a "../" path that cleans into the set stays a shared change.
func isBookkeepingTable(raw, p string) bool {
	if raw != p {
		return false
	}
	if bookkeepingFiles[p] {
		return true
	}
	for _, dir := range bookkeepingDirs {
		if name, ok := strings.CutPrefix(p, dir); ok && name != "" && !strings.Contains(name, "/") && strings.HasSuffix(name, ".tsv") {
			return true
		}
	}
	return false
}
