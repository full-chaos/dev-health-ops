package affected

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// The glob and refusal cases of the deleted ci/go_relevance.sh corpus, as classes.tsv globs answer them.
func TestClassGlobs(t *testing.T) {
	cases := []struct {
		glob, path string
		want       bool
	}{
		{"docs/*.md", "docs/sub/a.md", false},
		{"docs/*.md", "docs/a.md", true},
		{"scripts/**", "scripts/a/b/c.sh", true},
		{"**/testdata/**", "testdata/x", true},
		{"**/testdata/**", "pkg/sub/testdata/x.txt", true},
		{"docs/c.rgo", "docs/cargo", false},
		{"Makefile", "docs/Makefile", false},
		{"internal/a+b(c)/*", "internal/a+b(c)/x.txt", true},
		{"docs/*.md", "docs/r\u00e9sum\u00e9.md", true},
		{"docs/?.md", "docs/\u0663.md", true},
		{".codex-review*", ".codex-review-context.md", true},
		{"ci/check_go.sh", "ci/check_go.sh.bak", false},
	}
	for _, c := range cases {
		if got := globMatch(c.glob, c.path); got != c.want {
			t.Errorf("globMatch(%q, %q) = %v, want %v", c.glob, c.path, got, c.want)
		}
	}
	for _, bad := range []string{"", "/abs/**", "docs/", "docs/**x", "docs/["} {
		if err := checkGlob(bad); err == nil {
			t.Errorf("checkGlob(%q) accepted a malformed glob", bad)
		}
	}
}

// A walk's filter bounds what it covers; an unexpressed walk covers everything.
func TestWalkRowFilterCovers(t *testing.T) {
	cases := []struct {
		root, depth, filter, path string
		want                      bool
	}{
		{".", depthTree, "*", "README.md", true},
		{".", depthTree, "*.go", "README.md", false},
		{".", depthTree, "*.go", "internal/x/x.go", true},
		{".", depthTree, "*_test.go", "internal/x/x.go", false},
		{"docs", depthDir, "*.md", "docs/a.md", true},
		{"docs", depthDir, "*.md", "docs/sub/a.md", false},
		{"docs", depthTree, "*.go", "docs/a.md", false},
		{unexpressed, "-", "-", "README.md", true},
	}
	for _, c := range cases {
		w := walkRow{root: c.root, depth: c.depth, filter: c.filter}
		if got := w.covers(c.path); got != c.want {
			t.Errorf("walk %s %s %s covers(%q) = %v, want %v", c.root, c.depth, c.filter, c.path, got, c.want)
		}
	}
	for _, f := range []string{"*", "*.go", "*_test.go"} {
		if !validFilter(f) {
			t.Errorf("validFilter(%q) = false", f)
		}
	}
	for _, f := range []string{"", "-", ".go", "**.go", "*/x.go", "*.[ch]"} {
		if validFilter(f) {
			t.Errorf("validFilter(%q) = true", f)
		}
	}
}

// CHAOS-13101: reach.d holds one file per package, so two changes that add rows for different packages touch different
// files. The writer drops the file of a package with no rows and the legacy reach.tsv; the loader reads the union and
// refuses a row filed under another package or a reach.tsv left beside it.
func TestReachDirSplitsByPackage(t *testing.T) {
	dir := t.TempDir()
	rows := map[string]bool{"a/b\tx.go\tc": true, "a/b\tx.go\td": true, "e\ty.go\t*": true, ".\tz.go\t-": true}
	if err := os.MkdirAll(filepath.Join(dir, reachDir), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{reachLegacyFile, reachDir + "/gone.tsv"} {
		if err := os.WriteFile(filepath.Join(dir, f), []byte("x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := writeReach(dir, rows); err != nil {
		t.Fatal(err)
	}
	names, err := reachFiles(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(names, " "); got != "_root.tsv a__b.tsv e.tsv" {
		t.Fatalf("reach.d files %q", got)
	}
	if _, err := os.Stat(filepath.Join(dir, reachLegacyFile)); !os.IsNotExist(err) {
		t.Fatalf("the writer kept %s: %v", reachLegacyFile, err)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, reachDir, "a__b.tsv")); string(b) != reachHeader+"a/b\tx.go\tc\na/b\tx.go\td\n" {
		t.Fatalf("a__b.tsv:\n%s", b)
	}
	tb, err := loadTables(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(tb.reachRows) != len(rows) || tb.reachRows["e\ty.go\t*"] != "reach.d/e.tsv:2" {
		t.Fatalf("loaded rows %v", tb.reachRows)
	}
	if err := os.WriteFile(filepath.Join(dir, reachDir, "e.tsv"), []byte("a/b\tx.go\tc\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadTables(dir); err == nil || !strings.Contains(err.Error(), "belongs in reach.d/a__b.tsv") {
		t.Fatalf("a row filed under another package: %v", err)
	}
	if err := writeReach(dir, rows); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, reachLegacyFile), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadTables(dir); err == nil || !strings.Contains(err.Error(), "the reach table is reach.d/") {
		t.Fatalf("a legacy reach.tsv: %v", err)
	}
}

// CHAOS-15209: the scan tables (walks, dynreads, edges, patterns) are made from the code when the plan runs and are never
// committed. A file of any of them in the tables directory, even an empty one, is refused: a stale copy can never stand
// in for the code.
func TestLoadTablesRefusesACommittedScanTable(t *testing.T) {
	if _, err := loadTables(t.TempDir()); err != nil {
		t.Fatalf("a tables directory with no scan table: %v", err)
	}
	for _, file := range []string{"walks.tsv", "dynreads.tsv", "edges.tsv", "patterns.tsv"} {
		for name, body := range map[string]string{"rows": "a\ta_test.go\n", "empty": ""} {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, file), []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
			_, err := loadTables(dir)
			if err == nil || !strings.Contains(err.Error(), file+": the scan tables are made from the code when the plan runs and are never committed") {
				t.Errorf("loadTables over a committed %s (%s): %v, want the refusal", file, name, err)
			}
		}
	}
}

// setGenerated makes walks, dynreads, edges and patterns from the reads alone (a table set before is dropped), one row
// per distinct row in sorted order, and holds each row to the form a table row had.
func TestSetGeneratedBuildsTheScanTablesFromTheReads(t *testing.T) {
	reads := []Read{
		{Package: "w", File: "w/w_test.go", Test: true, Kind: ReadWalk, Root: unexpressed, Depth: "-"},
		{Package: "w", File: "w/w_test.go", Test: true, Kind: ReadWalk, Root: "docs", Depth: depthTree, Filter: "*.md"},
		{Package: "w", File: "w/w_test.go", Line: 9, Test: true, Kind: ReadWalk, Root: "docs", Depth: depthTree, Filter: "*.md"},
		{Package: "d", File: "d/d.go", Kind: ReadDyn},
		{Package: "e", File: "e/e_test.go", Test: true, Kind: ReadEdge, Target: "cmd/tool"},
		{Package: "e", File: "e/e_test.go", Test: true, Kind: ReadEdge}, // no target: no row
		{Package: "p", File: "p/p_test.go", Test: true, Kind: ReadPattern, Path: "**/*.md"},
		{Package: "p", File: "p/p_test.go", Test: true, Kind: ReadPath, Path: "docs/a.md"}, // a reads.tsv read: no scan row
	}
	tb := &tables{walks: []walkRow{{siteRow: siteRow{pkg: "stale", site: "stale.go", line: 1}, root: ".", depth: depthTree, filter: "*"}},
		dynReads: []siteRow{{pkg: "stale", site: "stale.go", line: 1}}}
	if err := tb.setGenerated(reads); err != nil {
		t.Fatal(err)
	}
	wantWalks := []walkRow{
		{siteRow: siteRow{pkg: "w", site: "w_test.go", line: 1}, root: "docs", depth: depthTree, filter: "*.md"},
		{siteRow: siteRow{pkg: "w", site: "w_test.go", line: 2}, root: unexpressed, depth: "-", filter: "-"},
	}
	if !reflect.DeepEqual(tb.walks, wantWalks) {
		t.Errorf("walks %+v, want %+v", tb.walks, wantWalks)
	}
	if want := []siteRow{{pkg: "d", site: "d.go", line: 1}}; !reflect.DeepEqual(tb.dynReads, want) {
		t.Errorf("dynreads %+v, want %+v", tb.dynReads, want)
	}
	if want := []edgeRow{{siteRow: siteRow{pkg: "e", site: "e_test.go", line: 1}, target: "cmd/tool"}}; !reflect.DeepEqual(tb.edges, want) {
		t.Errorf("edges %+v, want %+v", tb.edges, want)
	}
	if want := []patternRow{{siteRow: siteRow{pkg: "p", site: "p_test.go", line: 1}, pattern: "**/*.md"}}; !reflect.DeepEqual(tb.patterns, want) {
		t.Errorf("patterns %+v, want %+v", tb.patterns, want)
	}

	for _, c := range []struct {
		name string
		read Read
		want string
	}{
		{"walk_with_a_bad_depth", Read{Package: "w", File: "w/w_test.go", Kind: ReadWalk, Root: "docs", Depth: "deep"}, `walks.tsv:1: depth "deep" is neither`},
		{"walk_of_an_unclean_root", Read{Package: "w", File: "w/w_test.go", Kind: ReadWalk, Root: "../docs", Depth: depthTree}, `walks.tsv:1: root "../docs" is not`},
		{"walk_with_a_bad_filter", Read{Package: "w", File: "w/w_test.go", Kind: ReadWalk, Root: "docs", Depth: depthTree, Filter: "*/x.go"}, `walks.tsv:1: filter "*/x.go" is neither`},
		{"edge_with_a_bad_target", Read{Package: "e", File: "e/e_test.go", Kind: ReadEdge, Target: "cmd/*"}, `edges.tsv:1: target "cmd/*" is not`},
		{"site_that_is_no_go_file", Read{Package: "d", File: "d/d.txt", Kind: ReadDyn}, `dynreads.tsv:1: site "d.txt" is not a Go file base name`},
		{"unclean_package", Read{Package: "../d", File: "d/d.go", Kind: ReadDyn}, `dynreads.tsv:1: package "../d" is not a clean repository path`},
		{"padded_pattern", Read{Package: "p", File: "p/p_test.go", Kind: ReadPattern, Path: " *.md"}, "patterns.tsv:1: empty or padded field"},
		{"pattern_with_a_tab", Read{Package: "p", File: "p/p_test.go", Kind: ReadPattern, Path: "a\tb.md"}, "patterns.tsv:1: want 3 tab-separated fields, got 4"},
		{"walk_root_with_a_newline", Read{Package: "w", File: "w/w_test.go", Kind: ReadWalk, Root: "docs/a\nb", Depth: depthTree, Filter: "*"}, "walks.tsv:1: a field holds a line break"},
	} {
		if err := (&tables{}).setGenerated([]Read{c.read}); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want an error holding %q", c.name, err, c.want)
		}
	}
}

// The table loader read each row as one bufio.Scanner line: it refused a line over the scanner's 64 KiB limit and
// skipped a line that began with "#" as a comment, so either row failed the drift check. setGenerated refuses both.
func TestSetGeneratedKeepsTheLoaderLineRefusals(t *testing.T) {
	// "p<TAB>p_test.go<TAB>" is 12 bytes: a pattern of 65523 bytes makes a row of 65535 bytes, which a line of a table held.
	if err := (&tables{}).setGenerated([]Read{{Package: "p", File: "p/p_test.go", Kind: ReadPattern, Path: strings.Repeat("a", 65523)}}); err != nil {
		t.Errorf("a row of 65535 bytes: %.300s", err.Error())
	}
	for _, c := range []struct {
		name string
		read Read
		want string
	}{
		{"row_of_65536_bytes", Read{Package: "p", File: "p/p_test.go", Kind: ReadPattern, Path: strings.Repeat("a", 65524)}, "patterns.tsv:1: the row is over the 65535-byte line limit of a table"},
		{"row_that_begins_with_a_comment_mark", Read{Package: "#examples", File: "#examples/read_test.go", Kind: ReadDyn}, "dynreads.tsv:1: the row begins with #, the comment mark of a table"},
		{"field_that_ends_in_a_carriage_return", Read{Package: "p", File: "p/p_test.go", Kind: ReadPattern, Path: "a.md\r"}, "patterns.tsv:1: empty or padded field"},
	} {
		err := (&tables{}).setGenerated([]Read{c.read})
		if err == nil {
			t.Errorf("%s: accepted, want an error holding %q", c.name, c.want)
		} else if !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %.300s, want an error holding %q", c.name, err.Error(), c.want)
		}
	}
	// The loader kept a carriage return inside a line: bufio.ScanLines drops only one at the line's end.
	tb := &tables{}
	walk := Read{Package: "x", File: "x/x_walk_test.go", Kind: ReadWalk, Root: "docs/a\rb", Depth: depthDir, Filter: "*"}
	if err := tb.setGenerated([]Read{walk}); err != nil {
		t.Errorf("a walk root with a carriage return inside: %v", err)
	} else if len(tb.walks) != 1 || tb.walks[0].root != "docs/a\rb" {
		t.Errorf("walks %+v, want one row of root %q", tb.walks, "docs/a\rb")
	}
}
