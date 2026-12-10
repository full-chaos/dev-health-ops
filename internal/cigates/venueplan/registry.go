package venueplan

import (
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// LocalOnlyMarker, on the line directly above a venue test, keeps that test out of the hosted venue-oracles verb (it
// needs something hosted CI does not hold); the registry gives such a test the mode "local".
const LocalOnlyMarker = "//venueoracle:local-only"

// harnessImport is the import line that makes a package's tests candidates of the discovery by structure.
const harnessImport = `"github.com/full-chaos/dev-health-ops/internal/testsupport/venueoracle"`

// RegistryRow is one row of ci/venue_oracle_registry.d/: "<package dir>\t<test>\t<run|local>".
type RegistryRow struct{ Pkg, Test, Mode string }

// line is the row as the shell helper printed it: its three fields joined by one space, as they stand in the file.
func (r RegistryRow) line() string { return r.Pkg + " " + r.Test + " " + r.Mode }

// shellBlank is a separator of bash read (default IFS) and of awk's default field splitting.
func shellBlank(c byte) bool { return c == ' ' || c == '\t' || c == '\n' }

func blankRune(r rune) bool { return r < 128 && shellBlank(byte(r)) }

// awkFields splits s as awk's default FS does: on runs of blanks, leading and trailing blanks ignored.
func awkFields(s string) []string { return strings.FieldsFunc(s, blankRune) }

// readWords splits s as `read -r a b c` with the default IFS: two words, and the rest of the line (its blanks around
// it trimmed) as the third.
func readWords(s string) (string, string, string) {
	var words [2]string
	i := 0
	for w := 0; w < 2; w++ {
		for i < len(s) && shellBlank(s[i]) {
			i++
		}
		j := i
		for j < len(s) && !shellBlank(s[j]) {
			j++
		}
		words[w], i = s[i:j], j
	}
	return words[0], words[1], strings.TrimFunc(s[i:], blankRune)
}

// Trigger is one row of ci/venue_oracle_triggers.d/: a path outside the package of a venue test that also selects it.
type Trigger struct{ Pkg, Test, Path string }

// dirEntries lists a directory as the shell glob "DIR/* DIR/.[!.]*" did under LC_ALL=C: plain names in byte order,
// then dot names (not "." or "..", nor a name starting "..").
func dirEntries(dir string) []string {
	entries, _ := os.ReadDir(dir)
	var plain, hidden []string
	for _, e := range entries {
		switch n := e.Name(); {
		case !strings.HasPrefix(n, "."):
			plain = append(plain, n)
		case len(n) > 1 && n[1] != '.':
			hidden = append(hidden, n)
		}
	}
	return append(plain, hidden...)
}

func isDir(path string) bool {
	st, err := os.Stat(path)
	return err == nil && st.IsDir()
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// readAll is a file's text; a file that cannot be read is empty, as awk and cat read it.
func readAll(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return string(b)
}

func pkgFile(pkg string) string { return strings.ReplaceAll(pkg, "/", "__") + ".tsv" }

// tableFile reads one row file of a per-package table: rows are tab-separated, a blank or # line is skipped, and the
// line numbers are the file's own.
type tableLine struct {
	nr     int
	text   string
	fields []string
}

func tableLines(path string) []tableLine {
	var out []tableLine
	for i, line := range records(readAll(path)) {
		if blankOrComment(line) {
			continue
		}
		out = append(out, tableLine{nr: i + 1, text: line, fields: strings.Split(line, "\t")})
	}
	return out
}

// readRegistry reads ci/venue_oracle_registry.d/<package with / as __>.tsv, one file per package. It refuses the retired
// single file, a missing directory, a stray entry, an empty file, a malformed row, a row in the wrong package's file and
// rows out of order within a file (each named on stderr); it still returns the rows it could read.
func readRegistry(root string, stderr io.Writer) ([]RegistryRow, bool) {
	dir := root + "/ci/venue_oracle_registry.d"
	legacy := root + "/ci/venue_oracle_registry.tsv"
	if exists(legacy) {
		fmt.Fprintf(stderr, "venue-oracles registry: %s must not exist any more (CHAOS-6724): put the row in %s/<package with / as __>.tsv\n", legacy, dir)
		return nil, false
	}
	if !isDir(dir) {
		fmt.Fprintf(stderr, "venue-oracles registry: %s does not exist\n", dir)
		return nil, false
	}
	ok := true
	var rows []RegistryRow
	for _, base := range dirEntries(dir) {
		if !exists(dir+"/"+base) || base == "README.md" {
			continue
		}
		if !strings.HasSuffix(base, ".tsv") {
			fmt.Fprintf(stderr, "venue-oracles registry: stray entry %s in %s (only <package with / as __>.tsv and README.md are read)\n", base, dir)
			ok = false
			continue
		}
		n, last := 0, ""
		for _, l := range tableLines(dir + "/" + base) {
			f := l.fields
			if len(f) != 3 || f[0] == "" || f[1] == "" || (f[2] != "run" && f[2] != "local") {
				fmt.Fprintf(stderr, "venue-oracles registry: %s line %d is not <package>\\t<test>\\t<run|local>: %s\n", base, l.nr, l.text)
				ok = false
				continue
			}
			if pkgFile(f[0]) != base {
				fmt.Fprintf(stderr, "venue-oracles registry: %s line %d: package %s belongs in %s, not this file\n", base, l.nr, f[0], pkgFile(f[0]))
				ok = false
				continue
			}
			if n > 0 && awkCompare(f[1], last) <= 0 {
				fmt.Fprintf(stderr, "venue-oracles registry: %s line %d: %s is not after %s (rows must be sorted and unique within a file)\n", base, l.nr, f[1], last)
				ok = false
			}
			rows = append(rows, RegistryRow{Pkg: f[0], Test: f[1], Mode: f[2]})
			last = f[1]
			n++
		}
		if n == 0 {
			fmt.Fprintf(stderr, "venue-oracles registry: %s holds no rows\n", base)
			ok = false
		}
	}
	return rows, ok
}

var dotSegment = regexp.MustCompile(`(^|/)\.\.?(/|$)`)

// readTriggers reads ci/venue_oracle_triggers.d/ (optional): "<package dir>\t<test>\t<repo path>", a clean relative
// path. It refuses what readRegistry refuses, and rows not sorted by test, then path.
func readTriggers(root string, stderr io.Writer) ([]Trigger, bool) {
	dir := root + "/ci/venue_oracle_triggers.d"
	if !isDir(dir) {
		return nil, true
	}
	ok := true
	var rows []Trigger
	for _, base := range dirEntries(dir) {
		if !exists(dir+"/"+base) || base == "README.md" {
			continue
		}
		if !strings.HasSuffix(base, ".tsv") {
			fmt.Fprintf(stderr, "venue-oracles triggers: stray entry %s in %s (only <package with / as __>.tsv and README.md are read)\n", base, dir)
			ok = false
			continue
		}
		n, last := 0, ""
		for _, l := range tableLines(dir + "/" + base) {
			f := l.fields
			if len(f) != 3 || f[0] == "" || f[1] == "" || f[2] == "" || strings.ContainsAny(f[2], " \t\n\r\f\v") ||
				strings.HasPrefix(f[2], "/") || strings.HasSuffix(f[2], "/") || dotSegment.MatchString(f[2]) {
				fmt.Fprintf(stderr, "venue-oracles triggers: %s line %d is not <package>\\t<test>\\t<repo path, no leading or trailing slash>: %s\n", base, l.nr, l.text)
				ok = false
				continue
			}
			if pkgFile(f[0]) != base {
				fmt.Fprintf(stderr, "venue-oracles triggers: %s line %d: package %s belongs in %s, not this file\n", base, l.nr, f[0], pkgFile(f[0]))
				ok = false
				continue
			}
			key := f[1] + "\t" + f[2]
			if n > 0 && key <= last {
				fmt.Fprintf(stderr, "venue-oracles triggers: %s line %d is not after the row before it (rows must be sorted by test, then path, and unique within a file)\n", base, l.nr)
				ok = false
			}
			rows = append(rows, Trigger{Pkg: f[0], Test: f[1], Path: f[2]})
			last = key
			n++
		}
		if n == 0 {
			fmt.Fprintf(stderr, "venue-oracles triggers: %s holds no rows\n", base)
			ok = false
		}
	}
	return rows, ok
}

// WriteRegistryRows prints every registry row as "<package dir> <test> <mode>" in the order of the files and their
// lines, as the shell helper did (its callers sort). It returns 1 when a registry file is refused (the rows it could read
// are still printed).
func WriteRegistryRows(root string, stdout, stderr io.Writer) int {
	rows, ok := readRegistry(filepath.Clean(root), stderr)
	var b strings.Builder
	for _, r := range rows {
		fmt.Fprintf(&b, "%s\n", r.line())
	}
	if _, err := io.WriteString(stdout, b.String()); err != nil || !ok {
		return 1
	}
	return 0
}

// WriteTriggerRows prints every trigger row, tab-separated, in file order. It returns 1 when a trigger file is refused.
func WriteTriggerRows(root string, stdout, stderr io.Writer) int {
	rows, ok := readTriggers(filepath.Clean(root), stderr)
	var b strings.Builder
	for _, r := range rows {
		fmt.Fprintf(&b, "%s\t%s\t%s\n", r.Pkg, r.Test, r.Path)
	}
	if _, err := io.WriteString(stdout, b.String()); err != nil || !ok {
		return 1
	}
	return 0
}

// goFiles is every regular file under root whose name ends ".go", in walk order: what `grep -r --include` reads (it
// does not follow a symbolic link it meets).
func goFiles(root string) []string {
	var out []string
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() && strings.HasSuffix(d.Name(), ".go") {
			out = append(out, path)
		}
		return nil
	})
	return out
}

// testFilesOf is the shell glob "DIR/*_test.go": the test files of one package directory, in byte order.
func testFilesOf(dir string) []string {
	var out []string
	for _, n := range dirEntries(dir) {
		if !strings.HasPrefix(n, ".") && strings.HasSuffix(n, "_test.go") {
			out = append(out, dir+"/"+n)
		}
	}
	return out
}

func relTo(root, path string) string { return strings.TrimPrefix(path, root+"/") }

func sortedUnique(in []string) []string {
	sort.Strings(in)
	var out []string
	for i, s := range in {
		if i == 0 || s != in[i-1] {
			out = append(out, s)
		}
	}
	return out
}

var venueOracleName = regexp.MustCompile(`(?m)^func Test[A-Za-z0-9_]*VenueOracle`)

// expectedRows is "<package dir> <test> <run|local>" for every venue test found by structure (discover, in every
// package with a test file importing the harness) or by name (a top-level Test*VenueOracle*, in any package), sorted
// and unique.
func expectedRows(root string, files []string) []string {
	var lines, harnessDirs, named []string
	for _, f := range files {
		if !strings.HasSuffix(filepath.Base(f), "_test.go") {
			continue
		}
		text := readAll(f)
		if strings.Contains(text, harnessImport) {
			harnessDirs = append(harnessDirs, filepath.Dir(f))
		}
		if venueOracleName.MatchString(text) {
			named = append(named, f)
		}
	}
	for _, dir := range sortedUnique(harnessDirs) {
		for _, t := range discover(testFilesOf(dir)) {
			lines = append(lines, relTo(root, dir)+" "+t.name+" "+t.mode)
		}
	}
	for _, t := range testsByName(sortedUnique(named)) {
		lines = append(lines, relTo(root, filepath.Dir(t.file))+" "+t.name+" "+t.mode)
	}
	return sortedUnique(lines)
}

type foundTest struct{ name, file, mode string }

func modeOf(prev string) string {
	if strings.HasPrefix(prev, LocalOnlyMarker) {
		return "local"
	}
	return "run"
}

var namedTestLine = regexp.MustCompile(`^func Test[A-Za-z0-9_]*VenueOracle[A-Za-z0-9_]*[(\[]`)

// testsByName finds venue tests by NAME: every top-level test whose name holds "VenueOracle", whatever it imports or
// calls, so a venue test in a package that never imports the harness still has to be registered.
func testsByName(files []string) []foundTest {
	var out []foundTest
	for _, f := range files {
		prev := ""
		for _, line := range records(readAll(f)) {
			if namedTestLine.MatchString(line) {
				out = append(out, foundTest{name: identPrefix(strings.TrimPrefix(line, "func ")), file: f, mode: modeOf(prev)})
			}
			prev = line
		}
	}
	return out
}

func isIdentByte(c byte) bool {
	return c == '_' || (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')
}

// identPrefix is the run of identifier characters at the start of s.
func identPrefix(s string) string {
	i := 0
	for i < len(s) && isIdentByte(s[i]) {
		i++
	}
	return s[:i]
}

var (
	declLine      = regexp.MustCompile(`^(func|var|const|type|import)([ (]|$)`)
	goString      = regexp.MustCompilePOSIX(`"([^"\\]|\\.)*"`)
	testDeclLine  = regexp.MustCompile(`^func Test[A-Za-z0-9_]*[(\[]`)
	blockDeclLine = regexp.MustCompile(`^(var|const|type) \(`)
	blockNameLine = regexp.MustCompile(`^\t[A-Za-z_][A-Za-z0-9_]*`)
	harnessCall   = regexp.MustCompile(`venueoracle\.(Start|Diff|WriteProof|WriteGoOnlyProof)\(`)
)

// stripCode blanks string literals and cuts a // comment, as the discovery reads a line.
func stripCode(line string) string {
	line = goString.ReplaceAllString(line, `""`)
	if i := strings.Index(line, "//"); i >= 0 {
		line = line[:i]
	}
	return line
}

// discover finds venue tests by STRUCTURE in one package's test files: every top-level Test function (TestMain aside)
// whose code reaches a harness entry point (venueoracle.Start, Diff, WriteProof or WriteGoOnlyProof) in its own body or
// through a function, var, const or type of the same files that reaches one, followed to a fixed point. A pure helper
// such as venueoracle.RedactJSON does not make a unit test an oracle. A test with the local-only marker on the line
// directly above it is "local".
func discover(files []string) []foundTest {
	type decl struct {
		names, body, test, file string
		local                   bool
	}
	var decls []*decl
	var cur *decl
	var text, prev string
	skipping, block := false, false
	flush := func() {
		if cur != nil {
			cur.body = text
			cur, text = nil, ""
		}
	}
	for _, f := range files {
		flush()
		prev = ""
		for _, l := range records(readAll(f)) {
			if declLine.MatchString(l) {
				flush()
				if strings.HasPrefix(l, "import") {
					skipping = true
					prev = l
					continue
				}
				skipping = false
				cur = &decl{}
				decls = append(decls, cur)
				line := stripCode(l)
				text, block = line, false
				switch {
				case strings.HasPrefix(line, "func ("):
				case strings.HasPrefix(line, "func "):
					cur.names = identPrefix(strings.TrimPrefix(line, "func "))
					if testDeclLine.MatchString(line) && cur.names != "TestMain" {
						cur.test, cur.file, cur.local = cur.names, f, strings.HasPrefix(prev, LocalOnlyMarker)
					}
				case blockDeclLine.MatchString(line):
					block = true
				default:
					n := line
					for _, kw := range []string{"var ", "const ", "type "} {
						if strings.HasPrefix(n, kw) {
							n = n[len(kw):]
							break
						}
					}
					cur.names = identPrefix(n)
				}
				prev = l
				continue
			}
			if !skipping && cur != nil {
				text += "\n" + stripCode(l)
				if strings.HasPrefix(l, ")") {
					block = false
				}
				if block && blockNameLine.MatchString(l) {
					cur.names += " " + identPrefix(l[1:])
				}
			}
			prev = l
		}
	}
	flush()
	uses := map[*decl]bool{}
	for _, d := range decls {
		if harnessCall.MatchString(d.body) {
			uses[d] = true
		}
	}
	for changed := true; changed; {
		changed = false
		used := map[string]bool{}
		for d := range uses {
			for _, n := range strings.Split(d.names, " ") {
				if n != "" {
					used[n] = true
				}
			}
		}
		for _, d := range decls {
			if uses[d] {
				continue
			}
			for _, tok := range bodyTokens(" " + d.body) {
				if used[tok] && tok != d.names {
					uses[d], changed = true, true
					break
				}
			}
		}
	}
	var out []foundTest
	for _, d := range decls {
		if d.test == "" || !uses[d] {
			continue
		}
		mode := "run"
		if d.local {
			mode = "local"
		}
		out = append(out, foundTest{name: d.test, file: d.file, mode: mode})
	}
	return out
}

// bodyTokens is every identifier of b that follows a character other than ".", a letter, a digit or "_": a name the
// code uses, not a field or method of another value.
func bodyTokens(b string) []string {
	var out []string
	for i := 0; i+1 < len(b); {
		if b[i] == '.' || isIdentByte(b[i]) || !(b[i+1] == '_' || (b[i+1] >= 'A' && b[i+1] <= 'Z') || (b[i+1] >= 'a' && b[i+1] <= 'z')) {
			i++
			continue
		}
		j := i + 1
		for j < len(b) && isIdentByte(b[j]) {
			j++
		}
		out = append(out, b[i+1:j])
		i = j
	}
	return out
}

var (
	importLine    = regexp.MustCompile(`^import[ \t]`)
	importSpec    = regexp.MustCompile(`^[ \t]+([A-Za-z0-9_.]+[ \t]+)?"[^"]*"[ \t]*$`)
	importAlias   = regexp.MustCompilePOSIX(`[A-Za-z0-9_]+[ \t]+"`)
	receiver      = regexp.MustCompile(`^\([^)]*\)[ \t]*`)
	oneLineFunc   = regexp.MustCompile(`\{.*\}[ \t]*$`)
	closingBrace  = regexp.MustCompile(`^\}[ \t]*$`)
	lineComment   = regexp.MustCompile(`//[^\n]*`)
	nonIdentBytes = regexp.MustCompile(`[^A-Za-z0-9_]`)
)

// proofReach is "<package dir> <Test>" for every top-level Test function of files that can reach a proof writer:
// venueoracle.Diff (it writes the "executed" proof), WriteProof or WriteGoOnlyProof, called in its own body or in a
// function it names (resolved in the same directory first, then by name in any scanned directory), to a fixed point.
// Comments are ignored; each file's import alias of the harness is honoured. Static and conservative: it proves a test
// CAN write a proof, not that a run does.
func proofReach(root string, files []string) map[string]bool {
	type fn struct{ dir, name string }
	names := map[fn]bool{}
	direct := map[fn]bool{}
	toks := map[fn]string{}
	byName := map[string][]fn{}
	for _, f := range files {
		dir := f[:strings.LastIndex(f, "/")]
		alias := "venueoracle"
		var cur *fn
		var body string
		finish := false
		for _, l := range records(readAll(f)) {
			if (importLine.MatchString(l) || importSpec.MatchString(l)) && strings.Contains(l, "/internal/testsupport/venueoracle\"") {
				if m := importAlias.FindString(l); m != "" {
					if a := strings.TrimRight(strings.TrimSuffix(m, `"`), " \t"); a != "import" {
						alias = a
					}
				}
			}
			if cur == nil && strings.HasPrefix(l, "func ") {
				n := strings.TrimLeft(strings.TrimPrefix(l, "func"), " \t")
				if strings.HasPrefix(n, "(") {
					n = receiver.ReplaceAllString(n, "")
				}
				n = identPrefix(n)
				if n == "" {
					continue
				}
				cur = &fn{dir, n}
				names[*cur] = true
				byName[n] = append(byName[n], *cur)
				body = l
				finish = oneLineFunc.MatchString(l)
			} else if cur != nil {
				body += "\n" + l
			}
			if cur == nil {
				continue
			}
			if !finish && closingBrace.MatchString(l) {
				finish = true
			}
			if finish {
				text := lineComment.ReplaceAllString(body, "")
				call := regexp.MustCompile(`(^|[^A-Za-z0-9_.])` + alias + `[ \t\n]*\.[ \t\n]*(Diff|WriteProof|WriteGoOnlyProof)[ \t\n]*\(`)
				if call.MatchString(text) {
					direct[*cur] = true
				}
				toks[*cur] = " " + nonIdentBytes.ReplaceAllString(text, " ") + " "
				cur, body, finish = nil, "", false
			}
		}
	}
	reach := map[fn]bool{}
	for f := range names {
		reach[f] = direct[f]
	}
	for changed := true; changed; {
		changed = false
		for f := range names {
			if reach[f] {
				continue
			}
			for _, t := range strings.Fields(toks[f]) {
				if t == f.name {
					continue
				}
				if local := (fn{f.dir, t}); names[local] {
					if reach[local] {
						reach[f] = true
					}
				} else {
					for _, c := range byName[t] {
						if reach[c] {
							reach[f] = true
							break
						}
					}
				}
				if reach[f] {
					break
				}
			}
			if reach[f] {
				changed = true
			}
		}
	}
	out := map[string]bool{}
	for f, ok := range reach {
		if ok && strings.HasPrefix(f.name, "Test") {
			out[relTo(root, f.dir)+" "+f.name] = true
		}
	}
	return out
}

// proofFiles is every .go entry of the registry's run packages plus every .go file that imports the harness (a helper
// package too), sorted and unique.
func proofFiles(root string, runPkgs, files []string) []string {
	var out []string
	for _, pkg := range sortedUnique(runPkgs) {
		dir := root + "/" + pkg
		if !isDir(dir) {
			continue
		}
		entries, _ := os.ReadDir(dir)
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), ".go") {
				out = append(out, dir+"/"+e.Name())
			}
		}
	}
	for _, f := range files {
		if strings.Contains(readAll(f), harnessImport) {
			out = append(out, f)
		}
	}
	return sortedUnique(out)
}

// declaredCount counts the lines of the package's test files (read as one stream) that declare the top-level function
// name; ok is false when name is not a valid pattern (the shell's grep failed and printed no count).
func declaredCount(dir, name string) (int, bool) {
	re, err := regexp.CompilePOSIX("^func " + name + `[(\\[]`)
	if err != nil {
		return 0, false
	}
	var text strings.Builder
	for _, f := range testFilesOf(dir) {
		text.WriteString(readAll(f))
	}
	n := 0
	for _, l := range records(text.String()) {
		if re.MatchString(l) {
			n++
		}
	}
	return n, true
}

// CheckRegistry is the static venue-oracles registry check (CHAOS-6584, Trap #392): every venue test is in
// ci/venue_oracle_registry.d/, every registry row names a real test, the run/local mode matches the local-only
// marker, every run row can write a proof (CHAOS-6806), and every trigger row names a run row and a path outside its
// package that exists (CHAOS-9172). The registry may name MORE than discovery finds, never fewer. It returns 1 when any
// check fails, each failure named on stderr. The semantic checks read a row's words as the shell did (bash read and awk
// fields of the printed row); the trigger membership compares the printed row itself.
func CheckRegistry(root string, stdout, stderr io.Writer) int {
	root = filepath.Clean(root)
	rows, ok := readRegistry(root, stderr)
	if !ok {
		return 1
	}
	if len(rows) == 0 {
		fmt.Fprintf(stderr, "venue-oracles registry: %s/ci/venue_oracle_registry.d holds no rows -- an empty registry must not read as covered\n", root)
		return 1
	}
	failed := false
	var keys []string
	lines := map[string]bool{}
	for _, r := range rows {
		f := awkFields(r.line())
		keys = append(keys, field(f, 0)+"\t"+field(f, 1))
		lines[r.line()] = true
	}
	sort.Strings(keys)
	var dups []string
	for i := 1; i < len(keys); i++ {
		if keys[i] == keys[i-1] && (len(dups) == 0 || dups[len(dups)-1] != keys[i]) {
			dups = append(dups, keys[i])
		}
	}
	if len(dups) > 0 {
		fmt.Fprintf(stderr, "venue-oracles registry: duplicate (package, test) row(s):\n%s\n", strings.Join(dups, "\n"))
		failed = true
	}
	for _, r := range rows {
		pkg, test, _ := readWords(r.line())
		if !isDir(root + "/" + pkg) {
			fmt.Fprintf(stderr, "venue-oracles registry: %s %s -- package dir %s does not exist\n", pkg, test, pkg)
			failed = true
			continue
		}
		if n, ok := declaredCount(root+"/"+pkg, test); ok && n != 1 {
			fmt.Fprintf(stderr, "venue-oracles registry: %s %s -- expected exactly one top-level declaration in the package, found %d\n", pkg, test, n)
			failed = true
		}
	}
	files := goFiles(root)
	for _, e := range expectedRows(root, files) {
		pkg, test, mode := readWords(e)
		if pkg == "" {
			continue
		}
		var modes []string
		for _, r := range rows {
			if f := awkFields(r.line()); awkCompare(field(f, 0), pkg) == 0 && awkCompare(field(f, 1), test) == 0 {
				modes = append(modes, field(f, 2))
			}
		}
		switch got := strings.Join(modes, "\n"); {
		case got == "":
			fmt.Fprintf(stderr, "venue-oracles registry: %s %s (%s) exists but is NOT in ci/venue_oracle_registry.d/ -- add the row to ci/venue_oracle_registry.d/%s, or it is never run\n", pkg, test, mode, pkgFile(pkg))
			failed = true
		case got != mode:
			fmt.Fprintf(stderr, "venue-oracles registry: %s %s is registered as %s but the source says %s (local-only marker)\n", pkg, test, got, mode)
			failed = true
		}
	}
	var runPkgs []string
	for _, r := range rows {
		if f := awkFields(r.line()); field(f, 2) == "run" {
			runPkgs = append(runPkgs, field(f, 0))
		}
	}
	scanned := proofFiles(root, runPkgs, files)
	proven := proofReach(root, scanned)
	provenCount := len(proven)
	if len(scanned) == 0 {
		provenCount = 1 // the shell counted the one empty line of an empty scan
	}
	for _, r := range rows {
		pkg, test, mode := readWords(r.line())
		if mode != "run" || !isDir(root+"/"+pkg) || proven[pkg+" "+test] {
			continue
		}
		fmt.Fprintf(stderr, "venue-oracles registry: %s %s is a run row but neither it nor a helper it calls reaches venueoracle.Diff, WriteProof or WriteGoOnlyProof, so it leaves no proof file and the hosted venue-oracles verb fails on main -- call venueoracle.WriteProof(t) after a both-planes comparison, or venueoracle.WriteGoOnlyProof(t, \"<what it measures>\") for a Go-only check (proof scan read %d file(s) and found %d reaching test(s); a count far below the registry means the scan, not the test, is wrong)\n", pkg, test, len(scanned), provenCount)
		failed = true
	}
	if !checkTriggers(root, lines, stdout, stderr) {
		failed = true
	}
	if failed {
		return 1
	}
	fmt.Fprintf(stdout, "venue-oracle-registry: %d registered test(s), all found by discovery and by name\n", len(rows))
	return 0
}

// field is the i-th of fields, or "" when there are fewer (an awk field past NF).
func field(fields []string, i int) string {
	if i < len(fields) {
		return fields[i]
	}
	return ""
}

// checkTriggers: every trigger row names a registered run row (its printed row, rows) and a path that exists in the
// tree, outside the test's own package (the package's own paths select it already).
func checkTriggers(root string, rows map[string]bool, stdout, stderr io.Writer) bool {
	triggers, ok := readTriggers(root, stderr)
	if !ok {
		return false
	}
	failed := false
	for _, t := range triggers {
		if !rows[t.Pkg+" "+t.Test+" run"] {
			fmt.Fprintf(stderr, "venue-oracles triggers: %s %s is not a run row of ci/venue_oracle_registry.d/ -- a trigger for a test that is never run selects nothing\n", t.Pkg, t.Test)
			failed = true
		}
		if !exists(root + "/" + t.Path) {
			fmt.Fprintf(stderr, "venue-oracles triggers: %s %s -- path %s does not exist, so no change can select the test through it\n", t.Pkg, t.Test, t.Path)
			failed = true
		}
		if strings.HasPrefix(t.Path+"/", t.Pkg+"/") {
			fmt.Fprintf(stderr, "venue-oracles triggers: %s %s -- path %s is inside the package of the test: declare only paths outside it\n", t.Pkg, t.Test, t.Path)
			failed = true
		}
	}
	if failed {
		return false
	}
	fmt.Fprintf(stdout, "venue-oracle-triggers: %d declared path(s), each for a registered run row and present in the tree\n", len(triggers))
	return true
}
