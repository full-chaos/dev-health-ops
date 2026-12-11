package docstools

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// The helpers port Python standard-library calls. Each row was recorded once from Python 3.14.7 (see
// testdata/README.md): a table in dc_helper_rows_test.go, or a corpus under testdata/helpers; the Go helper must give
// the same result on every row, or refuse where the README names a STRICTER place.

type helperRow struct {
	In  json.RawMessage `json:"in"`
	Out json.RawMessage `json:"out"`
	Err *string         `json:"err"`
}

func helperRows(t *testing.T, name string) []helperRow {
	t.Helper()
	var rows []helperRow
	for _, line := range helperLines(t, name) {
		var r helperRow
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		rows = append(rows, r)
	}
	if len(rows) == 0 {
		t.Fatalf("%s: no rows", name)
	}
	return rows
}

func (r helperRow) str(t *testing.T, raw json.RawMessage) string {
	t.Helper()
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestHelperURLSplitMatchesPython(t *testing.T) {
	bracketed := 0
	rows := helperRows(t, "urlsplit")
	if len(rows) != 21 {
		t.Fatalf("%d rows, pinned 21", len(rows))
	}
	for _, r := range rows {
		in := r.str(t, r.In)
		got, err := puURLSplit(in)
		if r.Err != nil {
			if err == nil {
				t.Errorf("urlsplit(%q): Python raised %q, Go accepted", in, *r.Err)
			} else if ve, ok := err.(a1Exception); ok && ve.msg != *r.Err && !strings.HasPrefix(*r.Err, "netloc ") {
				t.Errorf("urlsplit(%q): message %q, Python %q", in, ve.msg, *r.Err)
			}
			continue
		}
		var want []string
		_ = json.Unmarshal(r.Out, &want)
		if strings.ContainsAny(want[1], "[]") {
			bracketed++
		}
		if err != nil {
			t.Errorf("urlsplit(%q): Go refused (%v), Python gave %q", in, err, want)
			continue
		}
		if g := []string{got.scheme, got.netloc, got.path, got.query, got.fragment}; strings.Join(g, "\x00") != strings.Join(want, "\x00") {
			t.Errorf("urlsplit(%q) = %q, Python %q", in, g, want)
		}
	}
	if bracketed == 0 {
		t.Error("the corpus has no bracketed netloc that Python accepted")
	}
}

func TestHelperUnquoteMatchesPython(t *testing.T) {
	rows := helperRows(t, "unquote")
	if len(rows) != 20 {
		t.Fatalf("%d rows, pinned 20", len(rows))
	}
	for _, r := range rows {
		in, want := r.str(t, r.In), r.str(t, r.Out)
		if got := puUnquote(in); got != want {
			t.Errorf("unquote(%q) = %q, Python %q", in, got, want)
		}
	}
}

// Rows where html.UnescapeString and strings.ToLower give another result than Python 3.14.7 (CHAOS-15213 slice 4b): a
// numeric reference to a control character stays as written, "&nGt;" is not in Go's entity table, U+0130 lowers to "i",
// and a capital sigma at the end of a word lowers to U+03C3. Each is pinned as what the Go call gives.
var (
	helperUnescapeDiffs = map[string]string{"&#1": "&#1", "&nGt;": "&nGt;"}
	helperLowerDiffs    = map[string]string{"1aςᲊİ_:ᾈ": "1aςᲊi_:ᾀ", "AΣ-':": "aσ-':", "σΣ'": "σσ'"}
)

func TestHelperUnescapeMatchesPython(t *testing.T) {
	rows := helperRows(t, "unescape")
	if len(rows) != 13 {
		t.Fatalf("%d rows, pinned 13", len(rows))
	}
	diffs := 0
	for _, r := range rows {
		in := r.str(t, r.In)
		got, _ := dcPlainText(in)
		want := ""
		if r.Err == nil {
			want = r.str(t, r.Out)
		} else {
			continue
		}
		if pinned, ok := helperUnescapeDiffs[in]; ok {
			diffs++
			want = pinned
		}
		want = strings.ToLower(want)
		if got != want {
			t.Errorf("search text of %q = %q, want %q", in, got, want)
		}
	}
	if diffs != len(helperUnescapeDiffs) {
		t.Errorf("%d pinned differences used of %d", diffs, len(helperUnescapeDiffs))
	}
}

func TestHelperLowerMatchesPython(t *testing.T) {
	rows := helperRows(t, "lower")
	if len(rows) != 14 {
		t.Fatalf("%d rows, pinned 14", len(rows))
	}
	diffs := 0
	for _, r := range rows {
		in, want := r.str(t, r.In), r.str(t, r.Out)
		if pinned, ok := helperLowerDiffs[in]; ok {
			diffs++
			want = pinned
		}
		got, _ := dcPlainText(in)
		if got != want {
			t.Errorf("lower(%q) = %q, want %q", in, got, want)
		}
	}
	if diffs != len(helperLowerDiffs) {
		t.Errorf("%d pinned differences used of %d", diffs, len(helperLowerDiffs))
	}
}

// Search text inputs where the Go unescape gives another text than Python 3.14.7 and no recorded row covers them (the
// review of CHAOS-15213 slice 4b): a numeric reference above U+10FFFF wraps in int32 (Python: U+FFFD), a one-digit
// reference at the very end stays as written (Python decodes it), and a reference to a control character is kept
// (Python drops it). Pinned as what dcPlainText gives; no shipped page has them.
var searchTextDifferences = []struct{ in, python, got string }{
	{"&#4294967361;", "\ufffd", "a"},
	{"x &#9", "x \t", "x &#9"},
	{"a&#1;b", "ab", "a\x01b"},
}

func TestSearchTextDifferencesFromPythonArePinned(t *testing.T) {
	for _, d := range searchTextDifferences {
		got, err := dcPlainText(d.in)
		if err != nil || got != d.got {
			t.Errorf("search text of %q = %q, %v; pinned %q", d.in, got, err, d.got)
		}
		if d.got == d.python {
			t.Errorf("%q is pinned as a difference but equals Python's %q", d.in, d.python)
		}
	}
}

// The host name of a link is lower-cased by strings.ToLower where puHostname used its own table (U+0130 gives "i").
func TestHostnameIsLowerCased(t *testing.T) {
	for in, want := range map[string]string{"EXAMPLE.Org:80": "example.org", "\u0130.EXAMPLE": "i.example", "[::1]": "::1"} {
		if got, ok := puHostname(in); !ok || got != want {
			t.Errorf("puHostname(%q) = %q, %v; want %q", in, got, ok, want)
		}
	}
}

func TestHelperFloatReprMatchesPython(t *testing.T) {
	rows := helperRows(t, "floatrepr")
	if len(rows) != 13 {
		t.Fatalf("%d rows, pinned 13", len(rows))
	}
	for _, r := range rows {
		in, want := r.str(t, r.In), r.str(t, r.Out)
		f, err := strconv.ParseFloat(in, 64)
		if err != nil {
			t.Fatal(err)
		}
		if got := dcPyFloatRepr(f); got != want {
			t.Errorf("repr(%s) = %q, Python %q", in, got, want)
		}
	}
}

func TestHelperCSVRowMatchesPython(t *testing.T) {
	rows := helperRows(t, "csvrow")
	if len(rows) != 7 {
		t.Fatalf("%d rows, pinned 7", len(rows))
	}
	for _, r := range rows {
		var in []string
		_ = json.Unmarshal(r.In, &in)
		if got, want := dcCSVRow(in), r.str(t, r.Out); got != want {
			t.Errorf("csv row %q = %q, Python %q", in, got, want)
		}
	}
}

func TestHelperNormalizeURLMatchesPython(t *testing.T) {
	for _, r := range helperRows(t, "normalize") {
		in := r.str(t, r.In)
		got, err := dcNormalizeURL(in)
		if r.Err != nil {
			if err == nil {
				t.Errorf("normalize(%q): Python raised, Go gave %q", in, got)
			}
			continue
		}
		if want := r.str(t, r.Out); err != nil || got != want {
			t.Errorf("normalize(%q) = %q (%v), Python %q", in, got, err, want)
		}
	}
}

var (
	dcSurrogateRepr = regexp.MustCompile(`\\\\ud[89a-f][0-9a-f]{2}`)
	dcNaNOrInfRepr  = regexp.MustCompile(`\b-?(nan|inf)\b`)
)

// The recorded json.loads rows against the one JSON reader (encoding/json, CHAOS-15213 slice C2). Pinned differences:
// NaN, Infinity, -Infinity and a float literal beyond the float range are refused (Python read them as nan or inf), and
// a lone surrogate escape reads as U+FFFD (Python kept the surrogate). Nesting deeper than 500 is refused.
func TestHelperJSONLoadsMatchesPython(t *testing.T) {
	refused, replaced := 0, 0
	for _, r := range helperRows(t, "jsonloads") {
		in := r.str(t, r.In)
		v, err := dcParseJSON(in)
		if r.Err != nil {
			if err == nil {
				t.Errorf("json %.60q: Python raised %s, Go gave %s", in, *r.Err, v.repr())
			}
			continue
		}
		want := r.str(t, r.Out)
		switch {
		case strings.Count(in, "[") > dcJSONMaxDepth:
			if err == nil {
				t.Errorf("json %.60q: nesting deeper than %d was read", in, dcJSONMaxDepth)
			}
		case dcNaNOrInfRepr.MatchString(want):
			refused++
			if err == nil {
				t.Errorf("json %.60q: Python gave %.60s, Go read it as %s", in, want, v.repr())
			}
		case err != nil:
			t.Errorf("json %.60q: Go refused (%v), Python gave %.60s", in, err, want)
		default:
			if dcSurrogateRepr.MatchString(string(r.Out)) {
				replaced++
				want = regexp.MustCompile(`\\ud[89a-f][0-9a-f]{2}`).ReplaceAllString(want, "\ufffd")
			}
			if v.repr() != want {
				t.Errorf("json %.60q: Go %.60s, Python %.60s", in, v.repr(), want)
			}
		}
	}
	if refused != 9 || replaced != 4 {
		t.Errorf("%d rows refused and %d rows with a replaced surrogate; pinned 9 and 4", refused, replaced)
	}
}

func TestHelperRealpathMatchesPython(t *testing.T) {
	rows := helperRows(t, "realpath")
	var spec struct {
		Links [][2]string `json:"links"`
		Dirs  []string    `json:"dirs"`
		Files []string    `json:"files"`
	}
	if err := json.Unmarshal(rows[0].In, &spec); err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		In   []string `json:"in"`
		Out  string   `json:"out"`
		Form string   `json:"form"`
	}
	if err := json.Unmarshal(rows[0].Out, &cases); err != nil {
		t.Fatal(err)
	}
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range spec.Dirs {
		if err := os.MkdirAll(filepath.Join(root, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range spec.Files {
		if err := os.WriteFile(filepath.Join(root, f), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, l := range spec.Links {
		if err := os.Symlink(strings.ReplaceAll(l[1], "{ROOT}", root), filepath.Join(root, l[0])); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(root)
	for _, c := range cases {
		arg := strings.ReplaceAll(c.In[0], "{ROOT}", root)
		got, err := dcRealpath(arg)
		if err != nil {
			t.Errorf("realpath(%q): %v", c.In[0], err)
			continue
		}
		if want := strings.ReplaceAll(c.Out, "{ROOT}", root); got != want {
			t.Errorf("realpath(%q) = %q, Python %q", c.In[0], strings.ReplaceAll(got, root, "{ROOT}"), c.Out)
		}
	}
}

// The 4300-digit limit of int() and of numeric character references (Python 3.14.7: ValueError, caught or not).

const dcPathOpRows = 125

// The string forms the ported checks use for paths, against pathlib's (str, parent, suffix, "/", relative_to): the table
// of "path string -> Python result" that guards the class of finding "Go cleaned a path that Python keeps". Unique row
// names, pinned count.
func TestHelperPathOpsMatchPython(t *testing.T) {
	f, err := os.Open(filepath.Join("testdata", "helpers", "pathops.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	seen := map[string]bool{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var row struct {
			Name string          `json:"name"`
			Op   string          `json:"op"`
			In   []string        `json:"in"`
			Out  json.RawMessage `json:"out"`
		}
		if err := json.Unmarshal(sc.Bytes(), &row); err != nil {
			t.Fatal(err)
		}
		if seen[row.Name] {
			t.Fatalf("repeated row name %q", row.Name)
		}
		seen[row.Name] = true
		var got, want string
		switch row.Op {
		case "str":
			got = a1PathStr(row.In[0])
		case "parent":
			got = dcParent(row.In[0])
		case "suffix":
			got = dcPathSuffix(row.In[0])
		case "join":
			got = dcJoin(row.In[0], row.In[1])
		case "relative_to":
			got = fmt.Sprint(dcRelativeTo(row.In[0], row.In[1]))
		default:
			t.Fatalf("row %s: unknown op %q", row.Name, row.Op)
		}
		if row.Op == "relative_to" {
			want = strings.TrimSpace(string(row.Out))
		} else if err := json.Unmarshal(row.Out, &want); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("%s: %s(%q) = %q, Python %q", row.Name, row.Op, row.In, got, want)
		}
	}
	if len(seen) != dcPathOpRows {
		t.Fatalf("the table has %d rows, pinned %d", len(seen), dcPathOpRows)
	}
}

// Planted inputs run through the one URL splitter and unquote (CHAOS-15213 slice C1). Each row was computed by both
// twins before the merge: the verdicts are the same except the three bracketed hosts, which the dc twin refused as
// STRICTER and the splitter now validates ('//[zz]/x' stays refused, with Python's text). Split is
// scheme|netloc|path|query|fragment or ERR:<error>.
var urlSplitPlanted = []struct{ in, split, unquote string }{
	{"//[::1]/x", "|[::1]|/x||", "//[::1]/x"},
	{"//[::1", "ERR:ValueError: Invalid IPv6 URL", "//[::1"},
	{"//[zz]/x", "ERR:ValueError: 'zz' does not appear to be an IPv4 or IPv6 address", "//[zz]/x"},
	{"http://[2001:db8::1]:8080/a", "http|[2001:db8::1]:8080|/a||", "http://[2001:db8::1]:8080/a"},
	{"https://EXAMPLE.org/a%20b?q=1#f", "https|EXAMPLE.org|/a%20b|q=1|f", "https://EXAMPLE.org/a b?q=1#f"},
	{"mailto:a@b.c", "mailto||a@b.c||", "mailto:a@b.c"},
	{"#frag", "||||frag", "#frag"},
	{"../a.md#x", "||../a.md||x", "../a.md#x"},
	{"a b.md", "||a b.md||", "a b.md"},
	{"İ.md", "||İ.md||", "İ.md"},
	{"x%c3%a9y.md", "||x%c3%a9y.md||", "xéy.md"},
	{"%zz", "||%zz||", "%zz"},
	{"a%2Fb", "||a%2Fb||", "a/b"},
	{"a.", "||a.||", "a."},
	{"A.MD", "||A.MD||", "A.MD"},
	{".md", "||.md||", ".md"},
	{"dir/", "||dir/||", "dir/"},
	{"//host:99999/x", "|host:99999|/x||", "//host:99999/x"},
	{"http://a:b@c:80/", "http|a:b@c:80|/||", "http://a:b@c:80/"},
	{"javascript:alert(1)", "javascript||alert(1)||", "javascript:alert(1)"},
	{"HTTP://X.Y/", "http|X.Y|/||", "HTTP://X.Y/"},
	{" lead.md", "||lead.md||", " lead.md"},
	{"tab\tin.md", "||tabin.md||", "tab\tin.md"},
	{"//éxample.com/x", "|éxample.com|/x||", "//éxample.com/x"},
	{"//a＠b.com/x", "ERR:ValueError: netloc 'a＠b.com' contains invalid characters under NFKC normalization", "//a＠b.com/x"},
}

func TestURLSplitPlantedInputsKeepTheirVerdict(t *testing.T) {
	for _, r := range urlSplitPlanted {
		u, err := puURLSplit(r.in)
		got := strings.Join([]string{u.scheme, u.netloc, u.path, u.query, u.fragment}, "|")
		if err != nil {
			got = "ERR:" + err.Error()
		}
		if got != r.split {
			t.Errorf("split(%q) = %q, want %q", r.in, got, r.split)
		}
		if got := puUnquote(r.in); got != r.unquote {
			t.Errorf("unquote(%q) = %q, want %q", r.in, got, r.unquote)
		}
	}
}

// The two real JSON inputs of the docs checks read as before (CHAOS-15213 slice C2): the committed inventory (row_count
// equals the rows, each row an object whose string fields are strings or null) and the search acceptance queries.
func TestJSONReaderReadsTheRealDocsInputs(t *testing.T) {
	root := repoRootForDocs(t)
	text, err := a1ReadText(filepath.Join(root, "docs-data", "inventory", "documentation-inventory.json"))
	if err != nil {
		t.Fatal(err)
	}
	inv, err := dcParseJSON(text)
	if err != nil {
		t.Fatal(err)
	}
	count, ok := inv.get("row_count")
	if !ok || count.kind != dcJInt {
		t.Fatalf("row_count %v", count)
	}
	rows, ok := inv.get("rows")
	if !ok || rows.kind != dcJArray {
		t.Fatalf("rows %v", rows)
	}
	if int64(len(rows.arr)) != count.i.Int64() || len(rows.arr) < 100 {
		t.Errorf("%d rows, row_count %v", len(rows.arr), count.i)
	}
	for i, r := range rows.arr {
		if r.kind != dcJObject {
			t.Fatalf("row %d is a %s", i, r.typeName())
		}
		for _, f := range []string{"source_repo", "source_path", "artifact_type", "publication_classification"} {
			if v, ok := r.get(f); !ok || v.kind != dcJString {
				t.Errorf("row %d: %s is not a string", i, f)
			}
		}
	}
	text, err = a1ReadText(filepath.Join(root, "docs-data", "search-acceptance.json"))
	if err != nil {
		t.Fatal(err)
	}
	queries, err := dcParseJSON(text)
	if err != nil {
		t.Fatal(err)
	}
	list, ok := queries.get("queries")
	if !ok || list.kind != dcJArray || len(list.arr) == 0 {
		t.Fatalf("queries %v", list)
	}
	for i, q := range list.arr {
		for _, f := range []string{"query", "expected"} {
			if v, ok := q.get(f); !ok || v.kind != dcJString || v.s == "" {
				t.Errorf("query %d: %s is not a non-empty string", i, f)
			}
		}
	}
}

// repr() of a str escapes every code point CPython 3.14 does not print, including the ones Go's Unicode 17 table prints
// (U+1AD0 and U+088F were added after 3.14's table): a string inside a JSON list or object reaches the TSV cells and
// the notes of validate-inventory-review through this repr.
func TestReprEscapesCodePointsPythonDoesNotPrint(t *testing.T) {
	for _, c := range [][2]string{
		{"\u1ad0", `'\u1ad0'`},
		{"a\u088fb", `'a\u088fb'`},
		{"\u00e9\u4e2d", "'\u00e9\u4e2d'"},
		{"\u00a0", `'\xa0'`},
		{"\U0001f600", "'\U0001f600'"},
	} {
		if got := a1Repr(c[0]); got != c[1] {
			t.Errorf("a1Repr(%+q) = %s, want %s", c[0], got, c[1])
		}
	}
	v, err := dcParseJSON(`{"notes": ["\u1ad0", {"k": "\u1ad0"}]}`)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := v.repr(), `{'notes': ['\u1ad0', {'k': '\u1ad0'}]}`; got != want {
		t.Errorf("repr = %s, want %s", got, want)
	}
}
