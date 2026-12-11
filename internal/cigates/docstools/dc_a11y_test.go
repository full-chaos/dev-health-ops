package docstools

import (
	"encoding/hex"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"unicode"
)

// The rows (dc_helper_rows_test.go) for check-docs-accessibility were recorded once from Python 3.14.7 (see
// testdata/README.md): the event stream of html.parser.HTMLParser(convert_charrefs=True).feed(text), the findings of
// _audit_html on a page, int(text) > 0 for a tabindex, and str(UnicodeDecodeError) for bytes.

func a11yRows[T any](t *testing.T, name string) []T {
	t.Helper()
	var rows []T
	for _, line := range helperLines(t, name) {
		var r T
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		rows = append(rows, r)
	}
	return rows
}

type recordedEvents struct {
	In  string              `json:"in"`
	Out [][]json.RawMessage `json:"out"`
	Err *string             `json:"err"`
}

type eventRecorder struct{ ev [][]any }

func (r *eventRecorder) starttag(tag string, attrs []dcHTMLAttr) {
	list := make([][]any, 0, len(attrs))
	for _, a := range attrs {
		list = append(list, []any{a.name, a.value})
	}
	r.ev = append(r.ev, []any{"s", tag, list})
}
func (r *eventRecorder) endtag(tag string) { r.ev = append(r.ev, []any{"e", tag}) }
func (r *eventRecorder) data(text string)  { r.ev = append(r.ev, []any{"d", text}) }

// normalise through JSON so []any / [][]any compare with what json.Unmarshal gave
func a11yJSON(t *testing.T, v any) any {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var out any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

// Inputs where the x/net/html tokenizer gives other events than html.parser of Python 3.14.7 (CHAOS-15213 slice 4b), pinned
// as the events the tokenizer gives: text that is cut off at the end of the input (a lone "<", "</", "&", an unfinished
// reference) and the text after an unclosed <script> or <textarea> are delivered, not dropped; a title or textarea
// body is raw text; a valueless attribute has the value "" (Python: None); only ASCII letters of tag and attribute names are lower-cased.
var htmlEventDifferences = [][2]string{
	{"<", `[["d","<"]]`},
	{"<<", `[["d","<<"]]`},
	{"</", `[["d","</"]]`},
	{"&", `[["d","&"]]`},
	{"<script>K", `[["s","script",[]],["d","K"]]`},
	{"<input İ<title>href=", `[["s","input",[["İ<title",""]]],["d","href="]]`},
	{"<textarea></style>", `[["s","textarea",[]],["d","</style>"]]`},
	{"t &#aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", `[["d","t &#aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"]]`},
}

func pinnedFor(pairs [][2]string, in string) (string, bool) {
	for _, p := range pairs {
		if p[0] == in {
			return p[1], true
		}
	}
	return "", false
}

func TestHTMLParserEventsMatchPython(t *testing.T) {
	rows := a11yRows[struct {
		In  string `json:"in"`
		Out []any  `json:"out"`
		Err string `json:"err"`
	}](t, "htmlevents")
	if len(rows) != 66 {
		t.Fatalf("%d rows, pinned 66", len(rows))
	}
	used, valueless := 0, 0
	for _, r := range rows {
		rec := &eventRecorder{}
		if err := dcParseHTML(r.In, rec); err != nil {
			t.Errorf("%q: %v", r.In, err)
			continue
		}
		got := a11yJSON(t, rec.ev)
		want := any(r.Out)
		if pinned, ok := pinnedFor(htmlEventDifferences, r.In); ok {
			used++
			if err := json.Unmarshal([]byte(pinned), &want); err != nil {
				t.Fatal(err)
			}
		} else if strings.Contains(r.In, "<") {
			want = nullAttrsToEmpty(want, &valueless)
		}
		if wl, _ := want.([]any); len(rec.ev) == 0 && len(wl) == 0 {
			continue
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%q:\n got %v\nwant %v", r.In, got, want)
		}
	}
	if used != len(htmlEventDifferences) {
		t.Errorf("%d pinned differences used of %d", used, len(htmlEventDifferences))
	}
	if valueless == 0 {
		t.Error("no row has a valueless attribute")
	}
}

// nullAttrsToEmpty turns the None value of a valueless attribute in recorded events into "".
func nullAttrsToEmpty(events any, n *int) any {
	list, _ := events.([]any)
	for _, ev := range list {
		e, _ := ev.([]any)
		if len(e) == 3 && e[0] == "s" {
			attrs, _ := e[2].([]any)
			for _, at := range attrs {
				if p, _ := at.([]any); len(p) == 2 && p[1] == nil {
					p[1] = ""
					*n++
				}
			}
		}
	}
	return events
}

// Pages where the audit gives other findings than the Python script (slice 4b): a tabindex written with a non-ASCII
// digit is "invalid tabindex value", and a page whose <title> text starts a raw-text run is not "document title is empty".
var auditDifferences = []struct {
	in   string
	want []string
}{
	{"<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><div tabindex=٣></div></article></main></body></html>", []string{"invalid tabindex value: ٣"}},
	{"class=<article class='md-content__inner'>&<main>&lt<html &aria-hidden=truea&#65;-->?<title>aria-hidden=true\r</script=</style>", []string{"html element has no lang attribute", "expected one content h1, found 0"}},
}

func TestAuditHTMLMatchesPython(t *testing.T) {
	rows := a11yRows[struct {
		In   string   `json:"in"`
		Name string   `json:"name"`
		Out  []string `json:"out"`
		Err  string   `json:"err"`
	}](t, "a11yaudit")
	if len(rows) != 72 {
		t.Fatalf("%d rows, pinned 72", len(rows))
	}
	failing, used := 0, 0
	for _, r := range rows {
		got, err := dcAuditHTMLText(r.In, r.Name)
		if err != nil {
			t.Errorf("%q: %v", r.In, err)
			continue
		}
		want := r.Out
		for _, d := range auditDifferences {
			if d.in == r.In {
				used++
				want = d.want
			}
		}
		if len(got) == 0 && len(want) == 0 {
			continue
		}
		failing++
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%q (%s):\n got %q\nwant %q", r.In, r.Name, got, want)
		}
	}
	if used != len(auditDifferences) {
		t.Errorf("%d pinned differences used of %d", used, len(auditDifferences))
	}
	if failing < 40 {
		t.Errorf("only %d rows have findings", failing)
	}
}

// int(text) > 0 for a tabindex: the three recorded rows with a non-ASCII digit are refused (ASCII digits only).
func TestTabindexMatchesPython(t *testing.T) {
	counts := map[string]int{}
	rows := a11yRows[struct {
		In  string `json:"in"`
		Out string `json:"out"`
	}](t, "tabindex")
	if len(rows) != 15 {
		t.Fatalf("%d rows, pinned 15", len(rows))
	}
	refusedNonASCII := 0
	for _, r := range rows {
		pos, ok := dcPyIntPositive(r.In)
		got := "nonpos"
		switch {
		case !ok:
			got = "err"
		case pos:
			got = "pos"
		}
		want := r.Out
		if r.Out != "err" && strings.IndexFunc(r.In, func(c rune) bool { return c > 0x7f && !unicode.IsSpace(c) }) >= 0 {
			refusedNonASCII++
			want = "err"
		}
		counts[want]++
		if got != want {
			t.Errorf("int(%q) > 0: Go %s, want %s", r.In, got, want)
		}
	}
	if refusedNonASCII != 3 {
		t.Errorf("%d rows with a non-ASCII digit, pinned 3", refusedNonASCII)
	}
	if counts["pos"] == 0 || counts["nonpos"] == 0 || counts["err"] == 0 {
		t.Errorf("corpus lacks a class: %v", counts)
	}
}

func TestDigitLimitOfTabindexAndReferences(t *testing.T) {
	if _, ok := dcPyIntPositive(strings.Repeat("9", 4301)); ok {
		t.Error("int() of 4301 digits was accepted")
	}
	if pos, ok := dcPyIntPositive(strings.Repeat("9", 4300)); !ok || !pos {
		t.Errorf("int() of 4300 digits: positive %v, ok %v", pos, ok)
	}
	// a numeric reference with more than 4300 digits no longer raises: it is one character, not an error
	if _, err := dcAuditHTMLText("<p>&#"+strings.Repeat("9", 4301)+";</p>", "index.html"); err != nil {
		t.Errorf("long reference: %v", err)
	}
}

func TestUTF8DecodeMessageMatchesPython(t *testing.T) {
	bad := 0
	rows := a11yRows[struct {
		In  string  `json:"in"`
		Out *string `json:"out"`
	}](t, "utf8err")
	if len(rows) != 26 {
		t.Fatalf("%d rows, pinned 26", len(rows))
	}
	for _, r := range rows {
		raw, err := hex.DecodeString(r.In)
		if err != nil {
			t.Fatal(err)
		}
		msg, isBad := dcUTF8DecodeMessage(raw)
		switch {
		case r.Out == nil && isBad:
			t.Errorf("%x: Go refused (%s), Python decoded", raw, msg)
		case r.Out != nil && (!isBad || msg != *r.Out):
			t.Errorf("%x: Go %q (%v), Python %q", raw, msg, isBad, *r.Out)
		}
		if isBad {
			bad++
		}
	}
	if bad < 20 {
		t.Errorf("only %d invalid rows", bad)
	}
}

// A character reference of more than 4300 digits raises ValueError in Python's html.unescape, uncaught by the audit.

// Script and style bodies are raw text: a tag-like string inside them is not an element of the page. Both sit in the
// content article, where an <img> without alt is a finding.
func TestAuditHTMLRawTextHoldsNoElements(t *testing.T) {
	const head = "<html lang=en><head><title>T</title></head><body><a class=md-skip href=#x>skip</a><main><article class=md-content__inner><h1>H</h1>"
	const tail = "</article></main></body></html>"
	for _, c := range []struct{ name, inside, broken string }{
		{"script", "<script>var s = '<img><a href=x></a>';</script>", "<script>var s = 1;</script><img>"},
		{"style", "<style>a:after{content:\"<img>\"}</style>", "<style>a{}</style><img>"},
	} {
		if got, err := dcAuditHTMLText(head+c.inside+tail, "x.html"); err != nil || len(got) != 0 {
			t.Errorf("%s: findings %q, %v; want none", c.name, got, err)
		}
		if got, _ := dcAuditHTMLText(head+c.broken+tail, "x.html"); len(got) != 1 || !strings.Contains(got[0], "missing an alt") {
			t.Errorf("%s: a real <img> without alt: findings %q", c.name, got)
		}
	}
}
