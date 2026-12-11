package docstools

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Rows recorded once from yaml.safe_load of PyYAML 6.0.3 (the loader the publication validator had until CHAOS-15213
// slice 4): repr and str of the result, or the error kind ylLoad gives. A row with a repr and a refused kind is an
// input PyYAML accepted and ylLoad refuses on purpose (anchors, aliases, merge keys, explicit tags).
var plantedYAMLRows = []struct{ in, repr, str, refused string }{
	{in: "a: é\nb: \"\\u00e9\\t\\\"q'\"\nc: 'it''s'\nd: 日本語\ne: \"\\U0001F600\"", repr: "{'a': 'é', 'b': 'é\\t\"q\\'', 'c': \"it's\", 'd': '日本語', 'e': '😀'}", str: "{'a': 'é', 'b': 'é\\t\"q\\'', 'c': \"it's\", 'd': '日本語', 'e': '😀'}"},
	{in: "nav:\n  - Home: index.md\n  - Ünï: guide/ünï.md\n  - 7: seven.md\n  - 2026-01-02: dated.md", repr: "{'nav': [{'Home': 'index.md'}, {'Ünï': 'guide/ünï.md'}, {7: 'seven.md'}, {datetime.date(2026, 1, 2): 'dated.md'}]}", str: "{'nav': [{'Home': 'index.md'}, {'Ünï': 'guide/ünï.md'}, {7: 'seven.md'}, {datetime.date(2026, 1, 2): 'dated.md'}]}"},
	{in: "x: 2026-01-01\ny: 2026-01-01 10:00:01\nz: 2026-01-01T10:00:00.1234567+05:30\nw: 2026-01-01 10:00:00 -05", repr: "{'x': datetime.date(2026, 1, 1), 'y': datetime.datetime(2026, 1, 1, 10, 0, 1), 'z': datetime.datetime(2026, 1, 1, 10, 0, 0, 123456, tzinfo=datetime.timezone(datetime.timedelta(seconds=19800))), 'w': datetime.datetime(2026, 1, 1, 10, 0, tzinfo=datetime.timezone(datetime.timedelta(days=-1, seconds=68400)))}", str: "{'x': datetime.date(2026, 1, 1), 'y': datetime.datetime(2026, 1, 1, 10, 0, 1), 'z': datetime.datetime(2026, 1, 1, 10, 0, 0, 123456, tzinfo=datetime.timezone(datetime.timedelta(seconds=19800))), 'w': datetime.datetime(2026, 1, 1, 10, 0, tzinfo=datetime.timezone(datetime.timedelta(days=-1, seconds=68400)))}"},
	{in: "x: 0000-01-01", refused: "ValueError"},
	{in: "x: 2026-02-30", refused: "ValueError"},
	{in: "x: 2026-01-01 23:60:00", refused: "ValueError"},
	{in: "- 2026-13-01\n- 2026-1-1\n- 99999-01-01", refused: "ValueError"},
	{in: "- yes\n- No\n- on\n- OFF\n- y\n- n\n- ~\n- null\n- Null", repr: "[True, False, True, False, 'y', 'n', None, None, None]", str: "[True, False, True, False, 'y', 'n', None, None, None]"},
	{in: "- 0o17\n- 0x_1F\n- -0b11\n- +017\n- 190:20:30\n- 1e3\n- 1.5e3\n- .inf\n- .NaN", repr: "['0o17', 31, -3, 15, 685230, '1e3', '1.5e3', inf, nan]", str: "['0o17', 31, -3, 15, 685230, '1e3', '1.5e3', inf, nan]"},
	{in: "{1: a, 1.0: b, true: c, 2026-01-01: d, null: e, ~: f}", repr: "{1: 'c', datetime.date(2026, 1, 1): 'd', None: 'f'}", str: "{1: 'c', datetime.date(2026, 1, 1): 'd', None: 'f'}"},
	{in: "a: &x [1, 2]\nb: *x", repr: "{'a': [1, 2], 'b': [1, 2]}", str: "{'a': [1, 2], 'b': [1, 2]}", refused: "RefusedYAML"},
	{in: "a: !!str 12", repr: "{'a': '12'}", str: "{'a': '12'}", refused: "RefusedYAML"},
	{in: "a: !custom 1", refused: "RefusedYAML"},
	{in: "a: &x {b: 1}\nc:\n  <<: *x", repr: "{'a': {'b': 1}, 'c': {'b': 1}}", str: "{'a': {'b': 1}, 'c': {'b': 1}}", refused: "RefusedYAML"},
	{in: "<<: {a: 1}", repr: "{'a': 1}", str: "{'a': 1}", refused: "RefusedYAML"},
	{in: "a: [1, 2\n", refused: "yaml.YAMLError"},
	{in: "a: b: c", refused: "yaml.YAMLError"},
	{in: "a: 1\n---\nb: 2", refused: "yaml.composer.ComposerError"},
	{in: "x: ", refused: "yaml.reader.ReaderError"},
	{in: "- [a]: 1", refused: "yaml.constructor.ConstructorError"},
	{in: "=", refused: "yaml.constructor.ConstructorError"},
	{in: "", repr: "None", str: "None"},
	{in: "# only a comment\n", repr: "None", str: "None"},
	{in: "---\n", repr: "None", str: "None"},
	{in: "a: |\n  one\n  two\nb: >\n  folded\n  text\n", repr: "{'a': 'one\\ntwo\\n', 'b': 'folded text\\n'}", str: "{'a': 'one\\ntwo\\n', 'b': 'folded text\\n'}"},
	{in: "a: 'multi\n  line'", repr: "{'a': 'multi line'}", str: "{'a': 'multi line'}"},
	{in: "a: \"x\\\n  y\"", repr: "{'a': 'xy'}", str: "{'a': 'xy'}"},
	{in: "title: \"A: B\"\ntags: [a, 'b c', \"d\"]\nempty:\nzero: 0\nfalse_v: false\n", repr: "{'title': 'A: B', 'tags': ['a', 'b c', 'd'], 'empty': None, 'zero': 0, 'false_v': False}", str: "{'title': 'A: B', 'tags': ['a', 'b c', 'd'], 'empty': None, 'zero': 0, 'false_v': False}"},
	{in: "? [a]\n: b", refused: "yaml.constructor.ConstructorError"},
	{in: "%YAML 1.1\n---\na: 1", repr: "{'a': 1}", str: "{'a': 1}"},
	{in: "a: 1\na: 2", repr: "{'a': 2}", str: "{'a': 2}"},
	{in: "a: 1_000\nb: 0.0001\nc: 1.5e-7\nd: 123456789012345678.0", repr: "{'a': 1000, 'b': 0.0001, 'c': 1.5e-07, 'd': 1.2345678901234568e+17}", str: "{'a': 1000, 'b': 0.0001, 'c': 1.5e-07, 'd': 1.2345678901234568e+17}"},
}

const plantedYAMLRowCount = 32

func TestYAMLLoaderPinnedRows(t *testing.T) {
	if len(plantedYAMLRows) != plantedYAMLRowCount {
		t.Fatalf("%d rows, pinned %d", len(plantedYAMLRows), plantedYAMLRowCount)
	}
	stricter := 0
	for _, r := range plantedYAMLRows {
		v, err := ylLoad(r.in)
		if r.refused != "" {
			e, ok := err.(a1Exception)
			if !ok || e.kind != r.refused {
				t.Errorf("%q: got %v, want a %s refusal", r.in, err, r.refused)
			}
			if r.repr != "" {
				stricter++
			}
			continue
		}
		if err != nil {
			t.Errorf("%q: refused: %v", r.in, err)
			continue
		}
		if got := v.repr(); got != r.repr {
			t.Errorf("%q: repr %q, PyYAML %q", r.in, got, r.repr)
		}
		if got := ylString(v); got != r.str {
			t.Errorf("%q: str %q, PyYAML %q", r.in, got, r.str)
		}
	}
	if stricter != 4 {
		t.Errorf("%d stricter refusals, pinned 4", stricter)
	}
}

// Every YAML input of the real docs tree (mkdocs.yml, the two docs-data inventories, each page's front matter) loads.
func TestYAMLLoaderLoadsTheRealDocsTree(t *testing.T) {
	root := repoRootForDocs(t)
	n := 0
	load := func(name, text string) {
		n++
		if _, err := ylLoad(text); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	for _, rel := range []string{"mkdocs.yml", "docs-data/freshness-inventory.yml", "docs-data/external-link-allowlist.yml"} {
		raw, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatal(err)
		}
		load(rel, string(raw))
	}
	_ = filepath.Walk(filepath.Join(root, "docs"), func(path string, info os.FileInfo, err error) error {
		if err != nil || !info.Mode().IsRegular() || !strings.HasSuffix(path, ".md") {
			return nil
		}
		raw, rerr := os.ReadFile(path)
		if rerr != nil {
			t.Errorf("%s: %v", path, rerr)
			return nil
		}
		if body, ok := dcPubFrontMatter(strings.ReplaceAll(string(raw), "\r\n", "\n")); ok {
			load(path, body)
		}
		return nil
	})
	if n < 100 {
		t.Fatalf("%d real YAML inputs; the docs tree has more than 100", n)
	}
}

// The text a date or datetime value gets as a nav label or page front matter value (ylString), with and without a zone.
func TestYAMLStringOfDatesAndDatetimes(t *testing.T) {
	for _, c := range []struct{ doc, want string }{
		{"x: 2026-01-01", "2026-01-01"},
		{"x: 2026-01-01 10:00:01", "2026-01-01 10:00:01"},
		{"x: 2001-12-14T21:59:43.10-05:00", "2001-12-14 21:59:43.100000-05:00"},
		{"x: 0099-01-01 1:02:03.5 +5", "0099-01-01 01:02:03.500000+05:00"},
		{"x: 2001-12-14T21:59:43Z", "2001-12-14 21:59:43+00:00"},
		{"x: 12", "12"},
		{"x: [a, 1]", "['a', 1]"},
	} {
		v, err := ylLoad(c.doc)
		if err != nil {
			t.Errorf("%q: %v", c.doc, err)
			continue
		}
		if got := ylString(v.get("x")); got != c.want {
			t.Errorf("%q: ylString %q, want %q", c.doc, got, c.want)
		}
	}
	nav, err := ylLoad("- 2001-12-14T21:59:43.10-05:00: a.md\n- 2026-01-02: b.md\n")
	if err != nil {
		t.Fatal(err)
	}
	var labels []string
	for _, r := range dcPubFlattenNav(nav, nil) {
		labels = append(labels, r.label)
	}
	if got := strings.Join(labels, "|"); got != "2001-12-14 21:59:43.100000-05:00|2026-01-02" {
		t.Errorf("nav labels %q", got)
	}
}
