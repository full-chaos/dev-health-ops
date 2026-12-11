package docstools

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// plantedYAML are inputs where the two loaders could differ: Unicode, odd dates and numbers, quotes, anchors, tags.
var plantedYAML = []string{
	"a: é\nb: \"\\u00e9\\t\\\"q'\"\nc: 'it''s'\nd: 日本語\ne: \"\\U0001F600\"",
	"nav:\n  - Home: index.md\n  - Ünï: guide/ünï.md\n  - 7: seven.md\n  - 2026-01-02: dated.md",
	"x: 2026-01-01\ny: 2026-01-01 10:00:01\nz: 2026-01-01T10:00:00.1234567+05:30\nw: 2026-01-01 10:00:00 -05",
	"x: 0000-01-01", "x: 2026-02-30", "x: 2026-01-01 23:60:00", "- 2026-13-01\n- 2026-1-1\n- 99999-01-01",
	"- yes\n- No\n- on\n- OFF\n- y\n- n\n- ~\n- null\n- Null",
	"- 0o17\n- 0x_1F\n- -0b11\n- +017\n- 190:20:30\n- 1e3\n- 1.5e3\n- .inf\n- .NaN",
	"{1: a, 1.0: b, true: c, 2026-01-01: d, null: e, ~: f}",
	"a: &x [1, 2]\nb: *x", "a: !!str 12", "a: !custom 1", "a: &x {b: 1}\nc:\n  <<: *x", "<<: {a: 1}",
	"a: [1, 2\n", "a: b: c", "a: 1\n---\nb: 2", "x: \x7f", "- [a]: 1", "=", "",
	"# only a comment\n", "---\n", "a: |\n  one\n  two\nb: >\n  folded\n  text\n", "a: 'multi\n  line'", "a: \"x\\\n  y\"",
	"title: \"A: B\"\ntags: [a, 'b c', \"d\"]\nempty:\nzero: 0\nfalse_v: false\n", "? [a]\n: b",
	"%YAML 1.1\n---\na: 1", "a: 1\na: 2", "a: 1_000\nb: 0.0001\nc: 1.5e-7\nd: 123456789012345678.0",
}

func TestYAMLLoaderParityOldVsNew(t *testing.T) {
	root := repoRootForDocs(t)
	inputs := append([]string(nil), plantedYAML...)
	var treeInputs []string
	add := func(text string) { treeInputs = append(treeInputs, text) }
	for _, rel := range []string{"mkdocs.yml", "docs-data/freshness-inventory.yml", "docs-data/external-link-allowlist.yml"} {
		raw, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatal(err)
		}
		add(string(raw))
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
			add(body)
		}
		return nil
	})
	if len(treeInputs) < 100 {
		t.Fatalf("%d real YAML inputs; the docs tree has more than 100", len(treeInputs))
	}
	stricter, same, bothErr := 0, 0, 0
	check := func(text string, real bool) {
		oldV, oldErr := dcYAMLSafeLoad(text)
		newV, newErr := ylLoad(text)
		switch {
		case oldErr != nil && newErr != nil:
			bothErr++
			if real {
				t.Errorf("real input refused by both: %q", text)
			}
		case oldErr != nil:
			t.Errorf("%q: old refused (%v), new loaded %s", text, oldErr, newV.repr())
		case newErr != nil:
			if e, ok := newErr.(ylError); !ok || e.kind != "RefusedYAML" || real {
				t.Errorf("%q: new refused (%v), old loaded", text, newErr)
				return
			}
			stricter++
		default:
			rep, rerr := pyRepr(oldV, nil)
			if rerr != nil || rep != newV.repr() {
				t.Errorf("%q: repr old %q (%v), new %q", text, rep, rerr, newV.repr())
				return
			}
			if s, _ := pyStr(oldV); s != ylString(newV) {
				t.Errorf("%q: str old %q, new %q", text, s, ylString(newV))
				return
			}
			same++
		}
	}
	for _, in := range treeInputs {
		check(in, true)
	}
	for _, in := range inputs {
		check(in, false)
	}
	t.Logf("%d real inputs, %d planted: %d equal, %d stricter refusals, %d refused by both", len(treeInputs), len(inputs), same, stricter, bothErr)
}
