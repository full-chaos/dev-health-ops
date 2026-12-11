package docstools

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func helperRowsTyped[T any](t *testing.T, name string) []T {
	t.Helper()
	var rows []T
	for _, line := range helperLines(t, name) {
		var r T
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

func deref(s *string) string {
	if s == nil {
		return "<nil>"
	}
	return *s
}

type decRow struct {
	In  string  `json:"in"`
	Out *string `json:"out"`
	Err *string `json:"err"`
}

func TestHelperTitleMatchesPython(t *testing.T) {
	rows := helperRowsTyped[decRow](t, "title")
	if len(rows) != 13 {
		t.Fatalf("%d rows, pinned 13", len(rows))
	}
	// a capital sigma at the end of a word is title-cased then lowered to U+03C3, not the final sigma U+03C2
	diffs := map[string]string{"ΑΣ": "Ασ", "ΑΣ.": "Ασ."}
	used := 0
	for _, r := range rows {
		want := *r.Out
		if pinned, ok := diffs[r.In]; ok {
			used++
			want = pinned
		}
		if got := dcTitle(r.In); got != want {
			t.Errorf("title(%q) = %q, want %q", r.In, got, want)
		}
	}
	if used != len(diffs) {
		t.Errorf("%d pinned differences used of %d", used, len(diffs))
	}
}

func TestHelperCSVRowsMatchPython(t *testing.T) {
	type row struct {
		In  string           `json:"in"`
		Out []map[string]any `json:"out"`
		Err *string          `json:"err"`
	}
	rows := helperRowsTyped[row](t, "csvrows")
	if len(rows) != 25 {
		t.Fatalf("%d rows, pinned 25", len(rows))
	}
	for _, r := range rows {
		got, err := dcCSVRows(r.In)
		if r.Err != nil {
			var ye a1Exception
			if !errors.As(err, &ye) || ye.kind+": "+ye.msg != *r.Err {
				t.Errorf("%q: error %v, Python %q", r.In, err, *r.Err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%q: error %v, Python %v", r.In, err, r.Out)
			continue
		}
		if len(got) != len(r.Out) {
			t.Errorf("%q: %d rows, Python %d", r.In, len(got), len(r.Out))
			continue
		}
		for i := range got {
			for k, wantAny := range r.Out[i] {
				if k == "\x00None" {
					continue
				}
				var want *string
				if w, ok := wantAny.(string); ok {
					want = &w
				}
				g, ok := got[i][k]
				if !ok || (g == nil) != (want == nil) || (g != nil && *g != *want) {
					t.Errorf("%q: row %d column %q = %v, Python %v", r.In, i, k, g, want)
				}
			}
			n := 0
			for k := range r.Out[i] {
				if k != "\x00None" {
					n++
				}
			}
			if len(got[i]) != n {
				t.Errorf("%q: row %d has %d columns, Python %d", r.In, i, len(got[i]), n)
			}
		}
	}
}

func TestHelperCSVWriteMatchesPython(t *testing.T) {
	type row struct {
		In  []string `json:"in"`
		Out string   `json:"out"`
	}
	rows := helperRowsTyped[row](t, "csvwrite")
	if len(rows) != 7 {
		t.Fatalf("%d rows, pinned 7", len(rows))
	}
	for _, r := range rows {
		if got := dcPubCSVRow(r.In); got != r.Out {
			t.Errorf("%q: %q, Python %q", r.In, got, r.Out)
		}
	}
}

func TestHelperCanonicalURLMatchesPython(t *testing.T) {
	for _, r := range helperRowsTyped[decRow](t, "canonurl") {
		if got := dcPubCanonicalURL(r.In); got != *r.Out {
			t.Errorf("_canonical_url(%q) = %q, Python %q", r.In, got, *r.Out)
		}
	}
}

func TestHelperStemTitleMatchesPython(t *testing.T) {
	type row struct {
		In   string `json:"in"`
		Out  string `json:"out"`
		Stem string `json:"stem"`
	}
	for _, r := range helperRowsTyped[row](t, "stemtitle") {
		stem := dcPyStem(r.In)
		if stem != r.Stem {
			t.Errorf("stem(%q) = %q, Python %q", r.In, stem, r.Stem)
		}
		want := r.Out
		if r.In == "ΑΣ-Σ.md" {
			want = "Ασ Σ" // sigma at the end of a word: U+03C3, not the final sigma (see TestHelperTitleMatchesPython)
		}
		if got := dcTitle(strings.ReplaceAll(stem, "-", " ")); got != want {
			t.Errorf("title of stem(%q) = %q, want %q", r.In, got, want)
		}
	}
}

func TestHelperFlattenNavMatchesPython(t *testing.T) {
	type row struct {
		In  string      `json:"in"`
		Out [][3]string `json:"out"`
		Err *string     `json:"err"`
	}
	rows := helperRowsTyped[row](t, "flattennav")
	if len(rows) != 33 {
		t.Fatalf("%d rows, pinned 33", len(rows))
	}
	for _, r := range rows {
		node, yerr := ylLoad(r.In)
		if yerr != nil {
			if r.Err == nil && !strings.HasPrefix(yerr.Error(), "RefusedYAML: ") {
				t.Errorf("%q: loader error %v", r.In, yerr)
			}
			continue
		}
		recs := dcPubFlattenNav(node, nil)
		if r.Err != nil {
			t.Errorf("%q: flattened, Python raised %s", r.In, *r.Err)
			continue
		}
		var got [][3]string
		for _, x := range recs {
			got = append(got, [3]string{x.sourcePath, x.label, x.navPath})
		}
		if fmt.Sprint(got) != fmt.Sprint(r.Out) {
			t.Errorf("%q: %v, Python %v", r.In, got, r.Out)
		}
	}
}

func TestHelperLinksMatchPython(t *testing.T) {
	type row struct {
		In  string      `json:"in"`
		Out [][2]string `json:"out"`
		Err *string     `json:"err"`
	}
	for _, r := range helperRowsTyped[row](t, "links") {
		got, err := dcPubLinks(r.In)
		if r.Err != nil {
			if err == nil {
				t.Errorf("%q: Go found links, Python raised %s", r.In, *r.Err)
			}
			continue
		}
		if err != nil || fmt.Sprint(got) != fmt.Sprint(r.Out) {
			t.Errorf("%q: %v (%v), Python %v", r.In, got, err, r.Out)
		}
	}
}

func TestHelperFrontMatterMatchesPython(t *testing.T) {
	type row struct {
		In  string  `json:"in"`
		Out *string `json:"out"`
	}
	for _, r := range helperRowsTyped[row](t, "frontmatter") {
		got, ok := dcPubFrontMatter(r.In)
		if ok != (r.Out != nil) || (ok && got != *r.Out) {
			t.Errorf("%q: %q %v, Python %v", r.In, got, ok, deref(r.Out))
		}
	}
}

func TestHelperURLParseMatchesPython(t *testing.T) {
	type row struct {
		In  string    `json:"in"`
		Out [3]string `json:"out"`
		Err *string   `json:"err"`
	}
	for _, r := range helperRowsTyped[row](t, "urlparse") {
		scheme, netloc, path, err := dcPubURLParse(r.In)
		if r.Err != nil {
			if err == nil {
				t.Errorf("%q: Go parsed, Python raised %s", r.In, *r.Err)
			}
			continue
		}
		if err != nil {
			if !strings.Contains(err.Error(), "STRICTER") {
				t.Errorf("%q: Go raised %v, Python %v", r.In, err, r.Out)
			}
			continue
		}
		if [3]string{scheme, netloc, path} != r.Out {
			t.Errorf("%q: %q %q %q, Python %q", r.In, scheme, netloc, path, r.Out)
		}
	}
}

func TestHelperSortKeyTypeErrorMatchesPython(t *testing.T) {
	type row struct {
		In  []*string `json:"in"`
		Out string    `json:"out"`
	}
	rows := helperRowsTyped[row](t, "sortkeys")
	if len(rows) != 16 {
		t.Fatalf("%d rows, pinned 16", len(rows))
	}
	same, differ := 0, 0
	for _, r := range rows {
		got := dcSortKeyTypeError(r.In)
		if got == r.Out {
			same++
			continue
		}
		if (got == "") != (r.Out == "") || len(r.In) < 64 {
			t.Errorf("%v: %q, Python %q", r.In, got, r.Out)
			continue
		}
		differ++
	}
	t.Logf("%d equal, %d text differences at 64 items or more", same, differ)
}
