package docstools_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// parityVerbs are the verbs that keep recorded parity pairs, listed apart from testdata/parity so a dropped case
// cannot shrink the list: each needs one ok pair (rc 0) and one refusal pair (rc not 0).
var parityVerbs = []string{
	"check-built-site-links",
	"check-candidate-facts",
	"check-code-prerequisites",
	"check-docs-accessibility",
	"check-docs-links",
	"check-docs-search",
	"check-external-links",
	"check-freshness",
	"check-investment-drift",
	"check-queue-mapping-drift",
	"gen-queue-mapping",
	"gen-taxonomy",
	"validate-inventory-review",
	"validate-publication",
}

// parityVerbGaps names each listed verb that the recorded cases under root leave without an ok or a refusal pair.
func parityVerbGaps(t *testing.T, root string) []string {
	t.Helper()
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	ok := map[string]bool{}
	refused := map[string]bool{}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		verb, _, _ := strings.Cut(mustRead(t, filepath.Join(root, e.Name(), "args")), "\n")
		if strings.TrimSpace(mustRead(t, filepath.Join(root, e.Name(), "rc"))) == "0" {
			ok[verb] = true
		} else {
			refused[verb] = true
		}
	}
	var gaps []string
	for _, v := range parityVerbs {
		if !ok[v] {
			gaps = append(gaps, v+": no ok pair")
		}
		if !refused[v] {
			gaps = append(gaps, v+": no refusal pair")
		}
	}
	return gaps
}

func TestParityPairsKeepAnOkAndARefusalPerVerb(t *testing.T) {
	if gaps := parityVerbGaps(t, filepath.Join("testdata", "parity")); len(gaps) > 0 {
		t.Fatalf("the recorded parity pairs miss:\n%s", strings.Join(gaps, "\n"))
	}
}

func TestParityVerbGapsNamesARemovedOutcome(t *testing.T) {
	root := t.TempDir()
	mk := func(name, verb, rc string) {
		dir := filepath.Join(root, name)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "args"), []byte(verb+"\n--flag\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "rc"), []byte(rc+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, v := range parityVerbs {
		mk(v+"-ok", v, "0")
		mk(v+"-refused", v, "1")
	}
	if gaps := parityVerbGaps(t, root); len(gaps) != 0 {
		t.Fatalf("a full set reads as gaps: %v", gaps)
	}
	for _, name := range []string{"validate-publication-ok", "gen-taxonomy-refused"} {
		if err := os.RemoveAll(filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
	}
	got := strings.Join(parityVerbGaps(t, root), "\n")
	want := "gen-taxonomy: no refusal pair\nvalidate-publication: no ok pair"
	if got != want {
		t.Fatalf("gaps = %q, want %q", got, want)
	}
}
