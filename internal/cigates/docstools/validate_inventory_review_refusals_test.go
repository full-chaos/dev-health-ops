package docstools_test

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The refusal inventory of validate-inventory-review: every line of the frozen Python script that can refuse (a
// raise, an open/read/decode, a subscript, a .strip() on a csv value, a glob, argparse) is a row of
// testdata/refusals/validate-inventory-review.tsv naming the parity cases or Go tests that answer it.
var ivRefusalSite = regexp.MustCompile(`raise |SystemExit|\.open\(|DictReader\(|for row in rows:|dict\(row\)|" \| "\.join\(|Counter\(|\brow\[|\brow\.get\([^)]*\)\.strip\(|\.glob\(|sorted\((classifications|artifact_types)|\.read_bytes\(|\.read_text\(|json\.loads\(|factual\[|committed\[|len\((committed|factual_rows)|with_suffix\(|with_name\(|\.write_text\(|parse_args\(`)

// runCigate runs the built cigate binary in the current directory.
func runCigate(t *testing.T) func(args ...string) (int, string, string) {
	bin := liveCigate(t)
	return func(args ...string) (int, string, string) {
		cmd := exec.Command(bin, append([]string{"docs"}, args...)...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		err := cmd.Run()
		var exit *exec.ExitError
		if err != nil && !errors.As(err, &exit) {
			t.Fatal(err)
		}
		return cmd.ProcessState.ExitCode(), stdout.String(), stderr.String()
	}
}

const ivGenerated = ".build/documentation-inventory.json"

// ivLiveTree is val-ok's inputs, padded to the reviewed sizes, in a fresh work directory (the current directory).
func ivLiveTree(t *testing.T) string {
	t.Helper()
	base, err := filepath.Abs(filepath.Join("testdata", "parity", "val-ok"))
	if err != nil {
		t.Fatal(err)
	}
	work := t.TempDir()
	in := filepath.Join(base, "in")
	_ = filepath.Walk(in, func(path string, info os.FileInfo, err error) error {
		if err == nil && info.Mode().IsRegular() {
			rel, _ := filepath.Rel(in, path)
			writeTree(t, filepath.Join(work, caseRel(rel)), mustRead(t, path), 0o644)
		}
		return nil
	})
	ivPadCase(t, base, work)
	t.Chdir(work)
	return work
}

func ivSetJSON(t *testing.T, text string) {
	t.Helper()
	for _, rel := range []string{ivGenerated, "docs-data/inventory/documentation-inventory.json"} {
		writeTree(t, rel, text, 0o644)
	}
}

// What Python 3.14.7 (and 3.12.3, the same) printed for each of these is in the comment of the row (recorded once by hand; a mode 000 file
// cannot be a recorded case).
func TestValidateInventoryUnreadableInputs(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a mode 000 file")
	}
	for _, c := range []struct{ name, path, want string }{
		{"generated json", ivGenerated, "PermissionError: [Errno 13] Permission denied: '.build/documentation-inventory.json'\n"},
		{"disposition", "docs-data/inventory/disposition-matrix.tsv", "PermissionError: [Errno 13] Permission denied: 'docs-data/inventory/disposition-matrix.tsv'\n"},
		{"split file", "docs-data/inventory/ops-a.tsv", "PermissionError: [Errno 13] Permission denied: 'docs-data/inventory/ops-a.tsv'\n"},
		// Python's glob swallows the PermissionError of scandir: no IA URL is approved.
		{"ia dir", "docs-data/ia", "ValueError: Inventory review failed:\nfull-chaos/dev-health-ops:docs/index.md targets non-IA URL /\nfull-chaos/dev-health-web:app/page.tsx targets non-IA URL /guide/\n"},
	} {
		t.Run(c.name, func(t *testing.T) {
			work := ivLiveTree(t)
			path := filepath.Join(work, c.path)
			if err := os.Chmod(path, 0); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(path, 0o755) })
			code, stdout, stderr := runCigate(t)("validate-inventory-review")
			if code != 1 || stdout != "" || stderr != c.want {
				t.Errorf("rc %d stdout %q stderr %q; Python rc 1, no stdout, stderr %q", code, stdout, stderr, c.want)
			}
		})
	}
}

// The JSON reader of the inventory is the one of the search check (encoding/json, CHAOS-15213 slice C2): a lone
// surrogate escape reads as U+FFFD and nesting up to 500 levels is read, as in Python; nesting deeper than 500 and a
// NaN are refused.
func TestValidateInventoryJSONReader(t *testing.T) {
	base := func(t *testing.T) string { ivLiveTree(t); return mustRead(t, ivGenerated) }
	for _, c := range []struct {
		name, want string
		code       int
		edit       func(s string) string
	}{
		{"lone surrogate in a written field", "Committed snapshot is stale", 1, func(s string) string {
			return strings.Replace(s, "plain note", `plain \ud800 note`, 1)
		}},
		{"lone surrogate in an unwritten key", "Validated 4 factual ops rows", 0, func(s string) string {
			return strings.Replace(s, `"counts": {}`, `"counts": {"x": "\ud800"}`, 1)
		}},
		{"nesting of 300 levels", "Validated 4 factual ops rows", 0, func(s string) string {
			return strings.Replace(s, `"counts": {}`, `"counts": `+strings.Repeat("[", 300)+strings.Repeat("]", 300), 1)
		}},
		{"nesting deeper than 500", "JSON nesting deeper than 500 is refused", 1, func(s string) string {
			return strings.Replace(s, `"counts": {}`, `"counts": `+strings.Repeat("[", 600)+strings.Repeat("]", 600), 1)
		}},
		{"NaN in an unwritten key", "JSONDecodeError", 1, func(s string) string {
			return strings.Replace(s, `"counts": {}`, `"counts": {"x": NaN}`, 1)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			run := runCigate(t)
			ivSetJSON(t, c.edit(base(t)))
			code, stdout, stderr := run("validate-inventory-review")
			if code != c.code || !strings.Contains(stdout+stderr, c.want) {
				t.Errorf("rc %d stdout %q stderr %q; want rc %d holding %q", code, stdout, stderr, c.code, c.want)
			}
		})
	}
}

// Shapes the port refuses although Python went on (or refused with a different message); README "Stricter than
// Python". Each refuses with exit 1, no stdout and one stricter-refusal line on stderr.
func TestValidateInventoryStricterThanPython(t *testing.T) {
	base := func(t *testing.T) string { ivLiveTree(t); return mustRead(t, ivGenerated) }
	for _, c := range []struct {
		name, python string
		edit         func(t *testing.T, text string)
	}{
		{"classification None next to str", "rc 1, TypeError: '<' not supported between instances of 'NoneType' and 'str'", func(t *testing.T, s string) {
			ivSetJSON(t, strings.Replace(s, `"publication_classification": "excluded-internal"`, `"publication_classification": null`, 1))
		}},
		{"numeric artifact types", "sorts them; rc 0 when the snapshots match", func(t *testing.T, s string) {
			for _, ty := range []string{`"markdown-page"`, `"tooling"`, `"external-gap"`} {
				s = strings.ReplaceAll(s, `"artifact_type": `+ty, `"artifact_type": 3`)
			}
			ivSetJSON(t, strings.Replace(s, `"artifact_type": 3`, `"artifact_type": 1`, 1))
		}},
		{"rows a str", "rc 1, ValueError: dictionary update sequence element #0 has length 1; 2 is required", func(t *testing.T, s string) {
			ivSetJSON(t, `{"row_count": 2, "rows": "ab"}`+"\n")
		}},
		{"rows an empty str", "rc 0 when the snapshots match", func(t *testing.T, s string) {
			ivSetJSON(t, `{"row_count": 0, "rows": ""}`+"\n")
		}},
		{"rows an object", "iterates its keys", func(t *testing.T, s string) {
			ivSetJSON(t, `{"row_count": 1, "rows": {"ab": 1}}`+"\n")
		}},
		{"row a list of pairs", "dict() of the pairs", func(t *testing.T, s string) {
			s = strings.Replace(s, `"row_count": 4`, `"row_count": 5`, 1)
			ivSetJSON(t, strings.Replace(s, `"rows": [`, `"rows": [[["source_repo", "x"]],`, 1))
		}},
		{"non-UTF-8 IA file name the glob matches", "rc 0", func(t *testing.T, s string) {
			writeTree(t, "docs-data/ia/\xff.tsv", "url\n/x/\n", 0o644)
		}},
		{"non-UTF-8 split file name the glob matches", "rc 0", func(t *testing.T, s string) {
			writeTree(t, "docs-data/inventory/ops-\xff\xfe.tsv", "x\n", 0o644)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.edit(t, base(t))
			code, stdout, stderr := runCigate(t)("validate-inventory-review")
			if code != 1 || stdout != "" || strings.Count(stderr, "\n") != 1 || !strings.HasPrefix(stderr, "cigate: refused (stricter than the Python checker): ") {
				t.Errorf("rc %d stdout %q stderr %q; want rc 1, no stdout, one stricter-refusal line (Python: %s)", code, stdout, stderr, c.python)
			}
		})
	}
}
