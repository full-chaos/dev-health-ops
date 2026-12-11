package docstools

import (
	"bytes"
	"fmt"
	"testing"
)

const ivUsageText = "usage: cigate docs validate-inventory-review [--generated-json GENERATED_JSON] [--inventory-dir INVENTORY_DIR] [--ia-dir IA_DIR]\n" +
	"cigate docs validate-inventory-review: error: "

const ivArgvRows = 34

// The argument parsing of validate-inventory-review (dcParseFlags, CHAOS-15213 slice C3): one row per outcome class: the
// defaults, a value, "--name=value", a missing value, a value that is empty or starts with "-" (including "-h" and "--"
// after an option), a repeated option (the last wins), an abbreviation, "-h" and "--help", a positional argument and
// the "--" marker. Each error is exit 2 and the whole usage and error text on stderr; nothing is written to stdout.
func TestValidateInventoryArgumentParsing(t *testing.T) {
	defaults := []string{".build/documentation-inventory.json", "docs-data/inventory", "docs-data/ia"}
	rows := []struct {
		argv   []string
		rc     int
		errMsg string
		values []string
	}{
		{argv: []string{}, rc: 0, values: defaults},
		{argv: []string{""}, rc: 2, errMsg: "unrecognized arguments: \n"},
		{argv: []string{"-"}, rc: 2, errMsg: "unrecognized arguments: -\n"},
		{argv: []string{"--"}, rc: 2, errMsg: "unrecognized arguments: --\n"},
		{argv: []string{"-h"}, rc: 2, errMsg: "unrecognized arguments: -h\n"},
		{argv: []string{"--help"}, rc: 2, errMsg: "unrecognized arguments: --help\n"},
		{argv: []string{"--help=x"}, rc: 2, errMsg: "unrecognized arguments: --help=x\n"},
		{argv: []string{"-x"}, rc: 2, errMsg: "unrecognized arguments: -x\n"},
		{argv: []string{"--bogus"}, rc: 2, errMsg: "unrecognized arguments: --bogus\n"},
		{argv: []string{"--g", "x"}, rc: 2, errMsg: "unrecognized arguments: --g\n"},
		{argv: []string{"--i"}, rc: 2, errMsg: "unrecognized arguments: --i\n"},
		{argv: []string{"--ia="}, rc: 2, errMsg: "unrecognized arguments: --ia=\n"},
		{argv: []string{"--ia-dir="}, rc: 2, errMsg: "argument --ia-dir: expected one argument\n"},
		{argv: []string{"--generated-json"}, rc: 2, errMsg: "argument --generated-json: expected one argument\n"},
		{argv: []string{"--inventory-dir"}, rc: 2, errMsg: "argument --inventory-dir: expected one argument\n"},
		{argv: []string{"--ia-dir"}, rc: 2, errMsg: "argument --ia-dir: expected one argument\n"},
		{argv: []string{"--generated-json", "-h"}, rc: 2, errMsg: "argument --generated-json: expected one argument\n"},
		{argv: []string{"--generated-json", "--"}, rc: 2, errMsg: "argument --generated-json: expected one argument\n"},
		{argv: []string{"--inventory-dir", "-h"}, rc: 2, errMsg: "argument --inventory-dir: expected one argument\n"},
		{argv: []string{"--inventory-dir", "--"}, rc: 2, errMsg: "argument --inventory-dir: expected one argument\n"},
		{argv: []string{"--ia-dir", "-h"}, rc: 2, errMsg: "argument --ia-dir: expected one argument\n"},
		{argv: []string{"--ia-dir", "--"}, rc: 2, errMsg: "argument --ia-dir: expected one argument\n"},
		{argv: []string{"--generated-json", ""}, rc: 2, errMsg: "argument --generated-json: expected one argument\n"},
		{argv: []string{"--generated-json", "-1"}, rc: 2, errMsg: "argument --generated-json: expected one argument\n"},
		{argv: []string{"--generated-json", "-a b"}, rc: 2, errMsg: "argument --generated-json: expected one argument\n"},
		{argv: []string{"--generated-json", "a", "x"}, rc: 2, errMsg: "unrecognized arguments: x\n"},
		{argv: []string{"x", "--generated-json"}, rc: 2, errMsg: "unrecognized arguments: x\n"},
		{argv: []string{"--ia-dir=v"}, rc: 0, values: []string{defaults[0], defaults[1], "v"}},
		{argv: []string{"--generated-json", "/"}, rc: 0, values: []string{"/", defaults[1], defaults[2]}},
		{argv: []string{"--generated-json=a"}, rc: 0, values: []string{"a", defaults[1], defaults[2]}},
		{argv: []string{"--generated-json", "a", "--inventory-dir", "b", "--ia-dir", "c"}, rc: 0, values: []string{"a", "b", "c"}},
		{argv: []string{"--ia-dir", "c", "--ia-dir", "d"}, rc: 0, values: []string{defaults[0], defaults[1], "d"}},
		{argv: []string{"--inventory-dir", "x/", "--ia-dir", "./y"}, rc: 0, values: []string{defaults[0], "x", "y"}},
		{argv: []string{"--generated-json", "x//y.json"}, rc: 0, values: []string{"x/y.json", defaults[1], defaults[2]}},
	}
	if len(rows) != ivArgvRows {
		t.Fatalf("%d rows, pinned %d", len(rows), ivArgvRows)
	}
	for _, row := range rows {
		var stdout, stderr bytes.Buffer
		vals, rc, done := ivParseArgs(row.argv, &stdout, &stderr)
		wantErr := ""
		if row.errMsg != "" {
			wantErr = ivUsageText + row.errMsg
		}
		var got []string
		if !done {
			got = vals
		}
		if rc != row.rc || stdout.String() != "" || stderr.String() != wantErr || !equalStrings(got, row.values) {
			t.Errorf("argv %q: rc %d stdout %q stderr %q values %q; want rc %d error %q values %q",
				row.argv, rc, stdout.String(), stderr.String(), got, row.rc, row.errMsg, row.values)
		}
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// str(Path(p)), with_suffix(".tsv"), with_name(...) and Path(p) / name, as Python 3.14.7 printed them (3.12.3 differs
// on "x.": its suffix rule gave "x..tsv").
func TestValidateInventoryPathSemantics(t *testing.T) {
	const empty = "ValueError: PosixPath(%s) has an empty name"
	for _, c := range []struct{ in, str, suffix, name, join string }{
		{".build/documentation-inventory.json", ".build/documentation-inventory.json", ".build/documentation-inventory.tsv", ".build/documentation-inventory-summary.md", ".build/documentation-inventory.json/documentation-inventory.json"},
		{"a.b.json", "a.b.json", "a.b.tsv", "documentation-inventory-summary.md", "a.b.json/documentation-inventory.json"},
		{".hidden", ".hidden", ".hidden.tsv", "documentation-inventory-summary.md", ".hidden/documentation-inventory.json"},
		{"..", "..", "...tsv", "documentation-inventory-summary.md", "../documentation-inventory.json"},
		{"x/", "x", "x.tsv", "documentation-inventory-summary.md", "x/documentation-inventory.json"},
		{"/a/b.json", "/a/b.json", "/a/b.tsv", "/a/documentation-inventory-summary.md", "/a/b.json/documentation-inventory.json"},
		{"//a/b.json", "//a/b.json", "//a/b.tsv", "//a/documentation-inventory-summary.md", "//a/b.json/documentation-inventory.json"},
		{"///a/b", "/a/b", "/a/b.tsv", "/a/documentation-inventory-summary.md", "/a/b/documentation-inventory.json"},
		{"a", "a", "a.tsv", "documentation-inventory-summary.md", "a/documentation-inventory.json"},
		{".", ".", fmt.Sprintf(empty, "'.'"), fmt.Sprintf(empty, "'.'"), "documentation-inventory.json"},
		{"/", "/", fmt.Sprintf(empty, "'/'"), fmt.Sprintf(empty, "'/'"), "/documentation-inventory.json"},
		{"//", "//", fmt.Sprintf(empty, "'//'"), fmt.Sprintf(empty, "'//'"), "//documentation-inventory.json"},
		{"", ".", fmt.Sprintf(empty, "'.'"), fmt.Sprintf(empty, "'.'"), "documentation-inventory.json"},
		{"a//b/./c/", "a/b/c", "a/b/c.tsv", "a/b/documentation-inventory-summary.md", "a/b/c/documentation-inventory.json"},
		{"x.", "x.", "x.tsv", "documentation-inventory-summary.md", "x./documentation-inventory.json"},
		{".x.", ".x.", ".x.tsv", "documentation-inventory-summary.md", ".x./documentation-inventory.json"},
		{"a..", "a..", "a..tsv", "documentation-inventory-summary.md", "a../documentation-inventory.json"},
		{"...", "...", "....tsv", "documentation-inventory-summary.md", ".../documentation-inventory.json"},
		{"x..y", "x..y", "x..tsv", "documentation-inventory-summary.md", "x..y/documentation-inventory.json"},
	} {
		show := func(s string, err error) string {
			if err != nil {
				return err.Error()
			}
			return s
		}
		suffix := show(ivWithSuffix(c.in, ".tsv"))
		name := show(ivWithName(c.in, "documentation-inventory-summary.md"))
		if got := ivPath(c.in); got != c.str || suffix != c.suffix || name != c.name || ivJoin(c.in, "documentation-inventory.json") != c.join {
			t.Errorf("%q: str %q with_suffix %q with_name %q join %q; Python %q %q %q %q", c.in, got, suffix, name,
				ivJoin(c.in, "documentation-inventory.json"), c.str, c.suffix, c.name, c.join)
		}
	}
}
