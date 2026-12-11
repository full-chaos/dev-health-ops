package docstools

import (
	"bytes"
	"fmt"
	"testing"
)

const ivRecordedUsage = "usage: validate-inventory-review [-h] [--generated-json GENERATED_JSON]\n" +
	"                                 [--inventory-dir INVENTORY_DIR]\n" +
	"                                 [--ia-dir IA_DIR]\n"

const ivRecordedHelp = ivRecordedUsage + "\noptions:\n" +
	"  -h, --help            show this help message and exit\n" +
	"  --generated-json GENERATED_JSON\n" +
	"  --inventory-dir INVENTORY_DIR\n" +
	"  --ia-dir IA_DIR\n"

// The argument parsing of validate-inventory-review against Python 3.14.7 argparse: one row per outcome class (the
// defaults, a value, a missing value, an abbreviation, an ambiguous abbreviation, help in every spelling, an explicit
// argument to help, an unknown option, a positional, the `--` marker, dash-led values). Each row is the answer of
// argparse as recorded for that vector. A name abbreviated is refused or accepted as Python 3.14.7 does. The help and
// usage text are the recorded Python text, held here, so a change of ivHelp or ivUsage fails the test.
func TestValidateInventoryArgparseMatchesPython(t *testing.T) {
	for _, row := range []struct {
		argv   []string
		rc     int
		help   bool
		errMsg string
		values []string
	}{
		{argv: []string{}, rc: 0, values: []string{".build/documentation-inventory.json", "docs-data/inventory", "docs-data/ia"}},
		{argv: []string{""}, rc: 2, errMsg: "unrecognized arguments: \n"},
		{argv: []string{"-"}, rc: 2, errMsg: "unrecognized arguments: -\n"},
		{argv: []string{"--"}, rc: 2, errMsg: "unrecognized arguments: --\n"},
		{argv: []string{"-h"}, rc: 0, help: true},
		{argv: []string{"-x"}, rc: 2, errMsg: "unrecognized arguments: -x\n"},
		{argv: []string{"-1"}, rc: 2, errMsg: "unrecognized arguments: -1\n"},
		{argv: []string{"-="}, rc: 2, errMsg: "ambiguous option: -= could match -h, --help, --generated-json, --inventory-dir, --ia-dir\n"},
		{argv: []string{"--=x"}, rc: 2, errMsg: "ambiguous option: --=x could match --help, --generated-json, --inventory-dir, --ia-dir\n"},
		{argv: []string{"--g"}, rc: 2, errMsg: "argument --generated-json: expected one argument\n"},
		{argv: []string{"-hh"}, rc: 0, help: true},
		{argv: []string{"-hx"}, rc: 0, help: true},
		{argv: []string{"-h="}, rc: 2, errMsg: "argument -h/--help: ignored explicit argument ''\n"},
		{argv: []string{"-h-"}, rc: 2, errMsg: "argument -h/--help: ignored explicit argument '-'\n"},
		{argv: []string{"-hhh"}, rc: 0, help: true},
		{argv: []string{"--ia="}, rc: 0, values: []string{".build/documentation-inventory.json", "docs-data/inventory", "."}},
		{argv: []string{"--", ""}, rc: 2, errMsg: "unrecognized arguments: -- \n"},
		{argv: []string{"", "-h"}, rc: 0, help: true},
		{argv: []string{"--ia=v"}, rc: 0, values: []string{".build/documentation-inventory.json", "docs-data/inventory", "v"}},
		{argv: []string{"--g", ""}, rc: 0, values: []string{".", "docs-data/inventory", "docs-data/ia"}},
		{argv: []string{"--g", "/"}, rc: 0, values: []string{"/", "docs-data/inventory", "docs-data/ia"}},
		{argv: []string{"--g", "-1"}, rc: 0, values: []string{"-1", "docs-data/inventory", "docs-data/ia"}},
		{argv: []string{"--g", "-a b"}, rc: 0, values: []string{"-a b", "docs-data/inventory", "docs-data/ia"}},
		{argv: []string{"--i"}, rc: 2, errMsg: "ambiguous option: --i could match --inventory-dir, --ia-dir\n"},
		{argv: []string{"--inventory-dir"}, rc: 2, errMsg: "argument --inventory-dir: expected one argument\n"},
		{argv: []string{"--ia-dir"}, rc: 2, errMsg: "argument --ia-dir: expected one argument\n"},
		{argv: []string{"--x"}, rc: 2, errMsg: "unrecognized arguments: --x\n"},
		{argv: []string{"--help=x"}, rc: 2, errMsg: "argument -h/--help: ignored explicit argument 'x'\n"},
		{argv: []string{"--bogus"}, rc: 2, errMsg: "unrecognized arguments: --bogus\n"},
		{argv: []string{"--generated-json=a"}, rc: 0, values: []string{"a", "docs-data/inventory", "docs-data/ia"}},
		{argv: []string{"--generated-json", "a", "--inventory-dir", "b", "--ia-dir", "c"}, rc: 0, values: []string{"a", "b", "c"}},
		{argv: []string{"--generated-json", "a", "x"}, rc: 2, errMsg: "unrecognized arguments: x\n"},
	} {
		var stdout, stderr bytes.Buffer
		vals, rc, done := ivParseArgs(row.argv, &stdout, &stderr)
		wantOut, wantErr := "", ""
		if row.help {
			wantOut = ivRecordedHelp
		}
		if row.errMsg != "" {
			wantErr = ivRecordedUsage + "validate-inventory-review: error: " + row.errMsg
		}
		var got []string
		if !done {
			got = vals
		}
		if rc != row.rc || stdout.String() != wantOut || stderr.String() != wantErr || !equalStrings(got, row.values) {
			t.Errorf("argv %q: rc %d stdout %q stderr %q values %q; want rc %d help %v error %q values %q",
				row.argv, rc, stdout.String(), stderr.String(), got, row.rc, row.help, row.errMsg, row.values)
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
