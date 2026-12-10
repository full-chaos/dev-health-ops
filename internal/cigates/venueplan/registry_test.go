package venueplan_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/venueplan"
)

// writeArchive writes the "-- path --" sections of a case archive under dir.
func writeArchive(t *testing.T, archive, dir string) {
	t.Helper()
	var name string
	var body strings.Builder
	flush := func() {
		if name != "" {
			writeFile(t, filepath.Join(dir, filepath.FromSlash(name)), body.String())
		}
		body.Reset()
	}
	for _, line := range strings.SplitAfter(archive, "\n") {
		trimmed := strings.TrimSuffix(line, "\n")
		if strings.HasPrefix(trimmed, "-- ") && strings.HasSuffix(trimmed, " --") && len(trimmed) > 6 {
			flush()
			name = strings.TrimSuffix(strings.TrimPrefix(trimmed, "-- "), " --")
			continue
		}
		if name != "" {
			body.WriteString(line)
		}
	}
	flush()
}

var registryKinds = map[string]func(root string, stdout, stderr io.Writer) int{
	"registry": venueplan.CheckRegistry,
	"rows":     venueplan.WriteRegistryRows,
	"triggers": venueplan.WriteTriggerRows,
}

// The Go registry check prints what the deleted shell check printed, byte for byte, with the same exit code: the cross-
// check of ci/venue_oracle_registry.d/ against discovery by structure and by name, the proof reach of every run row, the
// trigger rows, and the two row readers, on 43 scratch trees (testdata/registry/*.txtar), each a planted defect or its
// passing baseline. testdata/registry/expected.tsv holds the old outputs' sizes and sha256 (see its header).
func TestRegistryCheckMatchesTheRecordedShellCheck(t *testing.T) {
	t.Parallel()
	dir := filepath.Join("testdata", "registry")
	raw, err := os.ReadFile(filepath.Join(dir, "expected.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	type want struct{ kind, rc, outSize, outSum, errSize, errSum string }
	byCase := map[string][]want{}
	for _, line := range strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 7 || registryKinds[f[1]] == nil {
			t.Fatalf("expected.tsv row %q: want case, kind, exit code, stdout bytes, stdout sha256, stderr bytes, stderr sha256", line)
		}
		byCase[f[0]] = append(byCase[f[0]], want{f[1], f[2], f[3], f[4], f[5], f[6]})
	}
	var names []string
	for name := range byCase {
		names = append(names, name)
	}
	sort.Strings(names)
	if len(names) != 43 {
		t.Fatalf("expected.tsv holds %d cases, want 43", len(names))
	}
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			archive, err := os.ReadFile(filepath.Join(dir, name+".txtar"))
			if err != nil {
				t.Fatal(err)
			}
			root := t.TempDir()
			writeArchive(t, string(archive), root)
			if len(byCase[name]) != 3 {
				t.Fatalf("%d kinds recorded, want registry, rows and triggers", len(byCase[name]))
			}
			for _, w := range byCase[name] {
				var out, errb bytes.Buffer
				rc := registryKinds[w.kind](root, &out, &errb)
				gotOut := strings.ReplaceAll(out.String(), root, "ROOT")
				gotErr := strings.ReplaceAll(errb.String(), root, "ROOT")
				outSum, errSum := sha256.Sum256([]byte(gotOut)), sha256.Sum256([]byte(gotErr))
				if strconv.Itoa(rc) != w.rc || strconv.Itoa(len(gotOut)) != w.outSize || hex.EncodeToString(outSum[:]) != w.outSum ||
					strconv.Itoa(len(gotErr)) != w.errSize || hex.EncodeToString(errSum[:]) != w.errSum {
					t.Errorf("%s: exit %d, stdout %d bytes, stderr %d bytes; the shell check: exit %s, stdout %s bytes, stderr %s bytes\n--- stdout\n%s--- stderr\n%s", w.kind, rc, len(gotOut), len(gotErr), w.rc, w.outSize, w.errSize, gotOut, gotErr)
				}
			}
		})
	}
}

// The real tree passes the registry check, which counts every registry row and every declared trigger path.
func TestRegistryCheckPassesOnTheRealTree(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	count := func(glob string) int {
		files, _ := filepath.Glob(glob)
		n := 0
		for _, f := range files {
			b, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			for _, l := range strings.Split(string(b), "\n") {
				if strings.TrimSpace(l) != "" && !strings.HasPrefix(l, "#") {
					n++
				}
			}
		}
		return n
	}
	rows := count(filepath.Join(root, "ci", "venue_oracle_registry.d", "*.tsv"))
	triggers := count(filepath.Join(root, "ci", "venue_oracle_triggers.d", "*.tsv"))
	if rows < 45 {
		t.Fatalf("only %d registry rows: an empty or truncated registry cannot read as covered", rows)
	}
	var out, errb bytes.Buffer
	if rc := venueplan.CheckRegistry(root, &out, &errb); rc != 0 {
		t.Fatalf("exit %d:\n%s%s", rc, errb.String(), out.String())
	}
	for _, want := range []string{
		"venue-oracle-registry: " + strconv.Itoa(rows) + " registered test(s), all found by discovery and by name\n",
		"venue-oracle-triggers: " + strconv.Itoa(triggers) + " declared path(s), each for a registered run row and present in the tree\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("stdout lacks %q:\n%s", want, out.String())
		}
	}
}

// A root given with a trailing slash reads the same tree: the walk, the proof files and the package keys use one form of it.
func TestRegistryCheckAcceptsARootWithATrailingSlash(t *testing.T) {
	t.Parallel()
	archive, err := os.ReadFile(filepath.Join("testdata", "registry", "registry-baseline-passes.txtar"))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	writeArchive(t, string(archive), root)
	var out, errb bytes.Buffer
	if rc := venueplan.CheckRegistry(root+"/", &out, &errb); rc != 0 || !strings.Contains(out.String(), "venue-oracle-registry: 5 registered test(s)") {
		t.Fatalf("exit %d:\n%s%s", rc, out.String(), errb.String())
	}
}

// A dangling entry of a table directory is skipped, as the shell's [ -e ] || continue skipped it: it is neither a stray
// entry nor an empty file.
func TestTableReadersSkipADanglingEntry(t *testing.T) {
	t.Parallel()
	archive, err := os.ReadFile(filepath.Join("testdata", "registry", "triggers-good-row-passes.txtar"))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	writeArchive(t, string(archive), root)
	for _, link := range []string{"ci/venue_oracle_registry.d/internal__missing.tsv", "ci/venue_oracle_triggers.d/internal__missing.tsv", "ci/venue_oracle_triggers.d/stray"} {
		if err := os.Symlink(filepath.Join(root, "missing.tsv"), filepath.Join(root, filepath.FromSlash(link))); err != nil {
			t.Fatal(err)
		}
	}
	for kind, verb := range registryKinds {
		var out, errb bytes.Buffer
		if rc := verb(root, &out, &errb); rc != 0 || errb.Len() != 0 {
			t.Errorf("%s: exit %d, stderr %q", kind, rc, errb.String())
		}
	}
}
