package docstools_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/full-chaos/dev-health-ops/internal/jobs/workgraph/units"
)

// The refusal inventory of check-candidate-facts: every site of the Python script that refuses (a raise, an exit, a
// stdlib call that can fail, a caught exception) is a row of testdata/refusals/check-candidate-facts.tsv, and the row
// names the Go answer: parity cases replayed through the built cigate binary, or a named Go test. A Python refusal with
// no row fails here, so a port cannot drop one unnoticed.

var refusalSite = regexp.MustCompile(`raise |SystemExit|sys\.exit|\.read_text\(|ast\.parse\(|\.is_file\(|return 1|^\s*except `)

type refusalRow struct{ kind, refs string }

func buildCigate(t *testing.T) string {
	t.Helper()
	root := driftRepoRoot(t)
	bin := filepath.Join(t.TempDir(), "cigate")
	trackRepoHere(t)
	cmd := exec.Command("go", "build", "-trimpath", "-mod=readonly", "-o", bin, "./cmd/cigate")
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build cigate: %v\n%s", err, out)
	}
	return bin
}

func TestCandidateFactsRegistryIsCompiledAndShaped(t *testing.T) {
	key := regexp.MustCompile("^[a-z][a-z_]*(?:\\.[a-z][a-z_]*)?$")
	themes := map[string]bool{}
	for _, theme := range units.SortedThemes {
		if !utf8.ValidString(theme) || !key.MatchString(theme) || strings.Contains(theme, ".") || themes[theme] {
			t.Errorf("theme %q is not a unique plain key", theme)
		}
		themes[theme] = true
	}
	if len(themes) == 0 {
		t.Fatal("no themes")
	}
	seen := map[string]bool{}
	for _, sub := range units.SortedSubcategories {
		theme, _, dotted := strings.Cut(sub, ".")
		if !key.MatchString(sub) || !dotted || !themes[theme] || seen[sub] {
			t.Errorf("subcategory %q is not a unique key of a known theme", sub)
		}
		seen[sub] = true
	}
	if len(seen) == 0 {
		t.Fatal("no subcategories")
	}
}

func TestCandidateFactsUnreadablePage(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a mode 000 file")
	}
	work := t.TempDir()
	page := filepath.Join(work, "docs", "reference", "taxonomies", "investment.md")
	if err := os.MkdirAll(filepath.Dir(page), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(page, []byte("`risk`\n"), 0o000); err != nil {
		t.Fatal(err)
	}
	t.Chdir(work)
	code, stdout, stderr := runDocs("check-candidate-facts")
	if code != 1 || stdout != "" || !strings.HasPrefix(stderr, "OSError: ") {
		t.Errorf("unreadable page: exit %d, stdout %q, stderr %q; want exit 1, no stdout, an OSError line", code, stdout, stderr)
	}
}
