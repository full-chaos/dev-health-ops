package docstools_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func driftRepoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found above the test directory")
		}
		dir = parent
	}
}

func TestCandidateFactsGuardIsTheGoVerb(t *testing.T) {
	root := driftRepoRoot(t)
	for _, rel := range []string{".github/workflows/docs-drift.yml", "internal/cigates/docsbuild/docsbuild.go"} {
		raw, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), "check-candidate-facts") {
			t.Errorf("%s does not run `cigate docs check-candidate-facts`", rel)
		}
	}
}
