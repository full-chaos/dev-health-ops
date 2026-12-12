package docstools_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// docs-guards.yml runs each Go verb on the built site, behind the Go toolchain step.
func TestDocsGuardsWorkflowRunsTheGoVerbs(t *testing.T) {
	root := driftRepoRoot(t)
	raw, err := os.ReadFile(filepath.Join(root, ".github/workflows/docs-guards.yml"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	for _, want := range []string{
		"actions/setup-go@",
		"cigate docs check-built-site-links \\\n            --site-dir .build/docs",
		"cigate docs check-docs-search \\\n            --site-dir .build/docs",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("docs-guards.yml does not hold %q", want)
		}
	}
	cf, err := os.ReadFile(filepath.Join(root, ".github/workflows/docs-cloudflare.yml"))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(string(cf), "actions/setup-go@"); got < 2 {
		t.Errorf("docs-cloudflare.yml has %d Go toolchain steps, want at least 2 (preview and production builds run the Go verbs)", got)
	}
}
