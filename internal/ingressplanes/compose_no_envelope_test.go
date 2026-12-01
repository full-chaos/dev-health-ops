package ingressplanes

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var envelopeKeyFileRef = regexp.MustCompile(`envelope_keys|envelope-keys-init|GO_API_ENVELOPE_`)

// TestComposeHasNoEnvelopeKeyFiles: no compose stack or stack script generates, mounts or names the
// envelope key files. The envelope class is retired; the only key a stack writes is auth-service's.
func TestComposeHasNoEnvelopeKeyFiles(t *testing.T) {
	files := []string{composeFilePath, "ci/lib/go_api_prove_e2e.sh"}
	overrides, err := filepath.Glob(repoFile(t, "ci/*.override.yml"))
	if err != nil || len(overrides) == 0 {
		t.Fatalf("no override files found (err %v): the cell would compare nothing", err)
	}
	for _, path := range overrides {
		files = append(files, filepath.ToSlash(filepath.Join("ci", filepath.Base(path))))
	}
	for _, name := range files {
		text, err := os.ReadFile(repoFile(t, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		for i, line := range strings.Split(string(text), "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "#") {
				continue
			}
			if m := envelopeKeyFileRef.FindString(line); m != "" {
				t.Errorf("%s:%d names %s: no envelope key file in a stack", name, i+1, m)
			}
		}
	}
}
