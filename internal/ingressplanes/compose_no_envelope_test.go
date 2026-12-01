package ingressplanes

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

var envelopeKeyFileRef = regexp.MustCompile(`envelope_keys|envelope-keys-init|GO_API_ENVELOPE_`)

// TestComposeHasNoEnvelopeKeyFiles: no compose stack or stack script generates, mounts or names the
// envelope key files. The envelope class is retired; the only key a stack writes is auth-service's.
func TestComposeHasNoEnvelopeKeyFiles(t *testing.T) {
	files := []string{
		composeFilePath,
		"ci/lib/go_api_prove_e2e.sh",
		"ci/auth_compose_proof.override.yml",
		"ci/auth_corpus_external.acp.override.yml",
		"ci/auth_corpus_external.override.yml",
		"ci/auth_session_issue_workload.override.yml",
		"ci/auth_webproof_compose.override.yml",
		"ci/go_workers_compose_proof.override.yml",
		"deploy/go-api/compose-query-api.yml",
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
