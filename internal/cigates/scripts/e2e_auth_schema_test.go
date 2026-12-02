package scripts_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// The live e2e verifies its access token against a session row in the auth schema, and `dho migrate postgres` does
// not create that schema: the auth stack's `up` does (its auth-migrate steps). The runner must bring it up before it
// seeds a session and mints a token.
func TestLiveE2EAppliesTheAuthSchemaBeforeSeedingASession(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(root, "ci/run_live_backend_e2e.sh"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	migrate := strings.Index(text, `live_e2e_auth_stack.sh" up`)
	seed := strings.Index(text, "AUTH_TOKEN=\"$(generate_auth_token)\"")
	if migrate < 0 {
		t.Fatal(`ci/run_live_backend_e2e.sh never runs the auth stack's up`)
	}
	if seed < 0 || migrate > seed {
		t.Fatal("the auth stack's up must run before generate_auth_token seeds the session")
	}
}

// SSL_CERT_FILE replaces the system roots of every process that reads it. The runner sets it for the api and
// query-api processes only, inside their subshells (indented), never for the whole run.
func TestE2EScriptsScopeSSLCertFileToTheApiAndQueryApi(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	for rel, want := range map[string]int{"ci/run_live_backend_e2e.sh": 1, "ci/lib/go_api_prove_e2e.sh": 1} {
		raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for i, line := range strings.Split(string(raw), "\n") {
			trimmed := strings.TrimSpace(line)
			if strings.HasPrefix(trimmed, "#") || !strings.Contains(line, "SSL_CERT_FILE") {
				continue
			}
			n++
			if !strings.HasPrefix(line, "  ") {
				t.Errorf("%s:%d sets SSL_CERT_FILE outside a subshell", rel, i+1)
			}
		}
		if n != want {
			t.Errorf("%s names SSL_CERT_FILE on %d lines, want %d", rel, n, want)
		}
	}
}
