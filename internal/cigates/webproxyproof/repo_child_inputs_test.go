package webproxyproof_test

import (
	"path/filepath"
	"testing"
)

// CHAOS-11747: TestAuthWebProxyProofStackHasNoHostGlobalName reads the repository through docker compose config, which
// reads compose.yml, the ci/ override files and every file they name. Those inputs must be in the test log, as go test
// writes it, or an edit to them keeps a cached result.
func TestTheProofComposeConfigListsItsFilesAsTestInputs(t *testing.T) {
	opened := testLogOpens(t, "-test.run=^TestAuthWebProxyProofStackHasNoHostGlobalName$")
	root := moduleRootHere(t)
	for _, want := range []string{filepath.Join(root, "compose.yml"), filepath.Join(root, "ci", "auth_compose_proof.override.yml"), filepath.Join(root, "ci", "auth_webproof_compose.override.yml")} {
		if !opened[want] {
			t.Errorf("the test log of TestAuthWebProxyProofStackHasNoHostGlobalName lists no open of %s", want)
		}
	}
}
