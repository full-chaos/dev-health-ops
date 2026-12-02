package scripts_test

import (
	"path/filepath"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/cacheinputs"
)

// CHAOS-11747: TestIntegrationPRScope runs ci/integration_pr_scope.sh in a child process.
// The script must be in the test log, as go test writes it, or an edit to it keeps a cached result.
func TestARepoScriptRunListsTheScriptAsATestInput(t *testing.T) {
	opened, err := cacheinputs.Opened("-test.run=^TestIntegrationPRScope$")
	if err != nil {
		t.Fatal(err)
	}
	if script := filepath.Join(repoRoot(t), "ci", "integration_pr_scope.sh"); !opened[script] {
		t.Errorf("the test log of TestIntegrationPRScope lists no open of %s", script)
	}
}
