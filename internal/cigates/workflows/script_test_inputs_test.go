package workflows_test

import (
	"path/filepath"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/cacheinputs"
)

// CHAOS-11747: TestFailureOutputNamesTheUpstreamJobThatCausedIt runs ci/aggregate_gate_results.sh in a child process.
// The script must be in the test log, as go test writes it, or an edit to it keeps a cached result.
func TestARepoScriptRunListsTheScriptAsATestInput(t *testing.T) {
	opened, err := cacheinputs.Opened("-test.run=^TestFailureOutputNamesTheUpstreamJobThatCausedIt$")
	if err != nil {
		t.Fatal(err)
	}
	if script := filepath.Join(repoRoot(t), "ci", "aggregate_gate_results.sh"); !opened[script] {
		t.Errorf("the test log of TestFailureOutputNamesTheUpstreamJobThatCausedIt lists no open of %s", script)
	}
}
