package workflows_test

import (
	"path/filepath"
	"testing"
)

// CHAOS-11747: TestFailureOutputNamesTheUpstreamJobThatCausedIt runs ci/aggregate_gate_results.sh in a child process.
// The script must be in the test log, as go test writes it, or an edit to it keeps a cached result.
func TestARepoScriptRunListsTheScriptAsATestInput(t *testing.T) {
	opened := testLogOpens(t, "-test.run=^TestFailureOutputNamesTheUpstreamJobThatCausedIt$")
	if script := filepath.Join(repoRoot(t), "ci", "aggregate_gate_results.sh"); !opened[script] {
		t.Errorf("the test log of TestFailureOutputNamesTheUpstreamJobThatCausedIt lists no open of %s", script)
	}
}
