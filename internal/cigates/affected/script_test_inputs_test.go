package affected_test

import (
	"path/filepath"
	"testing"
)

// CHAOS-11747: TestQualityShardPlansRunOnlyTheSelection runs ci/check_go.sh in a child process, which reads ci/ and lists the module with go list.
// The script must be in the test log, as go test writes it, or an edit to it keeps a cached result.
func TestARepoScriptRunListsTheScriptAsATestInput(t *testing.T) {
	opened := testLogOpens(t, "-test.run=^TestQualityShardPlansRunOnlyTheSelection$")
	if script := filepath.Join(repoRoot(t), "ci", "check_go.sh"); !opened[script] {
		t.Errorf("the test log of TestQualityShardPlansRunOnlyTheSelection lists no open of %s", script)
	}
}
