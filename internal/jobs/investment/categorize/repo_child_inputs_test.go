package categorize

import (
	"path/filepath"
	"testing"
)

// CHAOS-11747: TestSharedOpenAIReplaysTheOpsPortSyncOracle reads the repository through go list -m, which reads go.mod and go.sum.
// Those inputs must be in the test log, as go test writes it, or an edit to them keeps a cached result.
func TestARepoChildReadListsItsInputsAsTestInputs(t *testing.T) {
	opened := testLogOpens(t, "-test.run=^TestSharedOpenAIReplaysTheOpsPortSyncOracle$")
	for _, want := range []string{filepath.Join(moduleRootHere(t), "go.mod"), filepath.Join(moduleRootHere(t), "go.sum")} {
		if !opened[want] {
			t.Errorf("the test log of TestSharedOpenAIReplaysTheOpsPortSyncOracle lists no open of %s", want)
		}
	}
}
