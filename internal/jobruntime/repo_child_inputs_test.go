package jobruntime

import (
	"path/filepath"
	"testing"
)

// CHAOS-11747: TestReasonConstructorRejectsRuntimeValue reads the repository through go build of a testdata program.
// Those inputs must be in the test log, as go test writes it, or an edit to them keeps a cached result.
func TestARepoChildReadListsItsInputsAsTestInputs(t *testing.T) {
	opened := testLogOpens(t, "-test.run=^TestReasonConstructorRejectsRuntimeValue$")
	for _, want := range []string{filepath.Join(moduleRootHere(t), "internal", "jobruntime", "testdata", "reasonconstructor", "valid_usage.go")} {
		if !opened[want] {
			t.Errorf("the test log of TestReasonConstructorRejectsRuntimeValue lists no open of %s", want)
		}
	}
}
