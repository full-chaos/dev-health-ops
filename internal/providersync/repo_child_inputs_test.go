package providersync

import (
	"path/filepath"
	"testing"
)

// CHAOS-11747: TestProjectIDCannotBeBuiltFromAString reads the repository through go build of a testdata program.
// Those inputs must be in the test log, as go test writes it, or an edit to them keeps a cached result.
func TestARepoChildReadListsItsInputsAsTestInputs(t *testing.T) {
	opened := testLogOpens(t, "-test.run=^TestProjectIDCannotBeBuiltFromAString$")
	for _, want := range []string{filepath.Join(moduleRootHere(t), "internal", "providersync", "testdata", "projectid_misuse", "control")} {
		if !opened[want] {
			t.Errorf("the test log of TestProjectIDCannotBeBuiltFromAString lists no open of %s", want)
		}
	}
}
