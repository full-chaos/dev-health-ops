package docs_test

import (
	"path/filepath"
	"testing"
)

// CHAOS-11747: TestTheEdDSAFlipGatesNameSwitchOrgUnderTheSessionsAggregate reads the repository through git ls-files, whose list of tracked files the test reads in a child process.
// The listing of docs/ must be in the test log, as go test writes it, or an edit keeps a cached result.
func TestARepoChildReadListsItsInputsAsTestInputs(t *testing.T) {
	opened := testLogOpens(t, "-test.run=^TestTheEdDSAFlipGatesNameSwitchOrgUnderTheSessionsAggregate$")
	root := realTree(t).root
	for _, want := range []string{filepath.Join(root, "docs")} {
		if !opened[want] {
			t.Errorf("the test log of TestTheEdDSAFlipGatesNameSwitchOrgUnderTheSessionsAggregate lists no open of %s", want)
		}
	}
}
