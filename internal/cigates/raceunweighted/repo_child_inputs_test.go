package raceunweighted_test

import (
	"path/filepath"
	"testing"
)

// CHAOS-11747: TestBadFailThresholdExitsTwo reads the repository through ci/check_go.sh, which reads ci/ tables and lists the module with go list in a child process.
// The script and the listing of ci/ must be in the test log, as go test writes it, or an edit keeps a cached result.
func TestARepoChildReadListsItsInputsAsTestInputs(t *testing.T) {
	opened := testLogOpens(t, "-test.run=^TestBadFailThresholdExitsTwo$")
	root := repoRoot(t)
	for _, want := range []string{filepath.Join(root, "ci", "check_go.sh"), filepath.Join(root, "ci")} {
		if !opened[want] {
			t.Errorf("the test log of TestBadFailThresholdExitsTwo lists no open of %s", want)
		}
	}
}
