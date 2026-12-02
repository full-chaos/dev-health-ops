package venuechanged

import (
	"path/filepath"
	"testing"
)

// CHAOS-11747: TestAnUnrelatedChangeSelectsNothing reads the repository through ci/check_go.sh, which reads the venue oracle tables under ci/ in a child process.
// The script and the listing of ci/ must be in the test log, as go test writes it, or an edit keeps a cached result.
func TestARepoChildReadListsItsInputsAsTestInputs(t *testing.T) {
	opened := testLogOpens(t, "-test.run=^TestAnUnrelatedChangeSelectsNothing$")
	root := repoRoot(t)
	for _, want := range []string{filepath.Join(root, "ci", "check_go.sh"), filepath.Join(root, "ci")} {
		if !opened[want] {
			t.Errorf("the test log of TestAnUnrelatedChangeSelectsNothing lists no open of %s", want)
		}
	}
}
