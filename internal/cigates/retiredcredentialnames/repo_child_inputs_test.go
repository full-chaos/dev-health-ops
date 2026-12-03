package retiredcredentialnames

import (
	"path/filepath"
	"testing"
)

// CHAOS-11747: TestNoReferenceToTheRetiredCredentialNames scans the files git ls-files lists, so a file added to or removed from the tree changes its
// result. The tree's directory listings must be in the test log, as go test writes it, or such a change keeps a cached
// result.
func TestRetiredcredentialnamesTrackedFileListIsATestInput(t *testing.T) {
	opened := testLogOpens(t, "-test.run=^TestNoReferenceToTheRetiredCredentialNames$")
	if want := filepath.Join(moduleRootHere(t), "internal"); !opened[want] {
		t.Errorf("the test log of TestNoReferenceToTheRetiredCredentialNames lists no open of %s", want)
	}
}
