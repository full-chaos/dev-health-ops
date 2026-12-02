package pdp

import (
	"path/filepath"
	"testing"
)

// CHAOS-11747: TestOnlyThePDPGateReadsTheHeaderCarrierCells scans the files git ls-files lists, so a file added to or removed from the tree changes its
// result. The tree's directory listings must be in the test log, as go test writes it, or such a change keeps a cached
// result.
func TestPdpTrackedFileListIsATestInput(t *testing.T) {
	opened := testLogOpens(t, "-test.run=^TestOnlyThePDPGateReadsTheHeaderCarrierCells$")
	if want := filepath.Join(moduleRootHere(t), "internal"); !opened[want] {
		t.Errorf("the test log of TestOnlyThePDPGateReadsTheHeaderCarrierCells lists no open of %s", want)
	}
}
