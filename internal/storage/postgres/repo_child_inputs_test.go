package postgres

import (
	"path/filepath"
	"testing"
)

// CHAOS-11747: TestEveryBoundaryOpenerFailsClosedOnAnUnparsableDSN reads the repository through a go child (go build / list / run, or a binary built from the module) that reads the module.
// Those inputs must be in the test log, as go test writes it, or an edit to them keeps a cached result.
func TestTheOpenerCensusBuildListsTheModuleAsATestInput(t *testing.T) {
	opened := testLogOpens(t, "-test.run=^TestEveryBoundaryOpenerFailsClosedOnAnUnparsableDSN$")
	for _, want := range []string{filepath.Join(moduleRootHere(t), "go.sum"), filepath.Join(moduleRootHere(t), "internal")} {
		if !opened[want] {
			t.Errorf("the test log of TestEveryBoundaryOpenerFailsClosedOnAnUnparsableDSN lists no open of %s", want)
		}
	}
}
