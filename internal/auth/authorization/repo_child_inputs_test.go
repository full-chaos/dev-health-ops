package authorization

import (
	"path/filepath"
	"testing"
)

// CHAOS-11747: TestPackageNeverImportsRepositoryInventory reads the repository through go list -deps, which reads the module.
// Those inputs must be in the test log, as go test writes it, or an edit to them keeps a cached result.
func TestTheImportClosureListListsTheModuleAsATestInput(t *testing.T) {
	opened := testLogOpens(t, "-test.run=^TestPackageNeverImportsRepositoryInventory$")
	for _, want := range []string{filepath.Join(moduleRootHere(t), "go.sum"), filepath.Join(moduleRootHere(t), "internal")} {
		if !opened[want] {
			t.Errorf("the test log of TestPackageNeverImportsRepositoryInventory lists no open of %s", want)
		}
	}
}
