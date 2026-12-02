package pgmigrate

import (
	"path/filepath"
	"testing"
)

// CHAOS-11747: TestNoEmbeddedSQLUnderArchive reads the repository through go list -json, which reads the module.
// Those inputs must be in the test log, as go test writes it, or an edit to them keeps a cached result.
func TestTheEmbedListListsTheModuleAsATestInput(t *testing.T) {
	opened := testLogOpens(t, "-test.run=^TestNoEmbeddedSQLUnderArchive$")
	for _, want := range []string{filepath.Join(moduleRootHere(t), "go.sum"), filepath.Join(moduleRootHere(t), "internal")} {
		if !opened[want] {
			t.Errorf("the test log of TestNoEmbeddedSQLUnderArchive lists no open of %s", want)
		}
	}
}
