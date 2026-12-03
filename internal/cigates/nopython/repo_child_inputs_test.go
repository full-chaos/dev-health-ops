package nopython_test

import "testing"

// CHAOS-11747: TestNoPythonFilesUnderInternal scans the files git ls-files lists, so a file added to or removed from git
// changes its result. git ls-files reads the index, so the index must be in the test log, as go test writes it, or such a
// change keeps a cached result. The module root's listing must not be: it holds .git, whose mtime moves on every git
// status, and no cached result would ever be reused (CHAOS-14824).
func TestNopythonTrackedFileListIsATestInput(t *testing.T) {
	root := moduleRootHere(t)
	opened := testLogOpens(t, "-test.run=^TestNoPythonFilesUnderInternal$")
	if index := gitIndexPath(t, root); !opened[index] {
		t.Errorf("the test log of TestNoPythonFilesUnderInternal lists no open of the git index %s", index)
	}
	if opened[root] {
		t.Errorf("the test log of TestNoPythonFilesUnderInternal lists the module root %s, whose listing holds .git", root)
	}
}
