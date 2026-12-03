package recordedfiles

import (
	"path/filepath"
	"testing"
)

// CHAOS-11747: TestEveryManifestRowIsATrackedFile asks git ls-files which manifest rows are tracked, so the tracked
// tree is its input. The tracked files (go.sum stands for them: the test reads it nowhere else) must be in the test log,
// as go test writes it, or a change to them keeps a cached result.
func TestRecordedfilesTrackedFileListIsATestInput(t *testing.T) {
	opened := testLogOpens(t, "-test.run=^TestEveryManifestRowIsATrackedFile$")
	if want := filepath.Join(moduleRootHere(t), "go.sum"); !opened[want] {
		t.Errorf("the test log of TestEveryManifestRowIsATrackedFile lists no open of %s", want)
	}
}
