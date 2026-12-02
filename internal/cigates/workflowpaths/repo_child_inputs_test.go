package workflowpaths_test

import (
	"path/filepath"
	"testing"
)

// CHAOS-11747: TestCodeQLDocsOnlyClassifierGlobSemantics reads the repository through ci/codeql_docs_only.sh in a child process.
// The script and the listing of ci/ must be in the test log, as go test writes it, or an edit keeps a cached result.
func TestARepoChildReadListsItsInputsAsTestInputs(t *testing.T) {
	opened := testLogOpens(t, "-test.run=^TestCodeQLDocsOnlyClassifierGlobSemantics$")
	root := repoRoot(t)
	for _, want := range []string{filepath.Join(root, "ci", "codeql_docs_only.sh"), filepath.Join(root, "ci")} {
		if !opened[want] {
			t.Errorf("the test log of TestCodeQLDocsOnlyClassifierGlobSemantics lists no open of %s", want)
		}
	}
}
