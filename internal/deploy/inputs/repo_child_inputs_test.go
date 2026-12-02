package inputs

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// CHAOS-11747: TestTheEightHooksOfARealRenderAreRefusedUnderAnyRelease reads deploy/helm/dev-health through helm template.
// Every file and directory listing of the chart must be in the test log, as go test writes it, or an edit keeps a cached
// result.
func TestTheHookRenderListsTheChartAsATestInput(t *testing.T) {
	opened := testLogOpens(t, "-test.run=^TestTheEightHooksOfARealRenderAreRefusedUnderAnyRelease$")
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	chart := filepath.Join(cwd, "..", "..", "..", "deploy", "helm", "dev-health")
	for _, want := range []string{filepath.Join(chart, "Chart.yaml"), filepath.Join(chart, "values.yaml"), filepath.Join(chart, "templates")} {
		if !opened[filepath.Clean(want)] {
			t.Errorf("the test log of TestTheEightHooksOfARealRenderAreRefusedUnderAnyRelease lists no open of %s", filepath.Clean(want))
		}
	}
}

// testLogOpens runs this test binary again with args (for example "-test.run=^TestX$") and a test log, as go test runs it,
// and returns the absolute paths the run opened: the files go test keys a cached result on.
func testLogOpens(t *testing.T, args ...string) map[string]bool {
	t.Helper()
	logfile := filepath.Join(t.TempDir(), "testlog")
	cmd := exec.Command(os.Args[0], append(append([]string{}, args...), "-test.testlogfile="+logfile)...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %v\n%s", args, err, out)
	}
	raw, err := os.ReadFile(logfile)
	if err != nil {
		t.Fatal(err)
	}
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	opened := map[string]bool{}
	for _, line := range strings.Split(string(raw), "\n") {
		if name, ok := strings.CutPrefix(line, "open "); ok {
			if !filepath.IsAbs(name) {
				name = filepath.Join(cwd, name)
			}
			opened[filepath.Clean(name)] = true
		}
	}
	return opened
}
