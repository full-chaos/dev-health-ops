package devhealth_test

import (
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// CHAOS-11747: go test reuses a cached result unless a file the test binary itself opened changed. A render with its
// own environment skips the render memo, so before the fix no chart file was opened and a template edit gave
// "ok (cached)" for TestWebBackendURLIsRequired. The cell runs that test with a test log, as go test does, and wants
// every chart file in it.
func TestAHelmRenderListsTheChartAsTestInputs(t *testing.T) {
	t.Parallel()

	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	logfile := filepath.Join(t.TempDir(), "testlog")
	cmd := exec.Command(os.Args[0], "-test.run=^TestWebBackendURLIsRequired$", "-test.testlogfile="+logfile)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child: %v\n%s", err, out)
	}
	raw, err := os.ReadFile(logfile)
	if err != nil {
		t.Fatal(err)
	}
	opened := map[string]bool{}
	for _, line := range strings.Split(string(raw), "\n") {
		if name, ok := strings.CutPrefix(line, "open "); ok {
			opened[filepath.Clean(name)] = true
		}
	}
	want := []string{"Chart.yaml", "values.yaml"}
	if err := filepath.WalkDir("templates", func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			want = append(want, path)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for _, path := range want {
		if !opened[path] {
			t.Errorf("the test log lists no open of %s: an edit to it keeps a cached result", path)
		}
	}
}
