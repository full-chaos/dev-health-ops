package retiredcredentialnames

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/cacheinputs"
)

// CHAOS-11747: the children these tests start read the repository (ci/check_go.sh reads ci/ and lists the module with
// go list; ci/codeql_docs_only.sh is a repository script; git ls-files reads the index), which go test does not see.
// trackRepo makes every git-tracked file, and the listing of every directory that holds one, a test input once per
// test binary, so an edit, an added file or a removed file reruns a cached test.
var repoInputs struct {
	once sync.Once
	err  error
}

func trackRepo(root string) error {
	repoInputs.once.Do(func() { repoInputs.err = trackTracked(root) })
	return repoInputs.err
}

func trackTracked(root string) error {
	cmd := exec.Command("git", "-C", root, "-c", "maintenance.auto=false", "ls-files", "-z", "--cached")
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null")
	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("git ls-files in %s: %w", root, err)
	}
	var files []string
	dirs := map[string]bool{root: true}
	for _, rel := range strings.Split(string(out), "\x00") {
		if rel == "" {
			continue
		}
		path := filepath.Join(root, rel)
		if info, err := os.Lstat(path); err != nil || !info.Mode().IsRegular() {
			continue
		}
		files = append(files, path)
		for dir := filepath.Dir(path); dir != root && !dirs[dir]; dir = filepath.Dir(dir) {
			dirs[dir] = true
		}
	}
	if len(files) < 1000 {
		return fmt.Errorf("git ls-files in %s listed only %d files", root, len(files))
	}
	listed := make([]string, 0, len(dirs))
	for dir := range dirs {
		listed = append(listed, dir)
	}
	if err := cacheinputs.TrackListing(listed...); err != nil {
		return err
	}
	return cacheinputs.Track(files...)
}

// moduleRootHere is the directory of the nearest go.mod at or above the working directory (the package directory under
// go test).
func moduleRootHere(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found above the test directory")
		}
		dir = parent
	}
}

// trackRepoHere is trackRepo of the module that holds the working directory: call it before a child (go build, go list,
// go run, a binary built from the module) reads the module.
func trackRepoHere(t *testing.T) {
	t.Helper()
	if err := trackRepo(moduleRootHere(t)); err != nil {
		t.Fatal(err)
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
