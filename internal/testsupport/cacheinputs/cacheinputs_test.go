package cacheinputs_test

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/cacheinputs"
)

const (
	childTreeEnv    = "CACHEINPUTS_CHILD_TREE"
	childListingEnv = "CACHEINPUTS_CHILD_LISTING"
)

// The child half of TestTrackListsEveryFileAndDirectoryUnderTheRoot: it tracks only when that test runs this binary.
func TestTrackChild(t *testing.T) {
	tree := os.Getenv(childTreeEnv)
	if tree == "" {
		t.Skip("run by TestTrackListsEveryFileAndDirectoryUnderTheRoot")
	}
	if err := cacheinputs.Track(tree); err != nil {
		t.Fatal(err)
	}
}

// The child half of TestTrackListingListsTheDirectoryAndNotItsFiles.
func TestTrackListingChild(t *testing.T) {
	dir := os.Getenv(childListingEnv)
	if dir == "" {
		t.Skip("run by TestTrackListingListsTheDirectoryAndNotItsFiles")
	}
	if err := cacheinputs.TrackListing(dir); err != nil {
		t.Fatal(err)
	}
}

func TestTrackListingListsTheDirectoryAndNotItsFiles(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	file := filepath.Join(dir, "a.txt")
	if err := os.WriteFile(file, []byte("a"), 0o644); err != nil {
		t.Fatal(err)
	}
	opened := childOpens(t, "^TestTrackListingChild$", childListingEnv+"="+dir)
	if !opened[dir] || opened[file] {
		t.Errorf("TrackListing opened dir %v, file %v; want the directory only", opened[dir], opened[file])
	}
	if err := cacheinputs.TrackListing(filepath.Join(dir, "gone")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("TrackListing of a missing directory: err = %v, want not-exist", err)
	}
}

func childOpens(t *testing.T, run, env string) map[string]bool {
	t.Helper()
	logfile := filepath.Join(t.TempDir(), "testlog")
	cmd := exec.Command(os.Args[0], "-test.run="+run, "-test.testlogfile="+logfile)
	cmd.Env = append(os.Environ(), env)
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
			opened[name] = true
		}
	}
	return opened
}

func TestTrackListsEveryFileAndDirectoryUnderTheRoot(t *testing.T) {
	t.Parallel()

	tree := t.TempDir()
	want := []string{tree}
	for _, dir := range []string{"a", filepath.Join("a", "b"), "empty"} {
		if err := os.Mkdir(filepath.Join(tree, dir), 0o755); err != nil {
			t.Fatal(err)
		}
		want = append(want, filepath.Join(tree, dir))
	}
	for _, file := range []string{"top.txt", filepath.Join("a", "one.txt"), filepath.Join("a", "b", "two.txt")} {
		if err := os.WriteFile(filepath.Join(tree, file), []byte(file), 0o644); err != nil {
			t.Fatal(err)
		}
		want = append(want, filepath.Join(tree, file))
	}

	opened := childOpens(t, "^TestTrackChild$", childTreeEnv+"="+tree)
	for _, path := range want {
		if !opened[path] {
			t.Errorf("the test log lists no open of %s", path)
		}
	}
}

func TestTrackRefusesAMissingRoot(t *testing.T) {
	t.Parallel()

	if err := cacheinputs.Track(filepath.Join(t.TempDir(), "gone")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Track of a missing root: err = %v, want not-exist", err)
	}
}

const fixtureTest = `package read

import (
	"os/exec"
	"testing"
IMPORT)

func TestReadsThroughAChild(t *testing.T) {
	t.Log("NONCE")
TRACK	out, err := exec.Command("cat", "../data/value.txt").Output()
	if err != nil || string(out) != "v1\n" {
		t.Fatalf("value %q, err %v", out, err)
	}
}
`

// A real go test, twice, then an edit to a file only a child process reads: the untracked package keeps its cached
// "ok" (the false green), the tracked one runs again and fails.
func TestAnEditToAFileOnlyAChildReadsRerunsTheTestOnlyWhenTracked(t *testing.T) {
	t.Parallel()

	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("go is not on PATH: %v", err)
	}
	source, err := os.ReadFile("cacheinputs.go")
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	nonce := strconv.FormatInt(time.Now().UnixNano(), 10) // a new test binary per run: no result of an earlier run is reused
	for name, body := range map[string]string{
		"go.mod":                     "module fixture\n\ngo 1.21\n",
		"cacheinputs/cacheinputs.go": string(source),
		"data/value.txt":             "v1\n",
		"plain/read_test.go":         strings.NewReplacer("IMPORT", "", "NONCE", nonce, "TRACK", "").Replace(fixtureTest),
		"tracked/read_test.go": strings.NewReplacer("IMPORT", "\n\t\"fixture/cacheinputs\"\n", "NONCE", nonce,
			"TRACK", "\tif err := cacheinputs.Track(\"../data\"); err != nil {\n\t\tt.Fatal(err)\n\t}\n").Replace(fixtureTest),
	} {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	data, value := filepath.Join(root, "data"), filepath.Join(root, "data", "value.txt")
	// go test refuses to cache a result whose input changed in the last 2 s, so the inputs get old times.
	old := time.Now().Add(-time.Hour)
	age := func(at time.Time) {
		for _, path := range []string{value, data} {
			if err := os.Chtimes(path, at, at); err != nil {
				t.Fatal(err)
			}
		}
	}
	age(old)

	run := func() map[string]string {
		cmd := exec.Command(goBin, "test", "./plain", "./tracked")
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "GOFLAGS=", "GOENV=off", "GOWORK=off", "GOPROXY=off", "GOTOOLCHAIN=local", "GO111MODULE=on")
		out, _ := cmd.CombinedOutput()
		got := map[string]string{}
		for _, line := range strings.Split(string(out), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 3 || (fields[0] != "ok" && fields[0] != "FAIL") {
				continue
			}
			result := fields[0]
			if fields[len(fields)-1] == "(cached)" {
				result = "cached"
			}
			got[strings.TrimPrefix(fields[1], "fixture/")] = result
		}
		if len(got) != 2 {
			t.Fatalf("go test printed no result line for each package:\n%s", out)
		}
		return got
	}
	check := func(step string, got map[string]string, plain, tracked string) {
		if got["plain"] != plain || got["tracked"] != tracked {
			t.Errorf("%s: plain %q tracked %q, want plain %q tracked %q", step, got["plain"], got["tracked"], plain, tracked)
		}
	}

	check("first run", run(), "ok", "ok")
	check("second run, no edit", run(), "cached", "cached")
	if err := os.WriteFile(value, []byte("v2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	age(old.Add(time.Minute))
	check("third run, value edited", run(), "cached", "FAIL")
}
