package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

const repoModule = "github.com/full-chaos/dev-health-ops"

// recordedInputs are the ci tables at HEAD (each by its own literal path), the weights stream race_weights_rows prints, and
// this test binary (the planner the recording stand-in runs).
type recordedInputs struct {
	root        string
	self        string
	tmp         string
	ci          map[string]string
	raceWeights string
}

func moduleRoot(t *testing.T) string {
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

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// tableRows is the rows of a ci table split at tabs, as the planners read them: no blank row, no comment.
func tableRows(t *testing.T, path string) [][]string {
	t.Helper()
	var out [][]string
	for _, line := range strings.Split(readFile(t, path), "\n") {
		trimmed := strings.TrimLeft(line, " \t\r\v\f")
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		out = append(out, strings.Split(line, "\t"))
	}
	return out
}

// shellArray is the words of the bash array NAME=( ... ) of ci/check_go.sh, one per line (AUTH_PACKAGES, AUTH_RACE_PACKAGES).
func shellArray(t *testing.T, script, name string) []string {
	t.Helper()
	_, rest, ok := strings.Cut(readFile(t, script), "\n"+name+"=(\n")
	if !ok {
		t.Fatalf("%s holds no %s=( array", script, name)
	}
	body, _, ok := strings.Cut(rest, "\n)")
	if !ok {
		t.Fatalf("%s: the %s array does not end", script, name)
	}
	var words []string
	for _, line := range strings.Split(body, "\n") {
		if w := strings.TrimSpace(line); w != "" && !strings.HasPrefix(w, "#") {
			words = append(words, strings.TrimPrefix(w, "./"))
		}
	}
	return words
}

func newRecordedInputs(t *testing.T) recordedInputs {
	t.Helper()
	root := moduleRoot(t)
	files := map[string]string{}
	files["auth_race_integration_split_weights.tsv"] = filepath.Join(root, "ci", "auth_race_integration_split_weights.tsv")
	files["auth_race_integration_splits.tsv"] = filepath.Join(root, "ci", "auth_race_integration_splits.tsv")
	files["auth_race_integration_weights.tsv"] = filepath.Join(root, "ci", "auth_race_integration_weights.tsv")
	files["auth_race_split_weights.tsv"] = filepath.Join(root, "ci", "auth_race_split_weights.tsv")
	files["auth_race_splits.tsv"] = filepath.Join(root, "ci", "auth_race_splits.tsv")
	files["check_go.sh"] = filepath.Join(root, "ci", "check_go.sh")
	files["go_providersync_race_weights.tsv"] = filepath.Join(root, "ci", "go_providersync_race_weights.tsv")
	files["go_race_apart.tsv"] = filepath.Join(root, "ci", "go_race_apart.tsv")
	files["go_race_providersync_off.tsv"] = filepath.Join(root, "ci", "go_race_providersync_off.tsv")
	files["go_race_solo.tsv"] = filepath.Join(root, "ci", "go_race_solo.tsv")
	files["go_race_split_weights.tsv"] = filepath.Join(root, "ci", "go_race_split_weights.tsv")
	files["go_race_splits.tsv"] = filepath.Join(root, "ci", "go_race_splits.tsv")
	files["go_race_weights.d"] = filepath.Join(root, "ci", "go_race_weights.d")
	files["go_test_apart.tsv"] = filepath.Join(root, "ci", "go_test_apart.tsv")
	files["go_test_pins.tsv"] = filepath.Join(root, "ci", "go_test_pins.tsv")
	files["go_test_split_weights.tsv"] = filepath.Join(root, "ci", "go_test_split_weights.tsv")
	files["go_test_splits.tsv"] = filepath.Join(root, "ci", "go_test_splits.tsv")
	files["go_test_weights.tsv"] = filepath.Join(root, "ci", "go_test_weights.tsv")
	files["race_excluded_packages.tsv"] = filepath.Join(root, "ci", "race_excluded_packages.tsv")
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	in := recordedInputs{root: root, self: self, tmp: t.TempDir(), ci: files}
	dir := files["go_race_weights.d"]
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var stream strings.Builder
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".tsv") {
			continue
		}
		for _, line := range strings.Split(readFile(t, filepath.Join(dir, e.Name())), "\n") {
			if strings.HasPrefix(line, "#") || strings.TrimLeft(line, " \t\r\v\f") == "" {
				continue
			}
			stream.WriteString(line + "\n")
		}
	}
	in.raceWeights = filepath.Join(in.tmp, "race-weights.tsv")
	if err := os.WriteFile(in.raceWeights, []byte(stream.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	return in
}

// recordedLists are testdata/main-<sha12>.txt: the keys of ci/go_race_weights.d at a main commit, which the race weights census
// (TestEveryPackageOfTheRootModuleHasAWeightsRow) keeps equal to the root module's go list ./... at that commit.
func recordedLists(t *testing.T) map[string][]string {
	t.Helper()
	entries, err := os.ReadDir("testdata")
	if err != nil {
		t.Fatal(err)
	}
	lists := map[string][]string{}
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, "main-") || !strings.HasSuffix(name, ".txt") {
			continue
		}
		var keys []string
		for _, line := range strings.Split(readFile(t, filepath.Join("testdata", name)), "\n") {
			if line != "" && !strings.HasPrefix(line, "#") {
				keys = append(keys, line)
			}
		}
		if len(keys) < 300 {
			t.Fatalf("testdata/%s holds %d packages", name, len(keys))
		}
		lists[strings.TrimSuffix(name, ".txt")] = keys
	}
	if len(lists) != 5 {
		t.Fatalf("testdata holds %d recorded main lists, want 5", len(lists))
	}
	return lists
}

func importPathsOf(keys []string) []string {
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		if k == "." {
			out = append(out, repoModule)
		} else {
			out = append(out, repoModule+"/"+k)
		}
	}
	sort.Strings(out)
	return out
}

func lineText(items []string) string {
	if len(items) == 0 {
		return ""
	}
	return strings.Join(items, "\n") + "\n"
}

// legWeightCap is race_leg_weight_cap COUNT of ci/check_go.sh: (1350 - 40) / 0.50 - 250 * 5 / COUNT, two decimals.
func legWeightCap(count int) string {
	w := (1350.0 - 40) / 0.50
	w -= 250.0 * 5 / float64(count)
	return fmt.Sprintf("%.2f", w)
}
