package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
)

const repoModule = "github.com/full-chaos/dev-health-ops"

// legCase is one planner call of ci/check_go.sh: the awk script and -v values it passed before CHAOS-15235 PR2a, and the
// shardplan verb it runs now with the same pairs as flags (each flag is named like the awk variable it replaces). goVars,
// when set, are the flags of the verb instead (the planted control only).
type legCase struct {
	name   string
	awk    string
	verb   string
	vars   [][2]string
	goVars [][2]string
	input  string
}

type legOutput struct {
	stdout string
	stderr string
	code   int
}

// recordedInputs are the ci tables at HEAD (each by its own literal path) and the weights stream race_weights_rows prints.
type recordedInputs struct {
	root        string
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
	files["go_providersync_race_shard.awk"] = filepath.Join(root, "ci", "go_providersync_race_shard.awk")
	files["go_providersync_race_weights.tsv"] = filepath.Join(root, "ci", "go_providersync_race_weights.tsv")
	files["go_race_apart.tsv"] = filepath.Join(root, "ci", "go_race_apart.tsv")
	files["go_race_missing_rows.awk"] = filepath.Join(root, "ci", "go_race_missing_rows.awk")
	files["go_race_shard.awk"] = filepath.Join(root, "ci", "go_race_shard.awk")
	files["go_race_solo.tsv"] = filepath.Join(root, "ci", "go_race_solo.tsv")
	files["go_race_split_weights.tsv"] = filepath.Join(root, "ci", "go_race_split_weights.tsv")
	files["go_race_splits.tsv"] = filepath.Join(root, "ci", "go_race_splits.tsv")
	files["go_race_unweighted_slow.awk"] = filepath.Join(root, "ci", "go_race_unweighted_slow.awk")
	files["go_race_weights.d"] = filepath.Join(root, "ci", "go_race_weights.d")
	files["go_test_apart.tsv"] = filepath.Join(root, "ci", "go_test_apart.tsv")
	files["go_test_pins.tsv"] = filepath.Join(root, "ci", "go_test_pins.tsv")
	files["go_test_split_weights.tsv"] = filepath.Join(root, "ci", "go_test_split_weights.tsv")
	files["go_test_splits.tsv"] = filepath.Join(root, "ci", "go_test_splits.tsv")
	files["go_test_weights.tsv"] = filepath.Join(root, "ci", "go_test_weights.tsv")
	files["race_excluded_packages.tsv"] = filepath.Join(root, "ci", "race_excluded_packages.tsv")
	in := recordedInputs{root: root, tmp: t.TempDir(), ci: files}
	// The awk scripts run in a child: read here, so go test keys a cached result on them too.
	readFile(t, files["go_race_shard.awk"])
	readFile(t, files["go_race_missing_rows.awk"])
	readFile(t, files["go_providersync_race_shard.awk"])
	readFile(t, files["go_race_unweighted_slow.awk"])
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

// recordedCases are the planner calls of ci/check_go.sh for one recorded package list, as the legs make them: every race leg
// (both parts) at 16 legs, every test leg at 13, the auth test, race and race-integration legs, and the missing-rows census.
func (in recordedInputs) recordedCases(t *testing.T, label string, keys []string) []legCase {
	t.Helper()
	ci := in.ci
	excluded := map[string]bool{"internal/providersync": true}
	for _, f := range tableRows(t, ci["race_excluded_packages.tsv"]) {
		excluded[f[0]] = true
	}
	var raceKeys []string
	for _, k := range keys {
		if !excluded[k] {
			raceKeys = append(raceKeys, k)
		}
	}
	race := lineText(importPathsOf(raceKeys))
	all := lineText(importPathsOf(keys))
	var cases []legCase
	add := func(name, awk, verb string, vars [][2]string, input string) {
		cases = append(cases, legCase{name: label + " " + name, awk: awk, verb: verb, vars: vars, input: input})
	}
	for leg := 1; leg <= 16; leg++ {
		for _, part := range []string{"", "solo"} {
			vars := [][2]string{{"mod", repoModule}, {"shard", strconv.Itoa(leg)}, {"count", "16"}, {"weights", in.raceWeights},
				{"solo", ci["go_race_solo.tsv"]}, {"part", part}, {"splits", ci["go_race_splits.tsv"]}, {"tests", ci["go_race_split_weights.tsv"]},
				{"rserial", "1"}, {"rk", "3.5"}, {"apart", ci["go_race_apart.tsv"]}, {"rcap", legWeightCap(16)}}
			add(fmt.Sprintf("race %d/16 part %q", leg, part), "go_race_shard.awk", "plan", vars, race)
		}
	}
	for leg := 1; leg <= 13; leg++ {
		vars := [][2]string{{"mod", repoModule}, {"shard", strconv.Itoa(leg)}, {"count", "13"}, {"weights", ci["go_test_weights.tsv"]},
			{"pin", ci["go_test_pins.tsv"]}, {"splits", ci["go_test_splits.tsv"]}, {"tests", ci["go_test_split_weights.tsv"]},
			{"tapart", ci["go_test_apart.tsv"]}, {"serial", "internal/gqlgenguard"}, {"chain", "1"}, {"defw", "1"}}
		add(fmt.Sprintf("test %d/13", leg), "go_race_shard.awk", "plan", vars, all)
	}
	var auth []string
	for _, k := range keys {
		for _, pattern := range shellArray(t, ci["check_go.sh"], "AUTH_PACKAGES") {
			base := strings.TrimSuffix(pattern, "/...")
			if k == base || strings.HasPrefix(k, base+"/") {
				auth = append(auth, k)
				break
			}
		}
	}
	if len(auth) < 20 {
		t.Fatalf("%s: the auth package patterns match %d packages", label, len(auth))
	}
	authInput := lineText(importPathsOf(auth))
	add("auth test 1/1", "go_race_shard.awk", "plan", [][2]string{{"mod", repoModule}, {"shard", "1"}, {"count", "1"}, {"weights", ci["go_test_weights.tsv"]}, {"splits", ""}, {"tests", ""}, {"defw", "1"}}, authInput)
	for leg := 1; leg <= 3; leg++ {
		vars := [][2]string{{"mod", repoModule}, {"shard", strconv.Itoa(leg)}, {"count", "3"}, {"weights", in.raceWeights},
			{"splits", ci["auth_race_splits.tsv"]}, {"tests", ci["auth_race_split_weights.tsv"]}, {"defw", "1"}}
		add(fmt.Sprintf("auth race %d/3", leg), "go_race_shard.awk", "plan", vars, authInput)
	}
	authRace := lineText(importPathsOf(shellArray(t, ci["check_go.sh"], "AUTH_RACE_PACKAGES")))
	for leg := 1; leg <= 4; leg++ {
		vars := [][2]string{{"mod", repoModule}, {"shard", strconv.Itoa(leg)}, {"count", "4"}, {"weights", ci["auth_race_integration_weights.tsv"]},
			{"splits", ci["auth_race_integration_splits.tsv"]}, {"tests", ci["auth_race_integration_split_weights.tsv"]}, {"defw", "1"}}
		add(fmt.Sprintf("auth race-integration %d/4", leg), "go_race_shard.awk", "plan", vars, authRace)
	}
	add("missing-rows", "go_race_missing_rows.awk", "missing-rows", [][2]string{{"mod", repoModule}, {"weights", in.raceWeights}}, all)
	return cases
}

// cutCases are the split-name cuts of the test legs and the race legs (the race legs send an unmeasured name to the last part)
// over each split package's measured names and unmeasured ones, every part and the whole listing.
func (in recordedInputs) cutCases(t *testing.T) []legCase {
	t.Helper()
	ci := in.ci
	var cases []legCase
	for _, set := range []struct {
		splits, tests string
		rest          bool
	}{{"go_test_splits.tsv", "go_test_split_weights.tsv", false}, {"go_race_splits.tsv", "go_race_split_weights.tsv", true}} {
		names := map[string][]string{}
		for _, f := range tableRows(t, ci[set.tests]) {
			names[f[0]] = append(names[f[0]], f[1])
		}
		for _, f := range tableRows(t, ci[set.splits]) {
			key, parts := f[0], f[1]
			listed := append([]string{}, names[key]...)
			for i := 1; i <= 8; i++ {
				listed = append(listed, fmt.Sprintf("TestZzRecordedUnmeasured%02d", i))
			}
			sort.Strings(listed)
			n, err := strconv.Atoi(parts)
			if err != nil {
				t.Fatal(err)
			}
			for part := 0; part <= n; part++ {
				cutpart := ""
				if part > 0 {
					cutpart = strconv.Itoa(part)
				}
				vars := [][2]string{{"cutkey", key}, {"cutparts", parts}, {"cutpart", cutpart}}
				if set.rest {
					vars = append(vars, [2]string{"restpart", parts})
				}
				vars = append(vars, [2]string{"tests", ci[set.tests]})
				cases = append(cases, legCase{name: fmt.Sprintf("cut %s %s part %q", set.splits, key, cutpart), awk: "go_race_shard.awk", verb: "cut", vars: vars, input: lineText(listed)})
			}
		}
	}
	return cases
}

// runAwkScript runs the awk script with the pairs as its -v values, in the C locale, as ci/check_go.sh ran it.
func runAwkScript(script string, vars [][2]string, input string) (legOutput, error) {
	args := make([]string, 0, 2*len(vars)+2)
	for _, v := range vars {
		args = append(args, "-v", v[0]+"="+v[1])
	}
	args = append(args, "-f", script)
	cmd := exec.Command("awk", args...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "LC_ALL=C"}
	cmd.Stdin = strings.NewReader(input)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	out := legOutput{}
	if err := cmd.Run(); err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			return out, err
		}
		out.code = exit.ExitCode()
	}
	out.stdout = stdout.String()
	out.stderr = stderr.String()
	return out, nil
}

// runPlannerVerb runs the program's verb in this process (run), with the pairs as its flags, as ci/check_go.sh calls it.
func runPlannerVerb(verb string, vars [][2]string, input string) legOutput {
	args := []string{verb}
	for _, v := range vars {
		args = append(args, "-"+v[0], v[1])
	}
	var stdout, stderr bytes.Buffer
	code := run(args, strings.NewReader(input), &stdout, &stderr)
	return legOutput{stdout: stdout.String(), stderr: stderr.String(), code: code}
}

// legDifference names how the verb's output differs from the awk's, or "".
func legDifference(a, g legOutput) string {
	switch {
	case a.code != g.code:
		return fmt.Sprintf("exit %d (awk) vs %d (shardplan); awk stderr %q, shardplan stderr %q", a.code, g.code, a.stderr, g.stderr)
	case a.stdout != g.stdout:
		return fmt.Sprintf("stdout differs: awk %d bytes, shardplan %d bytes", len(a.stdout), len(g.stdout))
	case a.stderr != g.stderr:
		return fmt.Sprintf("stderr differs: awk %q, shardplan %q", a.stderr, g.stderr)
	}
	return ""
}

// compareLegs runs every case through the awk and through the verb, on all CPUs, and returns each case's difference (or "").
func (in recordedInputs) compareLegs(cases []legCase) ([]string, []legOutput, error) {
	diffs := make([]string, len(cases))
	outs := make([]legOutput, len(cases))
	errs := make([]error, len(cases))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < runtime.NumCPU(); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				c := cases[i]
				a, err := runAwkScript(in.ci[c.awk], c.vars, c.input)
				if err != nil {
					errs[i] = err
					continue
				}
				goVars := c.vars
				if c.goVars != nil {
					goVars = c.goVars
				}
				diffs[i] = legDifference(a, runPlannerVerb(c.verb, goVars, c.input))
				outs[i] = a
			}
		}()
	}
	for i := range cases {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	return diffs, outs, errors.Join(errs...)
}

// TestCheckGoPlansMatchTheAwkOnRecordedMainLists: CHAOS-15235 PR2a moved every planner call of ci/check_go.sh from the awk
// scripts to cmd/shardplan. For the package lists of five main commits (testdata/main-*.txt), each call the legs make (every
// race leg and part, every test leg, the auth legs, the missing-rows census, and the split-name cuts on the tables at HEAD)
// runs through the awk with the -v values the script passed and through the verb with the flags it passes now: the same
// stdout, stderr and exit code.
func TestCheckGoPlansMatchTheAwkOnRecordedMainLists(t *testing.T) {
	in := newRecordedInputs(t)
	lists := recordedLists(t)
	var labels []string
	for label := range lists {
		labels = append(labels, label)
	}
	sort.Strings(labels)
	var cases []legCase
	for _, label := range labels {
		cases = append(cases, in.recordedCases(t, label, lists[label])...)
	}
	cases = append(cases, in.cutCases(t)...)
	diffs, outs, err := in.compareLegs(cases)
	if err != nil {
		t.Fatal(err)
	}
	planned, refused := 0, 0
	for i, d := range diffs {
		if d != "" {
			t.Errorf("%s: %s", cases[i].name, d)
		}
		if outs[i].stdout != "" {
			planned++
		}
		if outs[i].code != 0 {
			refused++
		}
	}
	if len(cases) < 280 || planned < 250 {
		t.Errorf("only %d cases, %d with output: the recorded comparison shrank", len(cases), planned)
	}
	t.Logf("recorded main lists %v: %d cases (%d with output, %d exit non-zero): awk and shardplan agree on every one", labels, len(cases), planned, refused)
}

// The planted control: the same race leg with one flag changed (-rk 1.7 for the 3.5 the awk read) is a difference the
// comparison sees, so an agreement above is not a comparison that cannot fail.
func TestCheckGoPlansParitySeesAPlantedFlagDifference(t *testing.T) {
	in := newRecordedInputs(t)
	lists := recordedLists(t)
	label := "main-b5b4b8b0836e"
	cases := in.recordedCases(t, label, lists[label])
	planted := cases[0]
	planted.goVars = append([][2]string{}, planted.vars...)
	for i, v := range planted.goVars {
		if v[0] == "rk" {
			planted.goVars[i] = [2]string{"rk", "1.7"}
		}
	}
	diffs, _, err := in.compareLegs([]legCase{cases[0], planted})
	if err != nil {
		t.Fatal(err)
	}
	if diffs[0] != "" {
		t.Fatalf("%s: the unplanted leg differs: %s", cases[0].name, diffs[0])
	}
	if diffs[1] == "" {
		t.Errorf("%s with -rk 1.7 for the verb only: the comparison saw no difference", planted.name)
	}
}
