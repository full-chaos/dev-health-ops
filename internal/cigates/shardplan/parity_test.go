package shardplan_test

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

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

const repoModule = "github.com/full-chaos/dev-health-ops"

// parityCase is one run of an awk script of ci/ and of its Go port on the same inputs.
type parityCase struct {
	name   string
	script string
	vars   [][2]string
	input  string
	file   string
	sorted bool
}

type parityRun struct {
	stdout  string
	stderr  string
	code    int
	summary string
}

func repoRootHere(t *testing.T) string {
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

func readText(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// tableRows is the rows of a ci table, split at tabs, as the scripts read them (no blank row, no comment).
func tableRows(t *testing.T, path string) [][]string {
	t.Helper()
	var out [][]string
	for _, line := range strings.Split(readText(t, path), "\n") {
		if strings.TrimLeft(line, " \t\r\v\f") == "" || strings.HasPrefix(strings.TrimLeft(line, " \t\r\v\f"), "#") {
			continue
		}
		out = append(out, strings.Split(line, "\t"))
	}
	return out
}

func readTable(path string) shardplan.Table {
	if path == "" {
		return shardplan.Table{}
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return shardplan.Table{Path: path}
	}
	return shardplan.Table{Path: path, Text: string(b)}
}

func importPaths(keys []string) []string {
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

func linesOf(items []string) string {
	if len(items) == 0 {
		return ""
	}
	return strings.Join(items, "\n") + "\n"
}

// bashArray is the words of the bash array NAME=( ... ) of a script, one per line as ci/check_go.sh writes its package
// lists (the auth legs' AUTH_PACKAGES and AUTH_RACE_PACKAGES), so the auth cases plan the packages the legs plan.
func bashArray(t *testing.T, script, name string) []string {
	t.Helper()
	_, rest, ok := strings.Cut(readText(t, script), "\n"+name+"=(\n")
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
			words = append(words, w)
		}
	}
	if len(words) == 0 {
		t.Fatalf("%s: the %s array is empty", script, name)
	}
	return words
}

// runAwk runs ci/<script> under awk in the C locale, as ci/check_go.sh runs it.
func runAwk(script string, pc parityCase, summary string) (parityRun, error) {
	args := []string{}
	for _, v := range pc.vars {
		value := v[1]
		if v[0] == "summary" {
			value = summary
		}
		args = append(args, "-v", v[0]+"="+value)
	}
	args = append(args, "-f", script)
	if pc.file != "" {
		args = append(args, pc.file)
	}
	cmd := exec.Command("awk", args...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "LC_ALL=C"}
	cmd.Stdin = strings.NewReader(pc.input)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	run := parityRun{}
	if err := cmd.Run(); err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			return run, err
		}
		run.code = exit.ExitCode()
	}
	run.stdout = stdout.String()
	run.stderr = stderr.String()
	if summary != "" {
		if b, err := os.ReadFile(summary); err == nil {
			run.summary = string(b)
		}
	}
	return run, nil
}

// runGo runs the port of the case's script on the same values, tables and input.
func runGo(pc parityCase) (parityRun, error) {
	vars := map[string]string{}
	for _, v := range pc.vars {
		vars[v[0]] = v[1]
	}
	var r shardplan.Result
	run := parityRun{}
	switch pc.script {
	case "go_race_shard.awk":
		c := shardplan.Config{Mod: vars["mod"], Shard: vars["shard"], Count: vars["count"], Defw: vars["defw"], Part: vars["part"]}
		c.Serial = vars["serial"]
		c.Serialx = vars["serialx"]
		c.Chain = vars["chain"]
		c.Rserial = vars["rserial"]
		c.Rk = vars["rk"]
		c.Rcap = vars["rcap"]
		c.Cutkey = vars["cutkey"]
		c.Cutparts = vars["cutparts"]
		c.Cutpart = vars["cutpart"]
		c.Restpart = vars["restpart"]
		c.Weights = readTable(vars["weights"])
		c.Solo = readTable(vars["solo"])
		c.Pin = readTable(vars["pin"])
		c.Splits = readTable(vars["splits"])
		c.Tests = readTable(vars["tests"])
		c.Apart = readTable(vars["apart"])
		c.Tapart = readTable(vars["tapart"])
		r = shardplan.Plan(c, pc.input)
	case "go_providersync_race_shard.awk":
		r = shardplan.Providersync(shardplan.ProvidersyncConfig{Shard: vars["shard"], Count: vars["count"], Defw: vars["defw"], Weights: readTable(vars["weights"])}, pc.input)
	case "go_race_missing_rows.awk":
		r = shardplan.MissingRows(vars["mod"], readTable(vars["weights"]), pc.input)
	case "go_race_unweighted_slow.awk":
		c := shardplan.SlowConfig{Thresh: vars["thresh"], Failthresh: vars["failthresh"], Label: vars["label"], Rowprefix: vars["rowprefix"], Rowunit: vars["rowunit"]}
		c.Weights = readTable(vars["weights"])
		b, err := os.ReadFile(pc.file)
		if err != nil {
			return run, err
		}
		var summary string
		r, summary = shardplan.UnweightedSlow(c, string(b))
		if _, ok := vars["summary"]; ok {
			run.summary = summary
		}
	default:
		return run, fmt.Errorf("no port of %s", pc.script)
	}
	run.stdout = r.Stdout
	run.stderr = r.Stderr
	run.code = r.Code
	return run, nil
}

func sortedLines(s string) string {
	lines := strings.Split(s, "\n")
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

// parityDiff names the first difference between the two runs, or "". With sorted, stderr and the summary compare as
// sorted lines: the guard prints each group in awk's for-in order, which the awks do not fix, and the port sorts it.
func parityDiff(a, g parityRun, sorted bool) string {
	as, gs, asum, gsum := a.stderr, g.stderr, a.summary, g.summary
	if sorted {
		as, gs, asum, gsum = sortedLines(as), sortedLines(gs), sortedLines(asum), sortedLines(gsum)
	}
	switch {
	case a.code != g.code:
		return fmt.Sprintf("exit %d (awk) vs %d (Go); awk stderr %q, Go stderr %q", a.code, g.code, a.stderr, g.stderr)
	case a.stdout != g.stdout:
		return "stdout differs: " + firstDiff(a.stdout, g.stdout)
	case as != gs:
		return "stderr differs: " + firstDiff(as, gs)
	case asum != gsum:
		return "summary differs: " + firstDiff(asum, gsum)
	}
	return ""
}

func firstDiff(a, g string) string {
	al := strings.Split(a, "\n")
	gl := strings.Split(g, "\n")
	for i := 0; i < len(al) || i < len(gl); i++ {
		var x, y string
		if i < len(al) {
			x = al[i]
		}
		if i < len(gl) {
			y = gl[i]
		}
		if x != y || i >= len(al) || i >= len(gl) {
			return fmt.Sprintf("line %d: awk %q, Go %q", i+1, x, y)
		}
	}
	return "same lines"
}

// parityInputs is what the cases read: the real ci tables at HEAD and the package lists derived from them.
type parityInputs struct {
	root        string
	tmp         string
	ci          func(name string) string
	raceWeights string
	allPkgs     []string
	racePkgs    []string
}

// newParityInputs derives the package list from ci/go_race_weights.d: the race weights census (check_go.sh race-weights-rows,
// TestEveryPackageOfTheRootModuleHasAWeightsRow) keeps exactly one file per package of the root module, so its keys are the
// go list ./... of the root module, without running go list. The weights stream is race_weights_rows: every row of every file.
// Each ci file has its own literal path, so the go.yml path filters see every file a case reads (TestGoWorkflowPathFilters).
func newParityInputs(t *testing.T) parityInputs {
	t.Helper()
	root := repoRootHere(t)
	in := parityInputs{root: root, tmp: t.TempDir()}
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
	in.ci = func(name string) string {
		path, ok := files[name]
		if !ok {
			t.Fatalf("the parity cell reads no ci file %s: add its literal path", name)
		}
		return path
	}
	dir := in.ci("go_race_weights.d")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var stream strings.Builder
	var keys []string
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".tsv") {
			continue
		}
		for _, line := range strings.Split(readText(t, filepath.Join(dir, e.Name())), "\n") {
			if strings.HasPrefix(line, "#") || strings.TrimLeft(line, " \t\r\v\f") == "" {
				continue
			}
			stream.WriteString(line + "\n")
			key, _, _ := strings.Cut(line, "\t")
			keys = append(keys, key)
		}
	}
	if len(keys) < 300 {
		t.Fatalf("ci/go_race_weights.d holds %d rows: the package list would be too small to compare", len(keys))
	}
	in.raceWeights = filepath.Join(in.tmp, "race-weights.tsv")
	if err := os.WriteFile(in.raceWeights, []byte(stream.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	in.allPkgs = importPaths(keys)
	excluded := map[string]bool{repoModule + "/internal/providersync": true}
	for _, f := range tableRows(t, in.ci("race_excluded_packages.tsv")) {
		excluded[repoModule+"/"+f[0]] = true
	}
	for _, p := range in.allPkgs {
		if !excluded[p] {
			in.racePkgs = append(in.racePkgs, p)
		}
	}
	return in
}

func (in parityInputs) write(t *testing.T, name, text string) string {
	t.Helper()
	path := filepath.Join(in.tmp, name)
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func raceLegCap(count int) string {
	w := (1350.0 - 40) / 0.50
	w -= 250.0 * 5 / float64(count)
	return fmt.Sprintf("%.2f", w)
}

func shardCase(name string, vars [][2]string, input string) parityCase {
	return parityCase{name: name, script: "go_race_shard.awk", vars: vars, input: input}
}

// planCases are the plans of every leg kind ci/check_go.sh runs, on the real tables, at the shipped leg counts and others.
func (in parityInputs) planCases(t *testing.T) []parityCase {
	t.Helper()
	var cases []parityCase
	race := linesOf(in.racePkgs)
	all := linesOf(in.allPkgs)
	raceVars := func(shard, count int, part string) [][2]string {
		return [][2]string{{"mod", repoModule}, {"shard", strconv.Itoa(shard)}, {"count", strconv.Itoa(count)}, {"weights", in.raceWeights},
			{"solo", in.ci("go_race_solo.tsv")}, {"part", part}, {"splits", in.ci("go_race_splits.tsv")}, {"tests", in.ci("go_race_split_weights.tsv")},
			{"rserial", "1"}, {"rk", "3.5"}, {"apart", in.ci("go_race_apart.tsv")}, {"rcap", raceLegCap(count)}}
	}
	for _, count := range []int{16, 13, 12} {
		for s := 1; s <= count; s++ {
			for _, part := range []string{"", "solo"} {
				cases = append(cases, shardCase(fmt.Sprintf("race %d/%d part %q", s, count, part), raceVars(s, count, part), race))
			}
		}
	}
	for s := 1; s <= 16; s++ {
		v := raceVars(s, 16, "")
		v[8] = [2]string{"rserial", "0"}
		cases = append(cases, shardCase(fmt.Sprintf("race %d/16 rserial 0", s), v, race))
		v = raceVars(s, 16, "")
		v[11] = [2]string{"rcap", "1"}
		cases = append(cases, shardCase(fmt.Sprintf("race %d/16 rcap 1", s), v, race))
		v = raceVars(s, 16, "")
		v[9] = [2]string{"rk", "1.7"}
		v[10] = [2]string{"apart", ""}
		cases = append(cases, shardCase(fmt.Sprintf("race %d/16 rk 1.7 no apart", s), v, race))
		v = raceVars(s, 16, "")
		v[9] = [2]string{"rk", ""}
		cases = append(cases, shardCase(fmt.Sprintf("race %d/16 rk default", s), v, race))
	}
	testVars := func(shard, count int, tapart bool) [][2]string {
		v := [][2]string{{"mod", repoModule}, {"shard", strconv.Itoa(shard)}, {"count", strconv.Itoa(count)}, {"weights", in.ci("go_test_weights.tsv")},
			{"pin", in.ci("go_test_pins.tsv")}, {"splits", in.ci("go_test_splits.tsv")}, {"tests", in.ci("go_test_split_weights.tsv")},
			{"serial", "internal/gqlgenguard"}, {"chain", "1"}, {"defw", "1"}}
		if tapart {
			v = append(v, [2]string{"tapart", in.ci("go_test_apart.tsv")})
		}
		return v
	}
	for s := 1; s <= 13; s++ {
		cases = append(cases, shardCase(fmt.Sprintf("test %d/13", s), testVars(s, 13, true), all))
	}
	for s := 1; s <= 10; s++ {
		cases = append(cases, shardCase(fmt.Sprintf("test %d/10 no tapart", s), testVars(s, 10, false), all))
	}
	for s := 1; s <= 5; s++ {
		v := [][2]string{{"mod", repoModule}, {"shard", strconv.Itoa(s)}, {"count", "5"}, {"weights", in.ci("go_test_weights.tsv")},
			{"pin", in.ci("go_test_pins.tsv")}, {"serial", "internal/gqlgenguard"}, {"serialx", "2"}, {"defw", "1"}}
		cases = append(cases, shardCase(fmt.Sprintf("test %d/5 pins serialx no chain", s), v, all))
	}
	authPatterns := bashArray(t, in.ci("check_go.sh"), "AUTH_PACKAGES")
	var auth []string
	for _, p := range in.allPkgs {
		key := strings.TrimPrefix(p, repoModule+"/")
		for _, pat := range authPatterns {
			base := strings.TrimSuffix(strings.TrimPrefix(pat, "./"), "/...")
			if key == base || strings.HasPrefix(key, base+"/") {
				auth = append(auth, p)
				break
			}
		}
	}
	if len(auth) < 20 {
		t.Fatalf("the auth package patterns match %d packages", len(auth))
	}
	var raceKeys []string
	for _, pat := range bashArray(t, in.ci("check_go.sh"), "AUTH_RACE_PACKAGES") {
		raceKeys = append(raceKeys, strings.TrimPrefix(pat, "./"))
	}
	authRace := importPaths(raceKeys)
	cases = append(cases, shardCase("auth test 1/1", [][2]string{{"mod", repoModule}, {"shard", "1"}, {"count", "1"}, {"weights", in.ci("go_test_weights.tsv")}, {"splits", ""}, {"tests", ""}, {"defw", "1"}}, linesOf(auth)))
	for _, count := range []int{3, 2} {
		for s := 1; s <= count; s++ {
			v := [][2]string{{"mod", repoModule}, {"shard", strconv.Itoa(s)}, {"count", strconv.Itoa(count)}, {"weights", in.raceWeights},
				{"splits", in.ci("auth_race_splits.tsv")}, {"tests", in.ci("auth_race_split_weights.tsv")}, {"defw", "1"}}
			cases = append(cases, shardCase(fmt.Sprintf("auth race %d/%d", s, count), v, linesOf(auth)))
		}
	}
	for s := 1; s <= 4; s++ {
		v := [][2]string{{"mod", repoModule}, {"shard", strconv.Itoa(s)}, {"count", "4"}, {"weights", in.ci("auth_race_integration_weights.tsv")},
			{"splits", in.ci("auth_race_integration_splits.tsv")}, {"tests", in.ci("auth_race_integration_split_weights.tsv")}, {"defw", "1"}}
		cases = append(cases, shardCase(fmt.Sprintf("auth race-integration %d/4", s), v, linesOf(authRace)))
	}
	return cases
}

// cutCases cut every split package of the four split tables: the listing is the package's measured names plus unmeasured
// ones (the hash part, or the rest part of the race legs), so every rule of the cut runs on the real rows.
func (in parityInputs) cutCases(t *testing.T) []parityCase {
	t.Helper()
	var cases []parityCase
	for _, set := range []struct {
		splits, tests string
		rest          bool
	}{
		{"go_test_splits.tsv", "go_test_split_weights.tsv", false},
		{"go_race_splits.tsv", "go_race_split_weights.tsv", true},
		{"auth_race_splits.tsv", "auth_race_split_weights.tsv", false},
		{"auth_race_integration_splits.tsv", "auth_race_integration_split_weights.tsv", false},
	} {
		rowsOf := map[string][]string{}
		for _, f := range tableRows(t, in.ci(set.tests)) {
			rowsOf[f[0]] = append(rowsOf[f[0]], f[1])
		}
		for _, f := range tableRows(t, in.ci(set.splits)) {
			key, parts := f[0], f[1]
			names := append([]string{}, rowsOf[key]...)
			for i := 1; i <= 12; i++ {
				names = append(names, fmt.Sprintf("TestZzParityUnmeasured%02d", i))
			}
			names = append(names, "ExampleZzParity", "FuzzZzParity")
			sort.Strings(names)
			n, _ := strconv.Atoi(parts)
			for p := 0; p <= n; p++ {
				cutpart := ""
				if p > 0 {
					cutpart = strconv.Itoa(p)
				}
				v := [][2]string{{"cutkey", key}, {"cutparts", parts}, {"cutpart", cutpart}, {"tests", in.ci(set.tests)}}
				if set.rest {
					v = append(v, [2]string{"restpart", parts})
				}
				cases = append(cases, shardCase(fmt.Sprintf("cut %s %s part %q", set.tests, key, cutpart), v, linesOf(names)))
			}
		}
	}
	return cases
}

// plantedCases are a planted table for every refusal of the engine and for each WARN line, on small fixtures.
func (in parityInputs) plantedCases(t *testing.T) []parityCase {
	t.Helper()
	m := "example.com/m"
	pkgs := linesOf([]string{m + "/a", m + "/b", m + "/c", m + "/h1", m + "/h2", m + "/h3", "", m})
	w := in.write(t, "p-weights.tsv", "a\t5\nb\t7\nc\t3\nh1\t90\nh2\t80\nh3\t70\n.\t2\n")
	sp := in.write(t, "p-splits.tsv", "a\t2\n")
	ts := in.write(t, "p-tests.tsv", "a\tTestX\t3\na\tTestY\t4\n")
	file := func(name, text string) string { return in.write(t, name, text) }
	base := func(extra ...[2]string) [][2]string {
		return append([][2]string{{"mod", m}, {"shard", "1"}, {"count", "2"}, {"weights", w}}, extra...)
	}
	planted := map[string][][2]string{
		"chain solo":           base([2]string{"chain", "1"}, [2]string{"solo", file("p-solo.tsv", "b\tr\n")}),
		"hand part row":        {{"mod", m}, {"shard", "1"}, {"count", "2"}, {"chain", "1"}, {"weights", file("p-wpart.tsv", "a#1\t5\n")}},
		"bad split":            base([2]string{"splits", file("p-badsplit.tsv", "a\t1\n")}),
		"split repeats":        base([2]string{"splits", file("p-splitrep.tsv", "a\t2\na\t3\n")}),
		"tapart no chain":      base([2]string{"tapart", file("p-ta.tsv", "a\tr\n")}),
		"bad tapart":           base([2]string{"chain", "1"}, [2]string{"tapart", file("p-badta.tsv", "a\t  \n")}),
		"tapart repeats":       base([2]string{"chain", "1"}, [2]string{"tapart", file("p-tarep.tsv", "a\tr\na\tq\n")}),
		"bad test row":         base([2]string{"tests", file("p-badtest.tsv", "a\tCheckX\t3\n")}),
		"test row repeats":     base([2]string{"tests", file("p-testrep.tsv", "a\tTestX\t3\na\tTestX\t4\n")}),
		"test row no split":    base([2]string{"splits", sp}, [2]string{"tests", file("p-testns.tsv", "b\tTestX\t3\n")}),
		"bad apart":            base([2]string{"apart", file("p-badapart.tsv", "far\ta\t3\n")}),
		"apart heavy repeats":  base([2]string{"apart", file("p-aprep.tsv", "heavy\th1\t3\nheavy\th1\t4\n")}),
		"apart heavy split":    base([2]string{"splits", sp}, [2]string{"apart", file("p-apsplit.tsv", "heavy\ta\t3\n")}),
		"apart heavy solo":     base([2]string{"solo", file("p-solo2.tsv", "h1\tr\n")}, [2]string{"apart", file("p-apsolo.tsv", "heavy\th1\t3\n")}),
		"apart heavy no row":   base([2]string{"apart", file("p-apnorow.tsv", "heavy\tzz\t3\n")}),
		"apart part of none":   base([2]string{"splits", sp}, [2]string{"apart", file("p-appart.tsv", "part\ta\t3\n")}),
		"apart part repeats":   base([2]string{"splits", sp}, [2]string{"apart", file("p-appartrep.tsv", "part\ta\t2\npart\ta\t02\n")}),
		"split pinned":         base([2]string{"splits", sp}, [2]string{"pin", file("p-pin.tsv", "a\tr\n")}),
		"split solo":           base([2]string{"splits", sp}, [2]string{"solo", file("p-solo3.tsv", "a\tr\n")}),
		"chain too few rows":   base([2]string{"chain", "1"}, [2]string{"splits", file("p-split3.tsv", "a\t3\n")}, [2]string{"tests", ts}),
		"heavy no free leg":    base([2]string{"rserial", "1"}, [2]string{"apart", file("p-heavy.tsv", "heavy\th1\t9\nheavy\th2\t9\nheavy\th3\t9\n")}),
		"cap warn":             base([2]string{"rserial", "1"}, [2]string{"rcap", "50"}, [2]string{"splits", sp}),
		"tapart warn one leg":  {{"mod", m}, {"shard", "1"}, {"count", "1"}, {"chain", "1"}, {"weights", w}, {"splits", file("p-split2.tsv", "a\t2\nb\t2\n")}, {"tests", file("p-tests2.tsv", "a\tTestX\t3\na\tTestY\t4\nb\tTestX\t3\nb\tTestY\t4\n")}, {"tapart", file("p-ta2.tsv", "a\tr\nb\tr\n")}},
		"default weight":       {{"mod", m}, {"shard", "2"}, {"count", "3"}},
		"weights missing file": base([2]string{"weights", filepath.Join(in.tmp, "no-such-file.tsv")}),
		"cut restpart range":   {{"cutkey", "a"}, {"cutparts", "2"}, {"restpart", "3"}, {"tests", ts}},
		"cut stale row":        {{"cutkey", "a"}, {"cutparts", "2"}, {"tests", ts}},
		"cut too few rows":     {{"cutkey", "a"}, {"cutparts", "3"}, {"tests", ts}},
		"cut no tests":         {{"cutkey", "a"}, {"cutparts", "2"}},
	}
	var cases []parityCase
	for name, vars := range planted {
		input := pkgs
		if strings.HasPrefix(name, "cut ") {
			input = "TestX\nTestZ\n"
		}
		cases = append(cases, shardCase("planted "+name, vars, input))
		if !strings.HasPrefix(name, "cut ") {
			for _, s := range []string{"2", "3"} {
				v := append([][2]string{}, vars...)
				v = append(v, [2]string{"shard", s})
				cases = append(cases, shardCase("planted "+name+" shard "+s, v, input))
			}
		}
	}
	return cases
}

// scriptCases are the providersync slices, the missing-rows census and the unweighted-slow guard on the real tables.
func (in parityInputs) scriptCases(t *testing.T) []parityCase {
	t.Helper()
	var cases []parityCase
	psWeights := in.ci("go_providersync_race_weights.tsv")
	var names []string
	for _, f := range tableRows(t, psWeights) {
		names = append(names, f[0])
	}
	if len(names) < 100 {
		t.Fatalf("%s holds %d rows", psWeights, len(names))
	}
	for i := 1; i <= 5; i++ {
		names = append(names, fmt.Sprintf("TestZzParityUnweighted%02d", i))
	}
	names = append(names, "BenchmarkZzParity", "")
	listing := linesOf(names)
	ps := func(name string, vars ...[2]string) {
		cases = append(cases, parityCase{name: name, script: "go_providersync_race_shard.awk", vars: vars, input: listing})
	}
	for _, count := range []int{16, 3} {
		for leg := 1; leg <= count; leg++ {
			ps(fmt.Sprintf("providersync %d/%d", leg, count), [2]string{"shard", strconv.Itoa(leg)}, [2]string{"count", strconv.Itoa(count)}, [2]string{"weights", psWeights})
		}
	}
	for leg := 1; leg <= 4; leg++ {
		ps(fmt.Sprintf("providersync %d/4 defw 7", leg), [2]string{"shard", strconv.Itoa(leg)}, [2]string{"count", "4"}, [2]string{"weights", psWeights}, [2]string{"defw", "7"})
	}
	empty := in.write(t, "empty.tsv", "# no row\n\n")
	ps("providersync no weights", [2]string{"shard", "1"}, [2]string{"count", "2"})
	ps("providersync empty weights", [2]string{"shard", "1"}, [2]string{"count", "2"}, [2]string{"weights", empty})
	missing := func(name, input string, vars ...[2]string) {
		cases = append(cases, parityCase{name: name, script: "go_race_missing_rows.awk", vars: vars, input: input})
	}
	withNew := linesOf(append(append([]string{}, in.allPkgs...), repoModule+"/internal/zzparity/missing", "other.example/x"))
	missing("missing rows real", linesOf(in.allPkgs), [2]string{"mod", repoModule}, [2]string{"weights", in.raceWeights})
	missing("missing rows planted", withNew, [2]string{"mod", repoModule}, [2]string{"weights", in.raceWeights})
	missing("missing rows empty list", "\n", [2]string{"mod", repoModule}, [2]string{"weights", in.raceWeights})
	missing("missing rows no weights", withNew, [2]string{"mod", repoModule})
	missing("missing rows empty weights", withNew, [2]string{"mod", repoModule}, [2]string{"weights", empty})

	weighted := names[0]
	mixed := in.write(t, "mixed.json", linesOf([]string{
		event("run", "TestWarnA", ""), event("pass", "TestWarnA", "30"), event("pass", "TestWarnB", "44.99"),
		event("pass", "TestWarnC", "31.5"), event("fail", "TestFailA", "45"), event("pass", "TestFailB", "120.25"),
		event("pass", weighted, "300"), event("pass", "TestSub/case", "99"), event("skip", "TestSkip", "99"),
		event("pass", "TestQuick", "29.99"), event("run", "TestHangA", ""), event("run", weighted+"Hang", ""),
		event("run", "TestHangB", ""), `{"Action":"output","Test":"TestNot","Elapsed":99}`,
	}))
	clean := in.write(t, "clean.json", linesOf([]string{event("run", "TestA", ""), event("pass", "TestA", "1.5"), event("pass", weighted, "200")}))
	none := in.write(t, "none.json", linesOf([]string{`{"Action":"output","Output":"ok"}`, event("output", "TestA", "")}))
	var key string
	var splitRows strings.Builder
	for _, f := range tableRows(t, in.ci("go_race_split_weights.tsv")) {
		if key == "" {
			key = f[0]
		}
		if f[0] == key && len(f) > 2 {
			splitRows.WriteString(f[1] + "\t" + f[2] + "\n")
		}
	}
	keyWeights := in.write(t, "key-weights.tsv", splitRows.String())
	slow := func(name, file string, vars ...[2]string) {
		cases = append(cases, parityCase{name: name, script: "go_race_unweighted_slow.awk", vars: vars, file: file, sorted: true})
	}
	slow("slow providersync", mixed, [2]string{"weights", psWeights}, [2]string{"thresh", "30"}, [2]string{"failthresh", "45"}, [2]string{"summary", "@"}, [2]string{"label", "ci/go_providersync_race_weights.tsv"})
	slow("slow defaults", mixed, [2]string{"weights", psWeights})
	slow("slow race split part", mixed, [2]string{"weights", keyWeights}, [2]string{"thresh", "30"}, [2]string{"failthresh", "45"}, [2]string{"summary", "@"},
		[2]string{"rowprefix", key + "\t"}, [2]string{"rowunit", "s"}, [2]string{"label", "ci/go_race_split_weights.tsv (" + key + ")"})
	slow("slow thresholds 10 20", mixed, [2]string{"weights", psWeights}, [2]string{"thresh", "10"}, [2]string{"failthresh", "20"})
	slow("slow clean", clean, [2]string{"weights", psWeights}, [2]string{"summary", "@"})
	slow("slow no result", none, [2]string{"weights", psWeights})
	slow("slow fail below warn", clean, [2]string{"weights", psWeights}, [2]string{"failthresh", "29"})
	slow("slow fail not whole", clean, [2]string{"weights", psWeights}, [2]string{"thresh", "1"}, [2]string{"failthresh", "4.5"})
	slow("slow no weights", clean)
	slow("slow empty weights", clean, [2]string{"weights", empty})
	return cases
}

// TestShardPlanMatchesTheAwk runs each awk script of the shard planners (ci/go_race_shard.awk,
// ci/go_providersync_race_shard.awk, ci/go_race_missing_rows.awk, ci/go_race_unweighted_slow.awk) and its port in
// internal/cigates/shardplan on the same inputs: every leg of the race, test and auth plans at the shipped counts on the
// tables at HEAD, the cut of every split package, a planted table for each refusal and WARN line, the providersync slices,
// the missing-rows census and the unweighted-slow guard. Stdout, stderr and the exit code must be the same bytes; the guard
// compares stderr and its summary as sorted lines (the script's for-in order is the awk's own).
func TestShardPlanMatchesTheAwk(t *testing.T) {
	in := newParityInputs(t)
	for _, script := range []string{"go_race_shard.awk", "go_providersync_race_shard.awk", "go_race_missing_rows.awk", "go_race_unweighted_slow.awk"} {
		readText(t, in.ci(script))
	}
	var cases []parityCase
	cases = append(cases, in.planCases(t)...)
	cases = append(cases, in.cutCases(t)...)
	cases = append(cases, in.plantedCases(t)...)
	cases = append(cases, in.scriptCases(t)...)
	sort.Slice(cases, func(i, j int) bool { return cases[i].name < cases[j].name })
	type outcome struct {
		diff    string
		refused bool
		warned  bool
		err     error
	}
	outcomes := make([]outcome, len(cases))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < runtime.NumCPU(); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				pc := cases[i]
				summary := ""
				for _, v := range pc.vars {
					if v[0] == "summary" {
						summary = filepath.Join(in.tmp, "summary-"+strconv.Itoa(i))
					}
				}
				a, err := runAwk(in.ci(pc.script), pc, summary)
				if err != nil {
					outcomes[i].err = err
					continue
				}
				g, err := runGo(pc)
				if err != nil {
					outcomes[i].err = err
					continue
				}
				outcomes[i].diff = parityDiff(a, g, pc.sorted)
				outcomes[i].refused = a.code != 0
				outcomes[i].warned = strings.Contains(a.stderr, "WARN ") || strings.Contains(a.stderr, "::warning::")
			}
		}()
	}
	for i := range cases {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	refused, warned := 0, 0
	for i, o := range outcomes {
		switch {
		case o.err != nil:
			t.Errorf("%s: %v", cases[i].name, o.err)
		case o.diff != "":
			t.Errorf("%s: %s", cases[i].name, o.diff)
		}
		if o.refused {
			refused++
		}
		if o.warned {
			warned++
		}
	}
	if len(cases) < 250 || refused < 25 || warned < 5 {
		t.Errorf("only %d cases, %d refused, %d warned: the comparison set shrank", len(cases), refused, warned)
	}
	t.Logf("parity: %d cases (%d exit non-zero, %d print a WARN or ::warning:: line): awk and Go agree on every one", len(cases), refused, warned)
}

// The planted control of the parity cell: the comparison sees a plan of another leg, a changed message and another exit.
func TestTheParityComparisonSeesADifference(t *testing.T) {
	t.Parallel()
	base := parityRun{stdout: "a\nb\n", stderr: "WARN x\n", code: 0}
	for name, other := range map[string]parityRun{
		"stdout": {stdout: "a\n", stderr: "WARN x\n"},
		"stderr": {stdout: "a\nb\n", stderr: "WARN y\n"},
		"exit":   {stdout: "a\nb\n", stderr: "WARN x\n", code: 2},
	} {
		if parityDiff(base, other, false) == "" {
			t.Errorf("%s: no difference seen", name)
		}
	}
	if d := parityDiff(parityRun{stderr: "b\na\n"}, parityRun{stderr: "a\nb\n"}, true); d != "" {
		t.Errorf("sorted compare of the same lines in another order: %s", d)
	}
	if d := parityDiff(parityRun{stderr: "b\na\n"}, parityRun{stderr: "a\nb\n"}, false); d == "" {
		t.Error("an exact compare of lines in another order saw no difference")
	}
}
