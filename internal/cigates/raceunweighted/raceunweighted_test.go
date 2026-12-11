package raceunweighted_test

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/cienv"
)

// CHAOS-10481: the providersync race leg runs go test -json and fails, naming the test, when a top-level test took >= 30 s and
// has no row in ci/go_providersync_race_weights.tsv. These tests drive the real ci/check_go.sh with a stand-in go that replays a
// canned -json stream; nothing here starts a container or a real test run.

const standInGo = `#!/usr/bin/env bash
if [ "$1" != "test" ]; then exec "%[1]s" "$@"; fi
case " $* " in *" -list "*) ;; *) printf '%%s\n' "$*" >> "${FAKE_GO_TEST_LOG}" ;; esac
# CHAOS-13833, CHAOS-13958: a race split package's (ci/go_race_splits.tsv) -race listing is its rows in ci/go_race_split_weights.tsv
# (so the real cutter runs on the real table) and each part call passes the names of its -run.
split_key="${*: -1}"; split_key="${split_key#./}"; split_key="${split_key#github.com/full-chaos/dev-health-ops/}"
if [[ " $* " == *" -race "* ]] && awk -F'\t' -v k="${split_key}" '!/^#/ && $1 == k { f = 1 } END { exit !f }' "${FAKE_GO_RACE_SPLITS}"; then
  case " $* " in *" -list "*) awk -F'\t' -v k="${split_key}" '!/^#/ && $1 == k { print $2 }' "${FAKE_GO_RACE_SPLIT_WEIGHTS}"; exit 0 ;; esac
  run="" prev=""
  for a in "$@"; do [ "$prev" = -run ] && run="$a"; prev="$a"; done
  run="${run#^(}"; run="${run%%)\$}"
  IFS='|' read -r -a names <<<"$run"
  for n in "${names[@]}"; do
    printf '{"Action":"pass","Package":"github.com/full-chaos/dev-health-ops/%%s","Test":"%%s","Elapsed":0}\n' "${split_key}" "$n"
  done
  exit 0
fi
case " $* " in *" ./internal/providersync "*) ;; *) exit 0 ;; esac
case " $* " in
  *" -list "*) printf 'TestAlpha\nTestBeta\nTestGamma\nTestDelta\nTestWeighted\nok  \tpkg\t0.01s\n'; exit 0 ;;
esac
printf '%%s\n' "$*" >> "${FAKE_GO_LOG}"
cat "${FAKE_GO_JSON}"
exit "${FAKE_GO_RC:-0}"
`

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			if err := trackRepo(dir); err != nil {
				t.Fatal(err)
			}
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found above the test directory")
		}
		dir = parent
	}
}

func ev(action, test string, elapsed float64) string {
	if action == "pass" || action == "fail" {
		return fmt.Sprintf(`{"Time":"2026-01-01T00:00:00Z","Action":%q,"Package":"p","Test":%q,"Elapsed":%v}`, action, test, elapsed)
	}
	return fmt.Sprintf(`{"Time":"2026-01-01T00:00:00Z","Action":%q,"Package":"p","Test":%q}`, action, test)
}

func out(test, text string) string {
	return fmt.Sprintf(`{"Time":"2026-01-01T00:00:00Z","Action":"output","Package":"p","Test":%q,"Output":%q}`, test, text)
}

type run struct {
	Stdout, Stderr string
	Err            error
	Code           int
	JSONDir        string
	Calls          []string
	TestRuns       []string // every go test call of any package that is not a -list
}

// leg runs `check_go.sh ci-leg race SHARD 3` with the stand-in go replaying stream; weights is the TSV text ("" = the real table).
func leg(t *testing.T, shard string, stream []string, rc int, weights string, env ...string) run {
	t.Helper()
	return checkGo(t, []string{"ci-leg", "race", shard, "3"}, stream, rc, weights, env...)
}

// checkGo runs `check_go.sh ARGS...` with the stand-in go, as leg does.
func checkGo(t *testing.T, args []string, stream []string, rc int, weights string, env ...string) run {
	t.Helper()
	realGo, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	for _, d := range []string{bin, filepath.Join(dir, "tmp"), filepath.Join(dir, "json")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	write := func(p, s string) string {
		if err := os.WriteFile(p, []byte(s), 0o755); err != nil {
			t.Fatal(err)
		}
		return p
	}
	write(filepath.Join(bin, "go"), fmt.Sprintf(standInGo, realGo))
	jsonFile := write(filepath.Join(dir, "stream.json"), strings.Join(stream, "\n")+"\n")
	log := write(filepath.Join(dir, "calls.log"), "")
	testLog := write(filepath.Join(dir, "test-calls.log"), "")
	root := repoRoot(t)
	full := cienv.Scrubbed("PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
		"FAKE_GO_JSON="+jsonFile, "FAKE_GO_LOG="+log, "FAKE_GO_TEST_LOG="+testLog, fmt.Sprintf("FAKE_GO_RC=%d", rc),
		"TMPDIR="+filepath.Join(dir, "tmp"), "GO_TEST_JSON_DIR="+filepath.Join(dir, "json"),
		"FAKE_GO_RACE_SPLIT_WEIGHTS="+filepath.Join(root, "ci", "go_race_split_weights.tsv"),
		"FAKE_GO_RACE_SPLITS="+filepath.Join(root, "ci", "go_race_splits.tsv"))
	if weights != "" {
		full = append(full, "GO_PROVIDERSYNC_RACE_WEIGHTS="+write(filepath.Join(dir, "w.tsv"), weights))
	}
	full = append(full, env...)
	cmd := exec.Command("bash", append([]string{filepath.Join(root, "ci", "check_go.sh")}, args...)...)
	cmd.Dir, cmd.Env = root, full
	var so, se bytes.Buffer
	cmd.Stdout, cmd.Stderr = &so, &se
	runErr := cmd.Run()
	code := 0
	if ee, ok := runErr.(*exec.ExitError); ok {
		code = ee.ExitCode()
	}
	lines := func(p string) []string {
		b, _ := os.ReadFile(p)
		var l []string
		for _, s := range strings.Split(string(b), "\n") {
			if s != "" {
				l = append(l, s)
			}
		}
		return l
	}
	return run{so.String(), se.String(), runErr, code, filepath.Join(dir, "json"), lines(log), lines(testLog)}
}

// CHAOS-13833: a race table row that the race plan (shardplan) refuses fails the race leg and the race plan before any go test runs
// (the plan was read from a process substitution, which drops the planner's exit status: the leg planned nothing and passed).
func TestARefusedRaceSplitTableRowFailsTheLegAndThePlanBeforeAnyTest(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	for _, c := range []struct{ table, path, env, msg string }{
		{"go_race_splits.tsv", filepath.Join(root, "ci", "go_race_splits.tsv"), "GO_RACE_SPLITS", "bad split row: malformed-row"},
		{"go_race_split_weights.tsv", filepath.Join(root, "ci", "go_race_split_weights.tsv"), "GO_RACE_SPLIT_WEIGHTS", "bad test row: malformed-row"},
	} {
		b, err := os.ReadFile(c.path)
		if err != nil {
			t.Fatal(err)
		}
		bad := filepath.Join(t.TempDir(), c.table)
		if err := os.WriteFile(bad, append(b, []byte("malformed-row\n")...), 0o644); err != nil {
			t.Fatal(err)
		}
		for _, verb := range [][]string{{"ci-leg", "race", "1", "3"}, {"race-shard-plan", "1", "3"}} {
			r := checkGo(t, verb, nil, 0, "", c.env+"="+bad)
			if r.Code == 0 || strings.Contains(r.Stdout, "ci-leg race: OK") || !strings.Contains(r.Stderr, c.msg) || len(r.TestRuns) != 0 {
				t.Errorf("%s, %s: rc %d, %d go test run(s) %q; want rc != 0, %q and no go test run\nstdout:\n%s\nstderr:\n%s",
					c.table, strings.Join(verb, " "), r.Code, len(r.TestRuns), r.TestRuns, c.msg, r.Stdout, r.Stderr)
			}
		}
	}
}

const rows = "# header\nTestSlowWeighted\t40000\nTestWeighted\t1500\n"

func TestUnweightedTopLevelTestOf45SecondsFailsTheLegAndNamesItAndItsSeconds(t *testing.T) {
	t.Parallel()
	r := leg(t, "1", []string{ev("run", "TestSlowNew", 0), ev("pass", "TestSlowNew", 45.25)}, 0, rows)
	if r.Err == nil {
		t.Fatalf("leg passed with an unweighted 45.25 s test: %s", r.Stdout)
	}
	for _, want := range []string{"unweighted-slow-test: TestSlowNew", "45.25s", "add a row to ci/go_providersync_race_weights.tsv (median ms of 3 race runs)"} {
		if !strings.Contains(r.Stderr, want) {
			t.Errorf("stderr misses %q: %s", want, r.Stderr)
		}
	}
	if strings.Contains(r.Stdout, "ci-leg race: OK") {
		t.Errorf("leg reported success: %s", r.Stdout)
	}
}

func TestPlantedWeightedSlowTestPassesTheSameLeg(t *testing.T) {
	t.Parallel()
	r := leg(t, "1", []string{ev("run", "TestSlowWeighted", 0), ev("pass", "TestSlowWeighted", 31.25)}, 0, rows)
	if r.Err != nil {
		t.Fatalf("leg failed: %v\n%s%s", r.Err, r.Stderr, r.Stdout)
	}
	if len(r.Calls) != 1 || !strings.Contains(r.Calls[0], "-json") || !strings.HasSuffix(r.Calls[0], "./internal/providersync") {
		t.Errorf("providersync run call: %v", r.Calls)
	}
}

func TestPlantedRealWeightsRowCoversItsTest(t *testing.T) {
	t.Parallel()
	r := leg(t, "1", []string{ev("pass", "TestCompactionPlannerEqualsThe9556Planner", 31)}, 0, "")
	if r.Err != nil {
		t.Fatalf("a test with a row in the real table failed the leg: %v\n%s", r.Err, r.Stderr)
	}
}

// CHAOS-14277: 30 <= t < 45 s with no row only warns (the row to add is printed, loud, every time); >= 45 s fails.
func summaryFile(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "summary.md")
}

func TestBandEdgesAreInclusiveAtWarnAndFail(t *testing.T) {
	t.Parallel()
	sum := summaryFile(t)
	r := leg(t, "1", []string{ev("pass", "TestNew", 29.9)}, 0, rows, "GITHUB_STEP_SUMMARY="+sum)
	if r.Err != nil || strings.Contains(r.Stderr, "unweighted-slow") {
		t.Errorf("29.9 s is not silent: %v %s", r.Err, r.Stderr)
	}
	if b, _ := os.ReadFile(sum); strings.Contains(string(b), "unweighted-slow") {
		t.Errorf("29.9 s wrote the summary: %s", b)
	}
	for _, c := range []struct {
		secs float64
		row  string
	}{{30, "TestNew\t30000"}, {30.7, "TestNew\t30700"}, {44.99, "TestNew\t44990"}} {
		sum := summaryFile(t)
		r := leg(t, "1", []string{ev("pass", "TestNew", c.secs)}, 0, rows, "GITHUB_STEP_SUMMARY="+sum)
		if r.Err != nil {
			t.Fatalf("%v s failed the leg (warn band must exit 0): %s", c.secs, r.Stderr)
		}
		for _, want := range []string{"::warning::unweighted-slow-warning: TestNew took", "and has no row in ", "\n" + c.row + "\n"} {
			if !strings.Contains(r.Stderr, want) {
				t.Errorf("%v s: stderr misses %q: %s", c.secs, want, r.Stderr)
			}
		}
		b, _ := os.ReadFile(sum)
		if !strings.Contains(string(b), "add this row:\n"+c.row+"\n") {
			t.Errorf("%v s: summary misses the exact row %q: %q", c.secs, c.row, b)
		}
		if strings.Contains(r.Stderr, "unweighted-slow-test:") || !strings.Contains(r.Stdout, "ci-leg race: OK") {
			t.Errorf("%v s: warn band counted as a failure: %s%s", c.secs, r.Stderr, r.Stdout)
		}
	}
	r = leg(t, "1", []string{ev("pass", "TestNew", 45)}, 0, rows)
	if r.Err == nil || !strings.Contains(r.Stderr, "unweighted-slow-test: TestNew took 45s") {
		t.Errorf("exactly 45 s passed: %v %s", r.Err, r.Stderr)
	}
}

func TestWeightedTestInTheBandIsSilent(t *testing.T) {
	t.Parallel()
	r := leg(t, "1", []string{ev("pass", "TestSlowWeighted", 40)}, 0, rows)
	if r.Err != nil || strings.Contains(r.Stderr, "unweighted-slow") {
		t.Errorf("a weighted 40 s test warned or failed: %v %s", r.Err, r.Stderr)
	}
}

func TestBadFailThresholdExitsTwo(t *testing.T) {
	t.Parallel()
	for _, v := range []string{"20", "abc", "45.5", "-1"} {
		r := leg(t, "1", []string{ev("pass", "TestWeighted", 1)}, 0, rows, "DEV_HEALTH_GO_RACE_UNWEIGHTED_FAIL_SECONDS="+v)
		if r.Err == nil || r.Code != 2 || !strings.Contains(r.Stderr, "must be a whole number of seconds >= the warn threshold") {
			t.Errorf("fail threshold %q: rc %d %v %s", v, r.Code, r.Err, r.Stderr)
		}
	}
}

func TestThresholdEnvOverrideApplies(t *testing.T) {
	t.Parallel()
	band := []string{"DEV_HEALTH_GO_RACE_UNWEIGHTED_SLOW_SECONDS=10", "DEV_HEALTH_GO_RACE_UNWEIGHTED_FAIL_SECONDS=11"}
	if r := leg(t, "1", []string{ev("pass", "TestNew", 12)}, 0, rows, band...); r.Err == nil {
		t.Fatal("12 s passed under a 11 s fail threshold")
	}
	if r := leg(t, "1", []string{ev("pass", "TestNew", 10.5)}, 0, rows, band...); r.Err != nil || !strings.Contains(r.Stderr, "::warning::unweighted-slow-warning: TestNew") {
		t.Fatalf("10.5 s under a 10/11 s band did not warn with rc 0: %v %s", r.Err, r.Stderr)
	}
}

func TestSubtestOver30SecondsUnderAWeightedParentPasses(t *testing.T) {
	t.Parallel()
	r := leg(t, "1", []string{ev("run", "TestSlowWeighted", 0), ev("run", "TestSlowWeighted/sub", 0),
		ev("pass", "TestSlowWeighted/sub", 40), ev("pass", "TestSlowWeighted", 41)}, 0, rows)
	if r.Err != nil {
		t.Fatalf("subtest under a weighted parent failed the leg: %s", r.Stderr)
	}
}

func TestUnweightedParentIsNamedNotItsSubtest(t *testing.T) {
	t.Parallel()
	r := leg(t, "1", []string{ev("pass", "TestNew/sub", 44), ev("pass", "TestNew/other", 3), ev("pass", "TestNew", 47)}, 0, rows)
	if r.Err == nil || !strings.Contains(r.Stderr, "unweighted-slow-test: TestNew took 47s") {
		t.Fatalf("parent not named: %v %s", r.Err, r.Stderr)
	}
	if strings.Contains(r.Stderr, "TestNew/") {
		t.Errorf("a subtest is named: %s", r.Stderr)
	}
}

func TestWeightLookupIsExactNameOnly(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"TestSlowWeightedX", "TestSlowWeight", "testslowweighted", "TestSlowWeighted "} {
		r := leg(t, "1", []string{ev("pass", name, 46)}, 0, rows)
		if r.Err == nil || !strings.Contains(r.Stderr, "unweighted-slow-test: "+name+" took") {
			t.Errorf("near-miss %q counted as weighted: %v %s", name, r.Err, r.Stderr)
		}
	}
	if r := leg(t, "1", []string{ev("pass", "TestSlowWeighted", 35)}, 0, rows); r.Err != nil {
		t.Errorf("exact name failed: %s", r.Stderr)
	}
}

func TestTestThatNeverEndsIsNamedWhenGoTestTimesOut(t *testing.T) {
	t.Parallel()
	r := leg(t, "1", []string{ev("run", "TestHangs", 0), ev("run", "TestDone", 0), ev("pass", "TestDone", 1)}, 2, rows)
	if r.Err == nil || !strings.Contains(r.Stderr, "unfinished-test: TestHangs") {
		t.Fatalf("unfinished test not named: %v %s", r.Err, r.Stderr)
	}
}

func TestStreamWithNoTopLevelResultFailsTheGuard(t *testing.T) {
	t.Parallel()
	for name, stream := range map[string][]string{"empty": {""}, "output only": {out("", "FAIL\n")}, "subtests only": {ev("pass", "TestA/x", 1)}} {
		r := leg(t, "1", stream, 0, rows)
		if r.Err == nil || !strings.Contains(r.Stderr, "holds no top-level test result") {
			t.Errorf("%s: guard passed on nothing: %v %s", name, r.Err, r.Stderr)
		}
	}
}

func TestLegExitCodeIsTheLargerOfGoTestAndGuard(t *testing.T) {
	t.Parallel()
	clean, slow := []string{ev("pass", "TestWeighted", 1)}, []string{ev("pass", "TestNew", 46)}
	if r := leg(t, "1", clean, 1, rows); r.Err == nil {
		t.Error("a failing go test with a clean stream passed the leg")
	}
	if r := leg(t, "1", slow, 0, rows); r.Err == nil {
		t.Error("a passing go test with a slow unweighted test passed the leg")
	}
	both := leg(t, "1", slow, 1, rows)
	one := leg(t, "1", clean, 1, rows)
	if both.Err == nil || both.Code < one.Code || !strings.Contains(both.Stderr, "unweighted-slow-test: TestNew") {
		t.Errorf("a failing run hid the guard or lowered the code: %d vs %d %s", both.Code, one.Code, both.Stderr)
	}
	if r := leg(t, "1", clean, 0, rows); r.Err != nil {
		t.Errorf("clean run failed: %s", r.Stderr)
	}
}

func TestPlainLogStaysReadable(t *testing.T) {
	t.Parallel()
	r := leg(t, "1", []string{ev("run", "TestWeighted", 0), out("TestWeighted", "=== RUN   TestWeighted\nhello from the test\n"), ev("pass", "TestWeighted", 1)}, 0, rows)
	if r.Err != nil {
		t.Fatalf("leg failed: %s", r.Stderr)
	}
	if !strings.Contains(r.Stdout, "=== RUN   TestWeighted\nhello from the test\n") || strings.Contains(r.Stdout, `"Action"`) {
		t.Errorf("log is not the plain go test text: %q", r.Stdout)
	}
}

func TestJSONFileNameCarriesTheLegNumber(t *testing.T) {
	t.Parallel()
	for _, shard := range []string{"1", "2", "3"} {
		r := leg(t, shard, []string{ev("pass", "TestWeighted", 1+0*float64(len(shard)))}, 0, rows)
		if r.Err != nil {
			t.Fatalf("shard %s: %s", shard, r.Stderr)
		}
		entries, _ := os.ReadDir(r.JSONDir)
		if len(entries) != 1 || entries[0].Name() != "providersync-race-"+shard+".json" {
			t.Errorf("shard %s json files: %v", shard, entries)
		}
	}
}
