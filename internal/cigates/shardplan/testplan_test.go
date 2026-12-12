package shardplan_test

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

const (
	nestedMod  = "example.com/n"
	weightsTSV = "ci/go_test_weights.tsv"
)

func frame(dir, modpath string, pkgs ...string) string {
	var b strings.Builder
	b.WriteString(shardplan.ModuleFrame + dir + "\t" + modpath + "\n")
	for _, p := range pkgs {
		b.WriteString(p + "\n")
	}
	return b.String()
}

// planRows is what check_test_shard_plan prints for one module from the plan of its packages.
func planRows(t *testing.T, dir, modpath string, c shardplan.Config, pkgs ...string) string {
	t.Helper()
	c.Mod = modpath
	r := shardplan.Plan(c, strings.Join(pkgs, "\n")+"\n")
	if r.Code != 0 {
		t.Fatalf("plan of %s: exit %d, %q", dir, r.Code, r.Stderr)
	}
	var b strings.Builder
	for _, line := range outLines(r.Stdout) {
		f := strings.Split(line, "\t")
		key := strings.TrimPrefix(f[0], modpath+"/")
		if f[0] == modpath {
			key = "."
		}
		b.WriteString(dir + "\t" + f[0] + "\t" + key)
		if len(f) == 3 {
			b.WriteString("\t" + f[1] + "\t" + f[2])
		}
		b.WriteString("\n")
	}
	return b.String()
}

func testPlanConfig() shardplan.TestPlanConfig {
	return shardplan.TestPlanConfig{
		Shard: "1", Count: "1", Weights: tbl("w", "a\t10\nb\t3\n"), Splits: tbl("sp", "a\t2\n"),
		Tests: tbl("ts", "a\tTestA1\t5\na\tTestA2\t5\n"),
	}
}

// Each module's packages are "module<TAB>package<TAB>key" lines, a split part has its part and parts, and the module's own
// package has the key ".".
func TestTestPlanPrintsTheModulePackageAndKeyOfEachPackage(t *testing.T) {
	t.Parallel()
	in := frame(".", mod, mod, mod+"/a", mod+"/b") + frame("sub", mod+"/sub", mod+"/sub", mod+"/sub/x")
	r := shardplan.TestPlan(testPlanConfig(), in)
	want := []string{
		".\t" + mod + "\t.", ".\t" + mod + "/a\ta\t1\t2", ".\t" + mod + "/a\ta\t2\t2", ".\t" + mod + "/b\tb",
		"sub\t" + mod + "/sub\t.", "sub\t" + mod + "/sub/x\tx",
	}
	got := outLines(r.Stdout)
	if r.Code != 0 || r.Stderr != "" || strings.Join(sortedCopy(got), "\n") != strings.Join(sortedCopy(want), "\n") {
		t.Fatalf("exit %d, stderr %q, stdout:\n%s\nwant the lines:\n%s", r.Code, r.Stderr, r.Stdout, strings.Join(want, "\n"))
	}
	if !strings.HasPrefix(got[len(got)-1], "sub\t") || !strings.HasPrefix(got[0], ".\t") {
		t.Errorf("the modules are not printed in the order of the input: %q", got)
	}
}

func sortedCopy(s []string) []string {
	c := slices.Clone(s)
	slices.Sort(c)
	return c
}

// The test apart table (ci/go_test_apart.tsv) is keyed by root-module package: the plan of the root module reads it, the plan
// of a nested module with the same keys does not.
func TestTestPlanGivesTheApartTableToTheRootModuleOnly(t *testing.T) {
	t.Parallel()
	ts := tbl("ts", "a\tTestA1\t50\na\tTestA2\t40\nb\tTestB1\t50\nb\tTestB2\t40\n")
	base := shardplan.Config{Chain: "1", Defw: "1", Splits: tbl("sp", "a\t2\nb\t2\n"), Tests: ts, Weights: tbl("w", "a\t90\nb\t90\nx\t5\n")}
	apart := tbl("ta", "a\tr\nb\tr\n")
	c := shardplan.TestPlanConfig{Weights: base.Weights, Splits: base.Splits, Tests: ts, Tapart: apart}
	in := frame(".", mod, mod+"/a", mod+"/b", mod+"/x") + frame("nested", nestedMod, nestedMod+"/a", nestedMod+"/b", nestedMod+"/x")
	differs := false
	for count := 2; count <= 4; count++ {
		for shard := 1; shard <= count; shard++ {
			c.Shard, c.Count = strconv.Itoa(shard), strconv.Itoa(count)
			base.Shard, base.Count = c.Shard, c.Count
			withApart := base
			withApart.Tapart = apart
			root := planRows(t, ".", mod, withApart, mod+"/a", mod+"/b", mod+"/x")
			nested := planRows(t, "nested", nestedMod, base, nestedMod+"/a", nestedMod+"/b", nestedMod+"/x")
			if r := shardplan.TestPlan(c, in); r.Code != 0 || r.Stdout != root+nested {
				t.Errorf("shard %d/%d: exit %d, stdout:\n%s\nwant the root plan with the apart table and the nested one without:\n%s", shard, count, r.Code, r.Stdout, root+nested)
			}
			if root != planRows(t, ".", mod, base, mod+"/a", mod+"/b", mod+"/x") {
				differs = true
			}
		}
	}
	if !differs {
		t.Fatal("the apart table changes no shard of the fixture: the cell cannot see which module reads it")
	}
}

// The serial package is named by import path and trimmed to its key per module: it is the serial package of the module
// that holds it and no package of another module.
func TestTestPlanTrimsTheSerialPackagePerModule(t *testing.T) {
	t.Parallel()
	w := tbl("w", "a\t30\nb\t30\nc\t30\nd\t20\nx\t25\n")
	pkgs := func(m string) []string { return []string{m + "/a", m + "/b", m + "/c", m + "/d", m + "/x"} }
	c := shardplan.TestPlanConfig{Weights: w, Serial: mod + "/x"}
	in := frame(".", mod, pkgs(mod)...) + frame("nested", nestedMod, pkgs(nestedMod)...)
	differs := false
	for count := 2; count <= 3; count++ {
		for shard := 1; shard <= count; shard++ {
			c.Shard, c.Count = strconv.Itoa(shard), strconv.Itoa(count)
			base := shardplan.Config{Shard: c.Shard, Count: c.Count, Chain: "1", Defw: "1", Weights: w}
			serial := base
			serial.Serial = "x"
			untrimmed := base
			untrimmed.Serial = mod + "/x"
			root := planRows(t, ".", mod, serial, pkgs(mod)...)
			nested := planRows(t, "nested", nestedMod, untrimmed, pkgs(nestedMod)...)
			if r := shardplan.TestPlan(c, in); r.Code != 0 || r.Stdout != root+nested {
				t.Errorf("shard %d/%d: exit %d, stdout:\n%s\nwant:\n%s", shard, count, r.Code, r.Stdout, root+nested)
			}
			if root != planRows(t, ".", mod, base, pkgs(mod)...) {
				differs = true
			}
		}
	}
	if !differs {
		t.Fatal("the serial package changes no shard of the fixture: the cell cannot see how it is trimmed")
	}
}

// A shard that selects no package fails: it would read green while running nothing. A filtered selection (an AFFECTED
// verdict) may leave a shard empty.
func TestTestPlanRefusesAShardThatSelectsNothingUnlessFiltered(t *testing.T) {
	t.Parallel()
	c := shardplan.TestPlanConfig{Shard: "2", Count: "3", Weights: tbl("w", "a\t1\n")}
	in := frame(".", mod, mod+"/a") + frame("nested", nestedMod)
	want := "ERROR: test shard 2/3 selected zero packages -- the matrix is wider than the package list, so this leg would read green while running nothing\n"
	if r := shardplan.TestPlan(c, in); r.Code != 2 || r.Stdout != "" || r.Stderr != want {
		t.Errorf("unfiltered: exit %d, stdout %q, stderr %q; want exit 2 and %q", r.Code, r.Stdout, r.Stderr, want)
	}
	c.Filtered = true
	if r := shardplan.TestPlan(c, in); r.Code != 0 || r.Stdout != "" || r.Stderr != "" {
		t.Errorf("filtered: exit %d, stdout %q, stderr %q; want exit 0 and nothing", r.Code, r.Stdout, r.Stderr)
	}
	c.Shard = "1"
	c.Filtered = false
	if r := shardplan.TestPlan(c, in); r.Code != 0 || r.Stdout != ".\t"+mod+"/a\ta\n" {
		t.Errorf("shard 1/3: exit %d, stdout %q", r.Code, r.Stdout)
	}
}

// A plan that fails names its module after the planner's own message; the modules before it keep their lines.
func TestTestPlanNamesTheModuleWhosePlanFails(t *testing.T) {
	t.Parallel()
	c := testPlanConfig()
	c.Pin = tbl("pin", "a\tr\n")
	in := frame(".", mod, mod+"/b") + frame("sub", "example.com/s", "example.com/s/a")
	r := shardplan.TestPlan(c, in)
	want := "go_race_shard.awk: split package a is also pinned or solo\nERROR: test shard 1/1: the package list or its split (shardplan plan) failed in sub\n"
	if r.Code != 2 || r.Stderr != want || r.Stdout != ".\t"+mod+"/b\tb\n" {
		t.Errorf("exit %d, stdout %q, stderr %q; want exit 2, the root line and %q", r.Code, r.Stdout, r.Stderr, want)
	}
}

// The input frame is checked: a package before any #module line, a #module line without its two fields, or no module.
func TestTestPlanRefusesABadFrame(t *testing.T) {
	t.Parallel()
	for _, in := range []string{
		mod + "/a\n" + frame(".", mod, mod+"/b"),
		shardplan.ModuleFrame + ".\n" + mod + "/a\n",
		shardplan.ModuleFrame + ".\t" + mod + "\textra\n",
		"",
	} {
		r := shardplan.TestPlan(testPlanConfig(), in)
		if r.Code != 2 || r.Stdout != "" || !strings.HasPrefix(r.Stderr, "shardplan test-plan: ") {
			t.Errorf("input %q: exit %d, stdout %q, stderr %q; want exit 2 and a test-plan message", in, r.Code, r.Stdout, r.Stderr)
		}
	}
}

const splitPlan = ".\tm/a\ta\n.\tm/s\ts\t1\t3\nsub\tm/sub/t\tt\t2\t2\n.\tm/s\ts\t3\t3\n.\tm/u\tu\t1\t2\n"

// The split rows of a module are the 5-column lines of the plan in that module, in plan order, as package, key, part, parts.
func TestTestSplitRowsSelectsTheModulesPartLines(t *testing.T) {
	t.Parallel()
	if r := shardplan.TestSplitRows(splitPlan, ".", nil, ""); r.Code != 0 || r.Stderr != "" || r.Stdout != "m/s\ts\t1\t3\nm/s\ts\t3\t3\nm/u\tu\t1\t2\n" {
		t.Errorf("root: exit %d, stdout %q, stderr %q", r.Code, r.Stdout, r.Stderr)
	}
	if r := shardplan.TestSplitRows(splitPlan, "sub", []string{"m/s"}, "ci/security_fresh_packages.txt"); r.Code != 0 || r.Stdout != "m/sub/t\tt\t2\t2\n" {
		t.Errorf("sub: exit %d, stdout %q, stderr %q", r.Code, r.Stdout, r.Stderr)
	}
	if r := shardplan.TestSplitRows(".\tm/a\ta\n", ".", []string{"m/a"}, "x"); r.Code != 0 || r.Stdout != "" || r.Stderr != "" {
		t.Errorf("no part: exit %d, stdout %q, stderr %q", r.Code, r.Stdout, r.Stderr)
	}
}

// A fresh security package runs in its own -count=1 call on merge_group, so it cannot be split: its first part fails, after
// the rows before it.
func TestTestSplitRowsRefusesAFreshSecurityPackage(t *testing.T) {
	t.Parallel()
	r := shardplan.TestSplitRows(splitPlan, ".", []string{"m/other", "m/u"}, "ci/security_fresh_packages.txt")
	want := "ERROR: split package u is a fresh security package (ci/security_fresh_packages.txt); it cannot be split\n"
	if r.Code != 2 || r.Stderr != want || r.Stdout != "m/s\ts\t1\t3\nm/s\ts\t3\t3\n" {
		t.Errorf("exit %d, stdout %q, stderr %q; want exit 2, the two rows before it and %q", r.Code, r.Stdout, r.Stderr, want)
	}
}

// slowPlan is a shard of five packages: three plain, a weighted one, a split package and one of a nested module.
const slowPlan = ".\tm/a\ta\n.\tm/heavy\theavy\n.\tm/c\tc\n.\tm/s\ts\t1\t2\n.\tm/s\ts\t2\t2\nnested\tn/x\tx\n"

// slowLog is a whole log of slowPlan, every package fast; extra lines come first.
func slowLog(extra ...string) string {
	return strings.Join(extra, "\n") + "\nok  \tm/a\t0.20s\nok  \tm/heavy\t99.0s\nok  \tm/c\t(cached)\n?   \tm/s\t[no test files]\nok  \tn/x\t1.5s\n"
}

func slowConfig() shardplan.TestSlowConfig {
	return shardplan.TestSlowConfig{Weights: tbl(weightsTSV, "# rows\nheavy\t60\n"), Thresh: "30", Failthresh: "45", Label: weightsTSV}
}

func slowCheck(t *testing.T, name string, c shardplan.TestSlowConfig, plan, log string, code int, stderr string) {
	t.Helper()
	r := shardplan.TestUnweightedSlow(c, plan, log)
	if r.Code != code || r.Stderr != stderr || r.Stdout != "" {
		t.Errorf("%s: exit %d, stdout %q, stderr:\n%s\nwant exit %d, stderr:\n%s", name, r.Code, r.Stdout, r.Stderr, code, stderr)
	}
}

// From the fail threshold a package of the plan with no weights row fails the shard and prints the row to add.
func TestTestUnweightedSlowFailsFrom45SecondsAndPrintsTheRow(t *testing.T) {
	t.Parallel()
	slowCheck(t, "45.4 s", slowConfig(), slowPlan, slowLog("ok  \tm/a\t45.4s"), 1,
		"unweighted-slow-package: m/a took 45.4s (>= 30 s) in this test leg and has no row in ci/go_test_weights.tsv; add this row (measured seconds):\na\t45\n")
	slowCheck(t, "exactly 45 s, FAIL line", slowConfig(), slowPlan, slowLog("FAIL\tm/c\t45s"), 1,
		"unweighted-slow-package: m/c took 45s (>= 30 s) in this test leg and has no row in ci/go_test_weights.tsv; add this row (measured seconds):\nc\t45\n")
	slowCheck(t, "60.4 s, FAIL line", slowConfig(), slowPlan, slowLog("FAIL\tm/c\t60.4s"), 1,
		"unweighted-slow-package: m/c took 60.4s (>= 30 s) in this test leg and has no row in ci/go_test_weights.tsv; add this row (measured seconds):\nc\t60\n")
}

// From the warn threshold up to the fail threshold it only warns, once per package, with the suggested row.
func TestTestUnweightedSlowWarnsBetweenTheThresholds(t *testing.T) {
	t.Parallel()
	slowCheck(t, "31.6 s", slowConfig(), slowPlan, slowLog("ok  \tm/a\t31.6s", "ok  \tm/a\t44.9s"), 0,
		"unweighted-slow-warning: m/a took 31.6s (>= 30 s, < 45 s) in this test leg and has no row in ci/go_test_weights.tsv; suggested row (measured seconds): a\t32\n")
	slowCheck(t, "44.9 s", slowConfig(), slowPlan, slowLog("ok  \tm/c\t44.900s"), 0,
		"unweighted-slow-warning: m/c took 44.9s (>= 30 s, < 45 s) in this test leg and has no row in ci/go_test_weights.tsv; suggested row (measured seconds): c\t45\n")
}

// Below the warn threshold, a weighted package, a cached package, a package outside the plan and a test's own output say
// nothing.
func TestTestUnweightedSlowPassesBelowTheThresholdAWeightedACachedAndAForeignPackage(t *testing.T) {
	t.Parallel()
	slowCheck(t, "quiet", slowConfig(), slowPlan, slowLog("ok  \tm/a\t29.99s", "ok  \tother/z\t300s", "ok  \tm/heavy\t500.0s"), 0, "")
	slowCheck(t, "a test's own output", slowConfig(), slowPlan, slowLog("--- PASS: TestX (51.00s)", "    ok  \tm/a\t51s"), 0, "")
}

// A package of a nested module cannot have a row: it is named with that reason and no row, as a failure or a warning.
func TestTestUnweightedSlowNamesANestedModulePackageWithoutARow(t *testing.T) {
	t.Parallel()
	slowCheck(t, "fail", slowConfig(), slowPlan, slowLog("ok  \tn/x\t50.0s"), 1,
		"nested-module-slow-package: n/x took 50s (>= 30 s) in module nested and has no row in ci/go_test_weights.tsv; no row can be added: the weights are keyed by root-module package only; move the test to the root module or extend the weights table to nested modules\n")
	slowCheck(t, "warn", slowConfig(), slowPlan, slowLog("ok  \tn/x\t35.25s"), 0,
		"nested-module-slow-warning: n/x took 35.25s (>= 30 s, < 45 s) in module nested and has no row in ci/go_test_weights.tsv; no row can be added: the weights are keyed by root-module package only\n")
}

// A log that cannot prove it covers the plan fails closed: no summary line, a package of the plan with none (sorted, at most
// five named), or an empty plan.
func TestTestUnweightedSlowFailsClosedWhenItCannotProveCoverage(t *testing.T) {
	t.Parallel()
	slowCheck(t, "no summary", slowConfig(), slowPlan, "=== RUN   TestA\n--- PASS: TestA (0.00s)\n", 2,
		"go_test_unweighted_slow: the go test log holds no package summary line: the guard saw nothing\n")
	slowCheck(t, "truncated", slowConfig(), slowPlan, "ok  \tm/heavy\t9s\nok  \tm/a\t46s\n?   \tm/s\t[no test files]\n", 2,
		"unweighted-slow-package: m/a took 46s (>= 30 s) in this test leg and has no row in ci/go_test_weights.tsv; add this row (measured seconds):\na\t46\n"+
			"go_test_unweighted_slow: the go test log has no summary line for 2 of 5 package(s) of the plan (truncated log?): m/c, n/x\n")
	var plan strings.Builder
	for _, p := range []string{"p7", "p6", "p5", "p4", "p3", "p2", "p1"} {
		plan.WriteString(".\tm/" + p + "\t" + p + "\n")
	}
	slowCheck(t, "seven missing", slowConfig(), plan.String(), "ok  \tother/z\t1s\n", 2,
		"go_test_unweighted_slow: the go test log has no summary line for 7 of 7 package(s) of the plan (truncated log?): m/p1, m/p2, m/p3, m/p4, m/p5, ...\n")
	slowCheck(t, "empty plan", slowConfig(), "\n", slowLog(), 2, "go_test_unweighted_slow: the shard plan is empty: the guard read no package\n")
	slowCheck(t, "zero-byte log", slowConfig(), slowPlan, "", 2,
		"go_test_unweighted_slow: the go test log holds no package summary line: the guard saw nothing\n")
	slowCheck(t, "build failed", slowConfig(), slowPlan, "ok  \tm/heavy\t9s\nok  \tm/c\t1s\n?   \tm/s\t[no test files]\nok  \tn/x\t1s\nFAIL\tm/a [build failed]\n", 2,
		"go_test_unweighted_slow: the go test log has no summary line for 1 of 5 package(s) of the plan (truncated log?): m/a\n")
	slowCheck(t, "truncated, warn tier", slowConfig(), slowPlan, "ok  \tm/a\t40s\n", 2,
		"unweighted-slow-warning: m/a took 40s (>= 30 s, < 45 s) in this test leg and has no row in ci/go_test_weights.tsv; suggested row (measured seconds): a\t40\n"+
			"go_test_unweighted_slow: the go test log has no summary line for 4 of 5 package(s) of the plan (truncated log?): m/c, m/heavy, m/s, n/x\n")
}

// A leg whose go test run failed (partial) keeps the slow-package diagnostic and skips the coverage proof.
func TestTestUnweightedSlowPartialSkipsTheCoverageProof(t *testing.T) {
	t.Parallel()
	c := slowConfig()
	c.Partial = "1"
	slowCheck(t, "partial, slow", c, slowPlan, "FAIL\tm/c\t46.5s\n", 1,
		"unweighted-slow-package: m/c took 46.5s (>= 30 s) in this test leg and has no row in ci/go_test_weights.tsv; add this row (measured seconds):\nc\t47\n")
	slowCheck(t, "partial, no summary", c, slowPlan, "panic: boom\n", 0, "")
	slowCheck(t, "partial, warn tier", c, slowPlan, "FAIL\tm/a\t31.2s\n", 0,
		"unweighted-slow-warning: m/a took 31.2s (>= 30 s, < 45 s) in this test leg and has no row in ci/go_test_weights.tsv; suggested row (measured seconds): a\t31\n")
	slowCheck(t, "partial, empty plan", c, "", "panic: boom\n", 2, "go_test_unweighted_slow: the shard plan is empty: the guard read no package\n")
}

// The fail threshold must be a whole number of seconds at or above the warn threshold; the defaults are 30 and 45.
func TestTestUnweightedSlowValidatesTheFailThreshold(t *testing.T) {
	t.Parallel()
	for _, fail := range []string{"29", "0", "4x", "45.5", "-50", "4 5"} {
		c := slowConfig()
		c.Failthresh = fail
		slowCheck(t, "fail threshold "+fail, c, slowPlan, slowLog(), 2,
			"go_test_unweighted_slow: the fail threshold '"+fail+"' must be a whole number of seconds >= the warn threshold 30\n")
	}
	c := slowConfig()
	c.Failthresh = "30"
	slowCheck(t, "fail threshold equal to the warn threshold", c, slowPlan, slowLog(), 0, "")
	c.Thresh, c.Failthresh = "", ""
	slowCheck(t, "defaults", c, slowPlan, slowLog("ok  \tm/a\t30s", "ok  \tm/c\t45s"), 1,
		"unweighted-slow-warning: m/a took 30s (>= 30 s, < 45 s) in this test leg and has no row in ci/go_test_weights.tsv; suggested row (measured seconds): a\t30\n"+
			"unweighted-slow-package: m/c took 45s (>= 30 s) in this test leg and has no row in ci/go_test_weights.tsv; add this row (measured seconds):\nc\t45\n")
	c.Thresh, c.Failthresh = "20", "25"
	slowCheck(t, "20 and 25", c, slowPlan, slowLog("ok  \tm/a\t21s"), 0,
		"unweighted-slow-warning: m/a took 21s (>= 20 s, < 25 s) in this test leg and has no row in ci/go_test_weights.tsv; suggested row (measured seconds): a\t21\n")
}

// Weights that are not given or hold no row are refused; the label defaults to the weights path.
func TestTestUnweightedSlowRefusesUnusableWeights(t *testing.T) {
	t.Parallel()
	c := slowConfig()
	c.Weights = shardplan.Table{}
	slowCheck(t, "not given", c, slowPlan, slowLog(), 2, "go_test_unweighted_slow: weights file not given\n")
	c.Weights = tbl("/tmp/w.tsv", "# only a comment\n\n   \n")
	slowCheck(t, "no row", c, slowPlan, slowLog(), 2, "go_test_unweighted_slow: weights file holds no row: /tmp/w.tsv\n")
	c.Weights = tbl("/tmp/w.tsv", "heavy\t60\n")
	c.Label = ""
	slowCheck(t, "label", c, slowPlan, slowLog("ok  \tm/a\t46s"), 1,
		"unweighted-slow-package: m/a took 46s (>= 30 s) in this test leg and has no row in /tmp/w.tsv; add this row (measured seconds):\na\t46\n")
}

// With -coverprofile a summary line carries a coverage field, and a package without test files prints only
// "<TAB>pkg<TAB><TAB>coverage: ...": both are summary lines, and the seconds are still read.
func TestTestUnweightedSlowReadsSummaryLinesThatCarryACoverageField(t *testing.T) {
	t.Parallel()
	log := "ok  \tm/a\t46.0s\tcoverage: 50.0% of statements\nok  \tm/heavy\t9s\tcoverage: 1.0% of statements\n" +
		"\tm/c\t\tcoverage: 0.0% of statements\n\tm/s\t\tcoverage: 0.0% of statements\nok  \tn/x\t1s\tcoverage: 2.0% of statements\n"
	slowCheck(t, "coverage", slowConfig(), slowPlan, log, 1,
		"unweighted-slow-package: m/a took 46s (>= 30 s) in this test leg and has no row in ci/go_test_weights.tsv; add this row (measured seconds):\na\t46\n")
}

// A package that warned and later ran past the fail threshold (a rerun of the leg's log) fails.
func TestTestUnweightedSlowFailsAPackageWithAWarnLineAndALaterFailLine(t *testing.T) {
	t.Parallel()
	slowCheck(t, "warn then fail", slowConfig(), slowPlan, slowLog("ok  \tm/a\t31s", "FAIL\tm/a\t47.5s", "FAIL\tm/a\t60s"), 1,
		"unweighted-slow-warning: m/a took 31s (>= 30 s, < 45 s) in this test leg and has no row in ci/go_test_weights.tsv; suggested row (measured seconds): a\t31\n"+
			"unweighted-slow-package: m/a took 47.5s (>= 30 s) in this test leg and has no row in ci/go_test_weights.tsv; add this row (measured seconds):\na\t48\n")
	slowCheck(t, "fail then warn", slowConfig(), slowPlan, slowLog("ok  \tm/a\t50.000s", "ok  \tm/a\t31.000s"), 1,
		"unweighted-slow-package: m/a took 50s (>= 30 s) in this test leg and has no row in ci/go_test_weights.tsv; add this row (measured seconds):\na\t50\n")
}

// CHAOS-15209: TEST_DEFW (20 once the shard-weights artifact was read) weighs a root-module package with no row; a nested module's
// package with no row keeps 1, and an empty Defw is 1.
func TestTestPlanGivesTheDefaultWeightToTheRootModuleOnly(t *testing.T) {
	t.Parallel()
	w := tbl("w", "a\t30\n")
	pkgs := func(m string) []string { return []string{m + "/a", m + "/b", m + "/c", m + "/d"} }
	in := frame(".", mod, pkgs(mod)...) + frame("nested", nestedMod, pkgs(nestedMod)...)
	differs := false
	for count := 2; count <= 3; count++ {
		for shard := 1; shard <= count; shard++ {
			c := shardplan.TestPlanConfig{Shard: strconv.Itoa(shard), Count: strconv.Itoa(count), Weights: w, Defw: "20"}
			base := shardplan.Config{Shard: c.Shard, Count: c.Count, Chain: "1", Defw: "1", Weights: w}
			heavy := base
			heavy.Defw = "20"
			root := planRows(t, ".", mod, heavy, pkgs(mod)...)
			nested := planRows(t, "nested", nestedMod, base, pkgs(nestedMod)...)
			if r := shardplan.TestPlan(c, in); r.Code != 0 || r.Stdout != root+nested {
				t.Errorf("shard %d/%d: exit %d, stdout:\n%s\nwant:\n%s", shard, count, r.Code, r.Stdout, root+nested)
			}
			light := planRows(t, ".", mod, base, pkgs(mod)...) + nested
			c.Defw = ""
			if r := shardplan.TestPlan(c, in); r.Code != 0 || r.Stdout != light {
				t.Errorf("shard %d/%d, no Defw: exit %d, stdout:\n%s\nwant the plan of weight 1:\n%s", shard, count, r.Code, r.Stdout, light)
			}
			if root+nested != light {
				differs = true
			}
		}
	}
	if !differs {
		t.Fatal("the default weight changes no shard of the fixture: the cell cannot see which module reads it")
	}
}

// CHAOS-15209: once the shard-weights artifact was read (Warnonly), a root-module package at or above the fail threshold with no
// row warns once ("unmeasured:") and the guard passes; a nested-module package still fails, and a package that already warned in
// the warn tier says nothing more. Warnonly "0" or "" keeps the failure.
func TestTestUnweightedSlowWarnsOnlyForAnUnmeasuredRootPackageWhenTheArtifactIsRead(t *testing.T) {
	t.Parallel()
	label := weightsTSV + " (the shard-weights artifact over it)"
	c := slowConfig()
	c.Warnonly, c.Label = "1", label
	slowCheck(t, "root", c, slowPlan, slowLog("ok  \tm/a\t46.6s", "FAIL\tm/a\t50s"), 0,
		"unmeasured: m/a took 46.6s (>= 45 s) in this test leg and has no row in "+label+"; the next main push measures it\n")
	slowCheck(t, "root and nested", c, slowPlan, slowLog("ok  \tm/c\t45s", "ok  \tn/x\t50.0s"), 1,
		"unmeasured: m/c took 45s (>= 45 s) in this test leg and has no row in "+label+"; the next main push measures it\n"+
			"nested-module-slow-package: n/x took 50s (>= 30 s) in module nested and has no row in "+label+"; no row can be added: the weights are keyed by root-module package only; move the test to the root module or extend the weights table to nested modules\n")
	slowCheck(t, "warned first", c, slowPlan, slowLog("ok  \tm/c\t31s", "ok  \tm/c\t47s"), 0,
		"unweighted-slow-warning: m/c took 31s (>= 30 s, < 45 s) in this test leg and has no row in "+label+"; suggested row (measured seconds): c\t31\n")
	c.Partial = "1"
	slowCheck(t, "partial", c, slowPlan, "FAIL\tm/a\t46.5s\n", 0,
		"unmeasured: m/a took 46.5s (>= 45 s) in this test leg and has no row in "+label+"; the next main push measures it\n")
	for _, off := range []string{"0", ""} {
		c := slowConfig()
		c.Warnonly = off
		slowCheck(t, "warnonly "+strconv.Quote(off), c, slowPlan, slowLog("ok  \tm/a\t46.6s"), 1,
			"unweighted-slow-package: m/a took 46.6s (>= 30 s) in this test leg and has no row in ci/go_test_weights.tsv; add this row (measured seconds):\na\t47\n")
	}
}

// CHAOS-15209 S3c PR2: -walls prints the modelled wall of every test leg, max(chain, rest / 2) + serial (the chain
// placement), summed over the modules of the leg (they run one after another) and rounded up, instead of the packages.
func wallsConfig() shardplan.TestPlanConfig {
	return shardplan.TestPlanConfig{
		Shard: "1", Count: "2", Weights: tbl("w", "x\t10\ns\t12\nz\t6\nq\t3\n"), Splits: tbl("sp", "s\t2\n"),
		Tests: tbl("ts", "s\tTestA\t8\ns\tTestB\t4\n"), Serial: mod + "/z", Walls: true,
	}
}

// Leg 1: part s#1 (8) on the chain and x (10) in the rest: max(8, 10 / 2) = 8. Leg 2: part s#2 (4) on the chain and the
// serial z (6): max(4, 0) + 6 = 10.
func TestTestPlanWallsPrintsTheModelledWallOfEveryLeg(t *testing.T) {
	t.Parallel()
	r := shardplan.TestPlan(wallsConfig(), frame(".", mod, mod+"/x", mod+"/s", mod+"/z"))
	if got, want := outLines(r.Stdout), []string{"1\t8", "2\t10"}; r.Code != 0 || !slices.Equal(got, want) {
		t.Errorf("exit %d, stderr %q, walls %q; want %q", r.Code, r.Stderr, got, want)
	}
}

// A nested module adds its own wall to the leg: q (3) alone in the rest of leg 1 is 1.5 s, so leg 1 is 9.5 s, rounded up.
func TestTestPlanWallsSumsTheModulesOfALeg(t *testing.T) {
	t.Parallel()
	in := frame(".", mod, mod+"/x", mod+"/s", mod+"/z") + frame("sub", nestedMod, nestedMod+"/q")
	r := shardplan.TestPlan(wallsConfig(), in)
	if got, want := outLines(r.Stdout), []string{"1\t10", "2\t10"}; r.Code != 0 || !slices.Equal(got, want) {
		t.Errorf("exit %d, stderr %q, walls %q; want %q", r.Code, r.Stderr, got, want)
	}
}

// The walls are the model of the chain placement of the test legs only: the race form refuses them.
func TestTestPlanWallsRefusesTheRaceForm(t *testing.T) {
	t.Parallel()
	r := shardplan.Plan(shardplan.Config{Mod: mod, Shard: "1", Count: "2", Defw: "1", Walls: true}, mod+"/x\n")
	if r.Code != 2 || !strings.Contains(r.Stderr, "walls") {
		t.Errorf("exit %d, stdout %q, stderr %q; want exit 2 and a message that names the walls", r.Code, r.Stdout, r.Stderr)
	}
}

// CHAOS-15209 S3c PR3a: a -tests row of decimal seconds (the unrounded v2 shares) is read only with DecimalTests; without
// it, and for a value of 0 or of three decimals, the row is refused as before.
func TestPlanCutsByDecimalTestRowsOnlyWithTheFlag(t *testing.T) {
	t.Parallel()
	c := shardplan.Config{Cutkey: "s", Cutparts: "2", Tests: tbl("t.tsv", "s\tTestA\t2.35\ns\tTestB\t3\n")}
	if r := shardplan.Cut(c, "TestA\nTestB\n"); r.Code != 2 || !strings.Contains(r.Stderr, "bad test row") {
		t.Errorf("no flag: exit %d, stderr %q; want the bad test row", r.Code, r.Stderr)
	}
	c.DecimalTests = true
	if r := shardplan.Cut(c, "TestA\nTestB\n"); r.Code != 0 || r.Stdout != "TestA\t2\nTestB\t1\n" {
		t.Errorf("with the flag: exit %d, stdout %q, stderr %q; want TestB (3 s) on part 1 and TestA (2.35 s) on part 2", r.Code, r.Stdout, r.Stderr)
	}
	for _, v := range []string{"0", "0.00", "2.345", "2.", ".5", "-1"} {
		c.Tests = tbl("t.tsv", "s\tTestA\t"+v+"\ns\tTestB\t3\n")
		if r := shardplan.Cut(c, "TestA\nTestB\n"); r.Code != 2 {
			t.Errorf("row value %q with the flag: exit %d, stdout %q; want the bad test row", v, r.Code, r.Stdout)
		}
	}
}
