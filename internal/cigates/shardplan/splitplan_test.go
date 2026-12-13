package shardplan_test

import (
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

const (
	dailyManifest = "ci/go_daily_test_shards.tsv"
	psManifest    = "ci/go_providersync_test_shards.tsv"
	psWeights     = "ci/go_providersync_test_weights.tsv"
)

// dailyTarget has an empty measured weights table, so every test weighs its class weight.
func dailyTarget(manifest string) shardplan.SplitTarget {
	t := shardplan.SplitTarget{Target: "daily", Prefix: "DAILY", Manifest: tbl(dailyManifest, manifest), ManifestFound: true}
	t.Weights, t.WeightsFound, t.Budget = tbl(dailyWeights, ""), true, 99000
	return t
}

func providerTarget(manifest, weights string) shardplan.SplitTarget {
	t := shardplan.SplitTarget{Target: "providersync", Prefix: "PROVIDER", Manifest: tbl(psManifest, manifest), ManifestFound: true}
	t.Weights, t.WeightsFound, t.Budget = tbl(psWeights, weights), true, 99000
	return t
}

func records(classes ...string) string {
	var b strings.Builder
	for i := 0; i+1 < len(classes); i += 2 {
		b.WriteString(classes[i] + "\t" + classes[i+1] + "\n")
	}
	return b.String()
}

func refusedWith(t *testing.T, what string, r shardplan.Result, stderr string) {
	t.Helper()
	if r.Code != 2 || r.Stderr != "ERROR: "+stderr+"\n" {
		t.Errorf("%s: exit %d, stderr %q; want exit 2 and %q", what, r.Code, r.Stderr, stderr)
	}
}

// The manifest's three rows are read with tabs or spaces between the fields, around comments, blank lines and trailing
// blanks.
func TestSplitManifestReadsTheThreeRows(t *testing.T) {
	t.Parallel()
	rows, r := shardplan.SplitManifest(dailyTarget("# daily\n\nshards 3\n  integration-test-weight\t\t100\t\nordinary-test-weight\t1\n"))
	if r.Code != 0 || rows != (shardplan.SplitManifestRows{Shards: 3, Integration: 100, Ordinary: 1}) {
		t.Errorf("rows %+v, result %+v", rows, r)
	}
}

// Each bad manifest is refused with the loader's text, the providersync manifest named "provider".
func TestSplitManifestRefusesEachBadManifest(t *testing.T) {
	t.Parallel()
	const ok = "integration-test-weight\t100\nordinary-test-weight\t1\n"
	at := dailyManifest + ":1"
	for _, c := range []struct{ text, want string }{
		{"shards\t3\textra\n" + ok, "daily test shard manifest " + at + " must contain exactly two fields"},
		{"shards\n" + ok, "daily test shard manifest " + at + " has non-numeric value ''"},
		{"shards\tx3\n" + ok, "daily test shard manifest " + at + " has non-numeric value 'x3'"},
		{"shards\t3\r\n" + ok, "daily test shard manifest " + at + " has non-numeric value '3\r'"},
		{"shards\t0\n" + ok, "daily test shard manifest " + at + " values must be positive"},
		{"shards\t00\n" + ok, "daily test shard manifest " + at + " values must be positive"},
		{"shard\t3\n" + ok, "daily test shard manifest " + at + " has unknown key 'shard'"},
		{"shards\t3\nshards\t4\n" + ok, "daily test shard manifest declares 'shards' more than once"},
		{"shards\t3\n" + ok + "integration-test-weight\t5\n", "daily test shard manifest declares 'integration-test-weight' more than once"},
		{"shards\t3\n" + ok + "ordinary-test-weight\t5\n", "daily test shard manifest declares 'ordinary-test-weight' more than once"},
		{ok, "daily test shard manifest must declare one 'shards' row"},
		{"shards\t3\nordinary-test-weight\t1\n", "daily test shard manifest must declare one 'integration-test-weight' row"},
		{"shards\t3\nintegration-test-weight\t100\n", "daily test shard manifest must declare one 'ordinary-test-weight' row"},
		{"shards\t1\n" + ok, "daily test shard manifest must declare at least two shards"},
	} {
		_, r := shardplan.SplitManifest(dailyTarget(c.text))
		refusedWith(t, strings.ReplaceAll(c.text, "\n", "|"), r, c.want)
	}
	missing := dailyTarget("")
	missing.ManifestFound = false
	_, r := shardplan.SplitManifest(missing)
	refusedWith(t, "a missing manifest", r, "daily test shard manifest not found: "+dailyManifest)
	_, r = shardplan.SplitManifest(providerTarget("shards\t1\n"+ok, ""))
	refusedWith(t, "a one-shard providersync manifest", r, "provider test shard manifest must declare at least two shards")
}

// A final line with no newline is not read, as bash's while read loop does not read it.
func TestSplitManifestSkipsAFinalLineWithNoNewline(t *testing.T) {
	t.Parallel()
	_, r := shardplan.SplitManifest(dailyTarget("shards\t3\nintegration-test-weight\t100\nordinary-test-weight\t1"))
	refusedWith(t, "an unterminated last row", r, "daily test shard manifest must declare one 'ordinary-test-weight' row")
}

// Known difference (pm ruling): a value with a leading zero, which bash reads as octal in its arithmetic, is refused as
// non-numeric, and so is a value past int64.
func TestSplitManifestRefusesALeadingZeroAsNonNumeric(t *testing.T) {
	t.Parallel()
	for _, v := range []string{"08", "010", "99999999999999999999"} {
		_, r := shardplan.SplitManifest(dailyTarget("shards\t" + v + "\nintegration-test-weight\t100\nordinary-test-weight\t1\n"))
		refusedWith(t, v, r, "daily test shard manifest "+dailyManifest+":1 has non-numeric value '"+v+"'")
	}
}

func TestGoTestNameOKAllowsIdentifierBytesOnly(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"Test", "TestA_b9", "TestÖ", "Testé_1"} {
		if !shardplan.GoTestNameOK(name) {
			t.Errorf("GoTestNameOK(%q) = false, want true", name)
		}
	}
	for _, name := range []string{"test", "Example", "TestA-b", "TestA b", "TestA.b", "TestA\tb", "TestA|b", ""} {
		if shardplan.GoTestNameOK(name) {
			t.Errorf("GoTestNameOK(%q) = true, want false", name)
		}
	}
}

const dailyRows = "shards\t2\nintegration-test-weight\t100\nordinary-test-weight\t1\n"

// Only integration-tagged tests run in the shards, heaviest first and by name on a tie, each on the shard of least weight
// (the lowest number on a tie); the plan and the assignment list them by name.
func TestSplitPlanPlacesHeaviestFirstOnTheLightestShard(t *testing.T) {
	t.Parallel()
	r, assign := shardplan.SplitPlan(dailyTarget(dailyRows), records("TestD", "integration", "TestB", "integration",
		"TestA", "integration", "TestPlain", "ordinary", "TestC", "integration", "TestE", "integration"))
	want := "daily test plan: 1 untagged test(s) run in the go-quality test and race legs, not here\n" +
		"daily test plan: 2 shard(s), 6 top-level test(s), 5 integration-tagged\n" +
		"daily test shard 1: relative weight 300, 3 test(s)\n" +
		"  DAILY-SHARD 1 TestA class=integration\n  DAILY-SHARD 1 TestC class=integration\n  DAILY-SHARD 1 TestE class=integration\n" +
		"daily test shard 2: relative weight 200, 2 test(s)\n" +
		"  DAILY-SHARD 2 TestB class=integration\n  DAILY-SHARD 2 TestD class=integration\n"
	if r.Code != 0 || r.Stdout != want || r.Stderr != "" {
		t.Errorf("plan: exit %d\n%s%s", r.Code, r.Stdout, r.Stderr)
	}
	if assign != "#shards\t2\nTestA\t1\nTestB\t2\nTestC\t1\nTestD\t2\nTestE\t1\n" {
		t.Errorf("assignment %q", assign)
	}
}

// A package with a tag-only hook runs every test in its shards, at the ordinary weight for an untagged one.
func TestSplitPlanRunsEveryTestOfAPackageWithAHook(t *testing.T) {
	t.Parallel()
	tgt := dailyTarget(dailyRows)
	tgt.Unfiltered = "p/hook_test.go init"
	r, assign := shardplan.SplitPlan(tgt, records("TestA", "integration", "TestB", "ordinary", "TestC", "ordinary"))
	if r.Code != 0 || !strings.HasPrefix(r.Stdout, "daily test plan: UNFILTERED p/hook_test.go init: a tag-only hook changes the process of the untagged tests, so all 3 test(s) run here\n") ||
		!strings.Contains(r.Stdout, "daily test shard 2: relative weight 2, 2 test(s)\n  DAILY-SHARD 2 TestB class=ordinary\n") {
		t.Errorf("plan: exit %d\n%s%s", r.Code, r.Stdout, r.Stderr)
	}
	if assign != "#shards\t2\nTestA\t1\nTestB\t2\nTestC\t2\n" {
		t.Errorf("assignment %q", assign)
	}
}

const psRows = "shards\t2\nintegration-test-weight\t200\nordinary-test-weight\t1\n"

// providersync weighs a test with a row at its measured seconds in 10 ms units, rounded half up, and prints each test's weight
// and the integration-tagged count of each shard.
func TestSplitPlanWeighsProvidersyncByMeasuredTime(t *testing.T) {
	t.Parallel()
	r, _ := shardplan.SplitPlan(providerTarget(psRows, "# seconds\nTestA\t4.35\n\nTestB\t0.29\nTestC\t007"),
		records("TestA", "integration", "TestB", "integration", "TestC", "integration", "TestD", "integration", "TestP", "ordinary"))
	want := "providersync test plan: 1 untagged test(s) run in the go-quality test and race legs, not here\n" +
		"providersync test plan: 2 shard(s), 5 top-level test(s), 4 integration-tagged\n" +
		"providersync test shard 1: relative weight 700, 1 test(s), 1 integration-tagged\n" +
		"  PROVIDER-SHARD 1 TestC weight=700 class=integration\n" +
		"providersync test shard 2: relative weight 664, 3 test(s), 3 integration-tagged\n" +
		"  PROVIDER-SHARD 2 TestA weight=435 class=integration\n  PROVIDER-SHARD 2 TestB weight=29 class=integration\n" +
		"  PROVIDER-SHARD 2 TestD weight=200 class=integration\n"
	if r.Code != 0 || r.Stdout != want {
		t.Errorf("plan: exit %d\n%s%s", r.Code, r.Stdout, r.Stderr)
	}
}

// Each bad weights row is refused with the loader's text.
func TestSplitPlanRefusesEachBadWeightsRow(t *testing.T) {
	t.Parallel()
	at := psWeights + ":2"
	recs := records("TestA", "integration", "TestB", "integration", "TestP", "ordinary")
	for _, c := range []struct{ weights, want string }{
		{"TestA\t1\nTestA 6\n", "provider test weights " + at + " must contain exactly two tab-separated fields"},
		{"TestA\t1\nTestB\t6\textra\n", "provider test weights " + at + " must contain exactly two tab-separated fields"},
		{"TestA\t1\nTestB\t\t1\n", "provider test weights " + at + " must contain exactly two tab-separated fields"},
		{"TestA\t1\n\t6\n", "provider test weights " + at + " name '' is not a top-level Test function"},
		{"TestA\t1\nExampleB\t6\n", "provider test weights " + at + " name 'ExampleB' is not a top-level Test function"},
		{"TestA\t1\nTestB-x\t6\n", "provider test weights " + at + " has unsupported test name 'TestB-x'"},
		{"TestA\t1\nTestB\t\n", "provider test weights " + at + " seconds '' must be a positive number with at most two decimals"},
		{"TestA\t1\nTestB\tabc\n", "provider test weights " + at + " seconds 'abc' must be a positive number with at most two decimals"},
		{"TestA\t1\nTestB\t1.005\n", "provider test weights " + at + " seconds '1.005' must be a positive number with at most two decimals"},
		{"TestA\t1\nTestB\t6\r\n", "provider test weights " + at + " seconds '6\r' must be a positive number with at most two decimals"},
		{"TestA\t1\nTestB\t0.00\n", "provider test weights " + at + " seconds must be positive"},
		{"TestA\t1\nTestA\t2\n", "provider test weights " + at + " lists 'TestA' more than once"},
		{"TestA\t1\nTestB\t991\n", "providersync test 'TestB' measures 991 s, over the shard budget of 990 s (75% of the go test timeout); one test cannot be split, so speed it up"},
		{"TestA\t1\nTestZ\t6\n", "providersync test weights name 'TestZ', which is not a discovered top-level test: remove or rename the row in " + psWeights},
		{"TestA\t1\nTestP\t6\n", "providersync test weights name 'TestP', an untagged test: ordinary tests do not run in shards (the go-quality test and race legs run them), so remove the row in " + psWeights},
	} {
		r, _ := shardplan.SplitPlan(providerTarget(psRows, c.weights), recs)
		refusedWith(t, strings.ReplaceAll(c.weights, "\n", "|"), r, c.want)
	}
	missing := providerTarget(psRows, "")
	missing.WeightsFound = false
	r, _ := shardplan.SplitPlan(missing, recs)
	refusedWith(t, "a missing weights file", r, "provider test weights file not found: "+psWeights)
}

// A row of an untagged test is accepted when a hook makes the package run whole, and a final row with no newline is read.
func TestSplitPlanAcceptsAnUntaggedRowUnderAHookAndAnUnterminatedRow(t *testing.T) {
	t.Parallel()
	tgt := providerTarget(psRows, "TestA\t1\nTestP\t6")
	tgt.Unfiltered = "internal/providersync/h_test.go TestMain"
	r, _ := shardplan.SplitPlan(tgt, records("TestA", "integration", "TestB", "integration", "TestP", "ordinary"))
	if r.Code != 0 || !strings.Contains(r.Stdout, "  PROVIDER-SHARD 1 TestP weight=600 class=ordinary\n") {
		t.Errorf("plan: exit %d\n%s%s", r.Code, r.Stdout, r.Stderr)
	}
}

// Known difference (pm ruling): with two bad rows the first in file order is named; the bash walks its rows in hash order.
func TestSplitPlanCrossChecksTheWeightsRowsInFileOrder(t *testing.T) {
	t.Parallel()
	r, _ := shardplan.SplitPlan(providerTarget(psRows, "TestZ\t1\nTestY\t1\n"), records("TestA", "integration", "TestB", "integration"))
	refusedWith(t, "two unknown rows", r, "providersync test weights name 'TestZ', which is not a discovered top-level test: remove or rename the row in "+psWeights)
}

// A providersync shard planned over the budget fails, before any line is printed.
func TestSplitPlanRefusesAProvidersyncShardOverTheBudget(t *testing.T) {
	t.Parallel()
	tgt := providerTarget(psRows, "TestA\t500\nTestB\t500\nTestC\t400\n")
	tgt.Budget = 60000
	r, _ := shardplan.SplitPlan(tgt, records("TestA", "integration", "TestB", "integration", "TestC", "integration"))
	if r.Stdout != "" {
		t.Errorf("stdout %q before the refusal", r.Stdout)
	}
	refusedWith(t, "a shard of 900 s", r, "providersync test shard 1 plans 900 s, over the shard budget of 600 s (75% of the 22 min go test timeout): raise the shard count in "+
		psManifest+" or refresh "+psWeights)
}

// A shard that plans no test fails after the scope line is printed.
func TestSplitPlanFailsAShardThatPlansNothingAfterTheScopeLine(t *testing.T) {
	t.Parallel()
	r, _ := shardplan.SplitPlan(dailyTarget("shards\t3\nintegration-test-weight\t100\nordinary-test-weight\t1\n"),
		records("TestA", "integration", "TestB", "integration", "TestP", "ordinary"))
	if r.Stdout != "daily test plan: 1 untagged test(s) run in the go-quality test and race legs, not here\n" {
		t.Errorf("stdout %q", r.Stdout)
	}
	refusedWith(t, "three shards, two tests", r, "daily test shard 3 plans zero tests: the manifest declares more shards than there are daily tests that run in a shard")
}

// The plan reads the manifest first: a bad manifest is refused before the tests are read.
func TestSplitPlanRefusesABadManifestFirst(t *testing.T) {
	t.Parallel()
	r, _ := shardplan.SplitPlan(dailyTarget("shards\n"), "not a record\n")
	refusedWith(t, "a bad manifest and bad records", r, "daily test shard manifest "+dailyManifest+":1 has non-numeric value ''")
}

func TestSplitPlanRefusesMalformedRecords(t *testing.T) {
	t.Parallel()
	for _, in := range []string{"", "TestA\n", "TestA\tplain\n", "\tintegration\n", "TestA\tintegration\nTestA\tordinary\n"} {
		r, assign := shardplan.SplitPlan(dailyTarget(dailyRows), in)
		if r.Code != 2 || !strings.HasPrefix(r.Stderr, "shardplan split-plan: ") || assign != "" {
			t.Errorf("records %q: exit %d, stderr %q, assignment %q", in, r.Code, r.Stderr, assign)
		}
	}
}

// A 10 ms count past int64 is refused as not positive, as the bash refuses what awk prints for it on CI; a count just under it
// is read and meets the per-test budget.
func TestSplitPlanRefusesAWeightPastInt64AsNotPositive(t *testing.T) {
	t.Parallel()
	recs := records("TestA", "integration", "TestB", "integration")
	r, _ := shardplan.SplitPlan(providerTarget(psRows, "TestA\t1\nTestB\t100000000000000000\n"), recs)
	refusedWith(t, "1e17 s", r, "provider test weights "+psWeights+":2 seconds must be positive")
	r, _ = shardplan.SplitPlan(providerTarget(psRows, "TestA\t1\nTestB\t90000000000000000\n"), recs)
	refusedWith(t, "9e16 s", r, "providersync test 'TestB' measures 90000000000000000 s, over the shard budget of 990 s (75% of the go test timeout); one test cannot be split, so speed it up")
}
