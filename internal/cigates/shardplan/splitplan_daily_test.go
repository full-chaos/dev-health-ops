package shardplan_test

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

const dailyWeights = "ci/go_daily_test_weights.tsv"

// dailyShardBound is the measured seconds one daily shard may plan: a daily job spends about 130 s beside its go test, so a
// shard of 600 s ends inside 12 minutes.
const dailyShardBound = 600

func dailyMeasuredTarget(manifest, weights string) shardplan.SplitTarget {
	t := dailyTarget(manifest)
	t.Weights, t.WeightsFound, t.Budget = tbl(dailyWeights, weights), true, 99000
	return t
}

// daily weighs a test with a row at its measured seconds and an unlisted one at its class weight, both in 10 ms units; the
// other split targets keep the class weights.
func TestSplitPlanWeighsDailyByMeasuredTime(t *testing.T) {
	t.Parallel()
	recs := records("TestA", "integration", "TestB", "integration", "TestC", "integration", "TestD", "integration", "TestP", "ordinary")
	r, assign := shardplan.SplitPlan(dailyMeasuredTarget(dailyRows, "TestA\t9\nTestB\t4\nTestC\t4\n"), recs)
	want := "daily test plan: 1 untagged test(s) run in the go-quality test and race legs, not here\n" +
		"daily test plan: 2 shard(s), 5 top-level test(s), 4 integration-tagged\n" +
		"daily test shard 1: relative weight 900, 1 test(s)\n  DAILY-SHARD 1 TestA class=integration\n" +
		"daily test shard 2: relative weight 900, 3 test(s)\n" +
		"  DAILY-SHARD 2 TestB class=integration\n  DAILY-SHARD 2 TestC class=integration\n  DAILY-SHARD 2 TestD class=integration\n"
	if r.Code != 0 || r.Stdout != want || assign != "#shards\t2\nTestA\t1\nTestB\t2\nTestC\t2\nTestD\t2\n" {
		t.Errorf("plan: exit %d\n%s%s\nassignment %q", r.Code, r.Stdout, r.Stderr, assign)
	}
	other := dailyMeasuredTarget(dailyRows, "TestA\t9\nTestB\t4\nTestC\t4\n")
	other.Target, other.Prefix = "workerservice", "WORKERSERVICE"
	if _, assign := shardplan.SplitPlan(other, recs); assign != "#shards\t2\nTestA\t1\nTestB\t2\nTestC\t1\nTestD\t2\n" {
		t.Errorf("workerservice assignment %q, want the class weights", assign)
	}
}

// A daily weights row that names no discovered test, a missing weights file and a shard over the budget are refused with the
// daily names.
func TestSplitPlanRefusesABadDailyWeightsTable(t *testing.T) {
	t.Parallel()
	recs := records("TestA", "integration", "TestB", "integration", "TestC", "integration")
	r, _ := shardplan.SplitPlan(dailyMeasuredTarget(dailyRows, "TestA\t1\nTestZ\t1\n"), recs)
	refusedWith(t, "a stale row", r, "daily test weights name 'TestZ', which is not a discovered top-level test: remove or rename the row in "+dailyWeights)
	missing := dailyMeasuredTarget(dailyRows, "")
	missing.WeightsFound = false
	r, _ = shardplan.SplitPlan(missing, recs)
	refusedWith(t, "a missing weights file", r, "daily test weights file not found: "+dailyWeights)
	over := dailyMeasuredTarget(dailyRows, "TestA\t500\nTestB\t500\nTestC\t400\n")
	over.Budget = 60000
	r, _ = shardplan.SplitPlan(over, recs)
	refusedWith(t, "a shard of 900 s", r, "daily test shard 1 plans 900 s, over the shard budget of 600 s (75% of the 22 min go test timeout): raise the shard count in "+
		dailyManifest+" or refresh "+dailyWeights)
}

// The committed daily weights plan every measured test in exactly one shard of ci/go_daily_test_shards.tsv, and no shard
// plans more than dailyShardBound seconds of them.
func TestTheCommittedDailyWeightsPlanEachTestOnceUnderTheJobBound(t *testing.T) {
	t.Parallel()
	read := func(path string) string {
		b, err := os.ReadFile(filepath.Join("..", "..", "..", path))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	manifest, weights := read(dailyManifest), read(dailyWeights)
	seconds := map[string]int64{}
	var recs strings.Builder
	for _, line := range strings.Split(weights, "\n") {
		name, secs, ok := strings.Cut(line, "\t")
		if !ok || strings.HasPrefix(line, "#") {
			continue
		}
		n, err := strconv.ParseInt(secs, 10, 64)
		if err != nil {
			t.Fatalf("row %q: %v", line, err)
		}
		seconds[name] = n
		recs.WriteString(name + "\tintegration\n")
	}
	if len(seconds) < 100 {
		t.Fatalf("%s holds %d row(s); a truncated file would plan the slow tests at the class weight", dailyWeights, len(seconds))
	}
	r, assign := shardplan.SplitPlan(dailyMeasuredTarget(manifest, weights), recs.String())
	if r.Code != 0 {
		t.Fatalf("plan: exit %d %s", r.Code, r.Stderr)
	}
	planned := map[string]int64{}
	placed := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSuffix(assign, "\n"), "\n")[1:] {
		name, shard, _ := strings.Cut(line, "\t")
		if placed[name] {
			t.Errorf("%s is planned twice", name)
		}
		placed[name] = true
		planned[shard] += seconds[name]
	}
	if len(placed) != len(seconds) {
		t.Errorf("the plan holds %d of %d measured tests", len(placed), len(seconds))
	}
	for shard, total := range planned {
		if total > dailyShardBound {
			t.Errorf("daily shard %s plans %d s of measured tests, over %d s", shard, total, dailyShardBound)
		}
	}
}
