//go:build !race

package integrationshards_test

import (
	"path/filepath"
	"regexp"
	"strconv"
	"testing"
)

// The checked-in providersync weights plan every shard under the 99000 budget (10 ms units). Each bad weights row, a missing
// weights file and a shard over the budget are refusals of shardplan split-plan, held by the units of
// internal/cigates/shardplan (TestSplitPlanRefusesEachBadWeightsRow, TestSplitPlanRefusesAProvidersyncShardOverTheBudget).
func TestProvidersyncPlanStaysUnderTheBudget(t *testing.T) {
	t.Parallel()
	root := rootOf(t)
	r := runCheckGoSharding(t, shardEnv{}, "integration-shard-plan")
	if r.code != 0 {
		t.Fatalf("exit %d: %s%s", r.code, r.stdout, r.stderr)
	}
	re := regexp.MustCompile(`(?m)^providersync test shard (\d+): relative weight (\d+),`)
	found := re.FindAllStringSubmatch(r.stdout, -1)
	if len(found) != shardCount(t, filepath.Join(root, "ci", "go_providersync_test_shards.tsv")) {
		t.Fatalf("plan printed %d providersync shard line(s)", len(found))
	}
	for _, f := range found {
		if w, _ := strconv.Atoi(f[2]); w > 99000 {
			t.Errorf("shard %s plans %d (10 ms units), over the 99000 budget", f[1], w)
		}
	}
}
