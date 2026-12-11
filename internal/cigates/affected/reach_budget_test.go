package affected_test

import (
	"path/filepath"
	"strings"
	"testing"
)

// CHAOS-12407: a reach computation whose own peak RSS is over the memory budget fails, naming the budget and the peak,
// in the store write of a main push (--reach-store-out). The fixture is tiny, so a 1 MiB budget is over and the default
// is not.
func TestReachOverTheMemoryBudgetFails(t *testing.T) {
	f, _ := reachFixture(t, reachCacheHead())
	primeReachFixture(t, f)
	store := filepath.Join(t.TempDir(), "store")
	if res := reachRun(t, f.root, reachEnv(), "--reach-store-out", store); res.code != 0 || !strings.Contains(res.stdout, "peak RSS") {
		t.Fatalf("under the default budget --reach-store-out must pass: exit %d:\n%s%s", res.code, res.stdout, res.stderr)
	}
	res := reachRun(t, f.root, reachEnv(), "--reach-store-out", store, "--reach-budget-mib", "1")
	if res.code != 1 || !strings.Contains(res.stderr, "over the reach memory budget of 1 MiB") || !strings.Contains(res.stderr, "plan-reads: reach: peak RSS ") {
		t.Fatalf("--reach-store-out with a 1 MiB budget must fail naming the budget and the peak: exit %d:\n%s%s", res.code, res.stdout, res.stderr)
	}
}
