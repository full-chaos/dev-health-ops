//go:build integration

package aianalytics

import (
	"strings"
	"testing"
)

// The flaky test triage text names the partial runs, the unmarked runs and the repository days with no completeness
// record of the days it reads: a flake share over a lost test report or an unmarked run is not a share over complete
// runs. A repository whose counted runs are all complete on measured days gets no such sentence. The share and the
// selection do not change.
func TestFlakyTriageTextNamesPartialAndUnmarkedRuns(t *testing.T) {
	ctx, conn, client := startStore(t)
	seed := func(repo string, daysAgo int, runs, partial, unmarked string) {
		t.Helper()
		exec(t, ctx, conn, `INSERT INTO testops_test_metrics_daily (repo_id, day, total_cases, flake_rate, flake_cases, distinct_cases,
            report_runs, partial_report_runs, unmarked_report_runs, org_id, computed_at)
            SELECT '%s', today() - %d, 100, 0.2, 20, 100, %s, %s, %s, '%s', now()`, repo, daysAgo, runs, partial, unmarked, org1)
	}
	seed(rB, 1, "2", "1", "0")
	seed(rB, 2, "1", "0", "1")
	seed(rB, 3, "NULL", "NULL", "NULL")
	seed(rA, 1, "2", "0", "0")
	seed(rA, 2, "1", "0", "0")

	got, err := loadFlaky(ctx, client, org1, "")
	if err != nil {
		t.Fatal(err)
	}
	why := map[string]string{}
	for _, opportunity := range got {
		why[opportunity.repoID] = opportunity.why
	}
	if len(why) != 2 {
		t.Fatalf("flaky opportunities = %+v, want one for %s and one for %s", got, rA, rB)
	}
	const share = "Test cases appear to flake at 20.0% of distinct cases across "
	wantB := share + "300 executions over the last 30 days. Report completeness: " +
		"1 of 3 counted runs partial (a test report was lost, so some cases are not counted); " +
		"1 of 3 counted runs unmarked (not known to be complete); " +
		"1 repository day with no completeness record (not measured, not complete)."
	if why[rB] != wantB {
		t.Errorf("%s text\n got %q\nwant %q", rB, why[rB], wantB)
	}
	wantA := share + "200 executions over the last 30 days."
	if why[rA] != wantA {
		t.Errorf("%s text (complete runs on measured days)\n got %q\nwant %q", rA, why[rA], wantA)
	}
	if strings.Contains(why[rA], "Report completeness") {
		t.Errorf("%s names report completeness with every run complete: %q", rA, why[rA])
	}
}
