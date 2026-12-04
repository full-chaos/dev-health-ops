//go:build integration

package testopsrisk

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
)

// CHAOS-14847: the answer names the partial and unmarked runs of the latest confidence day, summed over its live repository
// rows; a row stored before the counts (a pass rate, no keys) is counted in unmeasuredDays, never read as 0 runs.
func TestRealClickHouse_TestopsRiskNamesPartialAndUnmarkedRuns(t *testing.T) {
	ctx, conn, client := startStore(t)
	const at = "2026-01-01 02:00:00"
	withRuns := func(runs, partial, unmarked int) string {
		return fmt.Sprintf(`{"pipeline_success_rate": 0.9, "test_pass_rate": 0.8, "coverage_pct": 70.0, "flake_rate": 0.01, "report_runs": %d, "partial_report_runs": %d, "unmarked_report_runs": %d}`, runs, partial, unmarked)
	}
	const oldShape = `{"pipeline_success_rate": 0.9, "test_pass_rate": 0.8, "coverage_pct": 70.0, "flake_rate": 0.01}`
	const noTests = `{"pipeline_success_rate": 0.9, "test_pass_rate": null, "coverage_pct": 70.0, "flake_rate": null}`
	exec(t, ctx, conn, `SYSTEM STOP MERGES testops_release_confidence`)
	conf(t, ctx, conn, "org-1", rA, "2026-01-01", 0.8, withRuns(3, 1, 1), at)
	conf(t, ctx, conn, "org-1", rB, "2026-01-01", 0.8, withRuns(2, 0, 1), at)
	conf(t, ctx, conn, "org-1", rA, "2026-01-02", 0.8, withRuns(1, 0, 0), at)
	conf(t, ctx, conn, "org-1", rA, "2026-01-03", 0.8, withRuns(4, 2, 0), at)
	conf(t, ctx, conn, "org-1", rB, "2026-01-03", 0.8, oldShape, at)
	conf(t, ctx, conn, "org-1", rA, "2026-01-04", 0.8, noTests, at)
	conf(t, ctx, conn, "org-1", rA, "2026-01-05", 0.8, withRuns(5, 5, 5), at)
	exec(t, ctx, conn, `INSERT INTO testops_release_confidence (repo_id, day, org_id, computed_at, retracted) SELECT '%s', '2026-01-05', 'org-1', '2026-01-02 03:00:00', 1`, rA)

	cells := []struct {
		name, day string
		want      map[string]any
	}{
		{"two repos summed", "2026-01-01", map[string]any{"reportRuns": float64(5), "partialRuns": float64(1), "unmarkedRuns": float64(2), "unmeasuredDays": float64(0)}},
		{"all complete", "2026-01-02", map[string]any{"reportRuns": float64(1), "partialRuns": float64(0), "unmarkedRuns": float64(0), "unmeasuredDays": float64(0)}},
		{"old-shape row is unmeasured, not 0 runs", "2026-01-03", map[string]any{"reportRuns": float64(4), "partialRuns": float64(2), "unmarkedRuns": float64(0), "unmeasuredDays": float64(1)}},
		{"no pass rate is not unmeasured", "2026-01-04", map[string]any{"reportRuns": float64(0), "partialRuns": float64(0), "unmarkedRuns": float64(0), "unmeasuredDays": float64(0)}},
		{"retired row is left out", "2026-01-05", map[string]any{"reportRuns": float64(0), "partialRuns": float64(0), "unmarkedRuns": float64(0), "unmeasuredDays": float64(0)}},
	}
	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			got, err := Resolve(ctx, client, "org-1", model.TestOpsRiskInput{StartDate: date(c.day), EndDate: date(c.day)}, false)
			if err != nil {
				t.Fatal(err)
			}
			if value := reportCompletenessOf(t, got); !reflect.DeepEqual(value, c.want) {
				t.Errorf("testReportCompleteness = %v, want %v", value, c.want)
			}
		})
	}
}
