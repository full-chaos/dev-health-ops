//go:build integration

package analytics

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
)

// servedItemCompleteness reads each breakdown item's reportCompleteness as the wire carries it: key -> counts, and a
// nil entry for an item served without it.
func servedItemCompleteness(t *testing.T, result model.BreakdownResult) map[string]*bucketCompleteness {
	t.Helper()
	out := map[string]*bucketCompleteness{}
	for _, item := range result.Items {
		raw, err := json.Marshal(item)
		if err != nil {
			t.Fatal(err)
		}
		var wire struct {
			ReportCompleteness *bucketCompleteness `json:"reportCompleteness"`
		}
		if err := json.Unmarshal(raw, &wire); err != nil {
			t.Fatal(err)
		}
		out[item.Key] = wire.ReportCompleteness
	}
	return out
}

// Each item of a TEST_* breakdown names the report completeness of its own repository days in the window: the partial
// and unmarked runs, and the days stored with no completeness counts, read from the stored daily rows (CHAOS-14866). A
// retired day adds nothing, and a measure that does not read the daily test rows carries no completeness.
func TestTestopsBreakdownItemsNameTheirReportCompleteness(t *testing.T) {
	e := startOwnersEnv(t)
	const org = "org-14866-completeness"
	const repoA = "14866000-0000-4000-8000-0000000000a1"
	const repoB = "14866000-0000-4000-8000-0000000000b2"
	e.repo(org, repoA, "acme/alpha")
	e.repo(org, repoB, "acme/beta")
	e.owner(org, "team-a", repoA, "acme/alpha", 1, openFrom(), nil)
	e.owner(org, "team-b", repoB, "acme/beta", 1, openFrom(), nil)

	stored := time.Date(2026, 1, 8, 0, 0, 0, 0, time.UTC)
	// counts nil = a day stored before the completeness counts existed.
	day := func(repo string, d time.Time, counts *bucketCompleteness) {
		var runs, partial, unmarked any
		if counts != nil {
			runs, partial, unmarked = uint32(counts.ReportRuns), uint32(counts.PartialRuns), uint32(counts.UnmarkedRuns)
		}
		e.exec(`INSERT INTO testops_test_metrics_daily (repo_id, day, total_cases, passed_count, failed_count, pass_rate, failure_rate, flake_rate, flake_cases, distinct_cases, org_id, computed_at, report_runs, partial_report_runs, unmarked_report_runs) VALUES (?, ?, 10, 8, 2, 0.8, 0.2, 0.25, 1, 4, ?, ?, ?, ?, ?)`,
			repo, d, org, stored, runs, partial, unmarked)
		runID := fmt.Sprintf("run-%s-%s", repo[len(repo)-2:], d.Format("20060102"))
		e.exec(`INSERT INTO test_suite_results (repo_id, run_id, suite_id, suite_name, total_count, passed_count, failed_count, skipped_count, duration_seconds, started_at, org_id, last_synced) VALUES (?, ?, ?, 'suite', 10, 8, 2, 0, 12.5, ?, ?, ?)`,
			repo, runID, "suite-"+runID, d.Add(time.Hour), org, stored)
	}
	day(repoA, day1, &bucketCompleteness{ReportRuns: 3, PartialRuns: 1, UnmarkedRuns: 1})
	day(repoB, day1, &bucketCompleteness{ReportRuns: 2})
	day(repoA, day2, &bucketCompleteness{ReportRuns: 2})
	day(repoB, day2, nil)
	day(repoA, day3, &bucketCompleteness{ReportRuns: 4, PartialRuns: 4})
	e.exec(`INSERT INTO testops_test_metrics_daily (repo_id, day, org_id, computed_at, retracted) VALUES (?, ?, ?, ?, 1)`,
		repoA, day3, org, stored.Add(time.Hour))
	e.exec(`INSERT INTO testops_pipeline_metrics_daily (repo_id, day, pipelines_count, success_count, failure_count, success_rate, failure_rate, rerun_rate, org_id, computed_at) VALUES (?, ?, 4, 3, 1, 0.75, 0.25, 0, ?, ?)`,
		repoA, day1, org, stored)

	alpha := &bucketCompleteness{ReportRuns: 5, PartialRuns: 1, UnmarkedRuns: 1}
	beta := &bucketCompleteness{ReportRuns: 2, UnmeasuredDays: 1}
	check := func(label string, got, want map[string]*bucketCompleteness) {
		t.Helper()
		for key, w := range want {
			g, ok := got[key]
			if !ok {
				t.Errorf("%s %s: no item", label, key)
				continue
			}
			if g == nil || *g != *w {
				t.Errorf("%s %s: reportCompleteness = %s, want %s", label, key, completenessText(g), completenessText(w))
			}
		}
		for key := range got {
			if _, ok := want[key]; !ok {
				t.Errorf("%s: item %s served, want none", label, key)
			}
		}
	}
	breakdown := func(dim model.DimensionInput, measure model.MeasureInput, keys []string) model.BreakdownResult {
		t.Helper()
		input := bdInput(dim, measure)
		input.Keys = keys
		result, err := resolveOneBreakdown(e.ctx, e.client, org, input, false, nil, true)
		if err != nil {
			t.Fatalf("%s %s: %v", measure, dim, err)
		}
		return result
	}

	for _, measure := range []model.MeasureInput{
		model.MeasureInputTestPassRate, model.MeasureInputTestFailureRate,
		model.MeasureInputTestFlakeRate, model.MeasureInputTestSuiteDurationP95,
	} {
		check(fmt.Sprintf("%s TEAM", measure), servedItemCompleteness(t, breakdown(model.DimensionInputTeam, measure, nil)),
			map[string]*bucketCompleteness{"team-a": alpha, "team-b": beta})
		check(fmt.Sprintf("%s REPO", measure), servedItemCompleteness(t, breakdown(model.DimensionInputRepo, measure, nil)),
			map[string]*bucketCompleteness{repoA: alpha, repoB: beta})
	}
	check("TEST_PASS_RATE REPO keys", servedItemCompleteness(t, breakdown(model.DimensionInputRepo, model.MeasureInputTestPassRate, []string{repoB})),
		map[string]*bucketCompleteness{repoB: beta})

	control := servedItemCompleteness(t, breakdown(model.DimensionInputRepo, model.MeasureInputPipelineSuccessRate, nil))
	if len(control) != 1 {
		t.Fatalf("PIPELINE_SUCCESS_RATE control: %d items, want 1", len(control))
	}
	for key, c := range control {
		if c != nil {
			t.Errorf("PIPELINE_SUCCESS_RATE %s: reportCompleteness = %s, want none (not a test measure)", key, completenessText(c))
		}
	}
}
