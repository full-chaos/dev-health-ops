//go:build integration

package analytics

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
)

type bucketCompleteness struct {
	ReportRuns     int `json:"reportRuns"`
	PartialRuns    int `json:"partialRuns"`
	UnmarkedRuns   int `json:"unmarkedRuns"`
	UnmeasuredDays int `json:"unmeasuredDays"`
}

// servedCompleteness reads each bucket's reportCompleteness as the wire carries it: series key -> day -> counts, and
// a nil entry for a bucket served without it.
func servedCompleteness(t *testing.T, results []model.TimeseriesResult) map[string]map[string]*bucketCompleteness {
	t.Helper()
	out := map[string]map[string]*bucketCompleteness{}
	for _, series := range results {
		key := string(series.Scope) + "/" + series.DimensionValue
		out[key] = map[string]*bucketCompleteness{}
		for _, bucket := range series.Buckets {
			raw, err := json.Marshal(bucket)
			if err != nil {
				t.Fatal(err)
			}
			var wire struct {
				ReportCompleteness *bucketCompleteness `json:"reportCompleteness"`
			}
			if err := json.Unmarshal(raw, &wire); err != nil {
				t.Fatal(err)
			}
			out[key][time.Time(bucket.Date).UTC().Format(time.DateOnly)] = wire.ReportCompleteness
		}
	}
	return out
}

func completenessText(c *bucketCompleteness) string {
	if c == nil {
		return "<none>"
	}
	return fmt.Sprintf("runs %d partial %d unmarked %d unmeasured days %d", c.ReportRuns, c.PartialRuns, c.UnmarkedRuns, c.UnmeasuredDays)
}

// Each bucket of a TEST_* series names the report completeness of its own repository days: the partial and unmarked
// runs, and the days stored with no completeness counts, read from the stored daily rows (CHAOS-14845). A retired day has
// no bucket, a bucket is never zero-filled, and a measure that does not read the daily test rows carries no completeness.
func TestTestopsSeriesBucketsNameTheirReportCompleteness(t *testing.T) {
	e := startOwnersEnv(t)
	const org = "org-14845-completeness"
	const repoA = "14845000-0000-4000-8000-0000000000a1"
	const repoB = "14845000-0000-4000-8000-0000000000b2"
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

	repoAFirst := &bucketCompleteness{ReportRuns: 3, PartialRuns: 1, UnmarkedRuns: 1}
	repoASecond := &bucketCompleteness{ReportRuns: 2}
	repoBFirst := &bucketCompleteness{ReportRuns: 2}
	repoBSecond := &bucketCompleteness{UnmeasuredDays: 1}
	want := func(dim model.DimensionInput) map[string]map[string]*bucketCompleteness {
		a, b := repoA, repoB
		if dim == model.DimensionInputTeam {
			a, b = "team-a", "team-b"
		}
		return map[string]map[string]*bucketCompleteness{
			"DIMENSION/" + a: {"2026-01-02": repoAFirst, "2026-01-03": repoASecond},
			"DIMENSION/" + b: {"2026-01-02": repoBFirst, "2026-01-03": repoBSecond},
			"ORG/org": {
				"2026-01-02": {ReportRuns: 5, PartialRuns: 1, UnmarkedRuns: 1},
				"2026-01-03": {ReportRuns: 2, UnmeasuredDays: 1},
			},
		}
	}
	check := func(label string, got, want map[string]map[string]*bucketCompleteness) {
		t.Helper()
		for key, days := range want {
			if _, ok := got[key]; !ok {
				t.Errorf("%s: no %s series", label, key)
				continue
			}
			for d, w := range days {
				g, ok := got[key][d]
				if !ok {
					t.Errorf("%s %s %s: no bucket", label, key, d)
					continue
				}
				if g == nil || *g != *w {
					t.Errorf("%s %s %s: reportCompleteness = %s, want %s", label, key, d, completenessText(g), completenessText(w))
				}
			}
			for d := range got[key] {
				if _, ok := days[d]; !ok {
					t.Errorf("%s %s: bucket %s served, want none (a retired day has no bucket, none is zero-filled)", label, key, d)
				}
			}
		}
	}

	for _, measure := range []model.MeasureInput{
		model.MeasureInputTestPassRate, model.MeasureInputTestFailureRate,
		model.MeasureInputTestFlakeRate, model.MeasureInputTestSuiteDurationP95,
	} {
		for _, dim := range []model.DimensionInput{model.DimensionInputTeam, model.DimensionInputRepo} {
			results, err := resolveOneTimeseries(e.ctx, e.client, org, tsInput(dim, measure), false, nil, true)
			if err != nil {
				t.Fatalf("%s %s: %v", measure, dim, err)
			}
			check(fmt.Sprintf("%s %s", measure, dim), servedCompleteness(t, results), want(dim))
		}
	}

	weekly := tsInput(model.DimensionInputRepo, model.MeasureInputTestPassRate)
	weekly.Interval = model.BucketIntervalInputWeek
	results, err := resolveOneTimeseries(e.ctx, e.client, org, weekly, false, nil, true)
	if err != nil {
		t.Fatalf("weekly: %v", err)
	}
	check("TEST_PASS_RATE REPO WEEK", servedCompleteness(t, results), map[string]map[string]*bucketCompleteness{
		"DIMENSION/" + repoA: {"2025-12-29": {ReportRuns: 5, PartialRuns: 1, UnmarkedRuns: 1}},
		"DIMENSION/" + repoB: {"2025-12-29": {ReportRuns: 2, UnmeasuredDays: 1}},
		"ORG/org":            {"2025-12-29": {ReportRuns: 7, PartialRuns: 1, UnmarkedRuns: 1, UnmeasuredDays: 1}},
	})

	results, err = resolveOneTimeseries(e.ctx, e.client, org, tsInput(model.DimensionInputRepo, model.MeasureInputPipelineSuccessRate), false, nil, true)
	if err != nil {
		t.Fatalf("control: %v", err)
	}
	control := servedCompleteness(t, results)
	if len(control["DIMENSION/"+repoA]) != 1 {
		t.Fatalf("PIPELINE_SUCCESS_RATE control: %d buckets for the seeded repository, want 1", len(control["DIMENSION/"+repoA]))
	}
	for key, days := range control {
		for d, c := range days {
			if c != nil {
				t.Errorf("PIPELINE_SUCCESS_RATE %s %s: reportCompleteness = %s, want none (not a test measure)", key, d, completenessText(c))
			}
		}
	}
}
