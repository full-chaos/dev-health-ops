//go:build integration

package report

import (
	"context"
	"strings"
	"testing"
	"time"

	clickhousestore "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// A chart of the TestOps test day rows names the partial runs, the unmarked runs and the repository days with no
// completeness record of its own rows: a rate over a lost report or an unmarked run is not a rate over complete runs.
// The newest row of a repository day is read, a retired day is not a day of the chart, and a chart whose runs are all
// complete on measured days carries no note.
func TestReportTestRateChartNamesPartialAndUnmarkedRuns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	instance, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := instance.Close(context.Background()); err != nil {
			t.Errorf("close ClickHouse: %v", err)
		}
	}()
	chschema.Apply(ctx, t, instance)
	conn, err := clickhousestore.Open(ctx, clickhousestore.DefaultConfig(instance.URI))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.Exec(ctx, "SYSTEM STOP MERGES testops_test_metrics_daily"); err != nil {
		t.Fatal(err)
	}

	const (
		org      = "org-testops-report-completeness"
		dayOne   = "2026-02-01"
		dayTwo   = "2026-02-02"
		retired  = "2026-02-03"
		complete = "2026-02-10"
		repoA    = "14843000-0000-4000-8000-0000000000a1"
		repoB    = "14843000-0000-4000-8000-0000000000b1"
		older    = "2026-02-20 10:00:00"
		newer    = "2026-02-20 11:00:00"
	)
	// runs < 0 stores the three completeness counts as NULL: a day written before the counts existed.
	row := func(repo, day string, runs, partial, unmarked int, computedAt string) {
		t.Helper()
		var reportRuns, partialRuns, unmarkedRuns any
		if runs >= 0 {
			reportRuns, partialRuns, unmarkedRuns = uint32(runs), uint32(partial), uint32(unmarked)
		}
		if err := conn.Exec(ctx, `INSERT INTO testops_test_metrics_daily
    (repo_id, day, total_cases, passed_count, failed_count, skipped_count, quarantined_count, pass_rate, failure_rate,
     flake_rate, retry_dependency_rate, total_suites, failure_recurrence_score, team_id, org_id, computed_at,
     flake_cases, distinct_cases, report_runs, partial_report_runs, unmarked_report_runs,
     pooled_service_ids, pooled_durations, pooled_samples_stored)
VALUES (toUUID(?), ?, 4, 3, 1, 0, 0, 0.75, 0.25, 0.25, 0, 1, 0, 'team-1', ?, ?, 1, 4, ?, ?, ?, ['svc'], [10.0], 1)`,
			repo, day, org, computedAt, reportRuns, partialRuns, unmarkedRuns); err != nil {
			t.Fatal(err)
		}
	}
	row(repoA, dayOne, 2, 9, 9, older) // an older generation of the day: not read
	row(repoA, dayOne, 2, 1, 0, newer)
	row(repoA, dayTwo, 1, 0, 1, newer)
	row(repoB, dayTwo, -1, 0, 0, newer)
	row(repoA, retired, 5, 5, 0, older)
	if err := conn.Exec(ctx, `INSERT INTO testops_test_metrics_daily (repo_id, day, team_id, org_id, computed_at, retracted)
VALUES (toUUID(?), ?, 'team-1', ?, ?, 1)`, repoA, retired, org, newer); err != nil {
		t.Fatal(err)
	}
	row(repoB, complete, 2, 0, 0, newer)

	const want = "Report completeness: 1 of 3 counted runs partial (a test report was lost, so some cases are not counted); " +
		"1 of 3 counted runs unmarked (not known to be complete); " +
		"1 repository day with no completeness record (not measured, not complete)."
	cases := []struct {
		name       string
		metric     string
		start, end string
		want       string
	}{
		{"pass rate over a partial and an unmarked run", "pass_rate", dayOne, retired, want},
		{"flake rate over the same rows", "flake_rate", dayOne, retired, want},
		{"suite duration p95 pools suite samples of the same rows", "suite_duration_p95_seconds", dayOne, retired, want},
		{"suite duration p50 pools suite samples of the same rows", "suite_duration_p50_seconds", dayOne, retired, want},
		{"control: complete runs on measured days", "pass_rate", complete, complete, ""},
		{"control: complete suite samples on a measured day", "suite_duration_p95_seconds", complete, complete, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			loader := reportLoaderFunc(func(context.Context, QueryInput) (ReportDefinition, error) {
				return ReportDefinition{
					Plan: Plan{PlanID: "plan-1", ReportType: "weekly_health", OrganizationID: org},
					Charts: []ChartSpec{{
						ChartID: "chart-1", PlanID: "plan-1", ChartType: "line", Metric: tc.metric, GroupBy: "day",
						TimeRangeStart: tc.start, TimeRangeEnd: tc.end, OrganizationID: org,
					}},
				}, nil
			})
			adapter, err := NewClickHouseQueryAdapter(loader, conn)
			if err != nil {
				t.Fatal(err)
			}
			result, err := adapter.Query(ctx, QueryInput{ReportID: "report-1", RunID: "run-1"})
			if err != nil {
				t.Fatal(err)
			}
			if len(result.Charts) != 1 {
				t.Fatalf("%d chart(s), want 1", len(result.Charts))
			}
			chart := result.Charts[0]
			if len(chart.DataPoints) == 0 {
				t.Fatalf("%s chart has no point: the cell measures nothing", tc.metric)
			}
			if chart.Note != tc.want {
				t.Errorf("%s chart note\n got %q\nwant %q", tc.metric, chart.Note, tc.want)
			}
			rendered := renderChart(chart)
			if named := strings.Contains(rendered, "_Note: Report completeness"); named != (tc.want != "") {
				t.Errorf("rendered chart names report completeness = %v, want %v:\n%s", named, tc.want != "", rendered)
			}
		})
	}
}
