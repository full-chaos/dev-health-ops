package report

import (
	"strings"
	"testing"
	"time"
)

func TestReportCompletenessNote(t *testing.T) {
	cases := []struct {
		name                                string
		runs, partial, unmarked, unmeasured uint64
		want                                string
	}{
		{"all complete on measured days", 4, 0, 0, 0, ""},
		{"no run and no day", 0, 0, 0, 0, ""},
		{"partial only", 4, 1, 0, 0, "Report completeness: 1 of 4 counted runs partial (a test report was lost, so some cases are not counted)."},
		{"unmarked only", 4, 0, 2, 0, "Report completeness: 2 of 4 counted runs unmarked (not known to be complete)."},
		{"unmeasured days only", 0, 0, 0, 3, "Report completeness: 3 repository days with no completeness record (not measured, not complete)."},
		{"all three", 3, 1, 1, 1, "Report completeness: 1 of 3 counted runs partial (a test report was lost, so some cases are not counted); " +
			"1 of 3 counted runs unmarked (not known to be complete); 1 repository day with no completeness record (not measured, not complete)."},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := reportCompletenessNote(tc.runs, tc.partial, tc.unmarked, tc.unmeasured); got != tc.want {
				t.Errorf("note\n got %q\nwant %q", got, tc.want)
			}
		})
	}
}

// Every chart of the daily test rows that is not pooled gets the note; a pooled chart of the test table (suite duration) gets it too, from the daily rows of the same key range; a chart of
// another table, pooled or not, does not.
func TestReportCompletenessAppliesToTheDailyTestRateCharts(t *testing.T) {
	asOf := time.Date(2026, 2, 20, 0, 0, 0, 0, time.UTC)
	for metric, want := range map[string]bool{
		"pass_rate": true, "flake_rate": true, "retry_dependency_rate": true, "failure_recurrence_score": true,
		"suite_duration_p95_seconds": true, "suite_duration_p50_seconds": true,
		"p95_duration_seconds": false, "success_rate": false,
	} {
		definition, ok := supportedMetrics[metric]
		if !ok {
			t.Fatalf("%s is not a supported report metric", metric)
		}
		definition = chartDefinition(ChartSpec{Metric: metric}, definition, asOf)
		if got := reportCompletenessApplies(definition); got != want {
			t.Errorf("%s: applies = %v, want %v (table %q, pooled %v)", metric, got, want, definition.SourceTable, definition.pooled != nil)
		}
	}
}

// The completeness read takes the chart's own source and WHERE, and counts each repository day once.
func TestReportCompletenessQueryReadsTheChartRows(t *testing.T) {
	asOf := time.Date(2026, 2, 20, 0, 0, 0, 0, time.UTC)
	definition := chartDefinition(ChartSpec{Metric: "pass_rate"}, supportedMetrics["pass_rate"], asOf)
	for _, spec := range []ChartSpec{
		{Metric: "pass_rate", ChartType: "line", GroupBy: "day", OrganizationID: "org-1", TimeRangeStart: "2026-02-01", TimeRangeEnd: "2026-02-03"},
		{Metric: "pass_rate", ChartType: "bar", GroupBy: "team", OrganizationID: "org-1", FilterTeams: []string{"team-1"}},
	} {
		statement, parameters, err := reportCompletenessQuery(spec, definition)
		if err != nil {
			t.Fatal(err)
		}
		source, where, sourceParameters, err := chartSource(spec, definition)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(statement, "FROM "+source) || !strings.Contains(statement, where) {
			t.Errorf("group %q: the completeness read does not take the chart source and WHERE:\n%s", spec.GroupBy, statement)
		}
		if len(parameters) != len(sourceParameters) {
			t.Errorf("group %q: %d parameters, want the chart's %d", spec.GroupBy, len(parameters), len(sourceParameters))
		}
		if !strings.Contains(statement, "SELECT DISTINCT repo_id, day AS completeness_day,") {
			t.Errorf("group %q: a repository day is not counted once:\n%s", spec.GroupBy, statement)
		}
		// ClickHouse resolves a column name to a same-named alias: sum(x) AS x is an aggregate inside an aggregate.
		for _, column := range []string{"report_runs", "partial_report_runs", "unmarked_report_runs"} {
			if strings.Contains(statement, "AS "+column+",") || strings.Contains(statement, "AS "+column+"\n") {
				t.Errorf("group %q: an alias shadows the column %s:\n%s", spec.GroupBy, column, statement)
			}
		}
	}
}

// A pooled suite duration chart reads its completeness from the daily test rows (the pooled source holds samples, no
// counts), with the owner join of a rate chart, and keeps a repository day whose stored percentile is NULL: that day's
// samples are still a day of the chart.
func TestReportCompletenessQueryOfAPooledSuiteChartReadsTheDailyRows(t *testing.T) {
	asOf := time.Date(2026, 2, 20, 0, 0, 0, 0, time.UTC)
	definition := chartDefinition(ChartSpec{Metric: "suite_duration_p95_seconds"}, supportedMetrics["suite_duration_p95_seconds"], asOf)
	spec := ChartSpec{Metric: "suite_duration_p95_seconds", ChartType: "bar", GroupBy: "team", OrganizationID: "org-1", FilterTeams: []string{"team-1"}}
	statement, _, err := reportCompletenessQuery(spec, definition)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(statement, "testops_suite_runs") || strings.Contains(statement, "pooled_durations") {
		t.Errorf("the completeness read takes the pooled sample source:\n%s", statement)
	}
	if strings.Contains(statement, "suite_duration_p95_seconds IS NOT NULL") {
		t.Errorf("a repository day with a NULL stored percentile is left out of the completeness read:\n%s", statement)
	}
	if !strings.Contains(statement, "own.owned_repo_id") {
		t.Errorf("a team chart's completeness read has no owner join:\n%s", statement)
	}
}
