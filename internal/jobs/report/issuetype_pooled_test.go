package report

import (
	"strings"
	"testing"
	"time"
)

// A chart of lead_p50_hours is the upper median over the window's completed work item copies of each bucket (the
// writer's rule), never the mean of the stored per-day medians: with or without a team or repository filter or group.
func TestIssueTypeLeadP50ChartPoolsCopies(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	registered := supportedMetrics["lead_p50_hours"]
	for _, spec := range []ChartSpec{
		{ChartType: "scorecard"}, {ChartType: "line", GroupBy: "day"}, {ChartType: "line", GroupBy: "week"},
		{ChartType: "bar", GroupBy: "repo"}, {ChartType: "scorecard", FilterRepos: []string{"repo-1"}},
		{ChartType: "bar", GroupBy: "team"}, {ChartType: "scorecard", FilterTeams: []string{"team-1"}},
		{ChartType: "scorecard", FilterTeams: []string{"team-1", "team-2"}},
	} {
		spec.Metric, spec.OrganizationID, spec.TimeRangeStart, spec.TimeRangeEnd = "lead_p50_hours", "org-1", "2026-01-01", "2026-01-31"
		definition := chartDefinition(spec, registered, at)
		if definition.pooled == nil {
			t.Errorf("%+v: the chart is not pooled: it reads the mean of the stored per-day medians", spec)
			continue
		}
		statement, _, err := buildChartQuery(spec, definition)
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"quantileExactHigh(0.5)(", "FROM work_items FINAL", "max_rows_to_read"} {
			if !strings.Contains(statement, want) {
				t.Errorf("%+v: the statement has no %q:\n%s", spec, want, statement)
			}
		}
		if strings.Contains(statement, "avg(lead_p50_hours)") {
			t.Errorf("%+v: the statement takes the mean of the stored medians:\n%s", spec, statement)
		}
	}
}
