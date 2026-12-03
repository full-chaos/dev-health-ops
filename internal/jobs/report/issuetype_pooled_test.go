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

// The source holds the writer's rules: every copy (work_items FINAL, no org winner), the completion rule, the lead rule,
// the copy's primary team at the newest computed_at, the nil repository as NULL, the live (repository, day) keys, and the
// upper median (a linear median is a different rule: workitemengine.ComputeIssueTypeMetricsDaily takes index n / 2).
func TestIssueTypeLeadPoolSourceHoldsTheWritersRule(t *testing.T) {
	t.Parallel()
	for _, want := range []string{
		"FROM work_items FINAL\n        WHERE org_id = {org_id:String}\n          AND status IN ('done', 'canceled')",
		"AND completed_at >= toDateTime64({start_date:Date}, 3, 'UTC')",
		"AND completed_at < toDateTime64({end_date:Date}, 3, 'UTC')",
		"toDate(completed_at, 'UTC') AS day",
		"if(created_at > toDateTime64(0, 3, 'UTC') AND completed_at > created_at,",
		"dateDiff('millisecond', created_at, completed_at) / 3600000, NULL) AS lead_hours",
		"nullIf(repo_id, toUUID('00000000-0000-0000-0000-000000000000')) AS repo_id",
		"WHERE org_id = {org_id:String} AND is_primary = 1",
		"SELECT repo_id, work_item_id, max(computed_at)",
		"ON primary_row.repo_id = copy_row.stored_repo_id AND primary_row.work_item_id = copy_row.work_item_id",
		"[if(trimBoth(ifNull(primary_row.team_id, '')) = '', 'unassigned', trimBoth(ifNull(primary_row.team_id, '')))]",
		"LIMIT 1 BY org_id, repo_id, day, provider, team_id, issue_type_norm",
		"(issue_type_metrics_daily.created_count != 0 OR issue_type_metrics_daily.completed_count != 0 OR issue_type_metrics_daily.active_count != 0)",
	} {
		if !strings.Contains(issueTypeLeadSource, want) {
			t.Errorf("the issue type lead pool has no %q", want)
		}
	}
	if strings.Contains(issueTypeLeadSource, "LIMIT 1 BY provider, work_item_id") || strings.Contains(issueTypeLeadSource, "is_primary IN") {
		t.Error("the issue type lead pool reads one copy per item or a co-owner team: the writer reads every copy with its primary team")
	}
	if issueTypeLeadUpperMedian != "if(count(issue_type_lead_hours) = 0, NULL, quantileExactHigh(0.5)(issue_type_lead_hours))" {
		t.Errorf("the median is not the writer's upper median with no point for no sample: %s", issueTypeLeadUpperMedian)
	}
}
