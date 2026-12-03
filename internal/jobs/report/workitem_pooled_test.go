package report

import (
	"strings"
	"testing"
	"time"
)

var workItemPooledKeys = []string{"cycle_time_p50_hours", "cycle_time_p90_hours", "lead_time_p50_hours", "lead_time_p90_hours"}

// A chart of the organization (no team filter, no team group) reads the completed items.
func TestWorkItemPercentilesPoolTheOrganization(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	for _, metric := range workItemPooledKeys {
		registered := supportedMetrics[metric]
		for _, spec := range []ChartSpec{
			{ChartType: "scorecard"}, {ChartType: "line", GroupBy: "day"}, {ChartType: "line", GroupBy: "week"},
			{ChartType: "bar", GroupBy: "repo"},
		} {
			spec.Metric, spec.OrganizationID, spec.TimeRangeStart, spec.TimeRangeEnd = metric, "org-1", "2026-01-01", "2026-01-31"
			definition := chartDefinition(spec, registered, at)
			if definition.pooled == nil {
				t.Fatalf("%s %+v: the organization chart is not pooled", metric, spec)
			}
			statement, _, err := buildChartQuery(spec, definition)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(statement, workItemCompletionsSource) || strings.Contains(statement, "avg("+metric+")") ||
				strings.Contains(statement, "ARRAY JOIN") || strings.Contains(statement, "(owner_team_ids, ") {
				t.Errorf("%s %+v: the statement is not the pool of completed items:\n%s", metric, spec, statement)
			}
		}
	}
}

// The source holds the ruled filter: the newest cycle row of each item, the org winner of work_items (newest
// last_synced, then the lower repository id), the writer's completion rule and the half-open UTC day of the row.
func TestWorkItemPoolSourceHoldsTheRuledFilter(t *testing.T) {
	t.Parallel()
	for _, want := range []string{
		"ORDER BY computed_at DESC, cityHash64(tuple(*)) DESC\n        LIMIT 1 BY org_id, provider, work_item_id",
		"FROM work_items FINAL",
		"ORDER BY last_synced DESC, toString(repo_id) ASC\n        LIMIT 1 BY provider, work_item_id",
		"item_row.status IN ('done', 'canceled')",
		"item_row.completed_at >= toDateTime64(cycle_row.day, 3, 'UTC')",
		"item_row.completed_at < toDateTime64(cycle_row.day + 1, 3, 'UTC')",
		"cycle_row.completed_at IS NOT NULL",
		"WHERE org_id = {org_id:String} AND day >= {start_date:Date} AND day < {end_date:Date}",
		// The team set of an item: the team view's owners (daily.workItemTeamOwnerSource) and primary team.
		"WHERE org_id = {org_id:String} AND is_primary IN (1, 2)",
		"SELECT repo_id, work_item_id, max(computed_at)",
		"owner_row.provider = completion.provider",
		"AND copy_row.created_at < toDateTime64(completion.day + 1, 3, 'UTC')",
		"AND (copy_row.status != 'done' OR copy_row.completed_at >= toDateTime64(completion.day, 3, 'UTC'))",
		"owner_row.repo_id = completion.repo_id AND owner_row.is_primary = 1",
		"[if(ifNull(primary_team, '') = '', 'unassigned', ifNull(primary_team, ''))]",
		"GROUP BY completion.provider, completion.work_item_id",
	} {
		if !strings.Contains(workItemCompletionsSource, want) {
			t.Errorf("the work item pool has no %q", want)
		}
	}
	for _, expression := range []string{workItemCycleP50, workItemCycleP90, workItemLeadP50, workItemLeadP90} {
		if !strings.Contains(expression, "quantileExactInclusive(") || !strings.HasPrefix(expression, "if(count(") {
			t.Errorf("%s is not the writer's linear percentile with no point for no sample", expression)
		}
	}
}

// A chart with a team filter or a team group reads the completed items of the team set of each item (the primary team
// and the co-owner teams, the team view's rule): one team keeps the items it owns, several teams with no group keep each
// item once when any of them owns it, a team group puts an item whole in the bucket of each team that owns it.
func TestWorkItemPercentilesPoolTeamCharts(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	for _, metric := range workItemPooledKeys {
		registered := supportedMetrics[metric]
		for _, cell := range []struct {
			spec ChartSpec
			want string
		}{
			{ChartSpec{ChartType: "scorecard", FilterTeams: []string{"team-1"}}, "has(owner_team_ids, "},
			{ChartSpec{ChartType: "scorecard", FilterTeams: []string{"team-1", "team-2"}}, "hasAny(owner_team_ids, "},
			{ChartSpec{ChartType: "bar", GroupBy: "team"}, "ARRAY JOIN owner_team_ids AS owner_team_id"},
			{ChartSpec{ChartType: "bar", GroupBy: "team", FilterTeams: []string{"team-1"}}, "ARRAY JOIN owner_team_ids AS owner_team_id"},
		} {
			spec := cell.spec
			spec.Metric, spec.OrganizationID, spec.TimeRangeStart, spec.TimeRangeEnd = metric, "org-1", "2026-01-01", "2026-01-31"
			definition := chartDefinition(spec, registered, at)
			if definition.pooled == nil {
				t.Errorf("%s %+v: the team chart is not pooled: it reads the mean of the stored per-day team rows", metric, spec)
				continue
			}
			statement, _, err := buildChartQuery(spec, definition)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(statement, cell.want) || strings.Contains(statement, "avg("+metric+")") {
				t.Errorf("%s %+v: the statement is not the team pool (%q):\n%s", metric, spec, cell.want, statement)
			}
		}
	}
}
