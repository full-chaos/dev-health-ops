package report

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

var workItemPooledKeys = []string{"cycle_time_p50_hours", "cycle_time_p90_hours", "lead_time_p50_hours", "lead_time_p90_hours"}

// A chart of the organization (no team filter, no team group) reads the completed items; a chart with a team filter or a
// team group reads the stored team rows, byte for byte the statement it read before the pool.
func TestWorkItemPercentilesPoolTheOrganizationOnly(t *testing.T) {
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
			if definition.pooled == nil || !definition.pooled.orgOnly {
				t.Fatalf("%s %+v: the organization chart is not pooled", metric, spec)
			}
			statement, _, err := buildChartQuery(spec, definition)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(statement, workItemCompletionsSource) || strings.Contains(statement, "avg("+metric+")") {
				t.Errorf("%s %+v: the statement is not the pool of completed items:\n%s", metric, spec, statement)
			}
		}
		for _, spec := range []ChartSpec{
			{ChartType: "scorecard", FilterTeams: []string{"team-1"}},
			{ChartType: "scorecard", FilterTeams: []string{"team-1", "team-2"}},
			{ChartType: "bar", GroupBy: "team"},
			{ChartType: "bar", GroupBy: "team", FilterTeams: []string{"team-1"}},
		} {
			spec.Metric, spec.OrganizationID, spec.TimeRangeStart, spec.TimeRangeEnd = metric, "org-1", "2026-01-01", "2026-01-31"
			definition := chartDefinition(spec, registered, at)
			if definition.pooled != nil {
				t.Fatalf("%s %+v: a team chart is pooled; the pool keys no team", metric, spec)
			}
			got, gotParameters, err := buildChartQuery(spec, definition)
			if err != nil {
				t.Fatal(err)
			}
			want, wantParameters, err := buildChartQuery(spec, withRepositoryOwners(withChartRule(registered), at))
			if err != nil {
				t.Fatal(err)
			}
			if got != want || !reflect.DeepEqual(gotParameters, wantParameters) {
				t.Errorf("%s %+v: the team chart changed:\n%s\nwant\n%s", metric, spec, got, want)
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
