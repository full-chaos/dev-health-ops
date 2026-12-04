package report

import (
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

var wipAgePooledKeys = []string{"wip_age_p50_hours", "wip_age_p90_hours"}

// A chart of the WIP age percentiles is taken over the items in progress at the end of each bucket's window, each item
// once, never as the mean of the stored per-day percentiles: an organization chart, a team chart and a team group.
func TestWIPAgePercentilesPoolTheWindowEnd(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	for _, metric := range wipAgePooledKeys {
		registered := supportedMetrics[metric]
		for _, cell := range []struct {
			spec ChartSpec
			want string
		}{
			{ChartSpec{ChartType: "scorecard"}, "FROM wip_window_ends AS window_end"},
			{ChartSpec{ChartType: "line", GroupBy: "day"}, "FROM wip_window_ends AS window_end"},
			{ChartSpec{ChartType: "line", GroupBy: "week"}, "FROM wip_window_ends AS window_end"},
			{ChartSpec{ChartType: "scorecard", FilterTeams: []string{"team-1"}}, "has(owner_team_ids, "},
			{ChartSpec{ChartType: "scorecard", FilterTeams: []string{"team-1", "team-2"}}, "hasAny(owner_team_ids, "},
			{ChartSpec{ChartType: "bar", GroupBy: "team"}, "ARRAY JOIN owner_team_ids AS owner_team_id"},
		} {
			spec := cell.spec
			spec.Metric, spec.OrganizationID, spec.TimeRangeStart, spec.TimeRangeEnd = metric, "org-1", "2026-01-01", "2026-01-31"
			definition := chartDefinition(spec, registered, at)
			if definition.pooled == nil {
				t.Errorf("%s %+v: the chart is not pooled: it reads the mean of the stored per-day percentiles", metric, spec)
				continue
			}
			statement, _, err := buildChartQuery(spec, definition)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(statement, cell.want) || strings.Contains(statement, "avg("+metric+")") ||
				!strings.Contains(statement, "quantileExactInclusive(") {
				t.Errorf("%s %+v: the statement is not the pool of items in progress at the window end (%q):\n%s", metric, spec, cell.want, statement)
			}
		}
	}
}

// One window end per bucket: the bucket's last day inside the chart range, never past the UTC day of the chart run. A
// chart that is no time series is one window.
func TestWIPAgeWindowEndsPerBucket(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 3, 1, 15, 0, 0, 0, time.UTC)
	for _, cell := range []struct {
		spec   ChartSpec
		bucket string
	}{
		{ChartSpec{ChartType: "scorecard"}, "GROUP BY 'total'"},
		{ChartSpec{ChartType: "bar", GroupBy: "team"}, "GROUP BY 'total'"},
		{ChartSpec{ChartType: "line"}, "GROUP BY toDate(day)"},
		{ChartSpec{ChartType: "line", GroupBy: "day"}, "GROUP BY toDate(day)"},
		{ChartSpec{ChartType: "line", GroupBy: "week"}, "GROUP BY toStartOfWeek(day)"},
		{ChartSpec{ChartType: "line", GroupBy: "month"}, "GROUP BY toStartOfMonth(day)"},
	} {
		spec := cell.spec
		spec.Metric, spec.OrganizationID, spec.TimeRangeStart, spec.TimeRangeEnd = "wip_age_p50_hours", "org-1", "2026-01-01", "2026-03-31"
		definition := chartDefinition(spec, supportedMetrics[spec.Metric], at)
		if definition.pooled == nil {
			t.Fatalf("%+v: the chart is not pooled", spec)
		}
		statement, parameters, err := buildChartQuery(spec, definition)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(statement, "WITH wip_window_ends AS (") {
			t.Errorf("%+v: the statement does not open with the window ends:\n%s", spec, statement)
		}
		ends := statement[:strings.Index(statement, "\nSELECT\n")]
		if !strings.Contains(ends, "SELECT max(day) AS window_end") || !strings.Contains(ends, cell.bucket+"\n") ||
			!strings.Contains(ends, "least(addDays({end_date:Date}, -1), {as_of_day:Date}) AS last_day") {
			t.Errorf("%+v: the window ends are not the last day of each bucket (%q), capped at the run day:\n%s", spec, cell.bucket, ends)
		}
		got := map[string]any{}
		for _, parameter := range parameters {
			if named, ok := parameter.(driver.NamedValue); ok {
				got[named.Name] = named.Value
			}
		}
		if got["as_of_day"] != "2026-03-01" || got["end_date"] != "2026-04-01" {
			t.Errorf("%+v: parameters = %v, want as_of_day 2026-03-01 and the exclusive end 2026-04-01", spec, got)
		}
	}
}
