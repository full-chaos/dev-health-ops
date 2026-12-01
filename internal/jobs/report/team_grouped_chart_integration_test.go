//go:build integration

package report

import (
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// The cells of a report chart grouped by team (CHAOS-14772, also 14377 in Linear): a chart with one point per team reads
// each team's view of the stored rows, so the point of a team equals the chart of that team alone. Team P is the
// primary team of the items of scope S; team C co-owns some of them, so C has 'team' rows only and no org row. A filter
// of several teams WITHOUT a group by team sums a team set: it keeps the org form (CHAOS-10665 owns that form).
// items_completed is a unitless metric: the chart averages it, so the values below are means of the picked rows.

// groupedChart is the items_completed chart of org grouped by team (the points keyed by team id), filtered to teams.
func (e *pooledEnv) groupedChart(org string, teams ...string) map[string]float64 {
	e.t.Helper()
	return e.itemsChart(ChartSpec{ChartType: "bar", Metric: "items_completed", GroupBy: "team",
		OrganizationID: org, TimeRangeStart: "2026-02-01", TimeRangeEnd: "2026-02-28", FilterTeams: teams})
}

// totalChart is the items_completed scorecard of org (one point, x = total), filtered to teams.
func (e *pooledEnv) totalChart(org string, teams ...string) map[string]float64 {
	e.t.Helper()
	return e.itemsChart(ChartSpec{ChartType: "scorecard", Metric: "items_completed",
		OrganizationID: org, TimeRangeStart: "2026-02-01", TimeRangeEnd: "2026-02-28", FilterTeams: teams})
}

func (e *pooledEnv) itemsChart(spec ChartSpec) map[string]float64 {
	e.t.Helper()
	adapter := &ClickHouseQueryAdapter{conn: e.conn, now: func() time.Time { return time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC) }}
	result, err := adapter.executeChart(e.ctx, spec)
	if err != nil {
		e.t.Fatalf("items_completed chart %+v: %v", spec, err)
	}
	points := map[string]float64{}
	for _, point := range result.DataPoints {
		points[point.X] = point.Y
	}
	return points
}

// (1) The point of each team of a grouped chart equals the chart of that team alone, for a co-owner team too.
func TestReportTeamGroupedChartEqualsOneTeamChart(t *testing.T) {
	e := startPooledEnv(t)
	const org = "org-14772-grouped-equal"
	e.seedTeamChartRows(org, append(orgWriterDay(),
		teamChartRow{"2026-02-02", "P", 7, "2026-02-02 10:00:00", "team"},
		teamChartRow{"2026-02-02", "C", 2, "2026-02-02 10:00:00", "team"},
	))
	grouped := e.groupedChart(org)
	for _, team := range []string{"P", "C"} {
		one, ok := e.totalChart(org, team)["total"]
		if !ok {
			t.Errorf("team %s: the chart of that team alone has no point", team)
			continue
		}
		got, ok := grouped[team]
		if !ok {
			t.Errorf("team %s: the grouped chart has no point (grouped %v)", team, grouped)
			continue
		}
		if got != one {
			t.Errorf("team %s: grouped point %v, one-team chart %v", team, got, one)
		}
	}
	wantTeamChart(t, "grouped by team", grouped, map[string]float64{"P": 5, "C": 2})
}

// (2) A grouped chart filtered to a team set shows each team of the set as its own chart. The same filter WITHOUT a group
// by team is a team set sum: it stays on the org form (C holds no org row, so it adds nothing).
func TestReportTeamGroupedChartOfATeamSet(t *testing.T) {
	e := startPooledEnv(t)
	const org = "org-14772-grouped-set"
	e.seedTeamChartRows(org, append(orgWriterDay(),
		teamChartRow{"2026-02-02", "P", 7, "2026-02-02 10:00:00", "team"},
		teamChartRow{"2026-02-02", "C", 2, "2026-02-02 10:00:00", "team"},
	))
	wantTeamChart(t, "grouped, teams P and C", e.groupedChart(org, "P", "C"), map[string]float64{"P": 5, "C": 2})
	wantTeamChart(t, "grouped, team C", e.groupedChart(org, "C"), map[string]float64{"C": 2})
	wantTeamChart(t, "teams P and C summed (a team set: org form)", e.totalChart(org, "P", "C"), map[string]float64{"total": 3.5})
}

// (3) Live first: a team row a later run retracted reads the live org row; a key with no live view gives no point.
func TestReportTeamGroupedChartLiveFirst(t *testing.T) {
	e := startPooledEnv(t)
	const org = "org-14772-grouped-live"
	e.seedTeamChartRows(org, []teamChartRow{
		{"2026-02-01", "P", 3, "2026-02-02 09:00:00", ""},
		{"2026-02-02", "P", 8, "2026-02-02 09:00:00", "team"},
		{"2026-02-02", "P", 6, "2026-02-02 10:00:00", "org"},
		{"2026-02-02", "P", 0, "2026-02-02 11:00:00", "team"},
		{"2026-02-03", "P", 0, "2026-02-03 10:00:00", "org"},
		// C: its only view is retracted: no point, not a point of 0.
		{"2026-02-02", "C", 8, "2026-02-02 09:00:00", "team"},
		{"2026-02-02", "C", 0, "2026-02-02 11:00:00", "team"},
	})
	wantTeamChart(t, "grouped by team", e.groupedChart(org), map[string]float64{"P": 4.5})
}

// (4) Two organizations never mix through the team source of a grouped chart: org B's team rows (and its team C) do not
// reach org A's chart. The chart's where holds org_id; the job path takes the unscoped TeamPick. The mutant arm runs the
// same statement with the org_id predicate cut out and must see org B's team C, so the plant can tell the reads apart.
func TestReportTeamGroupedChartNeverMixesTwoOrgs(t *testing.T) {
	e := startPooledEnv(t)
	const orgA, orgB = "org-14772-grouped-two-a", "org-14772-grouped-two-b"
	e.seedTeamChartRows(orgA, []teamChartRow{
		{"2026-02-01", "P", 3, "2026-02-02 09:00:00", ""},
		{"2026-02-02", "P", 4, "2026-02-02 10:00:00", "org"}, {"2026-02-02", "P", 7, "2026-02-02 10:00:00", "team"},
	})
	e.seedTeamChartRows(orgB, []teamChartRow{
		{"2026-02-02", "P", 70, "2026-02-02 11:00:00", "team"}, {"2026-02-03", "P", 90, "2026-02-03 11:00:00", "team"},
		{"2026-02-02", "C", 20, "2026-02-02 11:00:00", "team"},
	})
	wantTeamChart(t, "org A grouped by team", e.groupedChart(orgA), map[string]float64{"P": 5})
	wantTeamChart(t, "org B grouped by team", e.groupedChart(orgB), map[string]float64{"P": 80, "C": 20})

	spec := ChartSpec{ChartType: "bar", Metric: "items_completed", GroupBy: "team",
		OrganizationID: orgA, TimeRangeStart: "2026-02-01", TimeRangeEnd: "2026-02-28"}
	definition := withRepositoryOwners(withPooledChart(withChartRule(supportedMetrics["items_completed"]), time.Now()), time.Now())
	statement, parameters, err := buildChartQuery(spec, definition)
	if err != nil {
		t.Fatal(err)
	}
	const orgPredicate = "org_id = {org_id:String} AND\n        "
	if !strings.Contains(statement, orgPredicate) {
		t.Fatalf("the chart statement holds no org_id predicate to cut:\n%s", statement)
	}
	mutant := strings.Replace(statement, orgPredicate, "", 1)
	var kept []any
	for _, parameter := range parameters {
		if named, ok := parameter.(driver.NamedValue); !ok || named.Name != "org_id" {
			kept = append(kept, parameter)
		}
	}
	rows, err := e.conn.Query(e.ctx, mutant, kept...)
	if err != nil {
		t.Fatalf("mutant read: %v", err)
	}
	defer rows.Close()
	seenC := false
	for rows.Next() {
		var x, group *string
		var y *float64
		if err := rows.Scan(&x, &group, &y); err != nil {
			t.Fatalf("mutant scan: %v", err)
		}
		seenC = seenC || (x != nil && *x == "C")
	}
	if !seenC {
		t.Error("mutant: the grouped chart with no org_id predicate does not see org B's team C, the plant cannot tell")
	}
}

// (5) Today's data holds no team row: the grouped chart reads what the org form reads, as on main (golden values of main).
func TestReportTeamGroupedChartIsANoOpOnTodaysData(t *testing.T) {
	e := startPooledEnv(t)
	const org = "org-14772-grouped-noop"
	e.seedTeamChartRows(org, orgWriterDay())
	wantTeamChart(t, "grouped by team", e.groupedChart(org), map[string]float64{"P": 3.5})
	wantTeamChart(t, "grouped, team P", e.groupedChart(org, "P"), map[string]float64{"P": 3.5})
	wantTeamChart(t, "grouped, team C (no row)", e.groupedChart(org, "C"), map[string]float64{})
}
