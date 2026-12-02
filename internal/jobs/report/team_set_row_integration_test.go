//go:build integration

package report

import (
	"fmt"
	"testing"
)

// A team-set row (CHAOS-10665: row_view 'teamset', key "P<US>C", a huge value) changes no report chart of no team filter or
// of one team; a chart of that set reads it (CHAOS-14800).
func TestReportChartsIgnoreATeamSetRow(t *testing.T) {
	e := startPooledEnv(t)
	const plain, planted = "org-10665-chart-plain", "org-10665-chart-planted"
	rows := append(orgWriterDay(), teamChartRow{"2026-02-02", "P", 7, "2026-02-02 10:00:00", "team"}, teamChartRow{"2026-02-02", "C", 2, "2026-02-02 10:00:00", "team"})
	e.seedTeamChartRows(plain, rows)
	e.seedTeamChartRows(planted, append(rows, teamChartRow{"2026-02-02", "P\x1fC", 900, "2026-02-02 10:00:00", "teamset"}))
	for _, teams := range [][]string{nil, {"P"}, {"C"}} {
		wantTeamChart(t, fmt.Sprintf("teams %v", teams), e.teamChart(planted, teams...), e.teamChart(plain, teams...))
	}
	// A set of the two teams reads the live team-set row where one exists (CHAOS-14800): the planted row of 2026-02-02,
	// and the org form on 2026-02-01, which holds no team-set row.
	wantTeamChart(t, "teams [P C] plain", e.teamChart(plain, "P", "C"), map[string]float64{"2026-02-01": 3, "2026-02-02": 4})
	wantTeamChart(t, "teams [P C] planted", e.teamChart(planted, "P", "C"), map[string]float64{"2026-02-01": 3, "2026-02-02": 900})
}
