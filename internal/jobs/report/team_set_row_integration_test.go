//go:build integration

package report

import (
	"fmt"
	"testing"
)

// A team-set row (CHAOS-10665: row_view 'teamset', key "P<US>C", a huge value) changes no report chart: no team filter,
// one team and a team set read what they read without it.
func TestReportChartsIgnoreATeamSetRow(t *testing.T) {
	e := startPooledEnv(t)
	const plain, planted = "org-10665-chart-plain", "org-10665-chart-planted"
	rows := append(orgWriterDay(), teamChartRow{"2026-02-02", "P", 7, "2026-02-02 10:00:00", "team"}, teamChartRow{"2026-02-02", "C", 2, "2026-02-02 10:00:00", "team"})
	e.seedTeamChartRows(plain, rows)
	e.seedTeamChartRows(planted, append(rows, teamChartRow{"2026-02-02", "P\x1fC", 900, "2026-02-02 10:00:00", "teamset"}))
	for _, teams := range [][]string{nil, {"P"}, {"C"}, {"P", "C"}} {
		wantTeamChart(t, fmt.Sprintf("teams %v", teams), e.teamChart(planted, teams...), e.teamChart(plain, teams...))
	}
}
