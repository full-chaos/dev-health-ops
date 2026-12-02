//go:build integration

package report

import "testing"

// The cells of the chart of a team set (CHAOS-14800, 10665 in Linear): a chart filtered to several teams, not grouped
// by team, reads the team-set rows (row_view 'teamset', key = the sorted owning team ids joined by U+001F), so an item
// that a team of the set owns counts once, also when its primary team is outside the set. items_completed is unitless:
// the chart averages the rows it reads (non-additive measures keep that form), so each cell plants one row per owning
// set. Items: X (primary T-A, co-owner T-B) and Z (primary T-B, co-owner T-A) are one owning set, T-A+T-B; W is owned by
// T-C only; Y (primary T-C, co-owners T-A and T-B) is the owning set T-A+T-B+T-C. Day 2026-02-01 is before the team-set
// writer: org rows only.

const teamSetKeyAB, teamSetKeyABC = "T-A\x1fT-B", "T-A\x1fT-B\x1fT-C"

func teamSetPlant() []teamChartRow {
	const at = "2026-02-05 10:00:00"
	return []teamChartRow{
		{"2026-02-01", "T-A", 3, "2026-02-02 09:00:00", "org"},
		{"2026-02-02", "T-A", 1, at, "org"}, {"2026-02-02", "T-B", 1, at, "org"}, {"2026-02-02", "T-C", 1, at, "org"},
		{"2026-02-02", "T-A", 2, at, "team"}, {"2026-02-02", "T-B", 2, at, "team"}, {"2026-02-02", "T-C", 1, at, "team"},
		{"2026-02-02", teamSetKeyAB, 2, at, "teamset"}, {"2026-02-02", "T-C", 1, at, "teamset"},
		{"2026-02-03", "T-C", 1, at, "org"},
		{"2026-02-03", "T-A", 1, at, "team"}, {"2026-02-03", "T-B", 1, at, "team"}, {"2026-02-03", "T-C", 1, at, "team"},
		{"2026-02-03", teamSetKeyABC, 1, at, "teamset"},
	}
}

// (1) The red cell. A chart of T-A and T-B reads 2 on 2026-02-02 (X and Z, one team-set row), not the mean of the two
// org rows (1); on 2026-02-03 it reads Y (1), whose primary team T-C is outside the set (no org row of the set). The
// day before the writer reads the org form. One team keeps the team view, no team the org view.
func TestReportTeamSetChartCountsACoOwnedItemOnce(t *testing.T) {
	e := startPooledEnv(t)
	const org = "org-14800-set-once"
	e.seedTeamChartRows(org, teamSetPlant())
	wantTeamChart(t, "set T-A+T-B", e.teamChart(org, "T-A", "T-B"), map[string]float64{"2026-02-01": 3, "2026-02-02": 2, "2026-02-03": 1})
	wantTeamChart(t, "set T-B+T-A (order of the filter)", e.teamChart(org, "T-B", "T-A"), e.teamChart(org, "T-A", "T-B"))
	wantTeamChart(t, "one team T-A (team view)", e.teamChart(org, "T-A"), map[string]float64{"2026-02-01": 3, "2026-02-02": 2, "2026-02-03": 1})
	wantTeamChart(t, "no team (org view)", e.teamChart(org), map[string]float64{"2026-02-01": 3, "2026-02-02": 1, "2026-02-03": 1})
}

// (2) No live team-set row: the chart of a set reads the org form, as before the writer, and a retracted team-set row
// (a later row of zeros) never hides a live org row.
func TestReportTeamSetChartFallsBackToTheOrgForm(t *testing.T) {
	e := startPooledEnv(t)
	const plain, retracted = "org-14800-set-plain", "org-14800-set-retracted"
	var orgRows []teamChartRow
	for _, row := range teamSetPlant() {
		if row.view != "teamset" {
			orgRows = append(orgRows, row)
		}
	}
	e.seedTeamChartRows(plain, orgRows)
	e.seedTeamChartRows(retracted, append(append([]teamChartRow{}, orgRows...),
		teamChartRow{"2026-02-02", teamSetKeyAB, 2, "2026-02-05 10:00:00", "teamset"},
		teamChartRow{"2026-02-02", teamSetKeyAB, 0, "2026-02-05 11:00:00", "teamset"}))
	wantOrgForm := map[string]float64{"2026-02-01": 3, "2026-02-02": 1}
	wantTeamChart(t, "no team-set row", e.teamChart(plain, "T-A", "T-B"), wantOrgForm)
	wantTeamChart(t, "retracted team-set row", e.teamChart(retracted, "T-A", "T-B"), wantOrgForm)
}

// (3) Two organizations never mix: org B holds live team-set rows for the day (and provider, scope) on which org A
// holds org rows only, with a huge value. Org A keeps the org form, and org B reads its own team-set row.
func TestReportTeamSetChartNeverMixesTwoOrgs(t *testing.T) {
	e := startPooledEnv(t)
	const orgA, orgB = "org-14800-set-two-a", "org-14800-set-two-b"
	e.seedTeamChartRows(orgA, []teamChartRow{
		{"2026-02-01", "T-A", 3, "2026-02-02 09:00:00", "org"},
		{"2026-02-02", "T-A", 1, "2026-02-05 10:00:00", "org"}, {"2026-02-02", "T-B", 1, "2026-02-05 10:00:00", "org"},
	})
	e.seedTeamChartRows(orgB, []teamChartRow{
		{"2026-02-01", teamSetKeyAB, 900, "2026-02-05 10:00:00", "teamset"},
		{"2026-02-02", teamSetKeyAB, 800, "2026-02-05 10:00:00", "teamset"}, {"2026-02-03", teamSetKeyAB, 700, "2026-02-05 10:00:00", "teamset"},
	})
	wantTeamChart(t, "org A set", e.teamChart(orgA, "T-A", "T-B"), map[string]float64{"2026-02-01": 3, "2026-02-02": 1})
	wantTeamChart(t, "org B set", e.teamChart(orgB, "T-A", "T-B"), map[string]float64{"2026-02-01": 900, "2026-02-02": 800, "2026-02-03": 700})
}
