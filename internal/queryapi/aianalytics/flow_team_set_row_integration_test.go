//go:build integration

package aianalytics

import "testing"

// A team-set row (CHAOS-14786 writer: row_view 'teamset', key "P<US>C", huge values) leaves the served flow
// opportunities of team P, team C and no team as they are without the row.
func TestFlowTeamSetRowLeavesServedAnswersAsTheyAre(t *testing.T) {
	ctx, admin, client := startFlowTeamView(t)
	t1, t2, t3 := flowTeamViewVersions()
	const plain, planted = "org-14786-flow-plain", "org-14786-flow-planted"
	rows := append(flowOrgWriterDays(t1, t2, t3), flowTeamViewRow{1, "P", flowNum(250), 0.8, 0, t2, "team"})
	for d := 5; d >= 1; d-- {
		rows = append(rows, flowTeamViewRow{d, "C", flowNum(160), 0.6, 3, t2, "team"})
	}
	seedFlowTeams(ctx, t, admin, plain)
	seedFlowTeams(ctx, t, admin, planted)
	seedFlowTeamView(ctx, t, admin, plain, rows)
	teamSetRows := append([]flowTeamViewRow{}, rows...)
	for d := 5; d >= 1; d-- {
		teamSetRows = append(teamSetRows, flowTeamViewRow{d, "P\x1fC", flowNum(9000), 0.99, 900, t3, "teamset"})
	}
	seedFlowTeamView(ctx, t, admin, planted, teamSetRows)
	for _, team := range []string{"P", "C", ""} {
		_, _, want := flowServed(ctx, t, client, plain, team)
		_, _, got := flowServed(ctx, t, client, planted, team)
		wantFlowKeys(t, "planted team-set row, served flow opportunities team "+team, got, want)
	}
}
