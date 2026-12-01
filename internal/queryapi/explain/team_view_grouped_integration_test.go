//go:build integration

package explain

import (
	"testing"
)

// The contributor and driver rows grouped by team (CHAOS-14771): with no team and with a team set, the row of each
// team is that team's one-team read (the served team view), on all four team metrics. The headline value keeps the
// org view. Team T-A is the primary team of the items of scope S: D1 a legacy row m=5, D2 an org row m=4 and its team
// row m=4. Team T-B co-owns them: a team row m=3 on D2 only, no org row (see explainTeamViewServed for the served
// value of a row of number m).
func TestExplainGroupedContributorsEqualOneTeamReads(t *testing.T) {
	ctx, admin, reader := startExplainTeamView(t)
	t1, t2, _ := explainTeamViewVersions()
	const org = "org-14771-explain-grouped"
	seedExplainTeamView(ctx, t, admin, org, []explainTeamViewRow{
		{1, "T-A", 5, t1, ""},
		{2, "T-A", 4, t2, "org"}, {2, "T-A", 4, t2, "team"},
		{2, "T-B", 3, t2, "team"},
	})
	for _, metric := range explainTeamViewMetrics() {
		for _, request := range []struct {
			name  string
			teams []string
		}{{"no team", nil}, {"team set [T-A, T-B]", []string{"T-A", "T-B"}}} {
			grouped := explainTeamViewRequest(ctx, t, reader, org, metric, request.teams)
			// The headline value keeps the org view: T-A's org row m=4, never the sum of the team rows.
			if want := explainTeamViewServed(metric, 4); grouped.Value != want {
				t.Errorf("%s %s: headline %s, want %s (the org view)", metric, request.name,
					explainTeamViewNumber(grouped.Value), explainTeamViewNumber(want))
			}
			for _, team := range []string{"T-A", "T-B"} {
				one := explainTeamViewRequest(ctx, t, reader, org, metric, []string{team})
				if got, want := explainTeamViewRows(rowsOf(grouped.Contributors, team)), explainTeamViewRows(one.Contributors); got != want {
					t.Errorf("%s %s: contributor %s %s, want %s (the one-team read of %s)", metric, request.name, team, got, want, team)
				}
				if got, want := explainTeamViewRows(rowsOf(grouped.Drivers, team)), explainTeamViewRows(one.Drivers); got != want {
					t.Errorf("%s %s: driver %s %s, want %s (the one-team read of %s)", metric, request.name, team, got, want, team)
				}
				if len(one.Contributors) != 1 || one.Contributors[0].Value != one.Value {
					t.Errorf("%s one team %s: contributor rows %s, want one row equal to its value %s", metric, team,
						explainTeamViewRows(one.Contributors), explainTeamViewNumber(one.Value))
				}
			}
		}
	}
}

// rowsOf is the rows of one team id.
func rowsOf(rows []Contributor, team string) []Contributor {
	var out []Contributor
	for _, row := range rows {
		if row.ID == team {
			out = append(out, row)
		}
	}
	return out
}
