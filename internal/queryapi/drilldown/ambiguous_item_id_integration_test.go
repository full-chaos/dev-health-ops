//go:build integration

package drilldown

import (
	"context"
	"reflect"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/crossorg"
)

// work_item_cycle_times has no repository, so the issues drilldown joins the
// attribution rows on the work item id alone. An id whose primary rows under
// two repositories name two teams gives no team; the same team under two
// repositories, or a team and an unassigned row, gives that team once. Every
// provider.
func TestAnIssueIDUnderTwoRepositoriesOfTwoTeamsHasNoTeam(t *testing.T) {
	ctx := context.Background()
	admin, client := crossorg.Start(ctx, t)
	org := crossorg.Default().OrgA
	crossorg.SeedAmbiguousItemIDs(ctx, t, admin, org)
	reader, err := NewReader(client)
	if err != nil {
		t.Fatal(err)
	}
	read := func(scope string, teams ...string) map[string]string {
		t.Helper()
		response, err := BuildIssuesResponse(ctx, reader, org, IssueParams{
			StartDay: crossorg.AmbiguousDay, EndDay: crossorg.AmbiguousDay.AddDate(0, 0, 2),
			ScopeLevel: scope, ScopeIDs: teams, Limit: 100,
		})
		if err != nil {
			t.Fatal(err)
		}
		return issueTeams(t, response)
	}
	wantOrg, wantTeamA := map[string]string{}, map[string]string{}
	for _, item := range crossorg.AmbiguousItems() {
		switch item.Kind {
		case crossorg.AmbiguousTie, crossorg.AmbiguousNewer:
			wantOrg[item.ID] = ""
		default:
			wantOrg[item.ID] = crossorg.AmbiguousTeamA
			wantTeamA[item.ID] = crossorg.AmbiguousTeamA
		}
	}
	if got := read("org"); !reflect.DeepEqual(got, wantOrg) {
		t.Errorf("org view = %v, want %v", got, wantOrg)
	}
	if got := read("team", crossorg.AmbiguousTeamA); !reflect.DeepEqual(got, wantTeamA) {
		t.Errorf("team-a view = %v, want %v", got, wantTeamA)
	}
	if got := read("team", crossorg.AmbiguousTeamB); len(got) != 0 {
		t.Errorf("team-b view = %v, want empty", got)
	}
}
