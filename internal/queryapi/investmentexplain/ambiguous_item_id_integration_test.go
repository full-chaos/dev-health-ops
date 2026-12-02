//go:build integration

package investmentexplain

import (
	"context"
	"reflect"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/crossorg"
)

// A work unit's evidence names an item by id only, so the item's team is read
// by the id alone. An id whose primary rows under two repositories name two
// teams gives no team; the same team under two repositories, or a team and an
// unassigned row, gives that team. Every provider.
func TestAnEvidenceItemIDUnderTwoRepositoriesOfTwoTeamsGivesNoTeam(t *testing.T) {
	ctx := context.Background()
	admin, client := crossorg.Start(ctx, t)
	org := crossorg.Default().OrgA
	crossorg.SeedAmbiguousItemIDs(ctx, t, admin, org)
	reader, err := NewReader(client)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	want := map[string]string{}
	for _, item := range crossorg.AmbiguousItems() {
		ids = append(ids, item.ID)
		if item.Kind != crossorg.AmbiguousTie && item.Kind != crossorg.AmbiguousNewer {
			want[item.ID] = crossorg.AmbiguousTeamA
		}
	}
	assignments, err := reader.FetchWorkItemTeamAssignments(ctx, org, ids)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for id, assignment := range assignments {
		got[id] = derefOrEmpty(assignment.TeamID)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("team assignments = %v, want %v", got, want)
	}
}
