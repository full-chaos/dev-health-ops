//go:build integration

package people

import (
	"context"
	"reflect"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/crossorg"
)

// work_item_cycle_times has no repository, so a person's issues drilldown joins
// the attribution rows on the work item id alone. An id whose primary rows under
// two repositories name two teams is listed once with no team; the same team
// under two repositories, or a team and an unassigned row, is listed once under
// that team. Every provider.
func TestAPersonsIssueIDUnderTwoRepositoriesOfTwoTeamsHasNoTeam(t *testing.T) {
	ctx := context.Background()
	admin, client := crossorg.Start(ctx, t)
	org := crossorg.Default().OrgA
	crossorg.SeedAmbiguousItemIDs(ctx, t, admin, org)
	rows, err := fetchPersonIssues(ctx, client, []string{crossorg.AmbiguousAssignee},
		crossorg.AmbiguousDay, crossorg.AmbiguousDay.AddDate(0, 0, 2), 100, nil, org)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, row := range rows {
		if _, duplicate := got[row.WorkItemID]; duplicate {
			t.Fatalf("item %s listed twice: %+v", row.WorkItemID, rows)
		}
		team := ""
		if row.TeamID != nil {
			team = *row.TeamID
		}
		got[row.WorkItemID] = team
	}
	want := map[string]string{}
	for _, item := range crossorg.AmbiguousItems() {
		switch item.Kind {
		case crossorg.AmbiguousTie, crossorg.AmbiguousNewer:
			want[item.ID] = ""
		default:
			want[item.ID] = crossorg.AmbiguousTeamA
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("person issues = %v, want %v", got, want)
	}
}
