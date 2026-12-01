package daily

import (
	"reflect"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/workitemmetrics"
)

// it-1 (team-a, co-owner team-b; 2 h todo and 8 h in_progress on the day) and
// it-2 (team-a; 4 h, 6 h): each team row holds the full hours of every item its
// team owns, and the rows of the primary team are its org rows.
func TestWorkItemStateTeamRowsHoldEachItemInFullForEveryOwningTeam(t *testing.T) {
	day := time.Date(2026, 8, 24, 0, 0, 0, 0, time.UTC)
	scope := workItemPartitionScope{day: day, start: day, end: day.Add(24 * time.Hour)}
	completed := day.Add(10 * time.Hour)
	item := func(id string) workItemMetricsRow {
		return workItemMetricsRow{workItemStateWorkItem: workItemStateWorkItem{
			WorkItemID: id, Provider: "github", Status: "done", ProjectID: "proj-1",
			CreatedAt: day.Add(-24 * time.Hour), CompletedAt: &completed,
		}}
	}
	move := func(id string, at time.Duration) workItemStateTransition {
		return workItemStateTransition{WorkItemID: id, OccurredAt: day.Add(at), FromStatus: "todo", ToStatus: "in_progress"}
	}
	read := workItemScopeRead{
		Items: []workItemMetricsRow{item("it-1"), item("it-2")},
		Attributions: map[string]workItemPrimaryAttribution{
			"it-1": {TeamID: "team-a", TeamName: "Team A", CoOwnerTeamIDs: []string{"team-b"}},
			"it-2": {TeamID: "team-a", TeamName: "Team A"},
		},
		Transitions: []workItemStateTransition{move("it-1", 2*time.Hour), move("it-2", 4*time.Hour)},
	}
	owners := map[string][]workitemmetrics.TeamOwner{
		"it-1": {{TeamID: "team-a", TeamName: "Team A"}, {TeamID: "team-b", TeamName: "Team B"}},
		"it-2": {{TeamID: "team-a", TeamName: "Team A"}},
	}
	computedAt := day.Add(30 * time.Hour)
	row := func(team, name, status string, hours float64, items uint32) workItemStateDailyRow {
		return workItemStateDailyRow{Provider: "github", WorkScopeID: "proj-1", TeamID: team, TeamName: name,
			Status: status, DurationHours: hours, ItemsTouched: items, AvgWIP: hours / 24}
	}
	want := []workItemStateDailyRow{
		row("team-a", "Team A", "in_progress", 14, 2),
		row("team-a", "Team A", "todo", 6, 2),
		row("team-b", "Team B", "in_progress", 8, 1),
		row("team-b", "Team B", "todo", 2, 1),
	}
	if got := computeWorkItemStateTeamRows(scope, read, owners, computedAt, nil); !reflect.DeepEqual(got, want) {
		t.Fatalf("team rows = %+v, want %+v", got, want)
	}
	if org, _, _, _ := computeWorkItemStateViews(scope, read, computedAt, nil); !reflect.DeepEqual(org, want[:2]) {
		t.Fatalf("org rows = %+v, want the team rows of the primary team %+v", org, want[:2])
	}
}
