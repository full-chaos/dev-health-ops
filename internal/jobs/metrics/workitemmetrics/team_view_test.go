package workitemmetrics

import (
	"reflect"
	"sort"
	"testing"
	"time"
)

// it-1 is owned by team-a (primary) and team-b (a co-owner of another copy),
// it-2 by team-a only, it-3 has no team. The team view counts it-1 once in
// team-a and once in team-b; the org view counts every item once.
func TestFanOutToOwningTeamsCountsAnItemOnceForEachOwningTeam(t *testing.T) {
	day := time.Date(2026, 8, 24, 0, 0, 0, 0, time.UTC)
	completed := day.Add(10 * time.Hour)
	item := func(id string) StoredItem {
		return StoredItem{WorkItemID: id, Provider: "github", Status: "done", ProjectID: "proj-1",
			CreatedAt: day.Add(-24 * time.Hour), CompletedAt: &completed}
	}
	rows := []StoredItem{item("it-1"), item("it-2"), item("it-3")}
	attributions := map[string]PrimaryAttribution{
		"it-1": {TeamID: "team-a", TeamName: "Team A"},
		"it-2": {TeamID: "team-a", TeamName: "Team A"},
	}
	owners := map[string][]TeamOwner{
		"it-1": {{TeamID: "team-b", TeamName: "Team B"}, {TeamID: "team-a", TeamName: "Team A"}, {TeamID: " "}},
	}

	fanned, teams := FanOutToOwningTeams(rows, attributions, owners)
	var copies []string
	for _, row := range fanned {
		copies = append(copies, row.WorkItemID+"@"+row.Scope)
	}
	if want := []string{"it-1@team-a", "it-1@team-b", "it-2@team-a", "it-3@unassigned"}; !reflect.DeepEqual(copies, want) {
		t.Fatalf("copies = %v, want %v", copies, want)
	}
	if got := teams[AttributionKey("team-b", "it-1")]; !reflect.DeepEqual(got, PrimaryAttribution{TeamID: "team-b", TeamName: "Team B"}) {
		t.Fatalf("attribution of the team-b copy of it-1 = %+v", got)
	}

	completedBy := func(triplet Triplet) map[string]int {
		out := map[string]int{}
		for _, row := range triplet.MetricsDaily {
			if row.WorkScopeID != "proj-1" {
				t.Fatalf("row %+v has work scope %q, want the scope of the item, proj-1", row, row.WorkScopeID)
			}
			out[row.TeamID] += row.ItemsCompleted
		}
		return out
	}
	team := completedBy(ComputeStoredItemsDay(day, fanned, nil, teams))
	if want := map[string]int{"team-a": 2, "team-b": 1, UnassignedTeamID: 1}; !reflect.DeepEqual(team, want) {
		t.Fatalf("team view items_completed = %v, want %v", team, want)
	}
	org := completedBy(ComputeStoredItemsDay(day, rows, nil, attributions))
	total := 0
	keys := make([]string, 0, len(org))
	for key, completed := range org {
		total += completed
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if total != 3 || !reflect.DeepEqual(keys, []string{"team-a", UnassignedTeamID}) {
		t.Fatalf("org view items_completed = %v, want each item once under its primary team", org)
	}
}
