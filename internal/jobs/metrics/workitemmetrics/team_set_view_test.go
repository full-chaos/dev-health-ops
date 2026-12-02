package workitemmetrics

import (
	"reflect"
	"testing"
	"time"
)

// X: primary T-A, co-owner T-B. Y: primary T-C, co-owners T-A and T-B. Z: one owner. W: no team.
// V: primary unassigned, co-owner T-B. Each item is one copy under its set key.
func TestKeyByOwningTeamSetKeysEachItemOnceUnderItsOwners(t *testing.T) {
	day := time.Date(2026, 8, 24, 0, 0, 0, 0, time.UTC)
	completed := day.Add(10 * time.Hour)
	item := func(id string) StoredItem {
		return StoredItem{WorkItemID: id, Provider: "github", Status: "done", ProjectID: "S1",
			CreatedAt: day.Add(-24 * time.Hour), CompletedAt: &completed}
	}
	rows := []StoredItem{item("X"), item("Y"), item("Z"), item("W"), item("V")}
	attributions := map[string]PrimaryAttribution{
		"X": {TeamID: "T-A", TeamName: "Team A"}, "Y": {TeamID: "T-C", TeamName: "Team C"}, "Z": {TeamID: "T-A", TeamName: "Team A"},
	}
	owners := map[string][]TeamOwner{
		"X": {{TeamID: "T-B", TeamName: "Team B"}},
		"Y": {{TeamID: "T-B", TeamName: "Team B"}, {TeamID: "T-A", TeamName: "Team A"}},
		"V": {{TeamID: "T-B", TeamName: "Team B"}},
	}
	keyed, sets := KeyByOwningTeamSet(rows, attributions, owners)
	var got []string
	for _, row := range keyed {
		got = append(got, row.WorkItemID+"@"+row.Scope)
	}
	want := []string{"X@T-A\x1fT-B", "Y@T-A\x1fT-B\x1fT-C", "Z@T-A", "W@unassigned", "V@T-B"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("copies = %q, want %q", got, want)
	}
	if attribution := sets[AttributionKey("T-A\x1fT-B\x1fT-C", "Y")]; attribution.TeamID != "T-A\x1fT-B\x1fT-C" || attribution.TeamName != "Team A, Team B, Team C" {
		t.Fatalf("attribution of Y = %+v", attribution)
	}

	completedBy := map[string]int{}
	for _, row := range ComputeStoredItemsDay(day, keyed, nil, sets).MetricsDaily {
		if row.WorkScopeID != "S1" {
			t.Fatalf("row %+v has work scope %q, want S1", row, row.WorkScopeID)
		}
		completedBy[row.TeamID] += row.ItemsCompleted
	}
	if wantRows := map[string]int{"T-A\x1fT-B": 1, "T-A\x1fT-B\x1fT-C": 1, "T-A": 1, "unassigned": 1, "T-B": 1}; !reflect.DeepEqual(completedBy, wantRows) {
		t.Fatalf("items_completed by set = %v, want %v", completedBy, wantRows)
	}
}
