package home

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	dhclickhouse "github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/workitemmetrics"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/linkeditems"
)

// A team counts the full blocked hours of an item stored under another team on a day it owns a copy of the item that
// passes the day (a co-owner row or the primary row of another copy); the hours stored under the team itself are
// readBlocked's, and a copy that passes no day adds nothing.
func TestCoOwnedBlockedHoursCountForTheTeamOnTheDaysItOwnsALiveCopy(t *testing.T) {
	const team = "t-gamma"
	d1, d2 := time.Date(2026, 8, 19, 0, 0, 0, 0, time.UTC), time.Date(2026, 8, 20, 0, 0, 0, 0, time.UTC)
	created := time.Date(2026, 8, 1, 9, 0, 0, 0, time.UTC)
	doneOn := func(day time.Time) *time.Time { value := day.Add(10 * time.Hour); return &value }
	copyOf := func(id, repo, status string, completed *time.Time) linkeditems.Version {
		return linkeditems.Version{Item: workitemmetrics.StoredItem{WorkItemID: id, Provider: "github", Status: status, CreatedAt: created, CompletedAt: completed}, RepoID: repo}
	}
	versions := []linkeditems.Version{
		copyOf("gh:x#1", "r1", "in_progress", nil),                   // co-owned, live every day
		copyOf("gh:x#2", "r2", "done", doneOn(d1)),                   // the team's copy is live on d1 only
		copyOf("gh:x#3", "r1", "in_progress", nil),                   // stored under the team itself
		copyOf("gh:x#4", "r2", "done", doneOn(d1.AddDate(0, 0, -5))), // the team's copy is live on no day here
	}
	owner := []workitemmetrics.TeamOwner{{TeamID: team}}
	owners := map[linkeditems.Address][]workitemmetrics.TeamOwner{
		{Provider: "github", WorkItemID: "gh:x#1", RepoID: "r1"}: owner,
		{Provider: "github", WorkItemID: "gh:x#2", RepoID: "r2"}: owner,
		{Provider: "github", WorkItemID: "gh:x#3", RepoID: "r1"}: owner,
		{Provider: "github", WorkItemID: "gh:x#4", RepoID: "r2"}: owner,
	}
	var ids []string
	client := fakeQueryClient{t: t, handler: func(t *testing.T, query string, bindings []dhclickhouse.Binding) (dhclickhouse.RowScanner, error) {
		if !strings.Contains(query, "FROM work_item_blocked_durations_daily") || !strings.Contains(query, "max_execution_time") {
			t.Fatalf("unexpected statement:\n%s", query)
		}
		for _, binding := range bindings {
			if binding.Name == "owned_item_ids" {
				ids = binding.Value.([]string)
			}
		}
		return &fixtureRowScanner{rows: [][]any{
			{d1, "gh:x#1", "t-alpha", 5.0}, {d2, "gh:x#1", "t-alpha", 3.0},
			{d1, "gh:x#2", "t-beta", 2.0}, {d2, "gh:x#2", "t-beta", 7.0},
			{d1, "gh:x#3", team, 11.0},
			{d1, "gh:x#4", "", 13.0},
		}}, nil
	}}
	loader := &repoLinkedLoader{client: client, orgID: "org-1", repoIDs: []string{"r1"}, compareStart: d1, endDay: d2.AddDate(0, 0, 1)}
	got, err := loader.readCoOwnedBlocked(context.Background(), "\nSETTINGS max_execution_time = 8", []string{team}, versions, owners)
	if err != nil {
		t.Fatal(err)
	}
	want := []blockedItemRow{{Day: d1, TeamID: team, Duration: 7, Positive: 2}, {Day: d2, TeamID: team, Duration: 3, Positive: 1}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("co-owned blocked rows = %+v, want %+v", got, want)
	}
	if !reflect.DeepEqual(ids, []string{"gh:x#1", "gh:x#2", "gh:x#3", "gh:x#4"}) {
		t.Errorf("owned item ids = %v, want the team's owned items, sorted", ids)
	}
	// A set that holds the team of gh:x#1's stored hours leaves them to readBlocked: gh:x#2 alone is co-owned.
	set, err := loader.readCoOwnedBlocked(context.Background(), "\nSETTINGS max_execution_time = 8", []string{team, "t-alpha"}, versions, owners)
	if err != nil {
		t.Fatal(err)
	}
	if want := []blockedItemRow{{Day: d1, TeamID: team, Duration: 2, Positive: 1}}; !reflect.DeepEqual(set, want) {
		t.Errorf("team set co-owned blocked rows = %+v, want %+v", set, want)
	}
	none, err := loader.readCoOwnedBlocked(context.Background(), "", []string{team}, versions, nil)
	if err != nil || none != nil {
		t.Errorf("a team that owns no item: %+v, %v; want no statement and no row", none, err)
	}
}
