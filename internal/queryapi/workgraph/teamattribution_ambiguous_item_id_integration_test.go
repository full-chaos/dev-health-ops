//go:build integration

package workgraph

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/crossorg"
)

// A membership row names a work item by id only (node_id), so the work-unit
// team vote reads the item's attribution by id alone. An id whose primary rows
// under two repositories name two teams gives no vote, so a unit of only such
// an item has no team row; the same team under two repositories, or a team and
// an unassigned row, votes for that team. One unit per item, every provider.
func TestResolveWorkUnitTeamAttributions_ItemIDUnderTwoRepositoriesOfTwoTeamsGivesNoVoteRealEngine(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	admin, client := newTeamAttributionTestClickHouse(ctx, t)
	org := crossorg.Default().OrgA
	const runID = "run-ambiguous-item-id"
	crossorg.SeedAmbiguousItemIDs(ctx, t, admin, org)
	now := time.Now().UTC()
	seedRunMarker(ctx, t, admin, org, runID, now)
	var members []membershipSeed
	want := map[string]string{}
	for _, item := range crossorg.AmbiguousItems() {
		unit := "wu-" + item.ID
		members = append(members, membershipSeed{"issue", item.ID, unit})
		if item.Kind != crossorg.AmbiguousTie && item.Kind != crossorg.AmbiguousNewer {
			want[unit] = crossorg.AmbiguousTeamA
		}
	}
	seedMembership(ctx, t, admin, org, runID, now, members)

	rows, err := resolveWorkUnitTeamAttributions(ctx, client, org, nil, nil, workUnitTeamAttributionsMaxRows)
	if err != nil {
		t.Fatalf("resolveWorkUnitTeamAttributions: %v", err)
	}
	got := map[string]string{}
	for _, row := range rows {
		team := ""
		if row.TeamID != nil {
			team = *row.TeamID
		}
		got[row.WorkUnitID] = team
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("work unit teams = %v, want %v", got, want)
	}
}
