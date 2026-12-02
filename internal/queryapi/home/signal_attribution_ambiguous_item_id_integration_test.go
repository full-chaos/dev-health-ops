//go:build integration

package home

import (
	"context"
	"reflect"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/crossorg"
)

// The same work item ids sit under two repositories: team A holds A, whose rows
// say issue_project / high; team B holds B, whose rows say repo_ownership /
// medium (or unassigned / none). The attribution of a team's view is the
// attribution of the copy in the team's own repository, whichever copy is
// newer. Every provider.
func TestSignalAttributionReadsTheCopyOfTheTeamsOwnRepository(t *testing.T) {
	ctx := context.Background()
	admin, client := crossorg.Start(ctx, t)
	org := crossorg.Default().OrgA
	crossorg.SeedAmbiguousItemIDs(ctx, t, admin, org)
	day := crossorg.AmbiguousDay
	read := func(team string) map[string]int {
		t.Helper()
		got, err := fetchSignalAttribution(ctx, client, Filters{Scope: ScopeFilter{Level: "team", IDs: []string{team}}},
			day, day.AddDate(0, 0, 2), org, day.AddDate(0, 0, 3))
		if err != nil {
			t.Fatal(err)
		}
		result := map[string]int{}
		if got == nil {
			return result
		}
		for _, source := range got.Sources {
			result["source:"+source.Source] = source.Items
		}
		for _, confidence := range got.Confidence {
			result["confidence:"+confidence.Confidence] = confidence.Items
		}
		return result
	}
	all, unassignedInB := 0, 0
	for _, item := range crossorg.AmbiguousItems() {
		all++
		if item.Kind == crossorg.AmbiguousOneUnassigned {
			unassignedInB++
		}
	}
	wantA := map[string]int{"source:issue_project": all, "confidence:high": all}
	if got := read(crossorg.AmbiguousTeamA); !reflect.DeepEqual(got, wantA) {
		t.Errorf("team-a attribution = %v, want %v", got, wantA)
	}
	wantB := map[string]int{
		"source:repo_ownership": all - unassignedInB, "confidence:medium": all - unassignedInB,
		"source:unassigned": unassignedInB, "confidence:none": unassignedInB,
	}
	if got := read(crossorg.AmbiguousTeamB); !reflect.DeepEqual(got, wantB) {
		t.Errorf("team-b attribution = %v, want %v", got, wantB)
	}
}
