//go:build integration

package home

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/crossorg"
)

// The same work item ids sit under two repositories (work_items copies): team A
// holds A, whose rows say issue_project / high; team B holds B, whose rows say
// repo_ownership / medium (or unassigned / none). The attribution of a team's
// view is the attribution of the copy in the team's own repository, whichever
// copy is newer. Every provider.
func TestSignalAttributionReadsTheCopyOfTheTeamsOwnRepository(t *testing.T) {
	ctx := context.Background()
	admin, client := crossorg.Start(ctx, t)
	org := crossorg.Default().OrgA
	crossorg.SeedAmbiguousItemIDs(ctx, t, admin, org)
	day := crossorg.AmbiguousDay
	synced := day.Add(2 * time.Hour)
	for _, owned := range []struct{ repo, name, team string }{
		{crossorg.AmbiguousRepoA, "acme/amb-a", crossorg.AmbiguousTeamA},
		{crossorg.AmbiguousRepoB, "acme/amb-b", crossorg.AmbiguousTeamB},
	} {
		crossorg.Exec(ctx, t, admin, `
INSERT INTO repos (id, repo, provider, org_id, created_at, last_synced)
VALUES (toUUID(?), ?, 'github', ?, ?, ?)`, owned.repo, owned.name, org, synced, synced)
		crossorg.Exec(ctx, t, admin, `
INSERT INTO team_repo_ownership (org_id, provider, team_id, repo_id, repo_full_name, match_type, source, is_primary, specificity, priority, valid_from, valid_to, updated_at)
VALUES (?, 'github', ?, toUUID(?), ?, 'exact', 'inferred', 1, 0, 0, ?, NULL, ?)`,
			org, owned.team, owned.repo, owned.name, day.AddDate(0, 0, -30), synced)
		for _, item := range crossorg.AmbiguousItems() {
			crossorg.Exec(ctx, t, admin, `
INSERT INTO work_items (repo_id, work_item_id, provider, title, type, status, status_raw, project_key, project_id, created_at, updated_at, last_synced, org_id)
VALUES (toUUID(?), ?, ?, 't', 'story', 'done', 'done', 'AMB', 'AMB', ?, ?, ?, ?)`,
				owned.repo, item.ID, item.Provider, day, day, synced, org)
		}
	}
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
