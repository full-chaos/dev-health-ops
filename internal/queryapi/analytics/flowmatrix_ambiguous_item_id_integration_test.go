//go:build integration

package analytics

import (
	"context"
	"reflect"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/crossorg"
)

// The same work item ids sit under two repositories (team A holds A, team B
// holds B). Every provider.
//   - TEAM: work_item_cycle_times has no repository, so the item joins its
//     attribution rows by id alone. An id whose primary rows name two teams
//     under the two repositories counts for no team; the same team under both,
//     or a team and an unassigned row, counts once for that team. Only team A
//     has a node; no edge.
//   - REPO: each repository's copy of an item (work_items) takes the
//     attribution of that repository. Team A's copies in A meet team A's
//     same-team copies in B (A>B: every item of A); in B only the same-team
//     copies carry team A (B>A: those items).
func TestTheFlowMatrixReadsAnItemIDUnderTwoRepositoriesByRepository(t *testing.T) {
	ctx := context.Background()
	admin, client := crossorg.Start(ctx, t)
	org := crossorg.Default().OrgA
	crossorg.SeedAmbiguousItemIDs(ctx, t, admin, org)
	day := crossorg.AmbiguousDay
	all, attributed, sameTeam := 0.0, 0.0, 0.0
	for _, item := range crossorg.AmbiguousItems() {
		all++
		switch item.Kind {
		case crossorg.AmbiguousSameTeam:
			sameTeam++
			attributed++
		case crossorg.AmbiguousOneUnassigned:
			attributed++
		}
	}

	nodes, edges := flowMatrixFor(ctx, t, client, org, DimensionTeam, day)
	if want := map[string]float64{"TEAM:" + crossorg.AmbiguousTeamA: attributed}; !reflect.DeepEqual(nodes, want) {
		t.Errorf("team nodes = %v, want %v", sortedKeys(nodes), sortedKeys(want))
	}
	if len(edges) != 0 {
		t.Errorf("team edges = %v, want none", sortedKeys(edges))
	}

	_, repoEdges := flowMatrixFor(ctx, t, client, org, DimensionRepo, day)
	a, b := "REPO:"+crossorg.AmbiguousRepoA, "REPO:"+crossorg.AmbiguousRepoB
	if want := map[string]float64{a + ">" + b: all, b + ">" + a: sameTeam}; !reflect.DeepEqual(repoEdges, want) {
		t.Errorf("repo edges = %v, want %v", sortedKeys(repoEdges), sortedKeys(want))
	}
}
