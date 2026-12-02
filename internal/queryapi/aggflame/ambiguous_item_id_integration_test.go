//go:build integration

package aggflame

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/crossorg"
)

// work_item_cycle_times has no repository, so the throughput flames join the
// attribution rows on the work item id alone. An id whose primary rows under
// two repositories name two teams counts as unassigned; the same team under two
// repositories, or a team and an unassigned row, counts once for that team.
// Both readers, every provider.
func TestAnItemIDUnderTwoRepositoriesOfTwoTeamsIsUnassignedInTheFlame(t *testing.T) {
	ctx := context.Background()
	admin, client := crossorg.Start(ctx, t)
	org := crossorg.Default().OrgA
	crossorg.SeedAmbiguousItemIDs(ctx, t, admin, org)
	start, end := crossorg.AmbiguousDay, crossorg.AmbiguousDay.AddDate(0, 0, 2)
	readers := map[string]func(team string) ([]throughputRow, error){
		"throughput": func(team string) ([]throughputRow, error) {
			return fetchThroughput(ctx, client, org, start, end, team, 50)
		},
		"throughput_by_type": func(team string) ([]throughputRow, error) {
			return fetchThroughputByType(ctx, client, org, start, end, team, 50)
		},
	}
	ambiguous, attributed := 0, 0
	for _, item := range crossorg.AmbiguousItems() {
		if item.Kind == crossorg.AmbiguousTie || item.Kind == crossorg.AmbiguousNewer {
			ambiguous++
		} else {
			attributed++
		}
	}
	for name, read := range readers {
		t.Run(name, func(t *testing.T) {
			get := func(team string) []string {
				t.Helper()
				rows, err := read(team)
				if err != nil {
					t.Fatal(err)
				}
				return throughputByTeam(t, rows)
			}
			workType := "All"
			if name == "throughput_by_type" {
				workType = "story"
			}
			wantOrg := []string{
				fmt.Sprintf("%s/Team %s=%d", workType, crossorg.AmbiguousTeamA, attributed),
				fmt.Sprintf("%s/Unassigned=%d", workType, ambiguous),
			}
			if got := get(""); !reflect.DeepEqual(got, wantOrg) {
				t.Errorf("org flame = %v, want %v", got, wantOrg)
			}
			wantTeamA := []string{fmt.Sprintf("%s/Team %s=%d", workType, crossorg.AmbiguousTeamA, attributed)}
			if got := get(crossorg.AmbiguousTeamA); !reflect.DeepEqual(got, wantTeamA) {
				t.Errorf("team-a flame = %v, want %v", got, wantTeamA)
			}
			if got := get(crossorg.AmbiguousTeamB); len(got) != 0 {
				t.Errorf("team-b flame = %v, want empty", got)
			}
		})
	}
}
