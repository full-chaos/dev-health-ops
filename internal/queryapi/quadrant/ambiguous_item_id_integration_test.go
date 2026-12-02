//go:build integration

package quadrant

import (
	"context"
	"math"
	"reflect"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/crossorg"
)

// work_item_cycle_times has no repository, so the team cycle/throughput quadrant
// joins the attribution rows on the work item id alone. An id whose primary rows
// under two repositories name two teams gives no team a point; the same team
// under two repositories, or a team and an unassigned row, counts once (weight
// 1) for that team. Every provider.
func TestTheTeamQuadrantGivesAnItemIDUnderTwoRepositoriesOfTwoTeamsToNoTeam(t *testing.T) {
	ctx := context.Background()
	admin, client := crossorg.Start(ctx, t)
	org := crossorg.Default().OrgA
	crossorg.SeedAmbiguousItemIDs(ctx, t, admin, org)
	day := crossorg.AmbiguousDay
	attributed := 0.0
	for _, item := range crossorg.AmbiguousItems() {
		if item.Kind != crossorg.AmbiguousTie && item.Kind != crossorg.AmbiguousNewer {
			attributed++
		}
	}
	for metric, want := range map[string]map[string]float64{
		"throughput": {crossorg.AmbiguousTeamA: attributed},
		"cycle_time": {crossorg.AmbiguousTeamA: 5},
	} {
		t.Run(metric, func(t *testing.T) {
			rows, err := fetchWorkItemTeamQuadrantMetric(ctx, client, metric, day.AddDate(0, 0, -7), day.AddDate(0, 0, 7), "month", org, day)
			if err != nil {
				t.Fatal(err)
			}
			got := map[string]float64{}
			for _, row := range rows {
				got[row.EntityID] += row.Value
			}
			for team, value := range got {
				got[team] = math.Round(value*1e9) / 1e9
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s points by team = %v, want %v", metric, got, want)
			}
		})
	}
}
