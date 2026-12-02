//go:build integration

package quadrant

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/crossorg"
)

// A team-set row (CHAOS-10665: row_view 'teamset', key "team-a<US>team-b", huge values) changes no quadrant answer:
// the team axis reads the org view, the repository axis the scope view.
func TestQuadrantIgnoresATeamSetRow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, client := crossorg.Start(ctx, t)
	insert := `INSERT INTO work_item_metrics_daily (org_id, day, provider, work_scope_id, team_id, items_completed, wip_count_end_of_day, cycle_time_p50_hours, computed_at, row_view) VALUES (?, ?, 'github', 's', ?, ?, ?, ?, '2026-09-20 00:00:00', ?)`
	for i, day := range windowDays {
		crossorg.Exec(ctx, t, admin, insert, ownerShareOrg, day, "team-a", []uint32{1, 2, 3}[i], []float64{2, 4, 9}[i], 24.0, "org")
		crossorg.Exec(ctx, t, admin, insert, ownerShareOrg, day, "team-b", uint32(1), 1.0, 12.0, "org")
		crossorg.Exec(ctx, t, admin, insert, ownerShareOrg, day, "s", uint32(4), 3.0, 24.0, "scope")
	}
	answers := func() string {
		var out []byte
		for _, quadrantType := range []string{"wip_throughput", "cycle_throughput"} {
			for _, scope := range []string{"team", "repo"} {
				served, err := json.Marshal(runWindow(ctx, t, client, quadrantType, scope, "week"))
				if err != nil {
					t.Fatal(err)
				}
				out = append(append(out, served...), '\n')
			}
		}
		return string(out)
	}
	before := answers()
	crossorg.Exec(ctx, t, admin, insert, ownerShareOrg, windowDays[1], "team-a\x1fteam-b", uint32(900), 900.0, 900.0, "teamset")
	if after := answers(); after != before {
		t.Errorf("a team-set row changed the quadrant answers:\n before %s\n after  %s", before, after)
	}
}
