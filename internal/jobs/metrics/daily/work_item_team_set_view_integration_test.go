//go:build integration

package daily

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	stdclickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/rowview"
)

// The writer of the team-set view (CHAOS-10665): each item of the org set once, under row_view 'teamset', with
// team_id the sorted owning team ids joined by U+001F (the plain id for one owner). Synthetic plant: teams T-A, T-B,
// T-C, work scope S1, one day. Item X: primary T-A, co-owner T-B. Item Y: primary T-C, co-owners T-A and T-B.

func teamSetKeyOf(teams ...string) string { return strings.Join(teams, "\x1f") }

// teamSetLabel is a key as the cell messages name it: "teamset T-A+T-B".
func teamSetLabel(key string) string { return "teamset " + strings.ReplaceAll(key, "\x1f", "+") }

func seedTeamSetPlant(t *testing.T, ctx context.Context, conn driver.Conn, org string) {
	t.Helper()
	seedScopeReadItems(t, ctx, conn,
		scopeReadItem{org: org, repo: scopeReadRepoA, id: "X", projectID: "S1"},
		scopeReadItem{org: org, repo: scopeReadRepoA, id: "Y", projectID: "S1"},
	)
	seedTeamViewOwners(t, ctx, conn, org,
		teamViewOwner{scopeReadRepoA, "X", "T-A", 1},
		teamViewOwner{scopeReadRepoA, "X", "T-B", 2},
		teamViewOwner{scopeReadRepoA, "Y", "T-C", 1},
		teamViewOwner{scopeReadRepoA, "Y", "T-A", 2},
		teamViewOwner{scopeReadRepoA, "Y", "T-B", 2},
	)
}

// readViewCompleted is the live items_completed of each team key of one view of the day, by team_id.
func readViewCompleted(t *testing.T, ctx context.Context, conn driver.Conn, org, view string) map[string]float64 {
	t.Helper()
	rows, err := conn.Query(ctx, `
SELECT team_id, toFloat64(argMax(items_completed, computed_at))
FROM work_item_metrics_daily
WHERE org_id = ? AND day = ? AND row_view = ?
GROUP BY work_scope_id, team_id`, org, scopeReadDay, view)
	if err != nil {
		t.Fatalf("read the %s rows: %v", view, err)
	}
	defer rows.Close()
	out := map[string]float64{}
	for rows.Next() {
		var team string
		var completed float64
		if err := rows.Scan(&team, &completed); err != nil {
			t.Fatal(err)
		}
		if completed != 0 {
			out[team] = completed
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// readServedSetCompleted is items_completed of the day that a team-set reader serves for the set.
func readServedSetCompleted(t *testing.T, ctx context.Context, conn driver.Conn, org string, set ...string) float64 {
	t.Helper()
	source := rowview.ServedTeamSetSource("work_item_metrics_daily", "day = toDate('2026-08-24')", rowview.WorkItemMetricsNewestOrder, "team_ids")
	var sum float64
	if err := conn.QueryRow(ctx, "SELECT toFloat64(sum(items_completed)) FROM "+source+" AS work_item_metrics_daily",
		stdclickhouse.Named("org_id", org), stdclickhouse.Named("team_ids", set)).Scan(&sum); err != nil {
		t.Fatalf("serve the set %v: %v", set, err)
	}
	return sum
}

// RED CELL. X and Y are each stored once under their owning set, whatever their primary team; the org and team rows
// are as before; the team-set reader serves 2 for [T-A, T-B] and [T-B, T-C] (the org form serves 1 for each).
func TestWorkItemWritersEmitOneTeamSetRowPerItem(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
	org := scopeReadOrgA
	seedTeamSetPlant(t, ctx, conn, org)
	check := func(step string) {
		t.Helper()
		got := readViewCompleted(t, ctx, conn, org, "teamset")
		want := map[string]float64{teamSetKeyOf("T-A", "T-B"): 1, teamSetKeyOf("T-A", "T-B", "T-C"): 1}
		for key, completed := range want {
			if got[key] != completed {
				t.Errorf("%s: %s items_completed = %v, want %v", step, teamSetLabel(key), got[key], completed)
			}
		}
		if len(got) != len(want) {
			t.Errorf("%s: live team-set keys = %v, want %v", step, got, want)
		}
		if org := readViewCompleted(t, ctx, conn, org, "org"); !reflect.DeepEqual(org, map[string]float64{"T-A": 1, "T-C": 1}) {
			t.Errorf("%s: org rows = %v, want T-A 1 and T-C 1", step, org)
		}
		if team := readViewCompleted(t, ctx, conn, org, "team"); !reflect.DeepEqual(team, map[string]float64{"T-A": 2, "T-B": 2, "T-C": 1}) {
			t.Errorf("%s: team rows = %v, want T-A 2, T-B 2, T-C 1", step, team)
		}
		for _, served := range []struct {
			set  []string
			want float64
		}{{[]string{"T-A", "T-B"}, 2}, {[]string{"T-B", "T-C"}, 2}} {
			if got := readServedSetCompleted(t, ctx, conn, org, served.set...); got != served.want {
				t.Errorf("%s: set %v served = %v, want %v", step, served.set, got, served.want)
			}
		}
	}
	clock := scopeReadDay.Add(30 * time.Hour)
	computeTeamViewDay(t, ctx, conn, org, clock)
	check("after the run")
	var name string
	if err := conn.QueryRow(ctx, `SELECT argMax(ifNull(team_name, ''), computed_at) FROM work_item_metrics_daily
WHERE org_id = ? AND day = ? AND row_view = 'teamset' AND team_id = ?`, org, scopeReadDay, teamSetKeyOf("T-A", "T-B")).Scan(&name); err != nil {
		t.Fatal(err)
	}
	if name != "Name T-A, Name T-B" {
		t.Errorf("team_name of %s = %q, want the names of its teams", teamSetLabel(teamSetKeyOf("T-A", "T-B")), name)
	}
}

// A recompute after T-B stopped owning X retracts the old set key with a row of zeros and writes X under the plain
// team id of its one owner.
func TestWorkItemTeamSetViewRetractsARecomputedDay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
	org := scopeReadOrgA
	seedScopeReadItems(t, ctx, conn, scopeReadItem{org: org, repo: scopeReadRepoA, id: "X", projectID: "S1"})
	seedTeamViewOwners(t, ctx, conn, org, teamViewOwner{scopeReadRepoA, "X", "T-A", 1}, teamViewOwner{scopeReadRepoA, "X", "T-B", 2})
	first := scopeReadDay.Add(30 * time.Hour)
	computeTeamViewDay(t, ctx, conn, org, first)
	if got := readViewCompleted(t, ctx, conn, org, "teamset"); !reflect.DeepEqual(got, map[string]float64{teamSetKeyOf("T-A", "T-B"): 1}) {
		t.Fatalf("team-set rows of the first compute = %v, want %s at 1", got, teamSetLabel(teamSetKeyOf("T-A", "T-B")))
	}
	if err := conn.Exec(ctx, `
INSERT INTO work_item_team_attributions
    (org_id, repo_id, work_item_id, provider, team_id, team_name, source, is_primary, confidence, evidence, computed_at)
VALUES (?, ?, 'X', 'github', 'T-A', 'Name T-A', 'native_team', 1, 'high', 'test', ?)`,
		org, scopeReadRepoA, scopeReadDay.Add(20*time.Hour)); err != nil {
		t.Fatal(err)
	}
	computeTeamViewDay(t, ctx, conn, org, first.Add(time.Hour))
	if got := readViewCompleted(t, ctx, conn, org, "teamset"); !reflect.DeepEqual(got, map[string]float64{"T-A": 1}) {
		t.Fatalf("team-set rows after the recompute = %v, want the plain T-A at 1 and no T-A+T-B", got)
	}
	var retracted uint64
	if err := conn.QueryRow(ctx, `SELECT count() FROM work_item_metrics_daily FINAL
WHERE org_id = ? AND day = ? AND row_view = 'teamset' AND team_id = ? AND items_completed = 0`, org, scopeReadDay, teamSetKeyOf("T-A", "T-B")).Scan(&retracted); err != nil {
		t.Fatal(err)
	}
	if retracted != 1 {
		t.Fatalf("rows of zeros over the %s key = %d, want 1", teamSetLabel(teamSetKeyOf("T-A", "T-B")), retracted)
	}
}

// Two orgs hold the same item ids and team ids: the team-set rows and the served set value of each org are its own.
func TestWorkItemTeamSetViewTwoOrgsNeverMix(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
	seedTeamSetPlant(t, ctx, conn, scopeReadOrgA)
	seedScopeReadItems(t, ctx, conn, scopeReadItem{org: scopeReadOrgB, repo: scopeReadRepoA, id: "X", projectID: "S1"})
	seedTeamViewOwners(t, ctx, conn, scopeReadOrgB, teamViewOwner{scopeReadRepoA, "X", "T-A", 1})
	clock := scopeReadDay.Add(30 * time.Hour)
	computeTeamViewDay(t, ctx, conn, scopeReadOrgA, clock)
	computeTeamViewDay(t, ctx, conn, scopeReadOrgB, clock)
	if got := readViewCompleted(t, ctx, conn, scopeReadOrgB, "teamset"); !reflect.DeepEqual(got, map[string]float64{"T-A": 1}) {
		t.Fatalf("team-set rows of the second org = %v, want T-A at 1 only", got)
	}
	if got := readServedSetCompleted(t, ctx, conn, scopeReadOrgB, "T-A", "T-B"); got != 1 {
		t.Fatalf("set [T-A, T-B] of the second org served = %v, want 1", got)
	}
	if got := readServedSetCompleted(t, ctx, conn, scopeReadOrgA, "T-A", "T-B"); got != 2 {
		t.Fatalf("set [T-A, T-B] of the first org served = %v, want 2", got)
	}
}
