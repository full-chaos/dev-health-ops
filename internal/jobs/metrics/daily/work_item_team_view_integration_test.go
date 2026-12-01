//go:build integration

package daily

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
)

// teamViewScopeOfASplitItem is the work_scope_id of the team rows of an item
// stored in two work scopes: the scope of its org winner.
const teamViewScopeOfASplitItem = "proj-1"

// teamViewOwner is one row of work_item_team_attributions: is_primary 1 is the
// primary team of the stored row, 2 a co-owner team.
type teamViewOwner struct {
	repo      uuid.UUID
	id, team  string
	isPrimary uint8
}

func seedTeamViewOwners(t *testing.T, ctx context.Context, conn driver.Conn, org string, owners ...teamViewOwner) {
	t.Helper()
	for _, owner := range owners {
		source := "native_team"
		if owner.isPrimary == 2 {
			source = "issue_project"
		}
		if err := conn.Exec(ctx, `
INSERT INTO work_item_team_attributions
    (org_id, repo_id, work_item_id, provider, team_id, team_name, source, is_primary, confidence, evidence, computed_at)
VALUES (?, ?, ?, 'github', ?, ?, ?, ?, 'high', 'test', ?)`,
			org, owner.repo, owner.id, owner.team, "Name "+owner.team, source, owner.isPrimary, scopeReadDay.Add(12*time.Hour)); err != nil {
			t.Fatalf("seed the team %s of %s: %v", owner.team, owner.id, err)
		}
	}
}

type teamViewRow struct {
	scope, team string
	completed   float64
	name        string
}

// readTeamViewRows is the newest row of each team key of the day.
func readTeamViewRows(t *testing.T, ctx context.Context, conn driver.Conn, org string) map[string]teamViewRow {
	t.Helper()
	rows, err := conn.Query(ctx, `
SELECT work_scope_id, team_id, toFloat64(argMax(items_completed, computed_at)), argMax(ifNull(team_name, ''), computed_at)
FROM work_item_metrics_daily
WHERE org_id = ? AND day = ? AND row_view = 'team'
GROUP BY work_scope_id, team_id`, org, scopeReadDay)
	if err != nil {
		t.Fatalf("read the team rows: %v", err)
	}
	defer rows.Close()
	out := map[string]teamViewRow{}
	for rows.Next() {
		var row teamViewRow
		if err := rows.Scan(&row.scope, &row.team, &row.completed, &row.name); err != nil {
			t.Fatal(err)
		}
		if row.completed != 0 {
			out[row.scope+"/"+row.team] = row
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func orgViewCompleted(t *testing.T, ctx context.Context, conn driver.Conn, org string) float64 {
	t.Helper()
	var sum float64
	if err := conn.QueryRow(ctx, `SELECT toFloat64(sum(items_completed)) FROM work_item_metrics_daily FINAL
WHERE org_id = ? AND day = ? AND row_view = 'org'`, org, scopeReadDay).Scan(&sum); err != nil {
		t.Fatal(err)
	}
	return sum
}

// One org, three items done on the day in one work scope: it-1 of team-a with
// co-owner team-b, it-2 of team-a, it-3 of team-b. it-4 is stored under two
// repositories in two work scopes, team-c on its org winner (repo A) and team-d
// on its other copy, with co-owner team-e. it-5's copy in repo B (team-g) was
// done two days before, so it is not a live copy of the day and team-g gets no
// row. The team view counts each item once for each team that owns a live copy,
// under the scope of its org winner; the org view counts each item once.
func TestWorkItemWritersEmitOneTeamRowPerItemAndOwningTeam(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
	org := scopeReadOrgA
	seedScopeReadItems(t, ctx, conn,
		scopeReadItem{org: org, repo: scopeReadRepoA, id: "it-1", projectID: "proj-1"},
		scopeReadItem{org: org, repo: scopeReadRepoA, id: "it-2", projectID: "proj-1"},
		scopeReadItem{org: org, repo: scopeReadRepoA, id: "it-3", projectID: "proj-1"},
		scopeReadItem{org: org, repo: scopeReadRepoA, id: "it-4", projectID: "proj-1", lastSynced: scopeReadDay.Add(13 * time.Hour)},
		scopeReadItem{org: org, repo: scopeReadRepoB, id: "it-4", projectID: "proj-2"},
		scopeReadItem{org: org, repo: scopeReadRepoA, id: "it-5", projectID: "proj-1", lastSynced: scopeReadDay.Add(13 * time.Hour)},
		scopeReadItem{org: org, repo: scopeReadRepoB, id: "it-5", projectID: "proj-2",
			createdAt: scopeReadDay.Add(-72 * time.Hour), completedAt: scopeReadDay.Add(-48 * time.Hour)},
	)
	seedTeamViewOwners(t, ctx, conn, org,
		teamViewOwner{scopeReadRepoA, "it-1", "team-a", 1},
		teamViewOwner{scopeReadRepoA, "it-1", "team-b", 2},
		teamViewOwner{scopeReadRepoA, "it-2", "team-a", 1},
		teamViewOwner{scopeReadRepoA, "it-3", "team-b", 1},
		teamViewOwner{scopeReadRepoA, "it-4", "team-c", 1},
		teamViewOwner{scopeReadRepoB, "it-4", "team-d", 1},
		teamViewOwner{scopeReadRepoB, "it-4", "team-e", 2},
		teamViewOwner{scopeReadRepoA, "it-5", "team-f", 1},
		teamViewOwner{scopeReadRepoB, "it-5", "team-g", 1},
	)

	// The team_name of a co-owner team (team-b, team-e) comes from its own
	// attribution row: the team-set read of the scope read has team_id only.
	want := []teamViewRow{
		{scope: "proj-1", team: "team-a", completed: 2, name: "Name team-a"},
		{scope: "proj-1", team: "team-b", completed: 2, name: "Name team-b"},
		{scope: teamViewScopeOfASplitItem, team: "team-c", completed: 1, name: "Name team-c"},
		{scope: teamViewScopeOfASplitItem, team: "team-d", completed: 1, name: "Name team-d"},
		{scope: teamViewScopeOfASplitItem, team: "team-e", completed: 1, name: "Name team-e"},
		{scope: "proj-1", team: "team-f", completed: 1, name: "Name team-f"},
	}
	check := func(step string) {
		t.Helper()
		got := readTeamViewRows(t, ctx, conn, org)
		for _, row := range want {
			key := row.scope + "/" + row.team
			if got[key].completed != row.completed {
				t.Errorf("%s: team view %s items_completed = %v, want %v", step, key, got[key].completed, row.completed)
				continue
			}
			if got[key].name != row.name {
				t.Errorf("%s: team view %s team_name = %q, want %q", step, key, got[key].name, row.name)
			}
		}
		if _, stale := got["proj-1/team-g"]; stale {
			t.Errorf("%s: team-g owns only a copy of it-5 that is not live on the day (done two days before) and has a team row %v", step, got["proj-1/team-g"])
		}
		if len(got) != len(want) {
			t.Errorf("%s: live team keys = %v, want the %d keys %v", step, got, len(want), want)
		}
		if completed := orgViewCompleted(t, ctx, conn, org); completed != 5 {
			t.Errorf("%s: org view items_completed = %v, want 5 (each item once)", step, completed)
		}
	}

	clock := scopeReadDay.Add(30 * time.Hour)
	run := Run{ID: uuid.NewString(), OrganizationID: org, TargetDay: scopeReadDay}
	partition := scopeReadPartition(scopeReadRepoA)
	executor, err := NewWorkItemExecutor(conn)
	if err != nil {
		t.Fatal(err)
	}
	executor.nowUTC = func() time.Time { return clock }
	if _, err := executor.ComputeFamily(ctx, run, partition); err != nil {
		t.Fatalf("compute the work_item family: %v", err)
	}
	check("after the partition of repo A")

	run.DiscoveredRepoIDs = []RepositoryID{RepositoryID(scopeReadRepoA.String()), RepositoryID(scopeReadRepoB.String())}
	run.FullOrg = true
	endStaleKeyRun(t, ctx, conn, run, clock.Add(time.Minute))
	check("after the end of the run")
}

// computeTeamViewDay runs the work_item family for the partition of repo A
// and the run-level end of a run of the whole organization at clock.
func computeTeamViewDay(t *testing.T, ctx context.Context, conn driver.Conn, org string, clock time.Time) {
	t.Helper()
	run := Run{ID: uuid.NewString(), OrganizationID: org, TargetDay: scopeReadDay}
	executor, err := NewWorkItemExecutor(conn)
	if err != nil {
		t.Fatal(err)
	}
	executor.nowUTC = func() time.Time { return clock }
	if _, err := executor.ComputeFamily(ctx, run, scopeReadPartition(scopeReadRepoA)); err != nil {
		t.Fatalf("compute the work_item family of %s: %v", org, err)
	}
	run.DiscoveredRepoIDs = []RepositoryID{RepositoryID(scopeReadRepoA.String()), RepositoryID(scopeReadRepoB.String())}
	run.FullOrg = true
	endStaleKeyRun(t, ctx, conn, run, clock.Add(time.Minute))
}

// viewRow is every served column of an org or scope row; a NULL measure is -1.
type viewRow struct {
	view, scope, team, name                              string
	started, completed, startedUnassigned, completedUnas float64
	wip, wipUnassigned                                   float64
	cycleP50, cycleP90, leadP50, leadP90, ageP50, ageP90 float64
	bugRatio, points, newBugs, newItems                  float64
	defectRate, congestion, predictability               float64
}

// readViewRows is the newest org and scope row of each key of the day.
func readViewRows(t *testing.T, ctx context.Context, conn driver.Conn, org string) []viewRow {
	t.Helper()
	rows, err := conn.Query(ctx, `
SELECT row_view, work_scope_id, team_id, ifNull(team_name, ''),
    toFloat64(items_started), toFloat64(items_completed),
    toFloat64(items_started_unassigned), toFloat64(items_completed_unassigned),
    toFloat64(wip_count_end_of_day), toFloat64(wip_unassigned_end_of_day),
    ifNull(cycle_time_p50_hours, -1), ifNull(cycle_time_p90_hours, -1),
    ifNull(lead_time_p50_hours, -1), ifNull(lead_time_p90_hours, -1),
    ifNull(wip_age_p50_hours, -1), ifNull(wip_age_p90_hours, -1),
    toFloat64(bug_completed_ratio), toFloat64(story_points_completed),
    toFloat64(new_bugs_count), toFloat64(new_items_count),
    toFloat64(defect_intro_rate), toFloat64(wip_congestion_ratio), toFloat64(predictability_score)
FROM work_item_metrics_daily FINAL
WHERE org_id = ? AND day = ? AND row_view IN ('org', 'scope')
ORDER BY row_view, work_scope_id, team_id`, org, scopeReadDay)
	if err != nil {
		t.Fatalf("read the org and scope rows: %v", err)
	}
	defer rows.Close()
	var out []viewRow
	for rows.Next() {
		var row viewRow
		if err := rows.Scan(&row.view, &row.scope, &row.team, &row.name,
			&row.started, &row.completed, &row.startedUnassigned, &row.completedUnas,
			&row.wip, &row.wipUnassigned,
			&row.cycleP50, &row.cycleP90, &row.leadP50, &row.leadP90, &row.ageP50, &row.ageP90,
			&row.bugRatio, &row.points, &row.newBugs, &row.newItems,
			&row.defectRate, &row.congestion, &row.predictability); err != nil {
			t.Fatal(err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// The org and scope rows are the rows of the pin (golden): a co-owned item
// (it-1) and an item stored in two work scopes (it-2, org winner in proj-1, a
// co-owner on its proj-2 copy) change no org or scope row. Each item is done on
// the day, created the day before (lead time 34 h), with no start and no
// assignee.
func TestWorkItemTeamViewOrgAndScopeRowsUnchanged(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
	org := scopeReadOrgA
	seedScopeReadItems(t, ctx, conn,
		scopeReadItem{org: org, repo: scopeReadRepoA, id: "it-1", projectID: "proj-1", storyPoints: 3},
		scopeReadItem{org: org, repo: scopeReadRepoA, id: "it-2", projectID: "proj-1", lastSynced: scopeReadDay.Add(13 * time.Hour)},
		scopeReadItem{org: org, repo: scopeReadRepoB, id: "it-2", projectID: "proj-2"},
	)
	seedTeamViewOwners(t, ctx, conn, org,
		teamViewOwner{scopeReadRepoA, "it-1", "team-a", 1},
		teamViewOwner{scopeReadRepoA, "it-1", "team-b", 2},
		teamViewOwner{scopeReadRepoA, "it-2", "team-c", 1},
		teamViewOwner{scopeReadRepoB, "it-2", "team-d", 1},
		teamViewOwner{scopeReadRepoB, "it-2", "team-b", 2},
	)
	computeTeamViewDay(t, ctx, conn, org, scopeReadDay.Add(30*time.Hour))

	done := func(view, scope, team string, points float64) viewRow {
		return viewRow{view: view, scope: scope, team: team, name: "Name " + team,
			completed: 1, completedUnas: 1, cycleP50: -1, cycleP90: -1, leadP50: 34, leadP90: 34,
			ageP50: -1, ageP90: -1, points: points, predictability: 1}
	}
	golden := []viewRow{
		done("org", "proj-1", "team-a", 3),
		done("org", "proj-1", "team-c", 0),
		done("scope", "proj-1", "team-a", 3),
		done("scope", "proj-1", "team-c", 0),
		done("scope", "proj-2", "team-d", 0),
	}
	if got := readViewRows(t, ctx, conn, org); !reflect.DeepEqual(got, golden) {
		t.Fatalf("org and scope rows = %+v, want the golden rows of the pin %+v", got, golden)
	}
}

// A recompute of the day after team-b stopped owning it-1 retracts the team row
// of team-b with a row of zeros and keeps the live team row of team-a.
func TestWorkItemTeamViewRetractsARecomputedDay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
	org := scopeReadOrgA
	seedScopeReadItems(t, ctx, conn, scopeReadItem{org: org, repo: scopeReadRepoA, id: "it-1", projectID: "proj-1"})
	seedTeamViewOwners(t, ctx, conn, org,
		teamViewOwner{scopeReadRepoA, "it-1", "team-a", 1}, teamViewOwner{scopeReadRepoA, "it-1", "team-b", 2})
	first := scopeReadDay.Add(30 * time.Hour)
	computeTeamViewDay(t, ctx, conn, org, first)
	if got := readTeamViewRows(t, ctx, conn, org); got["proj-1/team-b"].completed != 1 || got["proj-1/team-a"].completed != 1 {
		t.Fatalf("team rows of the first compute = %v, want team-a and team-b at 1", got)
	}

	// The next attribution run of the item writes its rows without team-b.
	if err := conn.Exec(ctx, `
INSERT INTO work_item_team_attributions
    (org_id, repo_id, work_item_id, provider, team_id, team_name, source, is_primary, confidence, evidence, computed_at)
VALUES (?, ?, 'it-1', 'github', 'team-a', 'Name team-a', 'native_team', 1, 'high', 'test', ?)`,
		org, scopeReadRepoA, scopeReadDay.Add(20*time.Hour)); err != nil {
		t.Fatal(err)
	}
	computeTeamViewDay(t, ctx, conn, org, first.Add(time.Hour))
	got := readTeamViewRows(t, ctx, conn, org)
	if _, live := got["proj-1/team-b"]; live {
		t.Fatalf("team-b still counts it-1 after the recompute: %v", got)
	}
	if got["proj-1/team-a"].completed != 1 {
		t.Fatalf("team rows after the recompute = %v, want the live row of team-a at 1", got)
	}
	var retracted uint64
	if err := conn.QueryRow(ctx, `SELECT count() FROM work_item_metrics_daily FINAL
WHERE org_id = ? AND day = ? AND row_view = 'team' AND team_id = 'team-b' AND items_completed = 0`, org, scopeReadDay).Scan(&retracted); err != nil {
		t.Fatal(err)
	}
	if retracted != 1 {
		t.Fatalf("rows of zeros over the team-b key = %d, want 1", retracted)
	}
}

// Two orgs hold the same item ids with other teams: the team rows of each org
// name its own teams only.
func TestWorkItemTeamViewTwoOrgsNeverMix(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
	teams := map[string][2]string{scopeReadOrgA: {"team-a", "team-b"}, scopeReadOrgB: {"team-x", "team-y"}}
	for org, owned := range teams {
		seedScopeReadItems(t, ctx, conn, scopeReadItem{org: org, repo: scopeReadRepoA, id: "it-1", projectID: "proj-1"})
		seedTeamViewOwners(t, ctx, conn, org,
			teamViewOwner{scopeReadRepoA, "it-1", owned[0], 1}, teamViewOwner{scopeReadRepoA, "it-1", owned[1], 2})
	}
	clock := scopeReadDay.Add(30 * time.Hour)
	for org, owned := range teams {
		computeTeamViewDay(t, ctx, conn, org, clock)
		want := map[string]teamViewRow{
			"proj-1/" + owned[0]: {scope: "proj-1", team: owned[0], completed: 1, name: "Name " + owned[0]},
			"proj-1/" + owned[1]: {scope: "proj-1", team: owned[1], completed: 1, name: "Name " + owned[1]},
		}
		if got := readTeamViewRows(t, ctx, conn, org); !reflect.DeepEqual(got, want) {
			t.Fatalf("team rows of %s = %v, want %v", org, got, want)
		}
	}
}
