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

// stateViewRow is the newest row of one key of work_item_state_durations_daily.
type stateViewRow struct {
	hours, wip float64
	touched    uint32
	name       string
}

// stateViewWant is the wanted row of one key, by "scope/team/status".
type stateViewWant struct {
	key string
	row stateViewRow
}

// stateRow is a row of hours h and n items of team, read over a whole day.
func stateRow(hours float64, items uint32, team string) stateViewRow {
	return stateViewRow{hours: hours, wip: hours / 24, touched: items, name: "Name " + team}
}

// readStateViewRows is the newest row of each key of the day under view, by
// "scope/team/status". A row of zeros is left out.
func readStateViewRows(t *testing.T, ctx context.Context, conn driver.Conn, org, view string) map[string]stateViewRow {
	t.Helper()
	rows, err := conn.Query(ctx, `
SELECT work_scope_id, team_id, status,
    argMax(duration_hours, computed_at), argMax(avg_wip, computed_at),
    argMax(items_touched, computed_at), argMax(team_name, computed_at)
FROM work_item_state_durations_daily
WHERE org_id = ? AND day = ? AND row_view = ?
GROUP BY work_scope_id, team_id, status`, org, scopeReadDay, view)
	if err != nil {
		t.Fatalf("read the %s rows: %v", view, err)
	}
	defer rows.Close()
	out := map[string]stateViewRow{}
	for rows.Next() {
		var (
			scope, team, status string
			row                 stateViewRow
		)
		if err := rows.Scan(&scope, &team, &status, &row.hours, &row.wip, &row.touched, &row.name); err != nil {
			t.Fatal(err)
		}
		if row.hours != 0 || row.touched != 0 {
			out[scope+"/"+team+"/"+status] = row
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// checkStateViewRows reports each wanted key whose newest row differs, then a key
// that is live and not wanted.
func checkStateViewRows(t *testing.T, step, view string, got map[string]stateViewRow, want []stateViewWant) {
	t.Helper()
	for _, wanted := range want {
		if got[wanted.key] != wanted.row {
			t.Errorf("%s: %s view %s = %+v, want %+v", step, view, wanted.key, got[wanted.key], wanted.row)
		}
	}
	if len(got) != len(want) {
		t.Errorf("%s: live %s keys = %v, want the %d keys %v", step, view, got, len(want), want)
	}
}

// seedStateTeamViewItems stores each item in repository A, work scope proj-1,
// created the day before and done at 10:00 of the day, with one move from todo
// to in_progress at its time of the day.
func seedStateTeamViewItems(t *testing.T, ctx context.Context, conn driver.Conn, org string, moves map[string]time.Duration) {
	t.Helper()
	for id, at := range moves {
		seedScopeReadItems(t, ctx, conn, scopeReadItem{org: org, repo: scopeReadRepoA, id: id, projectID: "proj-1"})
		seedScopeReadTransition(t, ctx, conn, org, scopeReadRepoA, id, scopeReadDay.Add(at))
	}
}

// computeStateTeamViewDay runs the work_item_state family for the partition of
// repo A and the run-level end of a run of the whole organization at clock.
func computeStateTeamViewDay(t *testing.T, ctx context.Context, conn driver.Conn, org string, clock time.Time) {
	t.Helper()
	run := Run{ID: uuid.NewString(), OrganizationID: org, TargetDay: scopeReadDay}
	executor, err := NewWorkItemStateExecutor(conn)
	if err != nil {
		t.Fatal(err)
	}
	executor.nowUTC = func() time.Time { return clock }
	if _, err := executor.ComputeFamily(ctx, run, scopeReadPartition(scopeReadRepoA)); err != nil {
		t.Fatalf("compute the work_item_state family of %s: %v", org, err)
	}
	run.DiscoveredRepoIDs = []RepositoryID{RepositoryID(scopeReadRepoA.String()), RepositoryID(scopeReadRepoB.String())}
	run.FullOrg = true
	endStaleKeyRun(t, ctx, conn, run, clock.Add(time.Minute))
}

// One org, three items of one work scope, each done at 10:00 of the day: it-1 of
// team-a with co-owner team-b (2 h todo, 8 h in_progress on the day), it-2 of
// team-a (4 h, 6 h), it-3 of team-b (6 h, 4 h). Each team row holds the full
// hours and items of every item its team owns: it-1 counts in full for team-a
// and for team-b, not split between them. The org rows hold each item once,
// under its primary team.
func TestWorkItemStateWriterEmitsOneTeamRowPerItemAndOwningTeam(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
	org := scopeReadOrgA
	seedStateTeamViewItems(t, ctx, conn, org, map[string]time.Duration{"it-1": 2 * time.Hour, "it-2": 4 * time.Hour, "it-3": 6 * time.Hour})
	seedTeamViewOwners(t, ctx, conn, org,
		teamViewOwner{scopeReadRepoA, "it-1", "team-a", 1},
		teamViewOwner{scopeReadRepoA, "it-1", "team-b", 2},
		teamViewOwner{scopeReadRepoA, "it-2", "team-a", 1},
		teamViewOwner{scopeReadRepoA, "it-3", "team-b", 1},
	)
	teamWant := []stateViewWant{
		{"proj-1/team-a/todo", stateRow(6, 2, "team-a")},
		{"proj-1/team-a/in_progress", stateRow(14, 2, "team-a")},
		{"proj-1/team-b/todo", stateRow(8, 2, "team-b")},
		{"proj-1/team-b/in_progress", stateRow(12, 2, "team-b")},
	}
	orgWant := []stateViewWant{
		{"proj-1/team-a/todo", stateRow(6, 2, "team-a")},
		{"proj-1/team-a/in_progress", stateRow(14, 2, "team-a")},
		{"proj-1/team-b/todo", stateRow(6, 1, "team-b")},
		{"proj-1/team-b/in_progress", stateRow(4, 1, "team-b")},
	}
	check := func(step string) {
		t.Helper()
		checkStateViewRows(t, step, "team", readStateViewRows(t, ctx, conn, org, "team"), teamWant)
		checkStateViewRows(t, step, "org", readStateViewRows(t, ctx, conn, org, "org"), orgWant)
	}

	clock := scopeReadDay.Add(30 * time.Hour)
	run := Run{ID: uuid.NewString(), OrganizationID: org, TargetDay: scopeReadDay}
	executor, err := NewWorkItemStateExecutor(conn)
	if err != nil {
		t.Fatal(err)
	}
	executor.nowUTC = func() time.Time { return clock }
	if _, err := executor.ComputeFamily(ctx, run, scopeReadPartition(scopeReadRepoA)); err != nil {
		t.Fatalf("compute the work_item_state family: %v", err)
	}
	check("after the partition of repo A")

	run.DiscoveredRepoIDs = []RepositoryID{RepositoryID(scopeReadRepoA.String()), RepositoryID(scopeReadRepoB.String())}
	run.FullOrg = true
	endStaleKeyRun(t, ctx, conn, run, clock.Add(time.Minute))
	check("after the end of the run")
}

// The org and scope rows are the rows of the pin (golden): a co-owned item
// (it-1, 2 h todo and 8 h in_progress on the day) and an item stored in two work
// scopes (it-2, 4 h and 6 h; org winner in proj-1 of team-c, a proj-2 copy of
// team-d with co-owner team-b) change no org or scope row.
func TestWorkItemStateTeamViewOrgAndScopeRowsUnchanged(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
	org := scopeReadOrgA
	seedScopeReadItems(t, ctx, conn,
		scopeReadItem{org: org, repo: scopeReadRepoA, id: "it-1", projectID: "proj-1"},
		scopeReadItem{org: org, repo: scopeReadRepoA, id: "it-2", projectID: "proj-1", lastSynced: scopeReadDay.Add(13 * time.Hour)},
		scopeReadItem{org: org, repo: scopeReadRepoB, id: "it-2", projectID: "proj-2"},
	)
	seedScopeReadTransition(t, ctx, conn, org, scopeReadRepoA, "it-1", scopeReadDay.Add(2*time.Hour))
	seedScopeReadTransition(t, ctx, conn, org, scopeReadRepoA, "it-2", scopeReadDay.Add(4*time.Hour))
	seedTeamViewOwners(t, ctx, conn, org,
		teamViewOwner{scopeReadRepoA, "it-1", "team-a", 1},
		teamViewOwner{scopeReadRepoA, "it-1", "team-b", 2},
		teamViewOwner{scopeReadRepoA, "it-2", "team-c", 1},
		teamViewOwner{scopeReadRepoB, "it-2", "team-d", 1},
		teamViewOwner{scopeReadRepoB, "it-2", "team-b", 2},
	)
	computeStateTeamViewDay(t, ctx, conn, org, scopeReadDay.Add(30*time.Hour))

	proj1 := map[string]stateViewRow{
		"proj-1/team-a/todo":        stateRow(2, 1, "team-a"),
		"proj-1/team-a/in_progress": stateRow(8, 1, "team-a"),
		"proj-1/team-c/todo":        stateRow(4, 1, "team-c"),
		"proj-1/team-c/in_progress": stateRow(6, 1, "team-c"),
	}
	scope := map[string]stateViewRow{
		"proj-2/team-d/todo":        stateRow(4, 1, "team-d"),
		"proj-2/team-d/in_progress": stateRow(6, 1, "team-d"),
	}
	for key, row := range proj1 {
		scope[key] = row
	}
	for view, golden := range map[string]map[string]stateViewRow{"org": proj1, "scope": scope} {
		if got := readStateViewRows(t, ctx, conn, org, view); !reflect.DeepEqual(got, golden) {
			t.Errorf("%s rows = %+v, want the golden rows of the pin %+v", view, got, golden)
		}
	}
}

// A recompute of the day after team-b stopped owning it-1 retracts the two team
// rows of team-b with rows of zeros and keeps the live team rows of team-a.
func TestWorkItemStateTeamViewRetractsARecomputedDay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
	org := scopeReadOrgA
	seedStateTeamViewItems(t, ctx, conn, org, map[string]time.Duration{"it-1": 2 * time.Hour})
	seedTeamViewOwners(t, ctx, conn, org,
		teamViewOwner{scopeReadRepoA, "it-1", "team-a", 1}, teamViewOwner{scopeReadRepoA, "it-1", "team-b", 2})
	first := scopeReadDay.Add(30 * time.Hour)
	computeStateTeamViewDay(t, ctx, conn, org, first)
	both := []stateViewWant{
		{"proj-1/team-a/todo", stateRow(2, 1, "team-a")},
		{"proj-1/team-a/in_progress", stateRow(8, 1, "team-a")},
		{"proj-1/team-b/todo", stateRow(2, 1, "team-b")},
		{"proj-1/team-b/in_progress", stateRow(8, 1, "team-b")},
	}
	checkStateViewRows(t, "the first compute", "team", readStateViewRows(t, ctx, conn, org, "team"), both)
	if t.Failed() {
		t.FailNow()
	}

	// The next attribution run of the item writes its rows without team-b.
	if err := conn.Exec(ctx, `
INSERT INTO work_item_team_attributions
    (org_id, repo_id, work_item_id, provider, team_id, team_name, source, is_primary, confidence, evidence, computed_at)
VALUES (?, ?, 'it-1', 'github', 'team-a', 'Name team-a', 'native_team', 1, 'high', 'test', ?)`,
		org, scopeReadRepoA, scopeReadDay.Add(20*time.Hour)); err != nil {
		t.Fatal(err)
	}
	computeStateTeamViewDay(t, ctx, conn, org, first.Add(time.Hour))
	checkStateViewRows(t, "the recompute", "team", readStateViewRows(t, ctx, conn, org, "team"), both[:2])
	var retracted uint64
	if err := conn.QueryRow(ctx, `SELECT count() FROM (
    SELECT argMax(items_touched, computed_at) AS touched, argMax(duration_hours, computed_at) AS hours
    FROM work_item_state_durations_daily
    WHERE org_id = ? AND day = ? AND row_view = 'team' AND team_id = 'team-b'
    GROUP BY work_scope_id, status)
WHERE touched = 0 AND hours = 0`, org, scopeReadDay).Scan(&retracted); err != nil {
		t.Fatal(err)
	}
	if retracted != 2 {
		t.Fatalf("keys of team-b whose newest row is a row of zeros = %d, want 2 (todo, in_progress)", retracted)
	}
}

// Two orgs hold the same item id with other teams: the team rows of each org
// name its own teams only.
func TestWorkItemStateTeamViewTwoOrgsNeverMix(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
	teams := map[string][2]string{scopeReadOrgA: {"team-a", "team-b"}, scopeReadOrgB: {"team-x", "team-y"}}
	for org, owned := range teams {
		seedStateTeamViewItems(t, ctx, conn, org, map[string]time.Duration{"it-1": 2 * time.Hour})
		seedTeamViewOwners(t, ctx, conn, org,
			teamViewOwner{scopeReadRepoA, "it-1", owned[0], 1}, teamViewOwner{scopeReadRepoA, "it-1", owned[1], 2})
	}
	clock := scopeReadDay.Add(30 * time.Hour)
	for org, owned := range teams {
		computeStateTeamViewDay(t, ctx, conn, org, clock)
		want := map[string]stateViewRow{}
		for _, team := range owned {
			want["proj-1/"+team+"/todo"] = stateRow(2, 1, team)
			want["proj-1/"+team+"/in_progress"] = stateRow(8, 1, team)
		}
		if got := readStateViewRows(t, ctx, conn, org, "team"); !reflect.DeepEqual(got, want) {
			t.Fatalf("team rows of %s = %v, want %v", org, got, want)
		}
	}
}
