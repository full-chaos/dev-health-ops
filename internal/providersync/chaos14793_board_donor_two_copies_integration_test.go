//go:build integration

package providersync

import (
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/remaining"
	"github.com/full-chaos/dev-health-ops/internal/teamattribution"
)

// A GitHub issue the repository sync wrote under its repository, and a later
// run with a board target wrote again from the board row (repo_id left empty,
// stored as the zero repository): two work_items copies of one id. The daily
// family writes each copy's row from that copy's facts, here two teams (each
// copy's project_id is owned by another team). The issue then gives no donor
// team, whichever copy is newer. A Jira, Linear or GitLab issue stored once
// keeps its donor team.
func TestChaos14793ABoardAndARepositoryCopyOfOneIssueGiveNoDonorTeam(t *testing.T) {
	ctx, conn := newWorkItemEffectsConn(t)
	orgID := workItemTestOrgID(t)
	const issueID = "gh:acme/api#9"
	synced := time.Date(2026, 10, 10, 0, 0, 0, 0, time.UTC)

	chaos14184Write(t, conn, chaos14184RepositoryAt(t, synced, chaos14184OpenIssue))
	board, err := mergeGitHubProjectV2RowsWithStored(ctx, GitHubProjectV2StoredTransitionsClickHouseReader{Conn: conn}, orgID,
		chaos14184EmptyRows(), chaos14184Board(t, chaos14184Item("OPEN", "", "", ""), synced.Add(time.Hour)))
	if err != nil {
		t.Fatal(err)
	}
	chaos14184Write(t, conn, board)

	copies := map[string]string{}
	rows, err := conn.Query(ctx, `SELECT toString(repo_id), project_id FROM work_items FINAL WHERE org_id = ? AND work_item_id = ?`, orgID, issueID)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var repo, project string
		if err := rows.Scan(&repo, &project); err != nil {
			t.Fatal(err)
		}
		copies[repo] = project
	}
	_ = rows.Close()
	if len(copies) != 2 || copies[chaos14184RepoID] == "" || copies[uuid.Nil.String()] == "" || copies[chaos14184RepoID] == copies[uuid.Nil.String()] {
		t.Fatalf("work_items copies of %s by repository = %v, want the repository copy and the board copy (zero repository) with two project ids", issueID, copies)
	}

	from := synced.AddDate(0, 0, -30)
	teamOf := map[string]string{chaos14184RepoID: "team-a", uuid.Nil.String(): "team-b"}
	for repo, team := range teamOf {
		if err := conn.Exec(ctx, `INSERT INTO teams (id, team_uuid, name, manual_members, project_keys, repo_patterns, is_active, updated_at, last_synced, org_id, provider, native_team_key) VALUES (?, ?, ?, [], [], [], 1, ?, ?, ?, 'github', '')`,
			team, uuid.New(), "Team "+team, from, from, orgID); err != nil {
			t.Fatalf("insert team %s: %v", team, err)
		}
		if err := conn.Exec(ctx, `INSERT INTO team_project_ownership (org_id, provider, team_id, project_id, project_key, source, is_primary, specificity, priority, valid_from, valid_to, updated_at)
VALUES (?, 'github', ?, ?, NULL, 'native', 1, 100, 0, ?, NULL, ?)`, orgID, team, copies[repo], from, from); err != nil {
			t.Fatalf("insert ownership of %s: %v", copies[repo], err)
		}
	}

	writer, err := remaining.NewWorkItemAttributionClickHouseWriter(conn)
	if err != nil {
		t.Fatal(err)
	}
	for _, copyRow := range []struct {
		repo string
		at   time.Time
	}{{chaos14184RepoID, synced.Add(2 * time.Hour)}, {uuid.Nil.String(), synced.Add(3 * time.Hour)}} {
		subjects, err := remaining.QueryWorkItemDerivationSubjects(ctx, conn, `SELECT `+remaining.WorkItemDerivationSubjectColumns+`
FROM work_items FINAL
WHERE org_id = ? AND repo_id = toUUID(?) AND work_item_id = ?`, orgID, copyRow.repo, issueID)
		if err != nil || len(subjects) != 1 {
			t.Fatalf("subject of copy %s: %v %v", copyRow.repo, subjects, err)
		}
		facts, err := remaining.LoadWorkItemDerivationFacts(ctx, conn, orgID, copyRow.at)
		if err != nil {
			t.Fatal(err)
		}
		attributions := remaining.BuildWorkItemAttributionRows(orgID, copyRow.at, map[string]struct{}{issueID: {}}, subjects, teamattribution.NewGitHubWorkItemDerivationContext(facts))
		if _, err := writer.WriteAttributions(ctx, remaining.WorkItemAttributionProducer{Writer: remaining.WorkItemAttributionWriterDaily, RunID: uuid.NewString()}, attributions); err != nil {
			t.Fatalf("write copy %s: %v", copyRow.repo, err)
		}
	}
	copyTeams := map[string]string{}
	rows, err = conn.Query(ctx, `SELECT toString(repo_id), argMax(ifNull(team_id, ''), computed_at)
FROM work_item_team_attributions FINAL
WHERE org_id = ? AND work_item_id = ? AND is_primary = 1
GROUP BY repo_id`, orgID, issueID)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var repo, team string
		if err := rows.Scan(&repo, &team); err != nil {
			t.Fatal(err)
		}
		copyTeams[repo] = team
	}
	_ = rows.Close()
	if !reflect.DeepEqual(copyTeams, teamOf) {
		t.Fatalf("primary team of each copy = %v, want %v", copyTeams, teamOf)
	}

	controls := map[string]struct {
		provider string
		repo     uuid.UUID
	}{
		"jira:CORE-1":       {"jira", uuid.Nil},
		"linear:CORE-1":     {"linear", uuid.Nil},
		"gitlab:acme/api#1": {"gitlab", uuid.New()},
	}
	want := map[string]string{}
	for id, control := range controls {
		if err := conn.Exec(ctx, `INSERT INTO work_item_team_attributions
    (org_id, repo_id, work_item_id, provider, team_id, team_name, source, is_primary, confidence, evidence, computed_at)
VALUES (?, ?, ?, ?, 'team-a', 'Team team-a', 'issue_project', 1, 'high', 'issue_project_key=CORE', ?)`,
			orgID, control.repo, id, control.provider, synced.Add(2*time.Hour)); err != nil {
			t.Fatalf("insert control %s: %v", id, err)
		}
		want[id] = "team-a"
	}

	donors, err := teamattribution.ClickHouseFactSource{Conn: conn}.LoadDonorRows(ctx, orgID, []string{issueID, "jira:CORE-1", "linear:CORE-1", "gitlab:acme/api#1"})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for id, row := range donors {
		got[id] = row.TeamID
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("donor teams = %v, want %v (no donor team for the issue whose two copies name two teams)", got, want)
	}
}
