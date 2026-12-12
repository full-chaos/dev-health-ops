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

// The donor of the derivation's dependency walk must be an issue, the same rule as the linked_issue donor of
// the attribution cascade: a pull or merge request donor, or a donor with an empty type, gives no team.
func TestDerivedRepoOwnershipDonorMustBeAnIssue(t *testing.T) {
	ctx, conn := newWorkItemEffectsConn(t)
	now := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)

	type item struct {
		id, provider, itemType string
		repo                   string
		project                string
	}
	type link struct {
		provider, project, team string
	}
	type edge struct{ source, target string }
	type issuePR struct {
		repo     string
		workItem string
		number   uint32
	}
	for _, tc := range []struct {
		name     string
		links    []link
		items    []item
		edges    []edge
		issuePRs []issuePR
		repo     string
		wantTeam string
	}{
		{
			name:  "github pr donor of a pr gives no team",
			links: []link{{"github", "proj-donor", "team-donor"}},
			items: []item{
				{"ghpr:acme/a#1", "github", "pr", "a", ""},
				{"ghpr:acme/b#2", "github", "pr", "b", "proj-donor"},
			},
			edges: []edge{{"ghpr:acme/a#1", "ghpr:acme/b#2"}},
			repo:  "a", wantTeam: "",
		},
		{
			name:  "gitlab merge request donor of a merge request gives no team",
			links: []link{{"gitlab", "proj-donor", "team-donor"}},
			items: []item{
				{"gl:acme/a!1", "gitlab", "merge_request", "a", "proj-unowned"},
				{"gl:acme/b!2", "gitlab", "merge_request", "b", "proj-donor"},
			},
			edges: []edge{{"gl:acme/a!1", "gl:acme/b!2"}},
			repo:  "a", wantTeam: "",
		},
		{
			name:  "gitlab merge request donor of a linked issue gives its pull request no team",
			links: []link{{"gitlab", "proj-donor", "team-donor"}},
			items: []item{
				{"gl:acme/c#7", "gitlab", "issue", "c", "proj-unowned"},
				{"gl:acme/b!2", "gitlab", "merge_request", "b", "proj-donor"},
			},
			edges:    []edge{{"gl:acme/c#7", "gl:acme/b!2"}},
			issuePRs: []issuePR{{"c", "gl:acme/c#7", 5}},
			repo:     "c", wantTeam: "",
		},
		{
			name:  "github pr donor of a linked issue gives its pull request no team",
			links: []link{{"github", "proj-donor", "team-donor"}},
			items: []item{
				{"gh:acme/c#7", "github", "issue", "c", ""},
				{"ghpr:acme/b#2", "github", "pr", "b", "proj-donor"},
			},
			edges:    []edge{{"gh:acme/c#7", "ghpr:acme/b#2"}},
			issuePRs: []issuePR{{"c", "gh:acme/c#7", 5}},
			repo:     "c", wantTeam: "",
		},
		{
			name:  "linear donor with an empty type gives no team",
			links: []link{{"linear", "proj-donor", "team-donor"}},
			items: []item{
				{"ghpr:acme/a#1", "github", "pr", "a", ""},
				{"linear:PLAT-1", "linear", "", "", "proj-donor"},
			},
			edges: []edge{{"ghpr:acme/a#1", "linear:PLAT-1"}},
			repo:  "a", wantTeam: "",
		},
		{
			name: "a pr donor with the smaller id does not shadow an issue donor",
			links: []link{
				{"github", "proj-pr", "team-pr"},
				{"linear", "proj-issue", "team-issue"},
			},
			items: []item{
				{"ghpr:acme/a#1", "github", "pr", "a", ""},
				{"ghpr:acme/b#2", "github", "pr", "b", "proj-pr"},
				{"linear:PLAT-1", "linear", "issue", "", "proj-issue"},
			},
			edges: []edge{{"ghpr:acme/a#1", "ghpr:acme/b#2"}, {"ghpr:acme/a#1", "linear:PLAT-1"}},
			repo:  "a", wantTeam: "team-issue",
		},
		{
			name:  "control: linear issue donor of a pr gives its team",
			links: []link{{"linear", "proj-donor", "team-donor"}},
			items: []item{
				{"ghpr:acme/a#1", "github", "pr", "a", ""},
				{"linear:PLAT-1", "linear", "issue", "", "proj-donor"},
			},
			edges: []edge{{"ghpr:acme/a#1", "linear:PLAT-1"}},
			repo:  "a", wantTeam: "team-donor",
		},
		{
			name:  "control: jira task donor of a pr gives its team",
			links: []link{{"jira", "proj-donor", "team-donor"}},
			items: []item{
				{"ghpr:acme/a#1", "github", "pr", "a", ""},
				{"jira:OPS-1", "jira", "task", "", "proj-donor"},
			},
			edges: []edge{{"ghpr:acme/a#1", "jira:OPS-1"}},
			repo:  "a", wantTeam: "team-donor",
		},
		{
			name:  "control: gitlab issue donor of a merge request gives its team",
			links: []link{{"gitlab", "proj-donor", "team-donor"}},
			items: []item{
				{"gl:acme/a!1", "gitlab", "merge_request", "a", "proj-unowned"},
				{"gl:acme/b#2", "gitlab", "issue", "b", "proj-donor"},
			},
			edges: []edge{{"gl:acme/a!1", "gl:acme/b#2"}},
			repo:  "a", wantTeam: "team-donor",
		},
		{
			name:  "control: github issue donor of a pr gives its team",
			links: []link{{"github", "proj-donor", "team-donor"}},
			items: []item{
				{"ghpr:acme/a#1", "github", "pr", "a", ""},
				{"gh:acme/b#2", "github", "issue", "b", "proj-donor"},
			},
			edges: []edge{{"ghpr:acme/a#1", "gh:acme/b#2"}},
			repo:  "a", wantTeam: "team-donor",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			orgID := "donor-kind-" + uuid.NewString()
			repos := map[string]uuid.UUID{"a": uuid.New(), "b": uuid.New(), "c": uuid.New()}
			names := map[uuid.UUID]string{}
			for key, id := range repos {
				names[id] = "acme/" + key
			}
			seedTeamRepoOwnershipRepos(t, ctx, conn, orgID, names)
			for _, l := range tc.links {
				seedTeamProjectOwnership(t, ctx, conn, orgID, l.provider, l.project, l.team, true, now)
			}
			for _, it := range tc.items {
				repoID := uuid.Nil
				if it.repo != "" {
					repoID = repos[it.repo]
				}
				seedWorkItemOfType(t, ctx, conn, orgID, it.id, it.provider, it.itemType, repoID, it.project, now)
			}
			for _, e := range tc.edges {
				seedWorkItemDependency(t, ctx, conn, orgID, e.source, e.target, "relates_to", now)
			}
			for _, l := range tc.issuePRs {
				seedWorkGraphIssuePR(t, ctx, conn, orgID, repos[l.repo], l.workItem, l.number, now)
			}

			service := TeamRepoOwnershipDerivationService{Conn: conn}
			written, retracted, ready, _, err := service.Derive(ctx, orgID)
			if err != nil {
				t.Fatalf("Derive: %v", err)
			}
			if !ready {
				t.Fatalf("Derive: inputs not ready (written=%d retracted=%d)", written, retracted)
			}
			got := readTeamRepoOwnership(t, ctx, conn, orgID)
			row, ok := got["acme/"+tc.repo]
			gotTeam := ""
			if ok {
				gotTeam = row.teamID
			}
			t.Logf("ROW case=%q repo=acme/%s want_team=%q got_team=%q all=%d", tc.name, tc.repo, tc.wantTeam, gotTeam, len(got))
			if gotTeam != tc.wantTeam {
				t.Errorf("acme/%s: team %q, want %q", tc.repo, gotTeam, tc.wantTeam)
			}
		})
	}
}

// A GitHub issue the repository sync wrote under its repository, and a later
// run with a board target wrote again from the board row (repo_id left empty,
// stored as the zero repository): two work_items copies of one id. The daily
// family writes each copy's row from that copy's facts, here two teams (each
// copy's project_id is owned by another team). The issue then gives no donor
// team, whichever copy is newer. A Jira, Linear or GitLab issue stored once
// keeps its donor team.
func TestABoardAndARepositoryCopyOfOneIssueGiveNoDonorTeam(t *testing.T) {
	ctx, conn := newWorkItemEffectsConn(t)
	orgID := workItemTestOrgID(t)
	const issueID = "gh:acme/api#9"
	synced := time.Date(2026, 10, 10, 0, 0, 0, 0, time.UTC)

	statusEventWrite(t, conn, statusEventRepositoryAt(t, synced, statusEventOpenIssue))
	board, err := mergeGitHubProjectV2RowsWithStored(ctx, GitHubProjectV2StoredTransitionsClickHouseReader{Conn: conn}, orgID,
		statusEventEmptyRows(), statusEventBoard(t, statusEventItem("OPEN", "", "", ""), synced.Add(time.Hour)))
	if err != nil {
		t.Fatal(err)
	}
	statusEventWrite(t, conn, board)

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
	if len(copies) != 2 || copies[statusEventRepoID] == "" || copies[uuid.Nil.String()] == "" || copies[statusEventRepoID] == copies[uuid.Nil.String()] {
		t.Fatalf("work_items copies of %s by repository = %v, want the repository copy and the board copy (zero repository) with two project ids", issueID, copies)
	}

	from := synced.AddDate(0, 0, -30)
	teamOf := map[string]string{statusEventRepoID: "team-a", uuid.Nil.String(): "team-b"}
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
	}{{statusEventRepoID, synced.Add(2 * time.Hour)}, {uuid.Nil.String(), synced.Add(3 * time.Hour)}} {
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
