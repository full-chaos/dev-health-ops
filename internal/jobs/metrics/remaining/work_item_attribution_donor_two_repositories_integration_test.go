//go:build integration

package remaining

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/teamattribution"
)

// A GitHub donor issue stored under two repositories (an issue on a Projects
// v2 board is written under the zero repository by the board and under its
// repository by the repository sync; providersync
// TestChaos14793ABoardAndARepositoryCopyOfOneIssueGiveNoDonorTeam writes the
// two copies through the real paths). The daily family writes each copy's own
// row from that copy's facts. When the copies' newest primary rows name two
// teams, the donor gives no team: the pull request that copies it falls
// through, whichever copy is newer, and the next run is a no-op. When both name
// the same team, the pull request copies that team. A Jira, Linear or GitLab
// donor stored once (the controls) gives its team.
func TestADonorIDUnderTwoRepositoriesOfTwoTeamsGivesNoTeam(t *testing.T) {
	ctx := context.Background()
	conn := workItemAttributionMigratedClickHouse(t, ctx)
	writer, err := NewWorkItemAttributionClickHouseWriter(conn)
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	now := time.Now().UTC()
	setup := now.Add(-72 * time.Hour)
	repo := uuid.MustParse("14793000-0000-4000-8000-00000000000a")

	for _, provider := range coOwnerProviders {
		shapes := []string{"single"}
		if provider == "github" {
			shapes = []string{"two_teams", "same_team"}
		}
		for _, shape := range shapes {
			t.Run(provider+"/"+shape, func(t *testing.T) {
				orgID := "org-donor-two-repos-" + provider + "-" + uuid.NewString()
				donorID := map[string]string{"github": "gh:acme/api#1", "gitlab": "gitlab:acme/api#1", "jira": "jira:CORE-1", "linear": "linear:CORE-1"}[provider]
				prProvider, prType := "github", "pr"
				if provider == "gitlab" {
					prProvider, prType = "gitlab", "merge_request"
				}
				prID := prProvider + "-pr:acme/web#7"
				target := donorID
				if provider == "jira" || provider == "linear" {
					target = "extkey:CORE-1"
				}
				for _, team := range []string{"team-a", "team-b"} {
					if err := conn.Exec(ctx, `INSERT INTO teams (id, team_uuid, name, manual_members, project_keys, repo_patterns, is_active, updated_at, last_synced, org_id, provider, native_team_key) VALUES (?, ?, ?, [], [], [], 1, ?, ?, ?, ?, '')`,
						team, uuid.New(), "Team "+team, setup, setup, orgID, provider); err != nil {
						t.Fatalf("insert team %s: %v", team, err)
					}
				}
				seedWorkItemAttributionProjectOwnership(t, ctx, conn, orgID, provider, "proj-a", nil, "team-a", setup)
				seedWorkItemAttributionProjectOwnership(t, ctx, conn, orgID, provider, "proj-b", nil, "team-b", setup)
				seedItem := func(id, itemProvider, itemType, project string, itemRepo uuid.UUID) {
					t.Helper()
					if err := conn.Exec(ctx, `INSERT INTO work_items (repo_id, work_item_id, provider, type, project_id, status, created_at, org_id, last_synced)
					VALUES (?, ?, ?, ?, ?, 'in_progress', ?, ?, ?)`, itemRepo, id, itemProvider, itemType, project, setup, orgID, setup); err != nil {
						t.Fatalf("seed %s: %v", id, err)
					}
				}
				donorRepo := repo
				if provider == "jira" || provider == "linear" {
					donorRepo = uuid.Nil
				}
				seedItem(donorID, provider, "issue", "proj-a", donorRepo)
				if shape != "single" {
					otherProject := "proj-b"
					if shape == "same_team" {
						otherProject = "proj-a"
					}
					seedItem(donorID, provider, "issue", otherProject, uuid.Nil)
				}
				seedItem(prID, prProvider, prType, "", uuid.New())
				seedWorkItemAttributionDependency(t, ctx, conn, orgID, prID, target, "relates_to", setup)

				yesterday := &WorkItemAttributionExecutor{conn: conn, writer: writer, nowUTC: func() time.Time { return now.Add(-24 * time.Hour) }}
				if _, err := yesterday.ComputeOrg(ctx, orgID); err != nil {
					t.Fatalf("first backstop: %v", err)
				}

				// The daily family of each repository writes that copy's own row.
				writeCopy := func(copyRepo uuid.UUID, at time.Time) {
					t.Helper()
					subjects, err := QueryWorkItemDerivationSubjects(ctx, conn, `SELECT `+WorkItemDerivationSubjectColumns+`
FROM work_items FINAL
WHERE org_id = ? AND repo_id = ? AND work_item_id = ?`, orgID, copyRepo, donorID)
					if err != nil || len(subjects) != 1 {
						t.Fatalf("load donor copy %s: %v %v", copyRepo, subjects, err)
					}
					facts, err := LoadWorkItemDerivationFacts(ctx, conn, orgID, at)
					if err != nil {
						t.Fatalf("load facts: %v", err)
					}
					rows := BuildWorkItemAttributionRows(orgID, at, map[string]struct{}{donorID: {}}, subjects, teamattribution.NewGitHubWorkItemDerivationContext(facts))
					if _, err := writer.WriteAttributions(ctx, WorkItemAttributionProducer{Writer: WorkItemAttributionWriterDaily, RunID: uuid.NewString()}, rows); err != nil {
						t.Fatalf("write donor copy %s: %v", copyRepo, err)
					}
				}
				writeCopy(donorRepo, now.Add(-12*time.Hour))
				if shape != "single" {
					writeCopy(uuid.Nil, now.Add(-6*time.Hour))
				}

				backstop, err := NewWorkItemAttributionExecutor(ctx, conn, writer)
				if err != nil {
					t.Fatalf("new executor: %v", err)
				}
				if _, err := backstop.ComputeOrg(ctx, orgID); err != nil {
					t.Fatalf("backstop: %v", err)
				}
				var got []string
				for _, row := range latestAttributions(t, ctx, conn, orgID, prID) {
					if row.isPrimary == 1 {
						got = append(got, fmt.Sprintf("%s/%s/%s", row.teamID, row.source, linkedIssueEvidenceDonor(row.evidence)))
					}
				}
				want := fmt.Sprintf("[team-a/linked_issue/%s]", donorID)
				if shape == "two_teams" {
					want = "[/unassigned/]"
				}
				if fmt.Sprint(got) != want {
					t.Fatalf("pull request primary %v, want %s", got, want)
				}
				if outcome, err := backstop.ComputeOrg(ctx, orgID); err != nil || !outcome.SkippedNoop || outcome.DonorChangedDependents != 0 {
					t.Fatalf("rerun: outcome %+v err %v, want a no-op", outcome, err)
				}
			})
		}
	}
}
