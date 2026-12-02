package crossorg

import (
	"context"
	"fmt"
	"testing"
	"time"

	stdclickhouse "github.com/ClickHouse/clickhouse-go/v2"
)

// The two repositories and teams of SeedAmbiguousItemIDs. A test that needs
// ownership gives team A repository A and team B repository B.
const (
	AmbiguousRepoA = "14741000-0000-4000-8000-00000000000a"
	AmbiguousRepoB = "14741000-0000-4000-8000-00000000000b"
	AmbiguousTeamA = "team-a"
	AmbiguousTeamB = "team-b"
	// AmbiguousAssignee is the assignee of every cycle-time row.
	AmbiguousAssignee = "amb@example.com"
)

// AmbiguousKind is what the stored rows of one work item id say about its team.
type AmbiguousKind string

const (
	// AmbiguousTie: repository A gives team A and repository B gives team B,
	// written at the same computed_at.
	AmbiguousTie AmbiguousKind = "tie"
	// AmbiguousNewer: as AmbiguousTie, but repository B's rows are newer.
	AmbiguousNewer AmbiguousKind = "newer"
	// AmbiguousSameTeam: both repositories give team A.
	AmbiguousSameTeam AmbiguousKind = "same_team"
	// AmbiguousOneUnassigned: repository A gives team A; repository B's primary
	// row names no team (source unassigned).
	AmbiguousOneUnassigned AmbiguousKind = "one_unassigned"
)

// AmbiguousItem is one work item id of SeedAmbiguousItemIDs.
type AmbiguousItem struct {
	ID       string
	Provider string
	Kind     AmbiguousKind
}

// AmbiguousItems is every id SeedAmbiguousItemIDs writes: one per provider
// (github, gitlab, jira, linear) and kind.
func AmbiguousItems() []AmbiguousItem {
	var items []AmbiguousItem
	for number, kind := range []AmbiguousKind{AmbiguousTie, AmbiguousNewer, AmbiguousSameTeam, AmbiguousOneUnassigned} {
		n := number + 1
		items = append(items,
			AmbiguousItem{fmt.Sprintf("github:acme/amb#%d", n), "github", kind},
			AmbiguousItem{fmt.Sprintf("gitlab:acme/amb!%d", n), "gitlab", kind},
			AmbiguousItem{fmt.Sprintf("jira:AMB-%d", n), "jira", kind},
			AmbiguousItem{fmt.Sprintf("linear:AMB-%d", n), "linear", kind},
		)
	}
	return items
}

// AmbiguousDay is the day every item of SeedAmbiguousItemIDs completes on.
var AmbiguousDay = time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC)

// SeedAmbiguousItemIDs writes, for org, the same work item ids under two
// repositories (a jira or linear id carries no repository, and one id can be
// synced through two repositories): one completed cycle-time row per id (that
// table has no repository) and the primary attribution row per repository by
// AmbiguousItems' kind (repository A's rows source issue_project, confidence
// high; repository B's repo_ownership, medium; a row with no team unassigned,
// none). A test that reads the work_items copies or the ownership seeds them
// itself.
func SeedAmbiguousItemIDs(ctx context.Context, t *testing.T, admin stdclickhouse.Conn, org string) {
	t.Helper()
	day := AmbiguousDay
	older, newer := day.Add(2*time.Hour), day.Add(3*time.Hour)
	attribution := func(repo string, item AmbiguousItem, team string, computed time.Time) {
		source, confidence := "issue_project", "high"
		if repo == AmbiguousRepoB {
			source, confidence = "repo_ownership", "medium"
		}
		var teamID, teamName any
		if team == "" {
			source, confidence = "unassigned", "none"
		} else {
			teamID, teamName = team, "Team "+team
		}
		Exec(ctx, t, admin, `
INSERT INTO work_item_team_attributions
    (org_id, repo_id, work_item_id, provider, team_id, team_name, source, is_primary, confidence, evidence, computed_at)
VALUES (?, toUUID(?), ?, ?, ?, ?, ?, 1, ?, ?, ?)`,
			org, repo, item.ID, item.Provider, teamID, teamName, source, confidence, source+"=AMB", computed)
	}
	for _, item := range AmbiguousItems() {
		Exec(ctx, t, admin, `
INSERT INTO work_item_cycle_times
    (work_item_id, provider, day, work_scope_id, assignee, type, status, created_at, started_at, completed_at, cycle_time_hours, lead_time_hours, computed_at, org_id)
VALUES (?, ?, ?, 'AMB', ?, 'story', 'done', ?, ?, ?, 5, 6, ?, ?)`,
			item.ID, item.Provider, day, AmbiguousAssignee, day, day, day.Add(time.Hour), older, org)
		switch item.Kind {
		case AmbiguousTie:
			attribution(AmbiguousRepoA, item, AmbiguousTeamA, older)
			attribution(AmbiguousRepoB, item, AmbiguousTeamB, older)
		case AmbiguousNewer:
			attribution(AmbiguousRepoA, item, AmbiguousTeamA, older)
			attribution(AmbiguousRepoB, item, AmbiguousTeamB, newer)
		case AmbiguousSameTeam:
			attribution(AmbiguousRepoA, item, AmbiguousTeamA, older)
			attribution(AmbiguousRepoB, item, AmbiguousTeamA, newer)
		case AmbiguousOneUnassigned:
			attribution(AmbiguousRepoA, item, AmbiguousTeamA, older)
			attribution(AmbiguousRepoB, item, "", older)
		}
	}
}
