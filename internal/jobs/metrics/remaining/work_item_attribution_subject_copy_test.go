package remaining

import (
	"context"
	"fmt"
	"testing"
	"time"

	chdriver "github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/teamattribution"
)

// orderedSubjectConn answers the first statement with its rows in the given
// order and every later statement with no row.
type orderedSubjectConn struct {
	driverConnStub
	rows [][]any
}

func (conn *orderedSubjectConn) Query(context.Context, string, ...any) (chdriver.Rows, error) {
	rows := conn.rows
	conn.rows = nil
	return &valueRows{rows: rows}, nil
}

// A GitHub issue stored twice: by the repository sync under its repository
// (project_id the repository name) and by a run with a Projects v2 target under
// the zero repository (project_id the board). Only the board has an owner. The
// issue's stored primary is unassigned and it has a native link to a pull
// request of a repository with no owner, so it is a link-change candidate.
// ClickHouse returns the two work_items rows in no fixed order. The subject the
// run loads, and so the link-change decision, must be the same in either order:
// the repository copy.
func TestTheSubjectOfAnIssueStoredTwiceDoesNotDependOnRowOrder(t *testing.T) {
	const (
		id    = "gh:acme/api#9"
		org   = "org-1"
		board = "ghprojv2:acme/1"
	)
	repo := "14797000-0000-4000-8000-00000000000a"
	copyRow := func(repoID, project string) []any {
		return []any{id, "github", "issue", repoID, nil, project, project, nil, []string{}, nil, org}
	}
	repositoryCopy, boardCopy := copyRow(repo, "acme/api"), copyRow(uuid.Nil.String(), board)

	at := time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC)
	link := teamattribution.GithubWorkItemDerivationLinkedPullRequest{
		RepoID: "14797000-0000-4000-8000-00000000000b", PRNumber: 7, Tier: "native",
	}
	derived := teamattribution.NewGitHubWorkItemDerivationContext(teamattribution.GithubWorkItemDerivationFacts{
		Projects: []teamattribution.GithubWorkItemDerivationProjectFact{{
			Provider: "github", TeamID: "team-b", TeamName: "team-b", ProjectID: board,
			IsPrimary: 1, Specificity: 110, Priority: 10,
		}},
	})
	derived.LinkedPullRequests = map[string][]teamattribution.GithubWorkItemDerivationLinkedPullRequest{id: {link}}
	stored := linkChangeStored{PrimarySource: "unassigned", ComputedAt: at}
	links := []linkChangeLink{{GithubWorkItemDerivationLinkedPullRequest: link, LastSynced: at.Add(-time.Hour)}}

	got := map[string]string{}
	for name, order := range map[string][][]any{
		"repository row last": {boardCopy, repositoryCopy},
		"board row last":      {repositoryCopy, boardCopy},
	} {
		subjects, err := LoadWorkItemDonorSubjects(context.Background(), &orderedSubjectConn{rows: order}, org, []string{id}, nil)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		subject, ok := subjects[id]
		if !ok {
			t.Fatalf("%s: no subject for %s", name, id)
		}
		owed := linkChangeReason(subject, stored, links) != "" ||
			(linkChangeOwnedLinkCandidate(subject, stored, links) && linkChangePrimaryDiffers(derived, subject, stored))
		got[name] = fmt.Sprintf("project=%s owed=%v", teamattribution.GithubWorkItemDerivationStringValue(subject.ProjectID), owed)
	}
	if got["repository row last"] != got["board row last"] {
		t.Fatalf("the subject and the link-change decision depend on the row order: %v", got)
	}
	// The copy under a repository wins over the copy under the zero repository.
	if want := "project=acme/api owed=false"; got["board row last"] != want {
		t.Errorf("subject in either order = %q, want %q", got["board row last"], want)
	}
}
