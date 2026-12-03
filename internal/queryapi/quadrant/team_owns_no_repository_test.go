package quadrant

import (
	"context"
	"errors"
	"strings"
	"testing"

	dhclickhouse "github.com/full-chaos/dev-health-go/clickhouse"
)

// ownershipCountClient answers every statement with one owned-repository count and records the statements sent.
type ownershipCountClient struct {
	owned      uint64
	err        error
	statements []string
}

func (c *ownershipCountClient) Query(_ context.Context, statement string, _ []dhclickhouse.Binding) (dhclickhouse.RowScanner, error) {
	c.statements = append(c.statements, statement)
	if c.err != nil {
		return nil, c.err
	}
	return &ownershipCountRows{value: c.owned}, nil
}

type ownershipCountRows struct {
	value uint64
	read  bool
}

func (r *ownershipCountRows) Next() bool { r.read = !r.read; return r.read }
func (r *ownershipCountRows) Scan(dest ...any) error {
	*(dest[0].(*uint64)) = r.value
	return nil
}
func (r *ownershipCountRows) Err() error   { return nil }
func (r *ownershipCountRows) Close() error { return nil }

// At the repository grain the points are the repositories the selected teams own: teams that own none are served
// team_owns_no_repository (CHAOS-13870), the TestOps word, from one ownership statement.
func TestQuadrantRepositoryGrainOfATeamThatOwnsNoRepositoryServesTheReason(t *testing.T) {
	client := &ownershipCountClient{owned: 0}
	selected, err := resolveSelection(context.Background(), client, "org-1", "repo", Params{TeamIDs: []string{"t0", ""}})
	if err != nil {
		t.Fatal(err)
	}
	if selected.emptyReason == nil || *selected.emptyReason != "team_owns_no_repository" {
		t.Fatalf("reason = %v, want team_owns_no_repository", selected.emptyReason)
	}
	if selected.repoFilterApplied != nil {
		t.Errorf("repo_filter_applied = %v, want null (no repository named)", *selected.repoFilterApplied)
	}
	if len(client.statements) != 1 || !strings.Contains(client.statements[0], "owned_repositories") {
		t.Fatalf("statements = %q, want the one ownership statement", client.statements)
	}
}

// Control: a team that owns a repository keeps today's answer, null.
func TestQuadrantRepositoryGrainOfATeamThatOwnsARepositoryServesNoReason(t *testing.T) {
	selected, err := resolveSelection(context.Background(), &ownershipCountClient{owned: 1}, "org-1", "repo", Params{TeamIDs: []string{"t1"}})
	if err != nil || selected.emptyReason != nil {
		t.Fatalf("reason %v err %v, want null and no error", selected.emptyReason, err)
	}
}

// The team grain plots the teams' own stored rows and the person grain a person's: ownership does not empty them, so
// they serve no reason and send no ownership statement. No team selected: nothing is read.
func TestQuadrantOtherGrainsServeNoOwnershipReason(t *testing.T) {
	for name, tc := range map[string]struct {
		scope string
		teams []string
	}{
		"team grain":                      {"team", []string{"t0"}},
		"person grain":                    {"person", []string{"t0"}},
		"repository grain, no team":       {"repo", nil},
		"repository grain, empty team id": {"repo", []string{""}},
	} {
		client := &ownershipCountClient{owned: 0}
		selected, err := resolveSelection(context.Background(), client, "org-1", tc.scope, Params{TeamIDs: tc.teams})
		if err != nil || selected.emptyReason != nil || len(client.statements) != 0 {
			t.Errorf("%s: reason %v err %v statements %d, want null, no error, 0", name, selected.emptyReason, err, len(client.statements))
		}
	}
}

// A failed ownership read is an error, never a reason.
func TestQuadrantOwnershipReadFailureIsAnError(t *testing.T) {
	boom := errors.New("boom")
	if _, err := resolveSelection(context.Background(), &ownershipCountClient{err: boom}, "org-1", "repo", Params{TeamIDs: []string{"t0"}}); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the read error", err)
	}
}
