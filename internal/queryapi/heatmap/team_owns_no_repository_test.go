package heatmap

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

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

var ownershipAsOf = time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)

// A repository-keyed heatmap reads the repositories the selected teams own: teams that own none are served
// team_owns_no_repository (CHAOS-13870), the TestOps word, from one ownership statement. The teams are a team
// scope_id and team_ids alike.
func TestHeatmapTeamThatOwnsNoRepositoryServesTheReason(t *testing.T) {
	for name, tc := range map[string]struct {
		scopeType string
		params    Params
	}{
		"team scope":              {"team", Params{ScopeID: "t0"}},
		"team_ids":                {"org", Params{TeamIDs: []string{"t0", ""}}},
		"team scope and team_ids": {"team", Params{ScopeID: "t0", TeamIDs: []string{"t1"}}},
	} {
		client := &ownershipCountClient{owned: 0}
		_, _, selected, err := selectedScopeFilter(context.Background(), client, "org-1", tc.scopeType, tc.params, ownershipAsOf)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		applied, reason := selected.served(true)
		if reason == nil || *reason != "team_owns_no_repository" {
			t.Errorf("%s: reason = %v, want team_owns_no_repository", name, reason)
		}
		if applied != nil {
			t.Errorf("%s: repo_filter_applied = %v, want null (no repository named)", name, *applied)
		}
		if len(client.statements) != 1 || !strings.Contains(client.statements[0], "owned_repositories") {
			t.Errorf("%s: statements = %q, want the one ownership statement", name, client.statements)
		}
	}
}

// Control: a team that owns a repository keeps today's answer, null. No team (or the empty team id) reads nothing.
func TestHeatmapTeamThatOwnsARepositoryServesNoReason(t *testing.T) {
	_, _, selected, err := selectedScopeFilter(context.Background(), &ownershipCountClient{owned: 1}, "org-1", "team", Params{ScopeID: "t1"}, ownershipAsOf)
	if err != nil {
		t.Fatal(err)
	}
	if _, reason := selected.served(true); reason != nil {
		t.Fatalf("reason = %q, want null", *reason)
	}
	for name, tc := range map[string]struct {
		scopeType string
		params    Params
	}{
		"org scope":             {"org", Params{}},
		"team scope with no id": {"team", Params{}},
	} {
		client := &ownershipCountClient{owned: 0}
		_, _, selected, err := selectedScopeFilter(context.Background(), client, "org-1", tc.scopeType, tc.params, ownershipAsOf)
		if _, reason := selected.served(true); err != nil || reason != nil || len(client.statements) != 0 {
			t.Errorf("%s: reason %v err %v statements %d, want null, no error, 0", name, reason, err, len(client.statements))
		}
	}
}

// A failed ownership read is an error, never a reason.
func TestHeatmapOwnershipReadFailureIsAnError(t *testing.T) {
	boom := errors.New("boom")
	if _, _, _, err := selectedScopeFilter(context.Background(), &ownershipCountClient{err: boom}, "org-1", "team", Params{ScopeID: "t0"}, ownershipAsOf); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the read error", err)
	}
}

// CHAOS-14660: a REST team scope that carries no id selects no team, so it reads the organization as it always did: no
// condition, no bindings and no ownership statement. It must not become the blank-id list that matches nothing.
func TestHeatmapTeamScopeWithNoIDIsNoScope(t *testing.T) {
	for name, params := range map[string]Params{"no ids": {}, "blank ids": {TeamIDs: []string{""}}} {
		client := &ownershipCountClient{owned: 0}
		filterSQL, bindings, selected, err := selectedScopeFilter(context.Background(), client, "org-1", "team", params, ownershipAsOf)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if filterSQL != "" || len(bindings) != 0 || len(client.statements) != 0 {
			t.Errorf("%s: filter %q, %d bindings, %d ownership statements; want the organization read (none of them)", name, filterSQL, len(bindings), len(client.statements))
		}
		if _, reason := selected.served(true); reason != nil {
			t.Errorf("%s: reason %v, want none", name, *reason)
		}
	}
}
