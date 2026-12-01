package home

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

// A team scope that names no repository, whose teams own no repository, is served team_owns_no_repository (CHAOS-13870),
// the TestOps word, from one ownership statement.
func TestFilterEmptyReasonOfATeamThatOwnsNoRepository(t *testing.T) {
	for name, f := range map[string]Filters{
		"a team scope":                        {Scope: ScopeFilter{Level: "team", IDs: []string{"team-one", ""}}},
		"a team scope and an empty repo name": {Scope: ScopeFilter{Level: "team", IDs: []string{"team-one"}}, What: WhatFilter{Repos: []string{""}}},
	} {
		client := &ownershipCountClient{owned: 0}
		reason, err := filterEmptyReason(context.Background(), client, f, "org-a", time.Now())
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if reason == nil || string(*reason) != "team_owns_no_repository" {
			t.Errorf("%s: reason = %v, want team_owns_no_repository", name, reason)
		}
		if len(client.statements) != 1 || !strings.Contains(client.statements[0], "owned_repositories") {
			t.Errorf("%s: statements = %q, want the one ownership statement", name, client.statements)
		}
	}
}

// Control: a team that owns a repository keeps today's answer, null.
func TestFilterEmptyReasonOfATeamThatOwnsARepositoryIsNull(t *testing.T) {
	reason, err := filterEmptyReason(context.Background(), &ownershipCountClient{owned: 1}, Filters{Scope: ScopeFilter{Level: "team", IDs: []string{"team-one"}}}, "org-a", time.Now())
	if err != nil || reason != nil {
		t.Fatalf("reason %v err %v, want null and no error", reason, err)
	}
}

// A failed ownership read is an error, never a reason.
func TestFilterEmptyReasonOwnershipReadFailureIsAnError(t *testing.T) {
	boom := errors.New("boom")
	reason, err := filterEmptyReason(context.Background(), &ownershipCountClient{err: boom}, Filters{Scope: ScopeFilter{Level: "team", IDs: []string{"team-one"}}}, "org-a", time.Now())
	if !errors.Is(err, boom) || reason != nil {
		t.Fatalf("reason %v err %v, want the read error and no reason", reason, err)
	}
}
