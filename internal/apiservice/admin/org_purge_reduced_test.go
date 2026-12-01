package admin

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

var purgeOrg = uuid.MustParse("00000000-0000-4000-8000-0000000b1001")

func purgeHandlers(db *provisionDB, reduced bool) *handlers {
	return &handlers{
		store:             pgStore{Pool: db, Now: func() time.Time { return provStamp }},
		logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		authTablesReduced: reduced,
	}
}

// purgeResult is a count preflight that found rows in memberships, org_invites and organizations.
func purgeResult() *orgDeletionResult {
	return &orgDeletionResult{postgresTableCount: map[string]int64{"memberships": 3, "org_invites": 2, "organizations": 1}}
}

func statementsWith(log []string, parts ...string) []string {
	var out []string
	for _, step := range log {
		ok := true
		for _, part := range parts {
			ok = ok && strings.Contains(step, part)
		}
		if ok {
			out = append(out, step)
		}
	}
	return out
}

func stepIndex(log []string, part string) int {
	for i, step := range log {
		if strings.Contains(step, part) {
			return i
		}
	}
	return -1
}

// CHAOS-10867: with both switches on, the api role holds no UPDATE on org_invites and memberships, and every row-lock strength
// needs UPDATE on a column of the locked table. The purge takes no row lock on those two tables: it locks the organization row
// (the role keeps a column UPDATE on it), counts the membership rows with a SELECT, and with none left deletes org_invites and
// organizations, never memberships.
func TestOrgPurgeUnderTheReducedGrantLocksOnlyTheOrganizationAndNeverDeletesMemberships(t *testing.T) {
	db := &provisionDB{rows: map[string][]any{"SELECT count(*) FROM memberships WHERE org_id = $1": {int64(0)}}}
	if err := purgeHandlers(db, true).orgDeletionPurgePostgres(context.Background(), purgeOrg, purgeOrg.String(), purgeResult()); err != nil {
		t.Fatalf("purge: %v", err)
	}
	for _, step := range db.log {
		if strings.Contains(step, "FOR ") && (strings.Contains(step, "org_invites") || strings.Contains(step, "memberships")) {
			t.Errorf("a row lock on a child table under the reduced grant: %q", step)
		}
	}
	if got := statementsWith(db.log, "FROM organizations", "FOR NO KEY UPDATE"); len(got) != 1 {
		t.Errorf("organization lock statements = %q, want one FOR NO KEY UPDATE", got)
	}
	if got := statementsWith(db.log, "DELETE FROM memberships"); len(got) != 0 {
		t.Errorf("DELETE FROM memberships under the reduced grant: %q", got)
	}
	for _, table := range []string{"org_invites", "organizations"} {
		if got := statementsWith(db.log, "DELETE FROM "+table); len(got) != 1 {
			t.Errorf("DELETE FROM %s statements = %q, want 1", table, got)
		}
	}
	count := stepIndex(db.log, "SELECT count(*) FROM memberships")
	if count < 0 || count > stepIndex(db.log, "UPDATE scheduled_jobs") || count > stepIndex(db.log, "DELETE FROM") {
		t.Errorf("the membership count (step %d) is not before every write: %q", count, db.log)
	}
	if db.log[len(db.log)-2] != "COMMIT" {
		t.Errorf("the purge did not commit: %q", db.log)
	}
}

// A membership row left (auth-service did not remove it) is a named refusal before any write, and the transaction rolls back.
func TestOrgPurgeUnderTheReducedGrantRefusesWhileAMembershipRowIsLeft(t *testing.T) {
	db := &provisionDB{rows: map[string][]any{"SELECT count(*) FROM memberships WHERE org_id = $1": {int64(1)}}}
	err := purgeHandlers(db, true).orgDeletionPurgePostgres(context.Background(), purgeOrg, purgeOrg.String(), &orgDeletionResult{postgresTableCount: map[string]int64{"organizations": 1}})
	if !errors.Is(err, errOrgDeletionMembershipsRemain) {
		t.Fatalf("err = %v, want errOrgDeletionMembershipsRemain", err)
	}
	for _, step := range db.log {
		if strings.Contains(step, "UPDATE ") && !strings.Contains(step, "FOR NO KEY UPDATE") || strings.Contains(step, "DELETE") || strings.Contains(step, "INSERT") {
			t.Errorf("a write after the refusal: %q", step)
		}
	}
	if got := db.log[len(db.log)-1]; got != "ROLLBACK" {
		t.Errorf("last step = %q, want ROLLBACK: %q", got, db.log)
	}
}

// Switch off, today's path: the three locks (FOR UPDATE on both child tables), no count, and the memberships delete when rows exist.
func TestOrgPurgeWithTheSwitchesOffIsTodaysPath(t *testing.T) {
	db := &provisionDB{}
	if err := purgeHandlers(db, false).orgDeletionPurgePostgres(context.Background(), purgeOrg, purgeOrg.String(), purgeResult()); err != nil {
		t.Fatalf("purge: %v", err)
	}
	for _, want := range []string{
		"tx:SELECT 1 FROM organizations WHERE id = $1 FOR NO KEY UPDATE",
		"tx:SELECT 1 FROM org_invites WHERE org_id = $1 ORDER BY id FOR UPDATE",
		"tx:SELECT 1 FROM memberships WHERE org_id = $1 ORDER BY id FOR UPDATE",
		"tx:DELETE FROM memberships WHERE org_id = $1",
	} {
		if stepIndex(db.log, want) < 0 {
			t.Errorf("missing step %q in %q", want, db.log)
		}
	}
	if got := statementsWith(db.log, "SELECT count(*) FROM memberships"); len(got) != 0 {
		t.Errorf("the switch is off and the purge counted memberships: %q", got)
	}
}
