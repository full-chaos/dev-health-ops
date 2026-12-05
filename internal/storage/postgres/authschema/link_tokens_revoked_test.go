package authschema

import (
	"context"
	"log/slog"
	"strings"
	"testing"
)

// The grants pass revokes every privilege of the auth runtime role on go-api's
// two public link-token tables and grants nothing on them, so a database
// migrated before the purge verb went loses the old grant.
func TestTheGrantsPassRevokesTheLegacyLinkTokenGrants(t *testing.T) {
	options := Options{Schema: "auth", RuntimeRole: "rt", RequirePublicTables: true}
	statements, err := legacyLinkPurgeStatements(context.Background(), heldQuerier{held: true}, options, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"email_verification_tokens", "password_reset_tokens"} {
		table := `"public"."` + name + `"`
		revoked := false
		for _, statement := range statements {
			if statement == "REVOKE ALL ON TABLE "+table+` FROM "rt"` {
				revoked = true
			}
			if strings.HasPrefix(statement, "GRANT ") && strings.Contains(statement, " ON TABLE "+table+" ") {
				t.Errorf("the grants pass grants on %s: %s", name, statement)
			}
		}
		if !revoked {
			t.Errorf("no REVOKE ALL on %s among %q", table, statements)
		}
	}
}

// The migrator's privilege set names no legacy link-token table.
func TestThePublicPrivilegeSetNamesNoLegacyLinkTokenTable(t *testing.T) {
	for _, privilege := range PublicPrivilegeSet() {
		if privilege.Table == "email_verification_tokens" || privilege.Table == "password_reset_tokens" {
			t.Errorf("PublicPrivilegeSet grants %s %v on %s, want no privilege", privilege.Privilege, privilege.Columns, privilege.Table)
		}
	}
}

// A runtime role that holds nothing on the two tables gets no statement, so a migrator with no privilege on them (a
// database that never gave the purge grant, or one created after the verb went) cannot fail the pass on a REVOKE
// that changes nothing.
func TestLegacyLinkTokenRevokeIssuesNothingForARoleThatHoldsNothing(t *testing.T) {
	options := Options{Schema: "auth", RuntimeRole: "rt", RequirePublicTables: true}
	statements, err := legacyLinkPurgeStatements(context.Background(), heldQuerier{held: false}, options, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if len(statements) != 0 {
		t.Errorf("a role holding nothing got statements %q", statements)
	}
}
