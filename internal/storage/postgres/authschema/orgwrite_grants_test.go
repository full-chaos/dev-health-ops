package authschema

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"
)

// OrganizationWriteGrants is the whole of what the organization writes switch gives the runtime role on
// public.organizations. A new column in either list is a decision made here.
func TestOrganizationWriteGrantsAreExactlyTheDeclaredColumns(t *testing.T) {
	g := OrganizationWriteGrants()
	wantUpdate := []string{"name", "description", "onboarding_integration_skipped_at", "settings", "tier", "managed_by", "is_active", "updated_at"}
	wantSelect := []string{"description", "onboarding_integration_skipped_at", "settings", "managed_by"}
	if g.Table != "organizations" || !slices.Equal(g.Update, wantUpdate) || !slices.Equal(g.Select, wantSelect) {
		t.Fatalf("OrganizationWriteGrants = %+v", g)
	}
}

// The row identity, the Stripe customer and the birth stamp stay go-api's: they are never updated.
func TestOrganizationWriteGrantsNeverUpdateTheGoAPIColumnsOrTheIdentity(t *testing.T) {
	for _, column := range []string{"id", "slug", "stripe_customer_id", "created_at"} {
		if isOrganizationWriteColumn("organizations", "UPDATE", column) {
			t.Errorf("UPDATE %s on organizations is declared", column)
		}
	}
	for _, column := range OrganizationWriteGrants().Update {
		if !isOrganizationWriteColumn("organizations", "UPDATE", column) {
			t.Errorf("UPDATE %s is not recognised", column)
		}
	}
	if isOrganizationWriteColumn("memberships", "UPDATE", "name") || isOrganizationWriteColumn("organizations", "INSERT", "name") ||
		isOrganizationWriteColumn("organizations", "DELETE", "name") || isOrganizationWriteColumn("organizations", "TRUNCATE", "name") {
		t.Fatal("isOrganizationWriteColumn does not follow the table and the privilege")
	}
}

// The SELECT adds only the columns the public read pass does not already give.
func TestOrganizationWriteSelectAddsOnlyColumnsThePublicReadPassLacks(t *testing.T) {
	var read []string
	for _, table := range PublicReadColumns() {
		if table.Table == "organizations" {
			read = table.Columns
		}
	}
	for _, column := range OrganizationWriteGrants().Select {
		if slices.Contains(read, column) {
			t.Errorf("SELECT %s is already in the public read pass", column)
		}
	}
}

func TestOrganizationWriteStatementsAreNothingWhileTheSwitchIsOff(t *testing.T) {
	statements, err := organizationWriteStatements(context.Background(), nil, Options{RuntimeRole: "auth_rt", UsersOwned: true}, slog.Default())
	if err != nil || len(statements) != 0 {
		t.Fatalf("switch off: %v, %v; want no statement", statements, err)
	}
}

func TestOrganizationWriteStatementsGrantTheColumnsWithTheSwitch(t *testing.T) {
	statements, err := organizationWriteStatements(context.Background(), presentQuerier{},
		Options{RuntimeRole: "auth_rt", OrgWritesOwned: true, RequirePublicTables: true}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		`GRANT UPDATE ("name", "description", "onboarding_integration_skipped_at", "settings", "tier", "managed_by", "is_active", "updated_at") ON TABLE "public"."organizations" TO "auth_rt"`,
		`GRANT SELECT ("description", "onboarding_integration_skipped_at", "settings", "managed_by") ON TABLE "public"."organizations" TO "auth_rt"`,
	}
	if !slices.Equal(statements, want) {
		t.Fatalf("statements = %q, want %q", statements, want)
	}
}

// The privilege set holds UPDATE on public.organizations only with the switch, and then exactly the columns the
// organization write routes write. This was the guard that the set holds no UPDATE there (D6651); the owner decision of
// 2026-12-03 on CHAOS-14763 replaced that rule, and the guard is now this exact pin.
func TestPublicPrivilegeSetUpdatesOnlyTheOrganizationWriteColumns(t *testing.T) {
	update := func(set []PublicPrivilege) []string {
		for _, entry := range set {
			if entry.Table == "organizations" && entry.Privilege == "UPDATE" {
				if entry.Columns == nil {
					return []string{"<table-level>"}
				}
				return entry.Columns
			}
		}
		return nil
	}
	if got := update(PublicPrivilegeSet()); !slices.Equal(got, OrganizationWriteGrants().Update) {
		t.Errorf("UPDATE on organizations in PublicPrivilegeSet = %v, want %v", got, OrganizationWriteGrants().Update)
	}
	if got := update(publicPrivilegeSetFor(true, true, false)); got != nil {
		t.Errorf("UPDATE on organizations with the switch off = %v, want none", got)
	}
}

// The deferred narrowing keeps the organization write grants like the users-owned ones: the old pods still serve until
// a later release narrows them.
func TestDeferredNarrowingKeepsTheOrganizationWriteGrants(t *testing.T) {
	g := OrganizationWriteGrants()
	for privilege, columns := range map[string][]string{"UPDATE": g.Update, "SELECT": g.Select} {
		for _, column := range columns {
			if !usersOwnedPublicGrant(GrantRecord{Kind: "column", Privilege: privilege, Object: g.Table, Column: column}) {
				t.Errorf("%s (%s) on organizations is not kept", privilege, column)
			}
			if usersOwnedPublicGrant(GrantRecord{Kind: "column", Privilege: privilege, Object: g.Table, Column: column, Grantable: true}) {
				t.Errorf("%s (%s) held WITH GRANT OPTION is kept", privilege, column)
			}
		}
	}
	for _, column := range []string{"id", "slug", "stripe_customer_id", "created_at"} {
		if usersOwnedPublicGrant(GrantRecord{Kind: "column", Privilege: "UPDATE", Object: g.Table, Column: column}) {
			t.Errorf("UPDATE (%s) on organizations is kept: it is no organization write grant", column)
		}
	}
	if strings.Contains(strings.Join(g.Update, ","), "slug") {
		t.Fatal("slug is in the organization write grant")
	}
}
