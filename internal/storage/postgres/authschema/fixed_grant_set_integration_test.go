//go:build integration

package authschema

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// The runtime role's whole direct grant set after a grants pass with SSO providers owned, platform roles owned and
// organization writes off, on a database the real ops chain migrated: the auth schema rows, then the
// public rows named "public.<object>", deduplicated and sorted by the narrowing ratchet, and digested by it. The
// digest does not depend on the role name, so FORM-13359-1 reads the same value on a live database.
const (
	fixedOwnedGrantSetDigest = "0000000000000000"
	fixedOwnedGrantSetRows   = 0
)

func fixedOwnedGrantSet(t *testing.T, f *orderFixture, schema string) []GrantRecord {
	t.Helper()
	conn := orderConnect(t, f.ctx, f.uri)
	records, err := snapshotDirectGrants(f.ctx, conn, schema, f.role)
	if err != nil {
		t.Fatal(err)
	}
	public, err := snapshotDirectGrants(f.ctx, conn, publicSchema, f.role)
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range public {
		g.Object = publicSchema + "." + g.Object
		records = append(records, g)
	}
	return narrowedGrants(records, nil)
}

func TestTheFixedOwnedGrantSetDigest(t *testing.T) {
	f := newOrderFixture(t)
	if _, err := f.dhoMigrate(t); err != nil {
		t.Fatalf("dho migrate: %v", err)
	}
	pool, err := pgxpool.New(f.ctx, f.uri)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	options := Options{Schema: "auth", RuntimeRole: f.role, UsersOwned: true, SSOProvidersOwned: true, PlatformRolesOwned: true}
	if _, err := Apply(f.ctx, pool, options); err != nil {
		t.Fatalf("apply: %v", err)
	}
	if _, err := Grants(f.ctx, pool, options); err != nil {
		t.Fatalf("grants: %v", err)
	}
	set := fixedOwnedGrantSet(t, f, "auth")
	if got := narrowingDigest(set); got != fixedOwnedGrantSetDigest || len(set) != fixedOwnedGrantSetRows {
		for _, g := range set {
			t.Log(g.String())
		}
		t.Fatalf("the fixed owned grant set: digest %s over %d grants, want %s over %d", got, len(set), fixedOwnedGrantSetDigest, fixedOwnedGrantSetRows)
	}
}
