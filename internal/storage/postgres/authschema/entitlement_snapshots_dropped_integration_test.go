//go:build integration

package authschema

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	beforeEntitlementSnapshotsDrop = 61
	m62Org                         = "5a000000-0000-4000-8000-000000000621"
)

// newAuthThrough0061 is a database migrated through 0061 with the runtime grants applied from a manifest that still
// declares entitlement_snapshots (SELECT and INSERT), so the table and its grants are present before the drop.
func newAuthThrough0061(t *testing.T, ctx context.Context) (*migrationOnlyFixture, *pgxpool.Pool) {
	t.Helper()
	env := newAuthMigrationOnly(t, ctx)
	migrations, err := Migrations()
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range migrations {
		if m.Version > beforeEntitlementSnapshotsDrop {
			break
		}
		if err := applyOne(ctx, env.conn, env.options, m); err != nil {
			t.Fatalf("apply %04d: %v", m.Version, err)
		}
	}
	manifest := append([]TablePrivilege(nil), RuntimePosture()...)
	declared := false
	for _, entry := range manifest {
		declared = declared || entry.Table == "entitlement_snapshots"
	}
	if !declared {
		manifest = append(manifest, TablePrivilege{Table: "entitlement_snapshots", Select: true, Insert: true})
	}
	if err := applyRuntimeGrants(ctx, env.conn, manifest, env.options); err != nil {
		t.Fatalf("runtime grants at 0061: %v", err)
	}
	var held bool
	if err := env.conn.QueryRow(ctx, `SELECT has_table_privilege($1, $2, 'SELECT')`,
		env.options.RuntimeRole, env.schema+".entitlement_snapshots").Scan(&held); err != nil || !held {
		t.Fatalf("precondition: the runtime role must hold SELECT on entitlement_snapshots (held %t, err %v)", held, err)
	}
	pool, err := pgxpool.New(ctx, env.conn.Config().ConnString())
	if err != nil {
		t.Fatalf("migration pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return env, pool
}

func TestEntitlementSnapshotsIsDropped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	var gone bool
	if err := env.admin.QueryRow(ctx, `SELECT to_regclass($1) IS NULL`, env.schema+".entitlement_snapshots").Scan(&gone); err != nil {
		t.Fatal(err)
	}
	if !gone {
		t.Fatal("auth.entitlement_snapshots still exists after Apply")
	}
}

// Dropping the table removes its grants before the ratchet's before-snapshot, so an empty acknowledgement suffices.
func TestDroppingEntitlementSnapshotsNarrowsNoGrant(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env, pool := newAuthThrough0061(t, ctx)
	_, err := Apply(ctx, pool, env.options)
	var narrowed *NarrowingError
	if errors.As(err, &narrowed) {
		t.Fatalf("Apply narrowed a grant: %v", err)
	}
	if err != nil {
		t.Fatalf("Apply with an empty acknowledgement: %v", err)
	}
	var gone bool
	if err := env.conn.QueryRow(ctx, `SELECT to_regclass($1) IS NULL`, env.schema+".entitlement_snapshots").Scan(&gone); err != nil {
		t.Fatal(err)
	}
	if !gone {
		t.Fatal("auth.entitlement_snapshots still exists after Apply")
	}
}

func TestEntitlementSnapshotsDropRefusesARow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env, pool := newAuthThrough0061(t, ctx)
	if err := domainOwnedExec(t, ctx, env,
		`INSERT INTO auth.organizations (id, slug, name) VALUES ('`+m62Org+`', 'm62-org', 'M62')`,
		`INSERT INTO auth.entitlement_snapshots (organization_id, sequence, document, digest) VALUES ('`+m62Org+`', 1, '{}'::jsonb, '\x02'::bytea)`,
	); err != nil {
		t.Fatalf("seed: %v", err)
	}
	_, err := Apply(ctx, pool, env.options)
	if err == nil || !strings.Contains(err.Error(), "entitlement_snapshots") {
		t.Fatalf("Apply = %v, want a refusal that names entitlement_snapshots", err)
	}
	var rows int
	if err := env.conn.QueryRow(ctx, `SELECT count(*) FROM auth.entitlement_snapshots`).Scan(&rows); err != nil {
		t.Fatalf("the table is gone after a refused drop: %v", err)
	}
	if rows != 1 {
		t.Fatalf("entitlement_snapshots holds %d rows after a refused drop, want 1", rows)
	}
}
