//go:build integration

package syncadmin

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgschema"
)

// TestDeleteConfigReadsTheRowByNameAgain pins deleteConfig against a
// concurrent replacement: the route looked the config up by id, but the
// Python delete finds the org's config by (name, provider) again, so a
// same-name replacement created in between is the row it acts on -- and
// refuses when that row has a child, deleting nothing. It also pins the
// plain delete and the not-found delete (no error, nothing deleted).
func TestDeleteConfigReadsTheRowByNameAgain(t *testing.T) {
	ctx := context.Background()
	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	pool, err := pgxpool.New(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	// The migrated schema (CHAOS-6769 ledger): the hand-written sync_configurations had different
	// keys (UNIQUE (org_id, provider, name), parent ON DELETE CASCADE) and lacked created_at/updated_at.
	pgschema.Apply(ctx, t, pool)
	insert := func(id uuid.UUID, org, name, provider string, parent any) {
		t.Helper()
		if _, err := pool.Exec(ctx, `INSERT INTO sync_configurations (id, org_id, name, provider, parent_id, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, now(), now())`,
			id, org, name, provider, parent); err != nil {
			t.Fatal(err)
		}
	}
	count := func() int {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM sync_configurations`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	writes := store{pool: pool}

	// The route read config stale; a replacement with a child took its name.
	stale, replacement := uuid.New(), uuid.New()
	insert(replacement, "org", "n", "github", nil)
	insert(uuid.New(), "org", "child", "github", replacement)
	err = writes.deleteConfig(ctx, "org", &syncConfig{ID: stale, Name: "n", Provider: "github"})
	if !errors.Is(err, errDeleteWithChildren) || count() != 2 {
		t.Fatalf("replacement with a child: err %v, %d rows, want errDeleteWithChildren and 2 rows", err, count())
	}

	// A plain config goes; another org's same-name config stays.
	plain, other := uuid.New(), uuid.New()
	insert(plain, "org", "p", "gitlab", nil)
	insert(other, "other-org", "p", "gitlab", nil)
	if err := writes.deleteConfig(ctx, "org", &syncConfig{ID: plain, Name: "p", Provider: "gitlab"}); err != nil || count() != 3 {
		t.Fatalf("plain delete: err %v, %d rows, want 3", err, count())
	}
	// Gone already: no error, nothing else deleted.
	if err := writes.deleteConfig(ctx, "org", &syncConfig{ID: plain, Name: "p", Provider: "gitlab"}); err != nil || count() != 3 {
		t.Fatalf("delete of a deleted config: err %v, %d rows, want 3", err, count())
	}
}

// TestDeleteConfigFiltersByOrgAndProvider pins both filters of the by-name
// lookup. The earlier-inserted row of each colliding pair stays present while
// the later one is deleted, so a lookup without the org_id filter or without
// the provider filter reads the earlier row (first in heap order) and deletes
// the wrong config.
func TestDeleteConfigFiltersByOrgAndProvider(t *testing.T) {
	ctx := context.Background()
	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	pool, err := pgxpool.New(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	pgschema.Apply(ctx, t, pool)
	insert := func(id uuid.UUID, org, name, provider string) {
		t.Helper()
		if _, err := pool.Exec(ctx, `INSERT INTO sync_configurations (id, org_id, name, provider, created_at, updated_at) VALUES ($1, $2, $3, $4, now(), now())`,
			id, org, name, provider); err != nil {
			t.Fatal(err)
		}
	}
	exists := func(id uuid.UUID) bool {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM sync_configurations WHERE id = $1`, id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 1
	}
	writes := store{pool: pool}

	orgFirst, orgLater := uuid.New(), uuid.New()
	insert(orgFirst, "org-a", "planner", "github")
	insert(orgLater, "org-b", "planner", "github")
	if err := writes.deleteConfig(ctx, "org-b", &syncConfig{ID: orgLater, Name: "planner", Provider: "github"}); err != nil {
		t.Fatal(err)
	}
	if exists(orgLater) || !exists(orgFirst) {
		t.Fatalf("delete in org-b: its own config present = %v, org-a's present = %v, want false and true", exists(orgLater), exists(orgFirst))
	}

	providerFirst, providerLater := uuid.New(), uuid.New()
	insert(providerFirst, "org-a", "same-name", "github")
	insert(providerLater, "org-a", "same-name", "gitlab")
	if err := writes.deleteConfig(ctx, "org-a", &syncConfig{ID: providerLater, Name: "same-name", Provider: "gitlab"}); err != nil {
		t.Fatal(err)
	}
	if exists(providerLater) || !exists(providerFirst) {
		t.Fatalf("delete of the gitlab config: it is present = %v, the github one is present = %v, want false and true", exists(providerLater), exists(providerFirst))
	}
}
