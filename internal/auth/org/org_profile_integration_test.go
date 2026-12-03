//go:build integration

package org

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/audit"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgschema"
)

// writesEnv is a runtime role with the users-owned and organization writes grants (AUTH_ORG_WRITES_OWNED) and a store
// over it.
type writesEnv struct {
	admin   *pgxpool.Pool
	runtime *pgxpool.Pool
	store   *Store
}

var (
	writesShared *writesEnv
	writesErr    error
	writesOnce   sync.Once
)

func getWritesEnv(t *testing.T) *writesEnv {
	t.Helper()
	writesOnce.Do(func() { writesShared, writesErr = newWritesEnv(t) })
	if writesErr != nil {
		t.Fatal(writesErr)
	}
	return writesShared
}

func newWritesEnv(t *testing.T) (*writesEnv, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		return nil, err
	}
	closers = append(closers, func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = instance.Close(closeCtx)
	})
	admin, err := pgxpool.New(ctx, instance.URI)
	if err != nil {
		return nil, fmt.Errorf("admin pool: %w", err)
	}
	closers = append(closers, admin.Close)
	pgschema.Apply(ctx, t, admin)
	role, err := containers.RoleName("org_writes_runtime", instance)
	if err != nil {
		return nil, fmt.Errorf("derive role: %w", err)
	}
	const password = "org-writes-test-only-not-a-credential"
	if _, err := admin.Exec(ctx, fmt.Sprintf(`CREATE ROLE %q LOGIN PASSWORD '%s'`, role, password)); err != nil {
		return nil, fmt.Errorf("create role: %w", err)
	}
	closers = append(closers, func() { containers.DropRole(admin, role, func(string, ...any) {}) })
	if _, err := authschema.Apply(ctx, admin, authschema.Options{Schema: "auth", RuntimeRole: role, UsersOwned: true, OrgWritesOwned: true}); err != nil {
		return nil, fmt.Errorf("authschema.Apply: %w", err)
	}
	cfg := admin.Config().Copy()
	cfg.ConnConfig.User = role
	cfg.ConnConfig.Password = password
	runtime, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("runtime pool: %w", err)
	}
	closers = append(closers, runtime.Close)
	schema, err := authschema.NewValidatedIdentifier("auth")
	if err != nil {
		return nil, err
	}
	store, err := New(Config{Pool: runtime, Schema: schema})
	if err != nil {
		return nil, err
	}
	return &writesEnv{admin: admin, runtime: runtime, store: store}, nil
}

// publicRow is every column of go-api's organizations row a profile or onboarding write could reach.
type publicRow struct {
	name, slug, tier, managedBy string
	description                 *string
	settings                    string
	active                      bool
	skippedAt                   *time.Time
	updated                     time.Time
}

// key renders the row with its pointers followed, so two reads compare by value.
func (r publicRow) key() string {
	description, skipped := "<nil>", "<nil>"
	if r.description != nil {
		description = *r.description
	}
	if r.skippedAt != nil {
		skipped = r.skippedAt.UTC().Format(time.RFC3339Nano)
	}
	return fmt.Sprintf("%q|%q|%q|%q|%q|%q|%v|%s|%s", r.name, r.slug, r.tier, r.managedBy, description, r.settings, r.active, skipped,
		r.updated.UTC().Format(time.RFC3339Nano))
}

func readPublic(t *testing.T, ctx context.Context, admin *pgxpool.Pool, id uuid.UUID) publicRow {
	t.Helper()
	var r publicRow
	if err := admin.QueryRow(ctx, `SELECT name, slug, tier, managed_by, description, COALESCE(settings::text, ''), is_active,
onboarding_integration_skipped_at, updated_at FROM public.organizations WHERE id = $1`, id).
		Scan(&r.name, &r.slug, &r.tier, &r.managedBy, &r.description, &r.settings, &r.active, &r.skippedAt, &r.updated); err != nil {
		t.Fatal(err)
	}
	return r
}

func revisionOf(t *testing.T, ctx context.Context, admin *pgxpool.Pool, id uuid.UUID) int64 {
	t.Helper()
	var rev int64
	err := admin.QueryRow(ctx, `SELECT COALESCE((SELECT revision FROM auth.aggregate_revisions WHERE aggregate_type = 'organization'
AND aggregate_id = 'org_' || $1::text), 0)`, id).Scan(&rev)
	if err != nil {
		t.Fatal(err)
	}
	return rev
}

func auditRows(t *testing.T, ctx context.Context, admin *pgxpool.Pool, id uuid.UUID, eventType string) int {
	t.Helper()
	var n int
	if err := admin.QueryRow(ctx, `SELECT count(*) FROM auth.security_audit_events WHERE organization_id = $1 AND event_type = $2`,
		id.String(), eventType).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// bornWithPublic creates the organization in auth through store and gives it go-api's row with the same id: name
// "Before", description "Old", tier team managed manually, settings set, and an updated_at a day in the past.
func bornWithPublic(t *testing.T, ctx context.Context, store *Store, admin *pgxpool.Pool) uuid.UUID {
	t.Helper()
	slug := slugFor()
	id, err := store.Create(ctx, CreateInput{Name: "Before", Slug: slug}, Actor{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, `INSERT INTO public.organizations (id, slug, name, description, settings, tier, managed_by, is_active, created_at, updated_at)
VALUES ($1, $2, 'Before', 'Old', '{"k": 1}', 'team', 'manual', true, now() - interval '1 day', now() - interval '1 day')`, id, slug); err != nil {
		t.Fatal(err)
	}
	return id
}

func allow(context.Context, audit.TxOps, uuid.UUID) error { return nil }

func deny(context.Context, audit.TxOps, uuid.UUID) error { return ErrDenied }

func ptr(s string) *string { return &s }

// A profile write changes go-api's name and description, and only them and updated_at, in one commit with the audit row
// and a revision bump.
func TestUpdateProfileWritesOnlyNameDescriptionAndUpdatedAt(t *testing.T) {
	e := getWritesEnv(t)
	ctx := context.Background()
	id := bornWithPublic(t, ctx, e.store, e.admin)
	before, rev := readPublic(t, ctx, e.admin, id), revisionOf(t, ctx, e.admin, id)
	stored, changed, err := e.store.UpdateProfileAuthorized(ctx, id, Profile{Name: ptr("  After  "), Description: ptr("New")}, nil, Actor{}, allow)
	if err != nil || !changed || stored.Name != "  After  " || stored.Description == nil || *stored.Description != "New" {
		t.Fatalf("UpdateProfileAuthorized = %+v, %v, %v", stored, changed, err)
	}
	after := readPublic(t, ctx, e.admin, id)
	if after.name != "  After  " || after.description == nil || *after.description != "New" || !after.updated.After(before.updated) {
		t.Fatalf("public row after the write = %+v", after)
	}
	after.name, after.description, after.updated = before.name, before.description, before.updated
	if after.key() != before.key() {
		t.Fatalf("a column beside name, description and updated_at changed:\nbefore %+v\nafter  %+v", before, after)
	}
	if got := revisionOf(t, ctx, e.admin, id); got != rev+1 {
		t.Errorf("revision = %d, want %d", got, rev+1)
	}
	if n := auditRows(t, ctx, e.admin, id, "auth.organization.profile_updated"); n != 1 {
		t.Errorf("profile audit rows = %d, want 1", n)
	}
}

// A field left out keeps its stored value; a write of the stored values changes nothing and writes nothing.
func TestUpdateProfileKeepsAMissingFieldAndANoOpWritesNothing(t *testing.T) {
	e := getWritesEnv(t)
	ctx := context.Background()
	id := bornWithPublic(t, ctx, e.store, e.admin)
	if _, changed, err := e.store.UpdateProfileAuthorized(ctx, id, Profile{Description: ptr("Only")}, nil, Actor{}, allow); err != nil || !changed {
		t.Fatalf("description only: %v, %v", changed, err)
	}
	row := readPublic(t, ctx, e.admin, id)
	if row.name != "Before" || row.description == nil || *row.description != "Only" {
		t.Fatalf("description only: %+v", row)
	}
	rev := revisionOf(t, ctx, e.admin, id)
	stored, changed, err := e.store.UpdateProfileAuthorized(ctx, id, Profile{Name: ptr("Before"), Description: ptr("Only")}, nil, Actor{}, allow)
	if err != nil || changed || stored.Name != "Before" {
		t.Fatalf("no-op = %+v, %v, %v; want changed false", stored, changed, err)
	}
	if got := readPublic(t, ctx, e.admin, id); !got.updated.Equal(row.updated) {
		t.Errorf("a no-op moved updated_at: %v -> %v", row.updated, got.updated)
	}
	if got := revisionOf(t, ctx, e.admin, id); got != rev {
		t.Errorf("a no-op bumped the revision: %d -> %d", rev, got)
	}
	if n := auditRows(t, ctx, e.admin, id, "auth.organization.profile_updated"); n != 1 {
		t.Errorf("profile audit rows = %d, want 1 (the no-op writes none)", n)
	}
}

// A refused actor, a stale revision and a missing public row write nothing.
func TestUpdateProfileRefusalsWriteNothing(t *testing.T) {
	e := getWritesEnv(t)
	ctx := context.Background()
	id := bornWithPublic(t, ctx, e.store, e.admin)
	before, rev := readPublic(t, ctx, e.admin, id), revisionOf(t, ctx, e.admin, id)
	stale := rev + 7
	for name, c := range map[string]struct {
		authz Authorize
		rev   *int64
		want  error
	}{
		"denied":         {deny, nil, ErrDenied},
		"stale revision": {allow, &stale, ErrRevisionConflict},
	} {
		if _, _, err := e.store.UpdateProfileAuthorized(ctx, id, Profile{Name: ptr("X")}, c.rev, Actor{}, c.authz); !errors.Is(err, c.want) {
			t.Errorf("%s: err = %v, want %v", name, err, c.want)
		}
	}
	if got := readPublic(t, ctx, e.admin, id); got.key() != before.key() {
		t.Errorf("a refused write changed the row: %+v", got)
	}
	orphan, err := e.store.Create(ctx, CreateInput{Name: "Orphan", Slug: slugFor()}, Actor{})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.store.UpdateProfileAuthorized(ctx, orphan, Profile{Name: ptr("X")}, nil, Actor{}, allow); !errors.Is(err, ErrNotFound) {
		t.Errorf("no public row: err = %v, want ErrNotFound", err)
	}
	if _, _, err := e.store.UpdateProfileAuthorized(ctx, uuid.New(), Profile{Name: ptr("X")}, nil, Actor{}, allow); !errors.Is(err, ErrNotFound) {
		t.Errorf("no auth row: err = %v, want ErrNotFound", err)
	}
}

// go-api's own PATCH writes a suspended organization's profile; so does this.
func TestUpdateProfileWritesASuspendedOrganization(t *testing.T) {
	e := getWritesEnv(t)
	ctx := context.Background()
	id := bornWithPublic(t, ctx, e.store, e.admin)
	if err := e.store.Suspend(ctx, id, nil, Actor{}); err != nil {
		t.Fatal(err)
	}
	if _, changed, err := e.store.UpdateProfileAuthorized(ctx, id, Profile{Name: ptr("Held")}, nil, Actor{}, allow); err != nil || !changed {
		t.Fatalf("suspended: %v, %v", changed, err)
	}
	if got := readPublic(t, ctx, e.admin, id); got.name != "Held" {
		t.Errorf("name = %q, want Held", got.name)
	}
}

// The skip stamps onboarding_integration_skipped_at and updated_at with one instant, once; a repeat answers the first
// stamp and writes nothing.
func TestSkipOnboardingIntegrationStampsOnce(t *testing.T) {
	e := getWritesEnv(t)
	ctx := context.Background()
	id := bornWithPublic(t, ctx, e.store, e.admin)
	before := readPublic(t, ctx, e.admin, id)
	at, changed, err := e.store.SkipOnboardingIntegrationAuthorized(ctx, id, Actor{}, allow)
	if err != nil || !changed {
		t.Fatalf("first skip: %v, %v", changed, err)
	}
	row := readPublic(t, ctx, e.admin, id)
	if row.skippedAt == nil || !row.skippedAt.Equal(at) || !row.updated.Equal(at) {
		t.Fatalf("after the skip: stamp %v, updated %v, answer %v", row.skippedAt, row.updated, at)
	}
	row.skippedAt, row.updated = before.skippedAt, before.updated
	if row.key() != before.key() {
		t.Fatalf("a column beside the stamp and updated_at changed: %+v", row)
	}
	rev := revisionOf(t, ctx, e.admin, id)
	again, changed, err := e.store.SkipOnboardingIntegrationAuthorized(ctx, id, Actor{}, allow)
	if err != nil || changed || !again.Equal(at) {
		t.Fatalf("repeat: %v, %v, %v; want the first stamp, changed false", again, changed, err)
	}
	if got := revisionOf(t, ctx, e.admin, id); got != rev {
		t.Errorf("a repeat bumped the revision: %d -> %d", rev, got)
	}
	if n := auditRows(t, ctx, e.admin, id, "auth.organization.onboarding_integration_skipped"); n != 1 {
		t.Errorf("skip audit rows = %d, want 1", n)
	}
	if _, _, err := e.store.SkipOnboardingIntegrationAuthorized(ctx, id, Actor{}, deny); !errors.Is(err, ErrDenied) {
		t.Errorf("denied: err = %v", err)
	}
}

// With the grant the role still cannot update go-api's own columns; without the switch it cannot update the profile.
func TestTheGrantIsTheGate(t *testing.T) {
	e := getWritesEnv(t)
	ctx := context.Background()
	id := bornWithPublic(t, ctx, e.store, e.admin)
	for _, column := range []string{"tier", "managed_by", "settings", "is_active", "slug"} {
		_, err := e.runtime.Exec(ctx, fmt.Sprintf(`UPDATE public.organizations SET %s = %s WHERE id = $1`, column, column), id)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
			t.Errorf("UPDATE %s as the runtime role: %v, want 42501", column, err)
		}
	}
	plain := getEnv(t)
	slug := slugFor()
	other, err := plain.store.Create(ctx, CreateInput{Name: "Plain", Slug: slug}, Actor{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := plain.admin.Exec(ctx, `INSERT INTO public.organizations (id, slug, name, tier, is_active, created_at, updated_at)
VALUES ($1, $2, 'Plain', 'community', true, now(), now())`, other, slug); err != nil {
		t.Fatal(err)
	}
	_, _, err = plain.store.UpdateProfileAuthorized(ctx, other, Profile{Name: ptr("X")}, nil, Actor{}, allow)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
		t.Errorf("switch off: err = %v, want 42501", err)
	}
	var name string
	if err := plain.admin.QueryRow(ctx, `SELECT name FROM public.organizations WHERE id = $1`, other).Scan(&name); err != nil || name != "Plain" {
		t.Errorf("switch off: name = %q, %v", name, err)
	}
}
