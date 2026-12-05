//go:build integration

package usersbackfill

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
)

func (e *reconEnv) count(t *testing.T, ctx context.Context, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := e.admin.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}

func (e *reconEnv) seedOrg(t *testing.T, ctx context.Context, active bool) (uuid.UUID, string) {
	t.Helper()
	id, slug := uuid.New(), "org-"+uuid.NewString()[:8]
	if _, err := e.admin.Exec(ctx, `INSERT INTO public.organizations (id, slug, name, is_active, tier, created_at, updated_at)
VALUES ($1, $2, $3, $4, 'free', now(), now())`, id, slug, "Name "+slug, active); err != nil {
		t.Fatalf("seed public.organizations: %v", err)
	}
	return id, slug
}

func (e *reconEnv) seedMember(t *testing.T, ctx context.Context, org, user uuid.UUID, role string) {
	t.Helper()
	if _, err := e.admin.Exec(ctx, `INSERT INTO public.memberships (id, user_id, org_id, role, joined_at, created_at, updated_at)
VALUES ($1, $2, $3, $4, now(), now(), now())`, uuid.New(), user, org, role); err != nil {
		t.Fatalf("seed public.memberships: %v", err)
	}
}

func (e *reconEnv) runOrgs(t *testing.T, ctx context.Context, dry bool) OrgReport {
	t.Helper()
	rep, err := RunOrgs(ctx, PGOrgSource{Pool: e.runtime}, e.store, PGAuthOnly{Pool: e.runtime, Schema: e.schema}, Options{DryRun: dry, BatchSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	return rep
}

func (e *reconEnv) writes(t *testing.T, ctx context.Context) [3]int {
	t.Helper()
	return [3]int{
		e.count(t, ctx, `SELECT count(*) FROM auth.security_audit_events`),
		e.count(t, ctx, `SELECT count(*) FROM auth.auth_outbox_events`),
		e.count(t, ctx, `SELECT coalesce(sum(revision), 0) FROM auth.aggregate_revisions`),
	}
}

func TestSuperuserBecomesPlatformAdminThroughUsersBackfill(t *testing.T) {
	e := getReconEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	id := e.seed(t, ctx, uniq("su"), true, true)
	if _, err := e.admin.Exec(ctx, `UPDATE public.users SET is_superuser = true WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	e.backfill(t, ctx)
	if e.count(t, ctx, `SELECT count(*) FROM auth.platform_role_assignments WHERE principal_id = $1 AND role_key = 'platform_admin'`, id) != 1 {
		t.Fatal("is_superuser did not become platform_admin")
	}
	if e.count(t, ctx, `SELECT count(*) FROM auth.memberships WHERE principal_id = $1`, id) != 0 {
		t.Fatal("a platform role created a membership")
	}
}
