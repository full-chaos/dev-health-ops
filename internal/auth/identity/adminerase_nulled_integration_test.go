//go:build integration

package identity

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/audit"
)

// The force delete's count (CHAOS-14916), as the NOSUPERUSER runtime role: it is the rows the erase's own UPDATEs set to
// NULL, per column in the erase's order, with a distinct count in each of the four columns so that a mix-up fails. Rows
// that name another user stay as they are and are not counted; an audit_logs row of the user is set to NULL by its ON
// DELETE SET NULL key, stays, and is not counted. A user that names no row has no count, and a refused erase answers an
// empty result and keeps every row.
func TestAdminForceDeleteCountsOnlyTheRowsItsOwnUpdatesNull(t *testing.T) {
	e := getEnv(t)
	ctx := context.Background()
	none := func(context.Context, audit.TxOps) error { return nil }
	actor := e.seedUser(t, ctx, uniqueEmail("nulled-actor"), true, true)
	e.project(t, ctx, actor)
	other := e.seedUser(t, ctx, uniqueEmail("nulled-other"), true, true)
	created, err := e.owned.AdminCreateUser(ctx, AdminCreateRequest{Email: uniqueEmail("nulled"), Actor: actor, Authorize: none})
	if err != nil {
		t.Fatal(err)
	}
	user := created.ID
	org := uuid.New()
	if _, err := e.admin.Exec(ctx, `INSERT INTO public.organizations (id, slug, name) VALUES ($1, $2, 'nulled')`, org, "org-"+org.String()); err != nil {
		t.Fatal(err)
	}
	insert := func(sql string, args ...any) uuid.UUID {
		t.Helper()
		id := uuid.New()
		if _, err := e.admin.Exec(ctx, sql, append([]any{id, org}, args...)...); err != nil {
			t.Fatalf("seed %q: %v", sql, err)
		}
		return id
	}
	billing := func(by uuid.UUID) uuid.UUID {
		return insert(`INSERT INTO public.billing_audit_log (id, org_id, actor_id, action, resource_type, resource_id, description)
VALUES ($1, $2, $3, 'x', 'x', $1, 'kept')`, by)
	}
	impersonation := func(admin, target uuid.UUID) uuid.UUID {
		return insert(`INSERT INTO public.impersonation_sessions (id, target_org_id, admin_user_id, target_user_id, target_role, expires_at)
VALUES ($1, $2, $3, $4, 'member', now() + interval '1 hour')`, admin, target)
	}
	refund := func(by uuid.UUID) uuid.UUID {
		return insert(`INSERT INTO public.refunds (id, org_id, initiated_by, amount) VALUES ($1, $2, $3, 100)`, by)
	}
	seed := func(n int, row func() uuid.UUID) []uuid.UUID {
		var ids []uuid.UUID
		for range n {
			ids = append(ids, row())
		}
		return ids
	}
	seeded := map[string][]uuid.UUID{
		"billing_audit_log.actor_id":            seed(1, func() uuid.UUID { return billing(user) }),
		"impersonation_sessions.admin_user_id":  seed(2, func() uuid.UUID { return impersonation(user, actor) }),
		"impersonation_sessions.target_user_id": seed(3, func() uuid.UUID { return impersonation(actor, user) }),
		"refunds.initiated_by":                  seed(4, func() uuid.UUID { return refund(user) }),
	}
	controls := map[string]uuid.UUID{
		"billing_audit_log.actor_id":            billing(actor),
		"impersonation_sessions.admin_user_id":  impersonation(actor, other),
		"impersonation_sessions.target_user_id": impersonation(other, actor),
		"refunds.initiated_by":                  refund(actor),
	}
	audited := insert(`INSERT INTO public.audit_logs (id, org_id, user_id, action, resource_type, resource_id) VALUES ($1, $2, $3, 'x', 'x', 'x')`, user)

	result, err := e.owned.AdminForceDeleteUser(ctx, AdminForceDeleteRequest{Principal: user, Actor: actor, Authorize: none, RevokeRoles: none})
	if err != nil {
		t.Fatalf("erase: %v", err)
	}
	want := []NulledColumn{
		{Table: "billing_audit_log", Column: "actor_id", Rows: 1},
		{Table: "impersonation_sessions", Column: "admin_user_id", Rows: 2},
		{Table: "impersonation_sessions", Column: "target_user_id", Rows: 3},
		{Table: "refunds", Column: "initiated_by", Rows: 4},
	}
	if !reflect.DeepEqual(result.NulledByErase, want) {
		t.Errorf("nulled by the erase %+v, want %+v (the audit_logs row is the database's, not counted)", result.NulledByErase, want)
	}
	for _, c := range want {
		key := c.Table + "." + c.Column
		ids := seeded[key]
		if n := e.count(t, ctx, `SELECT count(*) FROM public.`+c.Table+` WHERE id = ANY($1) AND `+c.Column+` IS NULL`, ids); n != len(ids) {
			t.Errorf("%s: %d of the %d seeded rows kept with NULL, want all", key, n, len(ids))
		}
		if n := e.count(t, ctx, `SELECT count(*) FROM public.`+c.Table+` WHERE id = $1 AND `+c.Column+` IS NOT NULL`, controls[key]); n != 1 {
			t.Errorf("%s: the control row of another user changed", key)
		}
	}
	if n := e.count(t, ctx, `SELECT count(*) FROM public.audit_logs WHERE id = $1 AND user_id IS NULL`, audited); n != 1 {
		t.Errorf("audit_logs row: %d kept with a NULL user, want 1", n)
	}
	if n := e.count(t, ctx, `SELECT (SELECT count(*) FROM auth.principals WHERE id = $1) + (SELECT count(*) FROM auth.users WHERE principal_id = $1)
+ (SELECT count(*) FROM public.users WHERE id = $1)`, user); n != 0 {
		t.Errorf("rows of the erased user left: %d, want 0", n)
	}

	plain, err := e.owned.AdminCreateUser(ctx, AdminCreateRequest{Email: uniqueEmail("nulled-plain"), Actor: actor, Authorize: none})
	if err != nil {
		t.Fatal(err)
	}
	result, err = e.owned.AdminForceDeleteUser(ctx, AdminForceDeleteRequest{Principal: plain.ID, Actor: actor, Authorize: none, RevokeRoles: none})
	if err != nil || result.NulledByErase != nil {
		t.Errorf("erase of a user no row names: %v, nulled by the erase %+v; want nil, none", err, result.NulledByErase)
	}

	blocked, err := e.owned.AdminCreateUser(ctx, AdminCreateRequest{Email: uniqueEmail("nulled-blocked"), Actor: actor, Authorize: none})
	if err != nil {
		t.Fatal(err)
	}
	kept := billing(blocked.ID)
	holder := e.seedUser(t, ctx, uniqueEmail("nulled-holder"), true, true)
	e.project(t, ctx, holder)
	// The blocking row, seeded as the table owner with the triggers off for this one statement only.
	tx, err := e.admin.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SET LOCAL session_replication_role = replica`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO auth.platform_role_assignments (principal_id, role_key, granted_by) VALUES ($1, 'platform_admin', $2)`,
		holder, blocked.ID); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	result, err = e.owned.AdminForceDeleteUser(ctx, AdminForceDeleteRequest{Principal: blocked.ID, Actor: actor, Authorize: none, RevokeRoles: none})
	if !errors.Is(err, ErrReferenceBlocked) {
		t.Fatalf("erase of a user a RESTRICT row names: %v, want ErrReferenceBlocked", err)
	}
	if !reflect.DeepEqual(result, AdminForceDeleteResult{}) {
		t.Errorf("refused erase result %+v, want the empty result", result)
	}
	if n := e.count(t, ctx, `SELECT count(*) FROM public.billing_audit_log WHERE id = $1 AND actor_id = $2`, kept, blocked.ID); n != 1 {
		t.Errorf("refused erase: the billing row lost its user (%d rows still name it, want 1)", n)
	}
}
