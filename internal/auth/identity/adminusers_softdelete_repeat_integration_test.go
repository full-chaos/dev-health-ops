//go:build integration

package identity

import (
	"context"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/audit"
)

// CHAOS-13357 (the deleted go-api cell internal/adminops/users_delete_modes_integration_test.go
// TestUsersDeleteSoftOfADeactivatedUserStillEndsItsCredentials), executed: a repeat soft delete of an already inactive
// user answers AlreadyDone and still raises public.users token_version and auth.users legacy_token_version by one.
// The unit cell TestAdminSoftDeleteAlreadyDoneStillBumpsTheTokenVersions pins the statements.
func TestAdminSoftDeleteRepeatStillBumpsTheTokenVersions(t *testing.T) {
	e := getEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	none := func(context.Context, audit.TxOps) error { return nil }
	actor := e.seedUser(t, ctx, uniqueEmail("repeat-actor"), true, true)
	e.project(t, ctx, actor)
	created, err := e.owned.AdminCreateUser(ctx, AdminCreateRequest{Email: uniqueEmail("repeat"), Actor: actor, Authorize: none})
	if err != nil {
		t.Fatal(err)
	}
	versions := func() (public, legacy int) {
		t.Helper()
		if err := e.admin.QueryRow(ctx, `SELECT p.token_version, a.legacy_token_version FROM public.users p
JOIN auth.users a ON a.principal_id = p.id WHERE p.id = $1`, created.ID).Scan(&public, &legacy); err != nil {
			t.Fatal(err)
		}
		return public, legacy
	}
	del := AdminSoftDeleteRequest{Principal: created.ID, Actor: actor, Authorize: none}
	first, err := e.owned.AdminSoftDeleteUser(ctx, del)
	if err != nil || !first.WasActive || first.AlreadyDone {
		t.Fatalf("first soft delete = %+v, %v; want WasActive and not AlreadyDone", first, err)
	}
	public1, legacy1 := versions()
	repeat, err := e.owned.AdminSoftDeleteUser(ctx, del)
	if err != nil || repeat.WasActive || !repeat.AlreadyDone {
		t.Fatalf("repeat soft delete = %+v, %v; want not WasActive and AlreadyDone", repeat, err)
	}
	public2, legacy2 := versions()
	if public2 != public1+1 || legacy2 != legacy1+1 {
		t.Fatalf("repeat soft delete: token_version %d -> %d, legacy_token_version %d -> %d; want each + 1",
			public1, public2, legacy1, legacy2)
	}
}
