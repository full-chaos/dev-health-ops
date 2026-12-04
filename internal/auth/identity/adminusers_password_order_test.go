package identity

import (
	"strings"
	"testing"
)

// CHAOS-13357 (the deleted go-api race subtest "password set" of internal/apiservice/admin/
// superuser_race_integration_test.go TestASuperuserGrantCannotLandBetweenTheGuardAndTheWrite): the admin password set
// runs its Authorize (the platform role write lock, then the actor rule; authapi
// TestUsersPasswordTakesThePlatformRoleLockBeforeTheActorRule pins that order) first in its one apply, before the user
// lock and the password write, so a superuser grant cannot land between the guard and the write. Only an executed race
// on a live database shows the serialization; this cell pins the order in the source.
func TestAdminSetPasswordRunsItsAuthorizeFirst(t *testing.T) {
	body := funcBody(t, "adminusers.go", "func (s *Store) AdminSetPassword(")
	steps := []string{
		"audit.Commit(ctx, s.pool, s.schema, audit.Mutation{",
		"req.Authorize(ctx, tx)",
		"s.lockUser(ctx, tx, req.Principal)",
		"SET password_hash = $2",
		"updatePublicPassword(ctx, tx, req.Principal, req.Hash)",
	}
	at := -1
	for _, step := range steps {
		i := strings.Index(body, step)
		if i < 0 {
			t.Fatalf("AdminSetPassword has no %q", step)
		}
		if i < at {
			t.Errorf("AdminSetPassword: %q comes before the step ahead of it; want the order %q", step, steps)
		}
		at = i
	}
	if n := strings.Count(body, "req.Authorize(ctx, tx)"); n != 1 {
		t.Errorf("AdminSetPassword runs its Authorize %d times, want once", n)
	}
}
