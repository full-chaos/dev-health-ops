//go:build integration

package identity

import (
	"context"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/audit"
)

// CHAOS-13357 (the deleted go-api cell internal/apiservice/admin/actor_lookup_projection_test.go
// TestSetUserPasswordActingAdminWithoutPasswordHashKeepsThe403): an acting admin with no auth.users verifier (a user
// created with no password) is a mismatch, not an error, so the password route answers admin_password_invalid (go-api
// 403 "Admin password verification failed"), never a 500. The control, an admin with a verifier, matches its password.
func TestVerifyAdminPasswordOfAnActorWithNoVerifierIsFalse(t *testing.T) {
	e := getEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	none := func(context.Context, audit.TxOps) error { return nil }
	actor := e.seedUser(t, ctx, uniqueEmail("noverifier-actor"), true, true)
	e.project(t, ctx, actor)
	bare, err := e.owned.AdminCreateUser(ctx, AdminCreateRequest{Email: uniqueEmail("noverifier"), Actor: actor, Authorize: none})
	if err != nil {
		t.Fatal(err)
	}
	if n := e.count(t, ctx, `SELECT count(*) FROM auth.users WHERE principal_id = $1 AND password_hash IS NULL`, bare.ID); n != 1 {
		t.Fatalf("auth.users rows with no verifier for the bare admin = %d, want 1", n)
	}
	for _, password := range []string{"", "any-admin-password-1"} {
		match, err := e.owned.VerifyAdminPassword(ctx, bare.ID, password)
		if err != nil || match {
			t.Fatalf("VerifyAdminPassword of an actor with no verifier (password %q) = %v, %v; want false, nil", password, match, err)
		}
	}
	const material = "noverifier-control-material"
	holder, err := e.owned.AdminCreateUser(ctx, AdminCreateRequest{Email: uniqueEmail("verifier"), PasswordHash: bcryptFor(t, material),
		Actor: actor, Authorize: none})
	if err != nil {
		t.Fatal(err)
	}
	if match, err := e.owned.VerifyAdminPassword(ctx, holder.ID, material); err != nil || !match {
		t.Fatalf("VerifyAdminPassword of an actor with a verifier = %v, %v; want true, nil", match, err)
	}
}
