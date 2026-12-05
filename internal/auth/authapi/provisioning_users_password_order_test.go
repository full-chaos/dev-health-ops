package authapi

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"testing"

	"github.com/google/uuid"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/full-chaos/dev-health-ops/internal/audit"
	"github.com/full-chaos/dev-health-ops/internal/auth/requestid"
	"github.com/full-chaos/dev-health-ops/internal/auth/session"
)

// orderLog is the order of the platform role locks and the actor rule reads made on a write's transaction.
type orderLog struct{ steps []string }

// orderRoles is the fixture's platform role store with its locks recorded.
type orderRoles struct {
	*fakePlatformRoles
	log *orderLog
}

func (o orderRoles) LockWrites(ctx context.Context, tx audit.TxOps) error {
	o.log.steps = append(o.log.steps, "lock")
	return o.fakePlatformRoles.LockWrites(ctx, tx)
}

func (o orderRoles) LockWritesShared(ctx context.Context, tx audit.TxOps) error {
	o.log.steps = append(o.log.steps, "lock_shared")
	return o.fakePlatformRoles.LockWritesShared(ctx, tx)
}

// orderUsers is the fixture's users with the actor rule's reads on a transaction recorded.
type orderUsers struct {
	*fakeProvUsers
	log *orderLog
}

func (o orderUsers) StateOn(ctx context.Context, q session.Queryer, id uuid.UUID) (UserState, bool, error) {
	if _, tx := q.(audit.TxOps); tx {
		o.log.steps = append(o.log.steps, "actor_rule")
	}
	return o.fakeProvUsers.StateOn(ctx, q, id)
}

// noVerifierUsersAdmin is the fixture's user-admin store where the actor none has no auth.users verifier: the store's
// VerifyAdminPassword answers false for it whatever password is sent (identity.Store.VerifyAdminPassword).
type noVerifierUsersAdmin struct {
	*fakeUsersAdmin
	none uuid.UUID
}

func (n noVerifierUsersAdmin) VerifyAdminPassword(ctx context.Context, actor uuid.UUID, password string) (bool, error) {
	if actor == n.none {
		return false, nil
	}
	return n.fakeUsersAdmin.VerifyAdminPassword(ctx, actor, password)
}

// usersRoutesOver serves f's user-admin routes over the given stores (f's workload bearer, f's rows).
func usersRoutesOver(t *testing.T, f *provFixture, users ProvisioningUsers, admin UsersAdmin, roles PlatformRoles) *http.ServeMux {
	t.Helper()
	routes, err := UsersAdminRoutes(ProvisioningDeps{Users: users, Reader: noRows{}, Organizations: f.orgs,
		ProfileRows:      docWithRows(t, append([]string{PatternOrgRename}, usersAdminPaths...)...),
		UsersAdminStores: UsersAdminStores{UsersAdmin: admin, PlatformRoles: roles}, Workload: f.w.workload,
		Logger: slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)),
		Meter:  sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewManualReader())).Meter("test")})
	if err != nil {
		t.Fatal(err)
	}
	if len(routes) == 0 {
		t.Fatal("no user-admin route mounted")
	}
	mux := http.NewServeMux()
	for _, route := range routes {
		mux.Handle(route.Method+" "+route.Pattern, requestid.Middleware(route.Handler))
	}
	f.mux = mux
	return mux
}

// CHAOS-13357 (the deleted go-api cell internal/apiservice/admin/actor_lookup_projection_test.go
// TestSetUserPasswordActingAdminWithoutPasswordHashKeepsThe403): an acting admin with no verifier (no auth.users
// password hash, no local login) is refused admin_password_invalid (go-api's forward answers 403 "Admin password
// verification failed") and nothing is written, even when the body carries the password another admin holds.
// The store's own answer for an actor with no verifier (false, no error) is pinned by the integration cell
// TestVerifyAdminPasswordOfAnActorWithNoVerifierIsFalse in internal/auth/identity.
func TestUsersPasswordActorWithNoVerifierIsRefusedWithNoWrite(t *testing.T) {
	t.Parallel()
	f := newUsersAdminFixture(t)
	usersRoutesOver(t, f, f.users, noVerifierUsersAdmin{fakeUsersAdmin: f.usersAdmin, none: f.super}, f.roles)
	body := encode(map[string]any{"actor_principal_id": f.super.String(), "principal_id": f.target.String(),
		"admin_password": usersAdminFixturePassword, "password_hash": testHash(t, "a new long password 2")})
	expectRefusal(t, f.post(usersPasswordPath, body, nil), http.StatusForbidden, reasonAdminPasswordInvalidLiteral)
	if f.usersAdmin.calls != 0 || f.roles.locks+f.roles.sharedLocks != 0 {
		t.Fatalf("store writes %d, platform role locks %d; want no write and no lock for an actor with no verifier",
			f.usersAdmin.calls, f.roles.locks+f.roles.sharedLocks)
	}
}

// CHAOS-13357 (the deleted go-api race subtest "password set" of internal/apiservice/admin/
// superuser_race_integration_test.go TestASuperuserGrantCannotLandBetweenTheGuardAndTheWrite): the password set takes
// the platform role write lock (shared: it changes no platform role, and a grant takes it exclusively) on the
// write's transaction BEFORE the actor rule reads the actor there, so a superuser grant cannot land between the
// guard and the write. The executed race is integration-only; this cell pins the order of the two steps.
func TestUsersPasswordTakesThePlatformRoleLockBeforeTheActorRule(t *testing.T) {
	t.Parallel()
	f := newUsersAdminFixture(t)
	log := &orderLog{}
	usersRoutesOver(t, f, orderUsers{fakeProvUsers: f.users, log: log}, f.usersAdmin, orderRoles{fakePlatformRoles: f.roles, log: log})
	body := encode(map[string]any{"actor_principal_id": f.super.String(), "principal_id": f.target.String(),
		"admin_password": usersAdminFixturePassword, "password_hash": testHash(t, "a new long password 2")})
	if response := f.post(usersPasswordPath, body, nil); response.Code != http.StatusOK {
		t.Fatalf("set password: %d %s, want 200", response.Code, response.Body)
	}
	if f.usersAdmin.calls != 1 {
		t.Fatalf("store writes %d, want 1", f.usersAdmin.calls)
	}
	if len(log.steps) != 2 || log.steps[0] != "lock_shared" || log.steps[1] != "actor_rule" {
		t.Fatalf("steps on the write's transaction %v, want [lock_shared actor_rule]: the lock before the actor rule", log.steps)
	}
}
