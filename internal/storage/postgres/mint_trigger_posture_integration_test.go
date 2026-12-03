//go:build integration

package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// mintTriggerFunctionArms runs the roll arms against one login that holds its role's shipped grants. accepted is the
// readiness check of a binary with AcceptMintTriggerFunctionGrant; before is the check of a binary without it (a pod from
// before CHAOS-14827). The function is created the way its migration will create it: SECURITY DEFINER, PUBLIC revoked.
func mintTriggerFunctionArms(t *testing.T, ctx context.Context, admin *pgxpool.Pool, role string, accepted, before func() error) {
	t.Helper()
	exec := func(statements ...string) {
		t.Helper()
		for _, statement := range statements {
			if _, err := admin.Exec(ctx, statement); err != nil {
				t.Fatalf("%s: %v", statement, err)
			}
		}
	}
	ready := func(arm string, check func() error, want bool) {
		t.Helper()
		err := check()
		if want && err != nil {
			t.Errorf("%s: readiness refused: %v", arm, err)
		}
		if !want && !errors.Is(err, ErrPostureRefused) {
			t.Errorf("%s: readiness error = %v, want ErrPostureRefused", arm, err)
		}
	}
	function := "public." + MintSyncManualTriggerFunction
	ready("today's grants, no function", accepted, true)
	ready("today's grants, no function, binary before the change", before, true)

	exec(definerShellStatements(RolePosture{RequiredFunctions: []string{MintSyncManualTriggerFunction}})...)
	exec("GRANT EXECUTE ON FUNCTION " + function + " TO " + role)
	ready("today's grants plus EXECUTE on the function", accepted, true)
	ready("today's grants plus EXECUTE on the function, binary before the change", before, false)

	exec("GRANT EXECUTE ON FUNCTION " + function + " TO " + role + " WITH GRANT OPTION")
	ready("EXECUTE with grant option", accepted, false)
	exec("REVOKE GRANT OPTION FOR EXECUTE ON FUNCTION " + function + " FROM " + role)
	ready("grant option revoked", accepted, true)

	exec("GRANT EXECUTE ON FUNCTION " + function + " TO PUBLIC")
	ready("EXECUTE held by PUBLIC", accepted, false)
	exec("REVOKE EXECUTE ON FUNCTION " + function + " FROM PUBLIC")

	exec(
		"CREATE FUNCTION public.mint_sync_manual_trigger_other(text) RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS 'SELECT false'",
		"REVOKE ALL ON FUNCTION public.mint_sync_manual_trigger_other(text) FROM PUBLIC",
		"GRANT EXECUTE ON FUNCTION public.mint_sync_manual_trigger_other(text) TO "+role,
	)
	ready("EXECUTE on another definer function", accepted, false)
	exec("REVOKE EXECUTE ON FUNCTION public.mint_sync_manual_trigger_other(text) FROM " + role)
	ready("back to today's grants plus the function", accepted, true)
}

// CHAOS-14827: the coordinator login holds the grants the River migration emits for it. Readiness of this binary stays
// ready when a later hook adds EXECUTE on the manual-trigger function; readiness of a binary without the change refuses it.
func TestCoordinatorReadinessAcceptsTheMintTriggerFunctionGrant(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, uri, roles := startGrantHarness(t, ctx)
	coordinator := connectAs(t, ctx, uri, roles.coordinator, grantCoordinatorPass)
	mintTriggerFunctionArms(t, ctx, admin, roles.coordinator,
		func() error { return CheckCoordinatorAuthorization(ctx, coordinator, roles.coordinator, grantSchema) },
		func() error {
			return CheckRolePosture(ctx, coordinator, roles.coordinator, grantSchema, coordinatorPosture())
		},
	)
}

// CHAOS-14827: the api login holds its full shipped manifest (the same bootstrap the api readiness cells use). go-api's
// readiness manifest (AcceptMintTriggerFunctionGrant over APIPostureFor, as apiPostureFor builds it) stays ready when a
// later hook adds EXECUTE on the manual-trigger function; the manifest without the change refuses it.
func TestAPIReadinessAcceptsTheMintTriggerFunctionGrant(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closePostgresInstanceInternal(t, instance) })
	dbName, err := containers.DatabaseName(instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	role, err := containers.RoleName(apiAuthorizationRole+"_mint", instance)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := pgxpool.New(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	t.Cleanup(func() { containers.DropRole(admin, role, t.Logf) })
	bootstrapAPIRole(t, ctx, admin, dbName, role)
	acrEntitlementTables(t, ctx, admin, role)
	externalIngestTables(t, ctx, admin, role)
	api := connectAs(t, ctx, instance.URI, role, apiAuthorizationPass)
	mintTriggerFunctionArms(t, ctx, admin, role,
		func() error {
			return CheckRolePosture(ctx, api, role, grantSchema, AcceptMintTriggerFunctionGrant(APIPostureFor(false, false)))
		},
		func() error { return CheckAPIAuthorization(ctx, api, role, grantSchema, false) },
	)
}
