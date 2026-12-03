//go:build integration

package postgres

import (
	"context"
	"strings"
	"testing"
	"time"

	riverstore "github.com/full-chaos/dev-health-ops/internal/storage/river"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// mintTriggerHookOptions is the River grant step for the coordinator (the harness's own derivation) and the api role
// (derived from APIPostureFor the way internal/rivermigrate derives it). A table the harness does not create is skipped
// by the step's to_regclass guard; the EXECUTE grant on the manual-trigger function is what this file measures.
func mintTriggerHookOptions(roles grantRoleNames, apiRole string) riverstore.MigrationOptions {
	options := grantHarnessOptions(roles)
	api := APIPostureFor(false, false)
	options.APIRole = apiRole
	for _, table := range api.RequiredTables {
		options.APIGrants = append(options.APIGrants, riverstore.TableGrant{
			TableName: table.TableName, AllowInsert: table.AllowInsert, AllowUpdate: table.AllowUpdate, AllowDelete: table.AllowDelete,
		})
	}
	for _, column := range api.ColumnScoped {
		options.APIColumnGrants = append(options.APIColumnGrants, riverstore.ColumnGrant{
			TableName: column.TableName, ColumnName: column.ColumnName, Privilege: column.Privilege,
		})
	}
	options.APISequences = append([]string(nil), api.RequiredSequences...)
	options.APIFunctions = append([]string(nil), api.RequiredFunctions...)
	return options
}

// CHAOS-10161: the River grant step gives the api and coordinator roles EXECUTE on the manual-trigger function after
// its REVOKE of every public function, so the grant survives every run of the step: after two more runs both roles
// still hold it (no grant option), PUBLIC, the domain role and the queue role do not, the coordinator's readiness
// accepts the result, the domain and queue logins are refused at the database, and the coordinator login may call it.
func TestMintTriggerFunctionExecuteSurvivesTwoHookRuns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, uri, roles := startGrantHarness(t, ctx)
	apiRole := strings.Replace(roles.coordinator, "grant_coordinator_runtime", "grant_mint_api", 1)
	if apiRole == roles.coordinator {
		t.Fatalf("cannot derive an api role name from %q", roles.coordinator)
	}
	t.Cleanup(func() { containers.DropRole(admin, apiRole, t.Logf) })
	function := "public." + MintSyncManualTriggerFunction
	var exists bool
	if err := admin.QueryRow(ctx, "SELECT to_regprocedure($1) IS NOT NULL", function).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	setup := []string{"CREATE ROLE " + apiRole + " LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS"}
	if !exists {
		setup = append(setup, definerShellStatements(RolePosture{RequiredFunctions: []string{MintSyncManualTriggerFunction}})...)
	}
	for _, statement := range setup {
		if _, err := admin.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	for run := 1; run <= 2; run++ {
		if _, err := riverstore.ApplyPinnedMigrations(ctx, admin, mintTriggerHookOptions(roles, apiRole)); err != nil {
			t.Fatalf("hook run %d: %v", run, err)
		}
	}
	for role, want := range map[string]bool{roles.coordinator: true, apiRole: true, roles.domain: false, roles.queue: false} {
		var held bool
		if err := admin.QueryRow(ctx, "SELECT has_function_privilege($1, $2, 'EXECUTE')", role, function).Scan(&held); err != nil {
			t.Fatal(err)
		}
		if held != want {
			t.Errorf("after two hook runs %s holds EXECUTE = %v, want %v", role, held, want)
		}
	}
	var public, grantable int
	if err := admin.QueryRow(ctx, `
SELECT count(*) FILTER (WHERE entry.grantee = 0), count(*) FILTER (WHERE entry.is_grantable)
FROM pg_catalog.pg_proc AS procedure
CROSS JOIN LATERAL pg_catalog.aclexplode(procedure.proacl) AS entry
WHERE procedure.oid = to_regprocedure($1)`, function).Scan(&public, &grantable); err != nil {
		t.Fatal(err)
	}
	if public != 0 || grantable != 0 {
		t.Errorf("the function's ACL holds %d PUBLIC and %d grantable entries, want none", public, grantable)
	}
	coordinator := connectAs(t, ctx, uri, roles.coordinator, grantCoordinatorPass)
	if err := CheckCoordinatorAuthorization(ctx, coordinator, roles.coordinator, grantSchema); err != nil {
		t.Errorf("coordinator readiness refused the grants of two hook runs: %v", err)
	}
	call := "SELECT " + function[:strings.IndexByte(function, '(')] + "(NULL::text, NULL::uuid, NULL::uuid, NULL::text, NULL::text, " +
		"NULL::timestamptz, NULL::text, NULL::timestamptz, NULL::timestamptz, NULL::text[], NULL::text[], NULL::text, NULL::text)"
	for _, login := range []struct{ role, password string }{{roles.domain, grantDomainPass}, {roles.queue, grantQueuePass}} {
		if err := execInRolledBackTransaction(t, ctx, connectAs(t, ctx, uri, login.role, login.password), call); !isInsufficientPrivilege(err) {
			t.Errorf("%s calling the function: err %v, want 42501", login.role, err)
		}
	}
	if err := execInRolledBackTransaction(t, ctx, coordinator, call); isInsufficientPrivilege(err) {
		t.Errorf("the coordinator may not call the function: %v", err)
	}
}
