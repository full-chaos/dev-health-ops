//go:build integration

package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

var orgAuthTables = map[string]bool{"memberships": true, "org_invites": true, "organizations": true}

// cutToOrgAuthTables is a posture reduced to the three auth tables and what it declares about them, so the cells judge the
// shipped entries on a three-table catalog.
func cutToOrgAuthTables(t *testing.T, posture RolePosture) RolePosture {
	t.Helper()
	cut := posture
	cut.RequiredTables, cut.ColumnScoped = nil, nil
	for _, table := range posture.RequiredTables {
		if orgAuthTables[table.TableName] {
			cut.RequiredTables = append(cut.RequiredTables, table)
		}
	}
	for _, column := range posture.ColumnScoped {
		if orgAuthTables[column.TableName] {
			cut.ColumnScoped = append(cut.ColumnScoped, column)
		}
	}
	if len(cut.RequiredTables) != 3 {
		t.Fatalf("the posture declares %d of the 3 auth tables", len(cut.RequiredTables))
	}
	cut.RetiredTables, cut.RetiredColumns, cut.RetiredTableUpdates, cut.RequiredSequences, cut.RequiredFunctions = nil, nil, nil, nil, nil
	cut.AlsoAccepted = nil
	for _, other := range posture.AlsoAccepted {
		cut.AlsoAccepted = append(cut.AlsoAccepted, cutToOrgAuthTables(t, other))
	}
	return cut
}

// CHAOS-10867 (PR-2): while the org provisioning switch is on, go-api's readiness holds the api login ready on the wide grant
// of memberships, org_invites and organizations (the running River hook's) or on the reduced grant (no INSERT or UPDATE on
// memberships and org_invites, no INSERT and no table UPDATE on organizations, UPDATE on its 8 columns), and refuses a mix of
// the two and every other grant. The grants are made by a NOSUPERUSER owner login, as the River hook makes them on prod.
func TestAPIPostureAcceptsTheWideOrReducedAuthTableGrantAndNothingBetween(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer closeCancel()
		if err := instance.Close(closeCtx); err != nil {
			t.Errorf("terminate PostgreSQL: %v", err)
		}
	})
	admin, err := pgxpool.New(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	dbName, err := containers.DatabaseName(instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	const (
		apiPassword   = "org_reduced_api_password"
		ownerPassword = "org_reduced_owner_password"
		schema        = "org_reduced_river"
	)
	api, err := containers.RoleName("org_reduced_api", instance)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := containers.RoleName("org_reduced_owner", instance)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { containers.DropRole(admin, api, t.Logf) })
	t.Cleanup(func() { containers.DropRole(admin, owner, t.Logf) })
	exec := func(t *testing.T, pool *pgxpool.Pool, statements ...string) {
		t.Helper()
		for _, statement := range statements {
			if _, err := pool.Exec(ctx, statement); err != nil {
				t.Fatalf("%s: %v", statement, err)
			}
		}
	}
	exec(t, admin,
		"REVOKE TEMPORARY ON DATABASE "+dbName+" FROM PUBLIC",
		"REVOKE CREATE ON SCHEMA public FROM PUBLIC",
		"CREATE ROLE "+api+" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '"+apiPassword+"'",
		"CREATE ROLE "+owner+" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '"+ownerPassword+"'",
		"GRANT CONNECT ON DATABASE "+dbName+" TO "+api,
		"GRANT CONNECT ON DATABASE "+dbName+" TO "+owner,
		"GRANT USAGE ON SCHEMA public TO "+api,
		"GRANT USAGE, CREATE ON SCHEMA public TO "+owner,
		"CREATE SCHEMA "+schema,
	)
	ownerConn := connectAs(t, ctx, instance.URI, owner, ownerPassword)
	apiConn := connectAs(t, ctx, instance.URI, api, apiPassword)
	accepted := cutToOrgAuthTables(t, AcceptReducedOrgAuthGrant(APIPostureFor(true, true)))
	if len(accepted.AlsoAccepted) != 1 {
		t.Fatalf("the accepted posture holds %d other manifests, want 1", len(accepted.AlsoAccepted))
	}
	mainOnly := accepted
	mainOnly.AlsoAccepted = nil

	const (
		wide = "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public.memberships, public.org_invites, public.organizations TO "
		// the reduced grant: memberships read only, org_invites read and delete, organizations read, delete and 8 columns
		reducedTables = "GRANT SELECT ON TABLE public.memberships TO "
	)
	reduced := func(columns string) []string {
		return []string{
			reducedTables + api,
			"GRANT SELECT, DELETE ON TABLE public.org_invites, public.organizations TO " + api,
			"GRANT UPDATE (" + columns + ") ON TABLE public.organizations TO " + api,
		}
	}
	const eightColumns = "name, description, settings, tier, managed_by, is_active, onboarding_integration_skipped_at, updated_at"
	for _, cell := range []struct {
		name   string
		grants []string
		ready  bool
	}{
		{name: "wide grant (the running hook's)", grants: []string{wide + api}, ready: true},
		{name: "reduced grant (the later hook's)", grants: reduced(eightColumns), ready: true},
		{name: "reduced grant plus INSERT on memberships", grants: append(reduced(eightColumns), "GRANT INSERT ON TABLE public.memberships TO "+api)},
		{name: "reduced grant plus UPDATE on org_invites", grants: append(reduced(eightColumns), "GRANT UPDATE ON TABLE public.org_invites TO "+api)},
		{name: "reduced grant plus INSERT on organizations", grants: append(reduced(eightColumns), "GRANT INSERT ON TABLE public.organizations TO "+api)},
		{name: "reduced grant plus UPDATE on slug", grants: reduced(eightColumns + ", slug")},
		{name: "reduced grant with one UPDATE column missing", grants: reduced("name, description, settings, tier, managed_by, is_active, onboarding_integration_skipped_at")},
		{name: "reduced grant without DELETE on organizations", grants: []string{reducedTables + api, "GRANT SELECT, DELETE ON TABLE public.org_invites TO " + api,
			"GRANT SELECT ON TABLE public.organizations TO " + api, "GRANT UPDATE (" + eightColumns + ") ON TABLE public.organizations TO " + api}},
		{name: "memberships reduced, organizations wide", grants: []string{reducedTables + api, "GRANT SELECT, DELETE ON TABLE public.org_invites TO " + api,
			"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public.organizations TO " + api}},
		{name: "memberships wide, organizations reduced", grants: []string{"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public.memberships TO " + api,
			"GRANT SELECT, DELETE ON TABLE public.org_invites, public.organizations TO " + api, "GRANT UPDATE (" + eightColumns + ") ON TABLE public.organizations TO " + api}},
		{name: "read only", grants: []string{"GRANT SELECT ON TABLE public.memberships, public.org_invites, public.organizations TO " + api}},
		{name: "wide grant plus a grant option on UPDATE", grants: []string{wide + api, "GRANT UPDATE ON TABLE public.memberships TO " + api + " WITH GRANT OPTION"}},
	} {
		t.Run(cell.name, func(t *testing.T) {
			exec(t, ownerConn,
				"CREATE TABLE public.memberships (id uuid PRIMARY KEY, user_id uuid, org_id uuid, role text, created_at timestamptz)",
				"CREATE TABLE public.org_invites (id uuid PRIMARY KEY, status text)",
				"CREATE TABLE public.organizations (id uuid PRIMARY KEY, slug text, stripe_customer_id text, name text, description text, settings text, "+
					"tier text, managed_by text, is_active boolean, onboarding_integration_skipped_at timestamptz, updated_at timestamptz)",
			)
			t.Cleanup(func() {
				if _, err := ownerConn.Exec(ctx, "DROP TABLE IF EXISTS public.memberships, public.org_invites, public.organizations"); err != nil {
					t.Errorf("drop: %v", err)
				}
			})
			exec(t, ownerConn, cell.grants...)
			err := CheckRolePosture(ctx, apiConn, api, schema, accepted)
			if got := err == nil; got != cell.ready {
				t.Errorf("ready with both manifests = %v (%v), want %v", got, err, cell.ready)
			}
			// The main manifest alone: the reduced grant is refused, which is what AlsoAccepted changes.
			err = CheckRolePosture(ctx, apiConn, api, schema, mainOnly)
			wantMain := cell.name == "wide grant (the running hook's)"
			if got := err == nil; got != wantMain {
				t.Errorf("ready with the main manifest alone = %v (%v), want %v", got, err, wantMain)
			}
		})
	}
}
