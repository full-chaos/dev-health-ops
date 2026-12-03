//go:build integration

package rivermigrate_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/rivermigrate"
	postgresstore "github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgschema"
)

// CHAOS-10867 (PR-3): the api role loses its direct writes on memberships, org_invites and organizations through the real
// command, over the real ops schema, only with AUTH_PROXY_ORG_PROVISIONING and AUTH_USERS_OWNED both on. Writes as the api
// role then fail with SQLSTATE 42501, the writes go-api still makes run, go-api's readiness (the main manifest or the reduced
// one) holds, and an excess grant is named and repaired by the next run. Off again, a migrate run grants the writes back.
func TestMigrateRiverAuthTableGrantsFollowOrgProvisioningAndUsersOwned(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	instance, err := containers.StartPostgresIsolated(ctx)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	admin, err := pgxpool.New(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	pgschema.Apply(ctx, t, admin)

	domain, queue, coordinator, api := randomName(t, "op_domain_"), randomName(t, "op_queue_"), randomName(t, "op_coord_"), randomName(t, "op_api_")
	for _, role := range []string{domain, queue, coordinator, api} {
		if _, err := admin.Exec(ctx, "CREATE ROLE "+role+" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD 'x'"); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		for _, role := range []string{domain, queue, coordinator, api} {
			_, _ = admin.Exec(context.Background(), "DROP OWNED BY "+role)
			_, _ = admin.Exec(context.Background(), "DROP ROLE IF EXISTS "+role)
		}
	})
	migrate := func(provisioning, usersOwned string) (int, string) {
		settings := map[string]string{
			"MIGRATION_DATABASE_URI":          instance.URI,
			"RIVER_DOMAIN_DATABASE_ROLE":      domain,
			"RIVER_QUEUE_DATABASE_ROLE":       queue,
			"RIVER_COORDINATOR_DATABASE_ROLE": coordinator,
			"API_DATABASE_ROLE":               api,
			"AUTH_PROXY_SESSIONS":             "true",
		}
		if provisioning != "" {
			settings["AUTH_PROXY_ORG_PROVISIONING"] = provisioning
		}
		if usersOwned != "" {
			settings["AUTH_USERS_OWNED"] = usersOwned
		}
		var stdout, stderr bytes.Buffer
		lookup := func(key string) (string, bool) { value, ok := settings[key]; return value, ok }
		return rivermigrate.Execute(ctx, "dho", nil, lookup, &stdout, &stderr), stderr.String()
	}
	config, err := pgxpool.ParseConfig(instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.User, config.ConnConfig.Password = api, "x"
	config.MaxConns = 1
	apiPool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(apiPool.Close)

	tableHeld := func(table, privilege string) bool {
		t.Helper()
		var ok bool
		if err := admin.QueryRow(ctx, "SELECT has_table_privilege($1, $2, $3)", api, "public."+table, privilege).Scan(&ok); err != nil {
			t.Fatal(err)
		}
		return ok
	}
	columnHeld := func(table, column, privilege string) bool {
		t.Helper()
		var ok bool
		if err := admin.QueryRow(ctx, "SELECT has_column_privilege($1, $2, $3, $4)", api, "public."+table, column, privilege).Scan(&ok); err != nil {
			t.Fatal(err)
		}
		return ok
	}
	// writes is the api role's INSERT, UPDATE, DELETE table-wide privileges on a table, as "IUD" with "-" for each it lacks.
	writes := func(table string) string {
		t.Helper()
		out := ""
		for _, privilege := range []string{"INSERT", "UPDATE", "DELETE"} {
			if tableHeld(table, privilege) {
				out += privilege[:1]
			} else {
				out += "-"
			}
		}
		return out
	}
	const wide, none = "IUD", "---"
	check := func(label, memberships, invites, organizations string, organizationColumns bool) {
		t.Helper()
		for table, want := range map[string]string{"memberships": memberships, "org_invites": invites, "organizations": organizations} {
			if got := writes(table); got != want {
				t.Errorf("%s: api role table privileges on %s = %s, want %s", label, table, got, want)
			}
		}
		for _, column := range []string{"name", "description", "settings", "tier", "managed_by", "is_active", "onboarding_integration_skipped_at", "updated_at"} {
			if got := columnHeld("organizations", column, "UPDATE"); !got {
				t.Errorf("%s: no UPDATE on organizations.%s", label, column)
			}
		}
		for _, column := range []string{"id", "slug", "stripe_customer_id", "created_at"} {
			if got := columnHeld("organizations", column, "UPDATE"); got != !organizationColumns {
				t.Errorf("%s: UPDATE on organizations.%s = %v, want %v", label, column, got, !organizationColumns)
			}
		}
	}
	refused := func(label, sql string) {
		t.Helper()
		_, err := apiPool.Exec(ctx, sql)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
			t.Errorf("%s: err = %v, want SQLSTATE 42501", label, err)
		}
	}
	runs := func(label, sql string) {
		t.Helper()
		if _, err := apiPool.Exec(ctx, sql); err != nil {
			t.Errorf("%s: %v", label, err)
		}
	}
	base := postgresstore.APIPostureFor(true, false)
	accepted := postgresstore.AcceptReducedOrgAuthGrant(base)
	ready := func(label string, posture postgresstore.RolePosture, want bool) {
		t.Helper()
		err := postgresstore.CheckRolePosture(ctx, apiPool, api, "river", posture)
		if (err == nil) != want {
			t.Errorf("%s: CheckRolePosture = %v, want ok=%v", label, err, want)
		}
	}
	noGaps := func(label string, posture postgresstore.RolePosture) {
		t.Helper()
		gaps, err := postgresstore.DiagnoseRolePosture(ctx, apiPool, api, posture)
		if err != nil {
			t.Fatalf("%s: diagnose: %v", label, err)
		}
		if len(gaps) != 0 {
			t.Errorf("%s: live grants disagree with the declared posture: %v", label, gaps)
		}
	}
	run := func(label, provisioning, usersOwned string) {
		t.Helper()
		if code, stderr := migrate(provisioning, usersOwned); code != cli.ExitOK {
			t.Fatalf("%s: exit %d\n%s", label, code, stderr)
		}
	}

	run("both unset", "", "")
	check("both unset", wide, wide, wide, false)
	ready("both unset, main", base, true)
	ready("both unset, accepting both", accepted, true)
	ready("both unset, the reduced manifest alone", accepted.AlsoAccepted[0], false)
	noGaps("both unset", base)

	run("provisioning only", "true", "")
	check("provisioning only", wide, wide, wide, false)
	run("users owned only", "", "true")
	check("users owned only", wide, wide, wide, false)
	run("provisioning off, users owned on", "false", "true")
	check("provisioning off", wide, wide, wide, false)

	run("both on", "true", "true")
	check("both on", none, "--D", "--D", true)
	ready("both on, accepting both (go-api's readiness)", accepted, true)
	ready("both on, the main manifest alone", base, false)
	ready("both on, the reduced manifest alone", accepted.AlsoAccepted[0], true)
	noGaps("both on", accepted.AlsoAccepted[0])
	refused("both on: insert memberships", "INSERT INTO memberships (id) VALUES (gen_random_uuid())")
	refused("both on: update memberships", "UPDATE memberships SET role = role WHERE false")
	refused("both on: delete memberships", "DELETE FROM memberships WHERE false")
	refused("both on: insert org_invites", "INSERT INTO org_invites (id) VALUES (gen_random_uuid())")
	refused("both on: update org_invites", "UPDATE org_invites SET status = status WHERE false")
	refused("both on: insert organizations", "INSERT INTO organizations (id) VALUES (gen_random_uuid())")
	refused("both on: update organizations.slug", "UPDATE organizations SET slug = slug WHERE false")
	refused("both on: update organizations.slug with a granted column", "UPDATE organizations SET name = name, slug = slug WHERE false")
	runs("both on: update the 8 organizations columns", "UPDATE organizations SET name = name, description = description, settings = settings, tier = tier, "+
		"managed_by = managed_by, is_active = is_active, onboarding_integration_skipped_at = onboarding_integration_skipped_at, updated_at = updated_at WHERE false")
	runs("both on: delete org_invites", "DELETE FROM org_invites WHERE false")
	runs("both on: delete organizations", "DELETE FROM organizations WHERE false")
	runs("both on: read memberships", "SELECT id FROM memberships WHERE false")
	// The org purge locks the organization row only: every row-lock strength needs UPDATE on a column of the locked table, which the
	// role holds on organizations (8 columns) and no longer on org_invites and memberships.
	runs("both on: purge lock organizations", "SELECT 1 FROM organizations WHERE false FOR NO KEY UPDATE")
	for _, table := range []string{"org_invites", "memberships"} {
		for _, strength := range []string{"FOR UPDATE", "FOR NO KEY UPDATE", "FOR SHARE", "FOR KEY SHARE"} {
			refused("both on: "+strength+" on "+table, "SELECT 1 FROM "+table+" WHERE false "+strength)
		}
	}
	runs("both on: count memberships", "SELECT count(*) FROM memberships WHERE false")

	if _, err := admin.Exec(ctx, "GRANT INSERT ON TABLE public.memberships TO "+api); err != nil {
		t.Fatal(err)
	}
	ready("excess INSERT on memberships", accepted, false)
	run("both on, repair", "true", "true")
	check("both on, repaired", none, "--D", "--D", true)
	ready("both on, repaired", accepted, true)

	if code, stderr := migrate("yes", "true"); code != 1 || !strings.Contains(stderr, "AUTH_PROXY_ORG_PROVISIONING") {
		t.Fatalf("an unparsable provisioning switch: exit %d, stderr:\n%s", code, stderr)
	}
	if code, stderr := migrate("true", "1"); code != 1 || !strings.Contains(stderr, "AUTH_USERS_OWNED") {
		t.Fatalf("an unparsable users owned switch: exit %d, stderr:\n%s", code, stderr)
	}
	check("after refused runs", none, "--D", "--D", true)

	run("provisioning off again (rollback)", "false", "true")
	check("rollback", wide, wide, wide, false)
	ready("rollback, main", base, true)
	ready("rollback, accepting both", accepted, true)
	noGaps("rollback", base)
}
