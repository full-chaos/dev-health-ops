//go:build integration

package postgres

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/jackc/pgx/v5/pgxpool"
)

// domainPostureFor is domainPosture() cut down to the named tables, so a venue
// holding only those tables can be judged by the real declared rows.
func domainPostureFor(tables ...string) RolePosture {
	keep := map[string]bool{}
	for _, table := range tables {
		keep[table] = true
	}
	var posture RolePosture
	for _, table := range domainPosture().RequiredTables {
		if keep[table.TableName] {
			posture.RequiredTables = append(posture.RequiredTables, table)
		}
	}
	for _, column := range domainPosture().ColumnScoped {
		if keep[column.TableName] {
			posture.ColumnScoped = append(posture.ColumnScoped, column)
		}
	}
	return posture
}

// CHAOS-4215: readiness accepts the domain role on sync_configurations (SELECT plus UPDATE of the four last_sync_*
// columns) only when it holds exactly that, and refuses the table-wide UPDATE the role held before.
func TestDomainPostureRefusesAWiderSyncConfigurationGrant(t *testing.T) {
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
		password = "sync_config_posture_password"
		schema   = "sync_config_river"
	)
	role, err := containers.RoleName("sync_config_posture_role", instance)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { containers.DropRole(admin, role, t.Logf) })
	for _, statement := range []string{
		"REVOKE TEMPORARY ON DATABASE " + dbName + " FROM PUBLIC",
		"REVOKE CREATE ON SCHEMA public FROM PUBLIC",
		"CREATE ROLE " + role + " LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '" + password + "'",
		"GRANT CONNECT ON DATABASE " + dbName + " TO " + role,
		"GRANT USAGE ON SCHEMA public TO " + role,
		"CREATE SCHEMA " + schema,
		`CREATE TABLE public.sync_configurations (
			id uuid PRIMARY KEY, org_id text NOT NULL, name text NOT NULL, provider text NOT NULL,
			sync_targets json NOT NULL, sync_options json NOT NULL, is_active boolean NOT NULL,
			last_sync_at timestamptz, last_sync_success boolean, last_sync_error text, last_sync_stats json,
			created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL, parent_id uuid, integration_id uuid,
			source_id uuid, planner_managed boolean NOT NULL)`,
		"GRANT SELECT ON TABLE public.sync_configurations TO " + role,
		"GRANT UPDATE (last_sync_at, last_sync_success, last_sync_error, last_sync_stats) ON TABLE public.sync_configurations TO " + role,
	} {
		if _, err := admin.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	posture := domainPostureFor("sync_configurations")
	roleConn := connectAs(t, ctx, instance.URI, role, password)

	if err := CheckRolePosture(ctx, roleConn, role, schema, posture); err != nil {
		t.Fatalf("the narrowed grants are refused by the domain posture rows: %v", err)
	}
	if gaps, err := DiagnoseRolePosture(ctx, admin, role, posture); err != nil || len(gaps) != 0 {
		t.Fatalf("diagnose on the narrowed grants = %v, %v, want no gaps", gaps, err)
	}

	for _, scenario := range []struct {
		name, apply, revert, diagnoseNames string
	}{
		{name: "table-wide UPDATE on sync_configurations (the grant before CHAOS-4215)",
			apply: "GRANT UPDATE ON TABLE public.sync_configurations TO " + role,
			// Revoking the table-wide UPDATE also revokes every column UPDATE, so the revert grants them back.
			revert: "DO $$ BEGIN REVOKE UPDATE ON TABLE public.sync_configurations FROM " + role + "; " +
				"GRANT UPDATE (last_sync_at, last_sync_success, last_sync_error, last_sync_stats) ON TABLE public.sync_configurations TO " + role + "; END $$",
			diagnoseNames: "UPDATE"},
		{name: "UPDATE on sync_targets",
			apply:         "GRANT UPDATE (sync_targets) ON TABLE public.sync_configurations TO " + role,
			revert:        "REVOKE UPDATE (sync_targets) ON TABLE public.sync_configurations FROM " + role,
			diagnoseNames: "sync_targets"},
		{name: "UPDATE on is_active via PUBLIC",
			apply:         "GRANT UPDATE (is_active) ON TABLE public.sync_configurations TO PUBLIC",
			revert:        "REVOKE UPDATE (is_active) ON TABLE public.sync_configurations FROM PUBLIC",
			diagnoseNames: "is_active"},
		{name: "a last_sync column UPDATE revoked",
			apply:         "REVOKE UPDATE (last_sync_stats) ON TABLE public.sync_configurations FROM " + role,
			revert:        "GRANT UPDATE (last_sync_stats) ON TABLE public.sync_configurations TO " + role,
			diagnoseNames: "last_sync_stats"},
	} {
		scenario := scenario
		t.Run(scenario.name, func(t *testing.T) {
			if _, err := admin.Exec(ctx, scenario.apply); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if _, err := admin.Exec(ctx, scenario.revert); err != nil {
					t.Errorf("revert %q: %v", scenario.revert, err)
				}
			})
			if err := CheckRolePosture(ctx, roleConn, role, schema, posture); err == nil {
				t.Fatal("readiness authorized a grant wider or narrower than the domain posture declares")
			}
			gaps, err := DiagnoseRolePosture(ctx, admin, role, posture)
			if err != nil {
				t.Fatal(err)
			}
			var rendered []string
			for _, gap := range gaps {
				rendered = append(rendered, gap.String())
			}
			if !strings.Contains(strings.Join(rendered, "\n"), scenario.diagnoseNames) {
				t.Fatalf("diagnostic gaps %q do not name %q", rendered, scenario.diagnoseNames)
			}
		})
	}
	if err := CheckRolePosture(ctx, roleConn, role, schema, posture); err != nil {
		t.Fatalf("readiness did not recover after the scenarios were reverted: %v", err)
	}
}
