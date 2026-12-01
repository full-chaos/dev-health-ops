//go:build integration

package riverstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	postgresstore "github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	riverstore "github.com/full-chaos/dev-health-ops/internal/storage/river"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgschema"
)

// The admin cancel hand-off (CHAOS-10014, pgmigrate 0169) in the real role shape: the declared api and domain postures
// go through ApplyPinnedMigrations, and then, on sync_run_cancel_requests, the api role may insert and read a request
// and nothing else, and the domain role may read, claim and close one and nothing else. The readiness diagnostic agrees
// with what the migrator granted for both roles.
func TestSyncRunCancelRequestGrantsAreTheHandOffOnly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer closeInstance(t, instance)
	domainRole, err := containers.RoleName("cancel_grant_domain", instance)
	if err != nil {
		t.Fatal(err)
	}
	queueRole, err := containers.RoleName("cancel_grant_queue", instance)
	if err != nil {
		t.Fatal(err)
	}
	apiRole, err := containers.RoleName("cancel_grant_api", instance)
	if err != nil {
		t.Fatal(err)
	}
	adminPool := openPool(t, ctx, instance.URI)
	defer adminPool.Close()
	defer containers.DropRole(adminPool, domainRole, t.Logf)
	defer containers.DropRole(adminPool, queueRole, t.Logf)
	defer containers.DropRole(adminPool, apiRole, t.Logf)
	createRuntimeRoles(t, ctx, adminPool, domainRole, queueRole)
	const apiPassword = "cancel_grant_api_test_password"
	if _, err := adminPool.Exec(ctx, "CREATE ROLE "+apiRole+" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '"+apiPassword+"'"); err != nil {
		t.Fatal(err)
	}
	pgschema.Apply(ctx, t, adminPool)
	orgID, runID := uuid.New(), uuid.New()
	if _, err := adminPool.Exec(ctx, `INSERT INTO organizations (id, slug, name, tier, managed_by, is_active, created_at, updated_at)
VALUES ($1, 'cancel-grant-org', 'cancel-grant-org', 'community', 'stripe', true, now(), now())`, orgID); err != nil {
		t.Fatal(err)
	}

	posture := postgresstore.APIPosture(false)
	options := riverstore.MigrationOptions{Schema: "river", DomainRole: domainRole, QueueRole: queueRole, APIRole: apiRole}
	for _, table := range posture.RequiredTables {
		options.APIGrants = append(options.APIGrants, riverstore.TableGrant{
			TableName: table.TableName, AllowInsert: table.AllowInsert, AllowUpdate: table.AllowUpdate, AllowDelete: table.AllowDelete,
		})
	}
	for _, column := range posture.ColumnScoped {
		options.APIColumnGrants = append(options.APIColumnGrants, riverstore.ColumnGrant{
			TableName: column.TableName, ColumnName: column.ColumnName, Privilege: column.Privilege,
		})
	}
	options.APISequences = append(options.APISequences, posture.RequiredSequences...)
	if _, err := riverstore.ApplyPinnedMigrations(ctx, adminPool, options); err != nil {
		t.Fatalf("ApplyPinnedMigrations with the declared postures: %v", err)
	}
	for role, rolePosture := range map[string]postgresstore.RolePosture{apiRole: posture, domainRole: postgresstore.DomainPosture()} {
		gaps, err := postgresstore.DiagnoseRolePosture(ctx, adminPool, role, rolePosture)
		if err != nil {
			t.Fatal(err)
		}
		for _, gap := range gaps {
			if gap.TableName == "sync_run_cancel_requests" {
				t.Errorf("%s: the readiness check disagrees with what the migrator granted on sync_run_cancel_requests: %+v", role, gap)
			}
		}
	}
	database := mustDatabaseName(t, instance.URI)

	apiPool := openPool(t, ctx, roleURI(t, instance.URI, apiRole, apiPassword, database))
	defer apiPool.Close()
	requestID := uuid.New()
	insert := `INSERT INTO public.sync_run_cancel_requests (id, org_id, sync_run_id, requested_by, requested_at, status)
VALUES ($1, $2, $3, NULL, now(), 'pending') ON CONFLICT (sync_run_id) WHERE status = 'pending' DO NOTHING`
	if tag, err := apiPool.Exec(ctx, insert, requestID, orgID, runID); err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("the request INSERT as the api role: %v rows %d, want one row", err, tag.RowsAffected())
	}
	if tag, err := apiPool.Exec(ctx, insert, uuid.New(), orgID, runID); err != nil || tag.RowsAffected() != 0 {
		t.Fatalf("a second pending INSERT as the api role: %v rows %d, want it joined (0 rows)", err, tag.RowsAffected())
	}
	var status string
	if err := apiPool.QueryRow(ctx, `SELECT status FROM public.sync_run_cancel_requests WHERE id = $1`, requestID).Scan(&status); err != nil || status != "pending" {
		t.Fatalf("the read-back as the api role: %q %v, want pending", status, err)
	}
	if _, err := apiPool.Exec(ctx, `UPDATE public.sync_run_cancel_requests SET status = 'done', outcome = 'cancelled', completed_at = now() WHERE id = $1`, requestID); !isInsufficientPrivilege(err) {
		t.Errorf("UPDATE as the api role: %v, want 42501", err)
	}
	if _, err := apiPool.Exec(ctx, `DELETE FROM public.sync_run_cancel_requests WHERE id = $1`, requestID); !isInsufficientPrivilege(err) {
		t.Errorf("DELETE as the api role: %v, want 42501", err)
	}

	domainPool := openPool(t, ctx, roleURI(t, instance.URI, domainRole, domainPassword, database))
	defer domainPool.Close()
	claimed := time.Now().UTC().Truncate(time.Microsecond)
	tag, err := domainPool.Exec(ctx, `
UPDATE public.sync_run_cancel_requests AS requests
SET claimed_at = $1, attempts = requests.attempts + 1
FROM (
    SELECT id FROM public.sync_run_cancel_requests
    WHERE status = 'pending' AND (claimed_at IS NULL OR claimed_at < $2)
    ORDER BY requested_at, id
    FOR UPDATE SKIP LOCKED
    LIMIT 20
) AS due
WHERE requests.id = due.id`, claimed, claimed.Add(-time.Minute))
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("the claim as the domain role: %v rows %d, want one row", err, tag.RowsAffected())
	}
	if tag, err := domainPool.Exec(ctx, `UPDATE public.sync_run_cancel_requests SET status = 'done', outcome = 'cancelled', error_code = NULL, completed_at = now()
WHERE id = $1 AND status = 'pending' AND claimed_at = $2`, requestID, claimed); err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("the close as the domain role: %v rows %d, want one row", err, tag.RowsAffected())
	}
	if _, err := domainPool.Exec(ctx, insert, uuid.New(), orgID, uuid.New()); !isInsufficientPrivilege(err) {
		t.Errorf("INSERT as the domain role: %v, want 42501", err)
	}
	if _, err := domainPool.Exec(ctx, `DELETE FROM public.sync_run_cancel_requests WHERE id = $1`, requestID); !isInsufficientPrivilege(err) {
		t.Errorf("DELETE as the domain role: %v, want 42501", err)
	}
}
