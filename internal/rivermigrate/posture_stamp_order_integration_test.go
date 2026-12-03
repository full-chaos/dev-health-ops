//go:build integration

package rivermigrate_test

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/rivermigrate"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// The applied posture manifest is recorded only after the executed grant posture check passes. The record is what
// makes every runtime binary on the previous manifest stale (not ready), so a hook whose grants did not reach the
// declared posture must leave no record of the new manifest: the fleet keeps judging the previous one.
//
// The database holds no application table, so the grants commit and the closing posture check reports every domain,
// queue and coordinator table missing.
func TestMigrateRiverRecordsNoAppliedManifestWhenThePostureCheckFails(t *testing.T) {
	ctx := context.Background()
	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })

	admin, err := pgx.Connect(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close(context.Background()) })

	var roles []string
	for _, prefix := range []string{"stamp_domain", "stamp_queue", "stamp_coord"} {
		role, err := containers.RoleName(prefix, instance)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { containers.DropRole(admin, role, t.Logf) })
		if _, err := admin.Exec(ctx, "CREATE ROLE "+role+" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD 'x'"); err != nil {
			t.Fatal(err)
		}
		roles = append(roles, role)
	}
	domain, queue, coordinator := roles[0], roles[1], roles[2]

	settings := map[string]string{
		"MIGRATION_DATABASE_URI":          instance.URI,
		"RIVER_DOMAIN_DATABASE_ROLE":      domain,
		"RIVER_QUEUE_DATABASE_ROLE":       queue,
		"RIVER_COORDINATOR_DATABASE_ROLE": coordinator,
	}
	var stdout, stderr bytes.Buffer
	lookup := func(key string) (string, bool) { value, ok := settings[key]; return value, ok }
	code := rivermigrate.Execute(ctx, "dho", nil, lookup, &stdout, &stderr)

	const postureGate = "executed grant posture check found missing privileges"
	if code != 1 || !strings.Contains(stderr.String(), postureGate) {
		t.Fatalf("a database without the application schema must fail the posture check: exit %d, stderr:\n%s", code, stderr.String())
	}
	var tableExists bool
	if err := admin.QueryRow(ctx, "SELECT to_regclass('public.worker_posture_manifest_applied') IS NOT NULL").Scan(&tableExists); err != nil {
		t.Fatal(err)
	}
	if !tableExists {
		t.Fatal("worker_posture_manifest_applied is absent: the migration did not run far enough for this cell to measure the stamp")
	}
	var recorded int
	if err := admin.QueryRow(ctx, "SELECT count(*) FROM public.worker_posture_manifest_applied").Scan(&recorded); err != nil {
		t.Fatal(err)
	}
	if recorded != 0 {
		t.Fatalf("worker_posture_manifest_applied holds %d row(s) after a failed posture check, want 0: "+
			"the new manifest was recorded although its grants were not proven", recorded)
	}
}
