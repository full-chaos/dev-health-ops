//go:build integration

package adminops

import (
	"context"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// CHAOS-11730: `admin orgs delete` leaves the organization's deletion record with the source "cli" and the --actor it
// ran with: one postgres_purged and one clickhouse_purged row of one run. A dry run writes none, and the control
// organization has none.
func TestOrgsDeleteLeavesADeletionRecordWithTheActor(t *testing.T) {
	db := startDatabase(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	t.Cleanup(cancel)
	instance, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatalf("start clickhouse: %v", err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	chschema.Apply(ctx, t, instance)
	clickhouseEnv := map[string]string{"CLICKHOUSE_URI": instance.URI}
	db.seedOrganizations(t, false)
	records := func(org string) map[string][3]string {
		t.Helper()
		rows, err := db.conn.Query(context.Background(), `SELECT event, source, COALESCE(actor_user_id::text, ''), run_id::text
FROM org_deletion_records WHERE deleted_org_id = $1::uuid`, org)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		out := map[string][3]string{}
		for rows.Next() {
			var event string
			var row [3]string
			if err := rows.Scan(&event, &row[0], &row[1], &row[2]); err != nil {
				t.Fatal(err)
			}
			out[event] = row
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}
	if code, out := goVerbEnv(t, db, clickhouseEnv, []string{"orgs", "delete", "--org-id", targetOrg, "--dry-run"}); code != 0 {
		t.Fatalf("dry run: exit %d: %s", code, out)
	}
	if got := records(targetOrg); len(got) != 0 {
		t.Fatalf("a dry run wrote records: %v", got)
	}
	if code, out := goVerbEnv(t, db, clickhouseEnv, []string{"orgs", "delete", "--org-id", targetOrg}); code != 0 {
		t.Fatalf("delete: exit %d: %s", code, out)
	}
	got := records(targetOrg)
	pg, pgOK := got["postgres_purged"]
	ch, chOK := got["clickhouse_purged"]
	if len(got) != 2 || !pgOK || !chOK {
		t.Fatalf("records %v, want one postgres_purged and one clickhouse_purged row", got)
	}
	for event, row := range got {
		if row[0] != "cli" || row[1] != fakeActor {
			t.Errorf("%s row: source %q actor %q, want cli and %s", event, row[0], row[1], fakeActor)
		}
	}
	if pg[2] != ch[2] {
		t.Errorf("run ids %s and %s, want one run", pg[2], ch[2])
	}
	if code, out := goVerbEnv(t, db, clickhouseEnv, []string{"orgs", "delete", "--org-id", targetOrg}); code != 0 {
		t.Fatalf("repeat: exit %d: %s", code, out)
	}
	if again := records(targetOrg); len(again) != 2 || again["postgres_purged"] != pg || again["clickhouse_purged"] != ch {
		t.Errorf("after a repeat delete: records %v, want the first run's two rows only", again)
	}
	if control := records(controlOrg); len(control) != 0 {
		t.Errorf("the control organization has records: %v", control)
	}
}
