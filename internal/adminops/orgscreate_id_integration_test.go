//go:build integration

package adminops

import (
	"context"
	"strings"
	"testing"
)

func TestOrgsCreateWithIDIntegration(t *testing.T) {
	db := startDatabase(t)
	const given, deleted, other = "0a000000-0000-4000-8000-0000000000e2", "0a000000-0000-4000-8000-0000000000e3", "0a000000-0000-4000-8000-0000000000e4"
	orgs := func() int { return db.count(t, `SELECT count(*) FROM organizations`) }
	withID := func(id string) int { return db.count(t, `SELECT count(*) FROM organizations WHERE id = $1`, id) }
	create := func(id string, extra ...string) (int, string) {
		code, out, _ := executeAdmin(t, db, append([]string{"orgs", "create", "--id", id, "--name", "E2E Org", "--tier", "enterprise"}, extra...)...)
		return code, out
	}

	if code, out := create(given, "--slug", "e2e-org"); code != 0 || withID(given) != 1 {
		t.Fatalf("create with the given id: exit %d %q, rows %d", code, out, withID(given))
	}
	var tier, managedBy, slug string
	var active bool
	if err := db.conn.QueryRow(context.Background(), `SELECT tier, managed_by, slug, is_active FROM organizations WHERE id = $1`, given).Scan(&tier, &managedBy, &slug, &active); err != nil {
		t.Fatal(err)
	}
	if tier != "enterprise" || managedBy != "manual" || slug != "e2e-org" || !active {
		t.Fatalf("stored tier %q managed_by %q slug %q active %v", tier, managedBy, slug, active)
	}

	before := orgs()
	if code, out := create(given, "--slug", "e2e-org-again"); code != 1 || !strings.Contains(out, "Error: Organization id already exists") || orgs() != before {
		t.Fatalf("rerun: exit %d %q, organizations %d want %d", code, out, orgs(), before)
	}
	if code, out := create("not-a-uuid"); code != 1 || !strings.Contains(out, "Error: Invalid organization id") || orgs() != before {
		t.Fatalf("malformed id: exit %d %q, organizations %d want %d", code, out, orgs(), before)
	}
	if code, out := create(other, "--slug", "e2e-org"); code != 1 || !strings.Contains(out, "Error: Organization slug already exists") || withID(other) != 0 {
		t.Fatalf("clashing slug: exit %d %q, rows %d", code, out, withID(other))
	}
	if _, err := db.conn.Exec(context.Background(), `INSERT INTO org_deletion_records (id, run_id, deleted_org_id, event, source)
VALUES (gen_random_uuid(), gen_random_uuid(), $1, 'postgres_purged', 'cli')`, deleted); err != nil {
		t.Fatal(err)
	}
	if code, out := create(deleted); code != 1 || !strings.Contains(out, "Error: Organization id was deleted before and cannot be reused") || withID(deleted) != 0 {
		t.Fatalf("deleted id: exit %d %q, rows %d", code, out, withID(deleted))
	}
}
