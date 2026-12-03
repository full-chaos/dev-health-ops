//go:build integration

package admin_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/apiservice"
	"github.com/full-chaos/dev-health-ops/internal/apiservice/admin"
	"github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/venueoracle"
)

// TestOrgDeletionPurgesEveryDiscoveredClickHouseTable is CHAOS-6306
// approval condition 1's OTHER half (ruling 26): ground truth for this
// destructive port is the venue, not org_deletion.py's regex. It seeds a
// real, migrated ClickHouse (the venue's Go copy, built by chmigrate, the
// migration chain `dho migrate clickhouse upgrade` applies) with rows for a target org and a control org in TWO independent tables
// -- git_blame (org_id UUID, also exercises git_blame_dirty_paths_mv's own
// MATERIALIZED VIEW trigger, the one case this route's live table
// discovery treats specially) and backfill_log (org_id String, so the
// non-UUID condition branch is exercised too) -- runs a REAL (non-dry-run)
// DELETE /orgs/{org_id} against the real Go route, then asks
// DiscoverClickHouseOrgTables (the exact function the route itself calls,
// never a second hand-authored table list) for every table it would purge
// and asserts the target org has ZERO rows in every one of them, while the
// control org's own rows survive. Two independently-seeded tables (an
// adversarial-review finding on this test's original single-table version:
// every OTHER discovered table saw zero rows for either org, so a
// regression that skipped deleting from any of them would still pass)
// means the "every discovered table" loop below is a real proof for at
// least two of them, not just an assertion that nothing existed anywhere
// to begin with.
func TestOrgDeletionPurgesEveryDiscoveredClickHouseTable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	root := repoRoot(t)

	targetOrgID := uuid.New()
	controlOrgID := uuid.New()
	superID := uuid.New()

	venue := venueoracle.Start(t, ctx, venueoracle.Options{
		GoOnly: true,
		Root:   root,
		Seed: func(t *testing.T, ctx context.Context, adminPool *pgxpool.Pool, v *venueoracle.Venue) map[string]map[string]any {
			t.Helper()
			exec := func(sql string, args ...any) {
				t.Helper()
				if _, err := adminPool.Exec(ctx, sql, args...); err != nil {
					t.Fatalf("seed: %v\n%s", err, sql)
				}
			}
			for _, org := range []uuid.UUID{targetOrgID, controlOrgID} {
				exec(`INSERT INTO organizations (id, slug, name, tier, managed_by, is_active, created_at, updated_at)
VALUES ($1, $2, $2, 'community', 'stripe', true, now(), now())`, org, "venue-chdel-"+org.String()[:8])
			}
			exec(`INSERT INTO users (id, email, is_active, is_verified, is_superuser, token_version, created_at, updated_at)
VALUES ($1, 'venue-chdel-super@example.com', true, true, true, 0, now(), now())`, superID)
			return map[string]map[string]any{
				"super": {"user_id": superID.String(), "email": "venue-chdel-super@example.com", "is_superuser": true},
			}
		},
	})

	// The venue's Go ClickHouse copy, over the admin login: the route deletes
	// with the server's admin DSN, exactly as the seed writes.
	chURI := venue.AdminClickHouseURI(t, venue.GoClickHouseDB)
	chConn, err := clickhouse.Open(ctx, clickhouse.DefaultConfig(chURI))
	if err != nil {
		t.Fatalf("open clickhouse: %v", err)
	}
	defer chConn.Close()

	targetRepoID := uuid.New()
	controlRepoID := uuid.New()
	for _, row := range []struct {
		org, repo uuid.UUID
	}{
		{targetOrgID, targetRepoID},
		{controlOrgID, controlRepoID},
	} {
		if err := chConn.Exec(ctx,
			`INSERT INTO git_blame (org_id, repo_id, path, line_no, author_email, last_synced) VALUES (?, ?, 'main.go', 1, 'a@example.com', now64(3,'UTC'))`,
			row.org.String(), row.repo); err != nil {
			t.Fatalf("seed git_blame: %v", err)
		}
	}
	for _, org := range []uuid.UUID{targetOrgID, controlOrgID} {
		if err := chConn.Exec(ctx,
			`INSERT INTO backfill_log (job_id, org_id, chunk_index, chunk_since, chunk_before, provider, items_synced, duration_ms, status) VALUES (?, ?, 0, today(), today(), 'github', 1, 1, 'complete')`,
			uuid.New().String(), org.String()); err != nil {
			t.Fatalf("seed backfill_log: %v", err)
		}
	}

	// The two shadow tables (CHAOS-8868, migrations 109 and 110) and the
	// work-item measure capability (CHAOS-8895, migration 111) and the daily
	// change-failure counts (CHAOS-8981, migration 112) hold org_id and
	// a worker writes them, so an organization's rows in them must go with the
	// organization. One row each for the target and the control organization:
	// without a seeded row the discovered-table loop below is vacuous for them.
	shadowTables := map[string]string{
		"work_unit_investment_shadow":  `INSERT INTO work_unit_investment_shadow (org_id, work_unit_id, categorization_input_hash, shadow_config, computed_at) VALUES (?, 'wu-1', 'hash-1', 'config-1', now64(3))`,
		"llm_categorization_attempts":  `INSERT INTO llm_categorization_attempts (org_id, run_id, work_unit_id, role, attempt, computed_at) VALUES (?, 'run-1', 'wu-1', 'shadow', 1, now64(3))`,
		"work_item_measure_capability": `INSERT INTO work_item_measure_capability (org_id, provider, measure, tracked, window_end, computed_at) VALUES (?, 'jira', 'story_points_completed', 1, today(), now64(3))`,
		// The daily change-failure counts (CHAOS-8981, migration 112).
		"repo_change_failure_daily": `INSERT INTO repo_change_failure_daily (org_id, repo_id, day, deployments_count, computed_at) VALUES (?, generateUUIDv4(), today(), 1, now64(3))`,
		// The issue size of each work unit (CHAOS-9807, migration 130).
		"work_unit_issue_size": `INSERT INTO work_unit_issue_size (org_id, work_unit_id, issue_size, sized_issue_count, issue_count, categorization_run_id, computed_at) VALUES (?, 'wu-1', 3, 1, 1, 'run-1', now64(3))`,
		// The project -> team ownership groups (CHAOS-6347, migration 147). The
		// log row is copied into the current table by its view. is_deleted = 1:
		// a group the refresh does not build again is appended as gone only
		// while its current row is live, so a refresh during the test adds no row.
		"project_team_ownership_groups_log": `INSERT INTO project_team_ownership_groups_log (org_id, row_key, project_id, team_id, source_name, provider, content_hash, stored_at, is_deleted) VALUES (?, 'jira:p-1:t-1:native', 'p-1', 't-1', 'native', 'jira', 1, now64(6), 1)`,
		// The per-run report completeness (CHAOS-13826, migration 153).
		"testops_run_report_completeness": `INSERT INTO testops_run_report_completeness (org_id, repo_id, run_id, run_attempt, provider, complete, reasons, reports_expected, reports_admitted, last_synced, verdict_version) VALUES (?, generateUUIDv4(), 'run-1', 1, 'github_actions', 1, [], 1, 1, now64(3), 1)`,
		// The input evidence of derived repo ownership (CHAOS-9349, migration 167).
		"team_repo_ownership_evidence": `INSERT INTO team_repo_ownership_evidence (org_id, provider, repo_full_name, team_id, input, input_key, seen_at, is_deleted) VALUES (?, 'github', 'acme/repo', 'team-a', 'work_item', '["","jira:A-1"]', now64(3), 0)`,
		// The kept groups (CHAOS-6014, migration 166) are fed only by their view: the row goes into the base table, and the
		// view writes the one state row counted here.
		"git_pull_request_kept": `INSERT INTO git_pull_requests (repo_id, number, created_at, merged_at, last_synced, org_id) VALUES (generateUUIDv4(), 1, now64(3), now64(3), now64(3), ?)`,
		"deployment_kept":       `INSERT INTO deployments (repo_id, deployment_id, merged_at, last_synced, org_id) VALUES (generateUUIDv4(), 'deployment-1', now64(3), now64(3), ?)`,
		// The first time each issue <-> pull request link was written (CHAOS-9333, migration 174) is fed only by its view: the
		// row goes into the link table, and the view writes the one row counted here.
		"work_graph_issue_pr_first_seen": `INSERT INTO work_graph_issue_pr (repo_id, work_item_id, pr_number, confidence, provenance, evidence, last_synced, org_id) VALUES (generateUUIDv4(), 'jira:A-1', 1, 1.0, 'native', 'e', now64(3), ?)`,
	}
	for _, org := range []uuid.UUID{targetOrgID, controlOrgID} {
		for table, insert := range shadowTables {
			if err := chConn.Exec(ctx, insert, org.String()); err != nil {
				t.Fatalf("seed %s: %v", table, err)
			}
		}
	}
	countShadowTable := func(table string, orgID uuid.UUID) uint64 {
		t.Helper()
		var count uint64
		if err := chConn.QueryRow(ctx, "SELECT count() FROM `"+table+"` WHERE org_id = ?", orgID.String()).Scan(&count); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		return count
	}
	for table := range shadowTables {
		if got := countShadowTable(table, targetOrgID); got != 1 {
			t.Fatalf("seed: %s count for target org = %d, want 1", table, got)
		}
	}
	// The view copies each seeded log row into the current table.
	for _, org := range []uuid.UUID{targetOrgID, controlOrgID} {
		if got := countShadowTable("project_team_ownership_groups_current", org); got != 1 {
			t.Fatalf("seed: project_team_ownership_groups_current count for org %s = %d, want 1 (the log view did not copy the row)", org, got)
		}
	}

	countGitBlame := func(orgID uuid.UUID) uint64 {
		t.Helper()
		var count uint64
		if err := chConn.QueryRow(ctx, `SELECT count() FROM git_blame WHERE org_id = ?`, orgID.String()).Scan(&count); err != nil {
			t.Fatalf("count git_blame: %v", err)
		}
		return count
	}
	countDirtyPaths := func(orgID uuid.UUID) uint64 {
		t.Helper()
		var count uint64
		if err := chConn.QueryRow(ctx, `SELECT count() FROM git_blame_dirty_paths WHERE org_id = ?`, orgID.String()).Scan(&count); err != nil {
			t.Fatalf("count git_blame_dirty_paths: %v", err)
		}
		return count
	}
	countBackfillLog := func(orgID uuid.UUID) uint64 {
		t.Helper()
		var count uint64
		if err := chConn.QueryRow(ctx, `SELECT count() FROM backfill_log WHERE org_id = ?`, orgID.String()).Scan(&count); err != nil {
			t.Fatalf("count backfill_log: %v", err)
		}
		return count
	}
	if got := countGitBlame(targetOrgID); got != 1 {
		t.Fatalf("seed: git_blame count for target org = %d, want 1", got)
	}
	if got := countDirtyPaths(targetOrgID); got != 1 {
		t.Fatalf("seed: the git_blame_dirty_paths_mv trigger did not fire -- git_blame_dirty_paths count for target org = %d, want 1", got)
	}
	if got := countBackfillLog(targetOrgID); got != 1 {
		t.Fatalf("seed: backfill_log count for target org = %d, want 1", got)
	}

	goBase, _ := startGoServer(t, ctx, venue, func(deps *apiservice.Deps) {
		deps.ClickHouseDSN = chURI
	})

	request := venueoracle.Request{
		Name: "delete org real (clickhouse ground truth)", Method: "DELETE",
		Path:    "/api/v1/admin/orgs/" + targetOrgID.String(),
		Headers: map[string]string{"Authorization": "Bearer " + venue.Tokens["super"]},
	}
	response := venueoracle.Do(t, goBase, request)
	if response.Status != 200 {
		t.Fatalf("delete org: status = %d, want 200\nbody: %s", response.Status, response.Body)
	}

	if got := countGitBlame(targetOrgID); got != 0 {
		t.Errorf("git_blame count for target org after delete = %d, want 0", got)
	}
	if got := countDirtyPaths(targetOrgID); got != 0 {
		t.Errorf("git_blame_dirty_paths count for target org after delete = %d, want 0 (the org-deletion route deletes this table directly by its own org_id column, not through the excluded git_blame_dirty_paths_mv)", got)
	}
	if got := countGitBlame(controlOrgID); got != 1 {
		t.Errorf("git_blame count for control org after delete = %d, want 1 (untouched)", got)
	}
	if got := countDirtyPaths(controlOrgID); got != 1 {
		t.Errorf("git_blame_dirty_paths count for control org after delete = %d, want 1 (untouched)", got)
	}
	if got := countBackfillLog(targetOrgID); got != 0 {
		t.Errorf("backfill_log count for target org after delete = %d, want 0", got)
	}
	if got := countBackfillLog(controlOrgID); got != 1 {
		t.Errorf("backfill_log count for control org after delete = %d, want 1 (untouched)", got)
	}

	for table := range shadowTables {
		if got := countShadowTable(table, targetOrgID); got != 0 {
			t.Errorf("%s count for target org after delete = %d, want 0", table, got)
		}
		if got := countShadowTable(table, controlOrgID); got != 1 {
			t.Errorf("%s count for control org after delete = %d, want 1 (untouched)", table, got)
		}
	}
	if got := countShadowTable("project_team_ownership_groups_current", targetOrgID); got != 0 {
		t.Errorf("project_team_ownership_groups_current count for target org after delete = %d, want 0", got)
	}
	if got := countShadowTable("project_team_ownership_groups_current", controlOrgID); got != 1 {
		t.Errorf("project_team_ownership_groups_current count for control org after delete = %d, want 1 (untouched)", got)
	}

	// Ground truth, not a sample: ask the route's own discovery function
	// for every table it purges and assert zero rows for the target org
	// in EVERY one of them, and that the control org still has SOME data
	// left standing in the wider database (proving the assertion loop
	// below is not vacuously true because nothing exists anywhere).
	tables, err := admin.DiscoverClickHouseOrgTables(ctx, chConn)
	if err != nil {
		t.Fatalf("DiscoverClickHouseOrgTables: %v", err)
	}
	if len(tables) == 0 {
		t.Fatal("DiscoverClickHouseOrgTables returned zero tables -- the migration chain likely did not apply")
	}
	var nonZero []string
	for _, table := range tables {
		condition := "org_id = ?"
		var bind any = targetOrgID.String()
		if admin.IsUUIDColumnType(table.OrgIDType) {
			condition = "org_id = toUUID(?)"
		}
		var count uint64
		if err := chConn.QueryRow(ctx, "SELECT count() FROM `"+table.Name+"` WHERE "+condition, bind).Scan(&count); err != nil {
			t.Fatalf("count %s: %v", table.Name, err)
		}
		if count != 0 {
			nonZero = append(nonZero, table.Name)
		}
	}
	if len(nonZero) > 0 {
		t.Errorf("target org still has rows after delete in: %v", nonZero)
	}
	if got := countGitBlame(controlOrgID); got == 0 {
		t.Fatal("control org's own git_blame row is gone too -- the zero-rows-everywhere check above would be vacuous proof; the delete over-scoped")
	}
	// A Go-only check over the venue (no second plane, so no Diff): the
	// Go-only proof marks that the delete ran and every discovered table was
	// read.
	venueoracle.WriteGoOnlyProof(t, "Go's org delete leaves no row of the org in any discovered ClickHouse table, and the control org's rows stay")
}
