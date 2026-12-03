//go:build integration

package daily

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	clickhousestore "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// CHAOS-14847: one repo-day with a partial run, an unmarked run (suite rows, no completeness row) and a complete run. The
// production risk executor stores the three counts in factors_json of testops_release_confidence. A repo-day with no
// kept suite has no counts: no key.
func TestRealClickHouse_TestopsRiskFactorsNamePartialAndUnmarkedRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	instance, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer instance.Close(context.Background())
	conn, err := clickhousestore.Open(ctx, clickhousestore.DefaultConfig(instance.URI))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.Exec(ctx, `CREATE TABLE ci_pipeline_runs (
    repo_id UUID, run_id String, status Nullable(String),
    queued_at Nullable(DateTime64(3, 'UTC')), started_at DateTime64(3, 'UTC'),
    finished_at Nullable(DateTime64(3, 'UTC')), last_synced DateTime64(3, 'UTC'),
    pipeline_name Nullable(String), provider LowCardinality(String) DEFAULT '',
    duration_seconds Nullable(Float64), queue_seconds Nullable(Float64),
    retry_count UInt32 DEFAULT 0, cancel_reason Nullable(String), trigger_source Nullable(String),
    commit_hash Nullable(String), branch Nullable(String), pr_number Nullable(UInt32),
    team_id Nullable(String), service_id Nullable(String), org_id LowCardinality(String) DEFAULT ''
) ENGINE = ReplacingMergeTree(last_synced) ORDER BY (repo_id, run_id)`); err != nil {
		t.Fatal(err)
	}
	chschema.CreateTables(ctx, t, conn, "test_case_results", "test_suite_results", "coverage_snapshots", "testops_release_confidence", "testops_quality_drag", "testops_pipeline_stability", "testops_run_report_completeness")
	applyTestopsRepositoryOwnershipSchema(ctx, t, conn)

	const orgID = "00000000-0000-4000-8000-000000000014"
	day := time.Date(2026, 7, 22, 0, 0, 0, 0, time.UTC)
	at := func(h int) time.Time { return day.Add(time.Duration(h) * time.Hour) }
	withRuns, noSuite := uuid.MustParse("00000000-0000-4000-8000-0000000000a1"), uuid.MustParse("00000000-0000-4000-8000-0000000000b2")

	seed := completenessSeed{t: t, ctx: ctx, conn: conn, org: orgID, repoID: withRuns}
	seed.suite("run-partial", "s", 1, at(10))
	seed.mark("run-partial", 1, false, at(12))
	seed.suite("run-unmarked", "s", 1, at(10))
	seed.suite("run-complete", "s", 1, at(10))
	seed.mark("run-complete", 1, true, at(12))
	for _, repo := range []uuid.UUID{withRuns, noSuite} {
		if err := conn.Exec(ctx, `INSERT INTO ci_pipeline_runs (repo_id, run_id, status, started_at, finished_at, last_synced, org_id)
VALUES (?, 'ci-1', 'success', ?, ?, ?, ?)`, repo, at(9), at(10), at(11), orgID); err != nil {
			t.Fatal(err)
		}
		seedTestopsAuthoritativeOwner(ctx, t, conn, orgID, repo, day)
	}

	executor, err := NewTestopsRiskExecutor(conn)
	if err != nil {
		t.Fatal(err)
	}
	ids := []RepositoryID{RepositoryID(withRuns.String()), RepositoryID(noSuite.String())}
	if _, err := executor.ComputeFamily(ctx, Run{OrganizationID: orgID, TargetDay: day},
		Partition{ID: "00000000-0000-4000-8000-000000000141", RunID: "00000000-0000-4000-8000-000000000140", RepoIDs: ids}); err != nil {
		t.Fatal(err)
	}
	factors := func(repo uuid.UUID) string {
		var out string
		if err := conn.QueryRow(ctx, `SELECT factors_json FROM testops_release_confidence WHERE org_id = ? AND repo_id = ?`, orgID, repo).Scan(&out); err != nil {
			t.Fatalf("factors_json: %v", err)
		}
		return out
	}
	const want = `"report_runs": 3, "partial_report_runs": 1, "unmarked_report_runs": 1}`
	if got := factors(withRuns); !strings.HasSuffix(got, want) {
		t.Errorf("factors_json of the repo with a partial and an unmarked run = %s, want a suffix %s", got, want)
	}
	if got := factors(noSuite); strings.Contains(got, "report_runs") {
		t.Errorf("factors_json of the repo with no kept suite names report runs: %s", got)
	}
}
