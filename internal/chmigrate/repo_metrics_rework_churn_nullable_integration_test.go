//go:build integration

package chmigrate_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
)

const reworkChurnVersion = "179_repo_metrics_rework_churn_nullable.sql"

func reworkChurnColumn(ctx context.Context, t *testing.T, conn driver.Conn) (columnType, defaultKind string) {
	t.Helper()
	if err := conn.QueryRow(ctx, `SELECT type, default_kind FROM system.columns
WHERE database = currentDatabase() AND table = 'repo_metrics_daily' AND name = 'rework_churn_ratio_30d'`).Scan(&columnType, &defaultKind); err != nil {
		t.Fatal(err)
	}
	return columnType, defaultKind
}

func requireReworkChurnType(ctx context.Context, t *testing.T, conn driver.Conn, when, want string) {
	t.Helper()
	if got, _ := reworkChurnColumn(ctx, t, conn); got != want {
		t.Fatalf("%s: rework_churn_ratio_30d is %q, want %s", when, got, want)
	}
}

func reworkChurnRepoMetricsMutations(ctx context.Context, t *testing.T, conn driver.Conn) uint64 {
	t.Helper()
	var n uint64
	if err := conn.QueryRow(ctx, `SELECT count() FROM system.mutations
WHERE database = currentDatabase() AND table = 'repo_metrics_daily'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func readReworkChurn(ctx context.Context, t *testing.T, conn driver.Conn, org, repo string) *float64 {
	t.Helper()
	var value *float64
	if err := conn.QueryRow(ctx, `SELECT rework_churn_ratio_30d FROM repo_metrics_daily
WHERE org_id = ? AND repo_id = toUUID(?)`, org, repo).Scan(&value); err != nil {
		t.Fatal(err)
	}
	return value
}

func runReworkChurnStatements(ctx context.Context, t *testing.T, conn driver.Conn, sql, label string) {
	t.Helper()
	for _, statement := range chmigrate.SplitStatements(sql) {
		started := time.Now()
		if err := conn.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %s: %v", label, statement, err)
		}
		t.Logf("%s statement in %s: %.90q", label, time.Since(started).Round(time.Millisecond), statement)
	}
}

// 179 makes repo_metrics_daily.rework_churn_ratio_30d Nullable(Float64). A row
// stored before 179 keeps its value (a stored 0 stays 0), a row stored after it
// can hold NULL, the older writer's plain float64 still appends, and a second
// run changes no type and queues no mutation.
func TestMigration179MakesTheReworkChurnRatioNullable(t *testing.T) {
	ctx := context.Background()
	scratch := scratchDatabase(t)
	conn := openDatabase(t, scratch.URI, "")
	db, _, err := chmigrate.NewConnDB(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	baseline, err := chmigrate.LoadBaseline()
	if err != nil {
		t.Fatal(err)
	}
	chain, err := chmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	var before []chmigrate.ChainFile
	var migration chmigrate.ChainFile
	for _, file := range chain {
		if file.Version == reworkChurnVersion {
			migration = file
			continue
		}
		before = append(before, file)
	}
	if migration.Version == "" {
		t.Fatalf("the live chain does not hold %s", reworkChurnVersion)
	}
	if _, err := chmigrate.Upgrade(ctx, db, baseline, before); err != nil {
		t.Fatalf("the chain before 179: %v", err)
	}
	requireReworkChurnType(ctx, t, conn, "before 179", "Float64")

	const org = "org-179"
	if err := conn.Exec(ctx, `INSERT INTO repo_metrics_daily (repo_id, day, rework_churn_ratio_30d, org_id, computed_at)
VALUES ('00000000-0000-4000-8000-000000000001', '2026-10-01', 0.42, ?, now()),
       ('00000000-0000-4000-8000-000000000002', '2026-10-01', 0, ?, now())`, org, org); err != nil {
		t.Fatal(err)
	}

	if _, err := chmigrate.Upgrade(ctx, db, baseline, chain); err != nil {
		t.Fatalf("179 over the chain before it: %v", err)
	}
	requireReworkChurnType(ctx, t, conn, "at the head", "Nullable(Float64)")
	if got := readReworkChurn(ctx, t, conn, org, "00000000-0000-4000-8000-000000000001"); got == nil || *got != 0.42 {
		t.Errorf("a stored 0.42 after 179 reads %v, want 0.42", got)
	}
	if got := readReworkChurn(ctx, t, conn, org, "00000000-0000-4000-8000-000000000002"); got == nil || *got != 0 {
		t.Errorf("a stored 0 after 179 reads %v, want 0 (never NULL)", got)
	}

	batch, err := conn.PrepareBatch(ctx, `INSERT INTO repo_metrics_daily (repo_id, day, rework_churn_ratio_30d, org_id, computed_at)`)
	if err != nil {
		t.Fatal(err)
	}
	day := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	var unknown *float64
	if err := batch.Append("00000000-0000-4000-8000-000000000003", day, unknown, org, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if err := batch.Append("00000000-0000-4000-8000-000000000004", day, 0.25, org, time.Now().UTC()); err != nil {
		t.Fatalf("the older writer's plain float64 does not append to the Nullable column: %v", err)
	}
	if err := batch.Send(); err != nil {
		t.Fatal(err)
	}
	if got := readReworkChurn(ctx, t, conn, org, "00000000-0000-4000-8000-000000000003"); got != nil {
		t.Errorf("a NULL row after 179 reads %v, want NULL", *got)
	}
	if got := readReworkChurn(ctx, t, conn, org, "00000000-0000-4000-8000-000000000004"); got == nil || *got != 0.25 {
		t.Errorf("a plain float64 row after 179 reads %v, want 0.25", got)
	}

	mutations := reworkChurnRepoMetricsMutations(ctx, t, conn)
	runReworkChurnStatements(ctx, t, conn, migration.SQL, "179 again")
	requireReworkChurnType(ctx, t, conn, "after a second run", "Nullable(Float64)")
	if again := reworkChurnRepoMetricsMutations(ctx, t, conn); again != mutations {
		t.Errorf("a second run of 179 queued %d mutation(s), want none", again-mutations)
	}
}

// The hand-only rollback, rollback/179_repo_metrics_rework_churn_nullable.down.sql,
// rehearsed up -> down -> up: a NULL becomes 0 (the value the older build
// writes), the column is Float64 with no default again, the version row goes,
// and the next upgrade applies 179 again.
func TestRollback179UpDownUp(t *testing.T) {
	ctx := context.Background()
	scratch := scratchDatabase(t)
	conn := openDatabase(t, scratch.URI, "")
	db, _, err := chmigrate.NewConnDB(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	baseline, err := chmigrate.LoadBaseline()
	if err != nil {
		t.Fatal(err)
	}
	chain, err := chmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := chmigrate.Upgrade(ctx, db, baseline, chain); err != nil {
		t.Fatalf("real chain: %v", err)
	}
	const org = "org-179-down"
	if err := conn.Exec(ctx, `INSERT INTO repo_metrics_daily (repo_id, day, rework_churn_ratio_30d, org_id, computed_at)
VALUES ('00000000-0000-4000-8000-000000000001', '2026-10-01', NULL, ?, now()),
       ('00000000-0000-4000-8000-000000000002', '2026-10-01', 0.42, ?, now())`, org, org); err != nil {
		t.Fatal(err)
	}
	versionRows := func() uint64 {
		t.Helper()
		var n uint64
		if err := conn.QueryRow(ctx, "SELECT count() FROM schema_migrations WHERE version = ?", reworkChurnVersion).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if versionRows() == 0 {
		t.Fatalf("at the head schema_migrations holds no %s", reworkChurnVersion)
	}
	body, err := os.ReadFile("rollback/179_repo_metrics_rework_churn_nullable.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	runReworkChurnStatements(ctx, t, conn, string(body), "179 down")
	if columnType, defaultKind := reworkChurnColumn(ctx, t, conn); columnType != "Float64" || defaultKind != "" {
		t.Fatalf("after the rollback the column is %q with default %q, want Float64 with no default, as before 179", columnType, defaultKind)
	}
	var unknown, measured float64
	if err := conn.QueryRow(ctx, `SELECT
    anyIf(rework_churn_ratio_30d, repo_id = toUUID('00000000-0000-4000-8000-000000000001')),
    anyIf(rework_churn_ratio_30d, repo_id = toUUID('00000000-0000-4000-8000-000000000002'))
FROM repo_metrics_daily WHERE org_id = ?`, org).Scan(&unknown, &measured); err != nil {
		t.Fatal(err)
	}
	if unknown != 0 || measured != 0.42 {
		t.Errorf("after the rollback the rows read %v and %v, want the NULL row as 0 and 0.42 kept", unknown, measured)
	}
	if versionRows() != 0 {
		t.Fatalf("after the rollback schema_migrations still holds %s", reworkChurnVersion)
	}
	result, err := chmigrate.Upgrade(ctx, db, baseline, chain)
	if err != nil || len(result.Applied) != 1 || result.Applied[0] != reworkChurnVersion {
		t.Fatalf("the upgrade after the rollback = %+v, %v; want %s applied", result, err, reworkChurnVersion)
	}
	requireReworkChurnType(ctx, t, conn, "after the upgrade again", "Nullable(Float64)")
}
