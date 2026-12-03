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

// testCaseResultsSeed writes 40000 case rows in the shape of a CI history: a name repeats in every run of its suite, one
// class name in seven is NULL, one row in thirteen failed.
const testCaseResultsSeed = `INSERT INTO test_case_results (repo_id, run_id, suite_id, case_id, case_name, class_name, status,
  duration_seconds, retry_attempt, failure_message, org_id, last_synced)
SELECT toUUID('00000000-0000-4000-8000-000000000174'), concat('run-', toString(intDiv(number, 500))),
  concat('suite-', toString(number % 20)), hex(SHA256(toString(number % 500))),
  concat('tests/service_', toString(number % 20), '/test_module_', toString(number % 50), '.py::TestBehaviour',
    toString(number % 20), '::test_case_returns_the_expected_value_', toString(number % 500)),
  if(number % 7 = 0, NULL, concat('tests.service_', toString(number % 20), '.TestBehaviour', toString(number % 20))),
  if(number % 13 = 0, 'failed', 'passed'), (number % 1000) / 100.0, 0,
  if(number % 13 = 0, 'AssertionError: expected 1, got 2', NULL), 'org-174',
  toDateTime64('2026-12-01 10:00:00', 3, 'UTC') + number
FROM numbers(40000)`

// testCaseResultsResync writes the first 1000 keys again, later and failed: a FINAL read keeps the newer row.
const testCaseResultsResync = `INSERT INTO test_case_results (repo_id, run_id, suite_id, case_id, case_name, class_name, status,
  duration_seconds, retry_attempt, org_id, last_synced)
SELECT toUUID('00000000-0000-4000-8000-000000000174'), concat('run-', toString(intDiv(number, 500))),
  concat('suite-', toString(number % 20)), hex(SHA256(toString(number % 500))),
  concat('tests/service_', toString(number % 20), '/test_module_', toString(number % 50), '.py::TestBehaviour',
    toString(number % 20), '::test_case_returns_the_expected_value_', toString(number % 500)),
  NULL, 'failed', 1.5, 1, 'org-174', toDateTime64('2026-12-02 10:00:00', 3, 'UTC') + number
FROM numbers(1000)`

// testCaseResultsRead is what every reader sees: each row of a FINAL read, with every column.
const testCaseResultsRead = `SELECT count(), uniqExact(case_name), countIf(status = 'failed'), sum(cityHash64(toString(tuple(repo_id, run_id,
  suite_id, case_id, case_name, class_name, status, duration_seconds, retry_attempt, failure_message, failure_type, stack_trace,
  is_quarantined, org_id, last_synced, retracted))))
FROM test_case_results FINAL WHERE org_id = 'org-174'`

type testCaseResultsReadout struct {
	Rows, Names, Failed, Digest uint64
}

func readTestCaseResults(ctx context.Context, t *testing.T, conn driver.Conn) testCaseResultsReadout {
	t.Helper()
	var out testCaseResultsReadout
	if err := conn.QueryRow(ctx, testCaseResultsRead).Scan(&out.Rows, &out.Names, &out.Failed, &out.Digest); err != nil {
		t.Fatal(err)
	}
	return out
}

func testCaseResultsCodecs(ctx context.Context, t *testing.T, conn driver.Conn) map[string]string {
	t.Helper()
	rows, err := conn.Query(ctx, `SELECT name, compression_codec FROM system.columns
WHERE database = currentDatabase() AND table = 'test_case_results' AND name IN ('case_name', 'class_name')`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	codecs := map[string]string{}
	for rows.Next() {
		var name, codec string
		if err := rows.Scan(&name, &codec); err != nil {
			t.Fatal(err)
		}
		codecs[name] = codec
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return codecs
}

// testCaseResultsNameBytes is the compressed size of each name column over the active parts.
func testCaseResultsNameBytes(ctx context.Context, t *testing.T, conn driver.Conn) (caseName, className uint64) {
	t.Helper()
	if err := conn.QueryRow(ctx, `SELECT sumIf(column_data_compressed_bytes, column = 'case_name'), sumIf(column_data_compressed_bytes, column = 'class_name')
FROM system.parts_columns WHERE database = currentDatabase() AND table = 'test_case_results' AND active`).Scan(&caseName, &className); err != nil {
		t.Fatal(err)
	}
	return caseName, className
}

func testCaseResultsMutations(ctx context.Context, t *testing.T, conn driver.Conn) uint64 {
	t.Helper()
	var n uint64
	if err := conn.QueryRow(ctx, "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'test_case_results'").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// 174 on a real ClickHouse, rehearsed down -> up over stored rows: at the head both name columns are ZSTD(3); the down file puts
// them back on the default codec and removes the version row; the upgrade applies 174 again with no mutation, the FINAL read
// of every column is the same before and after it and after a merge rewrites the parts, and the merged name columns are
// smaller than the same rows under the default codec.
func TestMigration174ZSTDNamesKeepEveryReadAndShrinkTheParts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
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
	zstd := map[string]string{"case_name": "CODEC(ZSTD(3))", "class_name": "CODEC(ZSTD(3))"}
	if got := testCaseResultsCodecs(ctx, t, conn); got["case_name"] != zstd["case_name"] || got["class_name"] != zstd["class_name"] {
		t.Fatalf("at the head the name codecs of test_case_results are %v, want %v", got, zstd)
	}
	exec := func(statement string) {
		t.Helper()
		if err := conn.Exec(ctx, statement); err != nil {
			t.Fatalf("%v\n%s", err, statement)
		}
	}
	versionRows := func() uint64 {
		t.Helper()
		var n uint64
		if err := conn.QueryRow(ctx, "SELECT count() FROM schema_migrations WHERE version = ?", testCaseResultsNameCodecVersion).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if versionRows() == 0 {
		t.Fatal("at the head schema_migrations holds no 174")
	}

	body, err := os.ReadFile("rollback/174_test_case_results_name_codec.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range chmigrate.SplitStatements(string(body)) {
		exec(statement)
	}
	if got := testCaseResultsCodecs(ctx, t, conn); got["case_name"] != "" || got["class_name"] != "" {
		t.Fatalf("after the down file the name codecs are %v, want the default (empty)", got)
	}
	if versionRows() != 0 {
		t.Fatal("after the down file schema_migrations still holds 174")
	}

	exec(testCaseResultsSeed)
	exec(testCaseResultsResync)
	exec("OPTIMIZE TABLE test_case_results FINAL")
	before := readTestCaseResults(ctx, t, conn)
	if before.Rows != 40000 || before.Names != 500 || before.Failed < 1000 {
		t.Fatalf("the seeded FINAL read is %+v, want 40000 rows, 500 names and the 1000 re-synced rows failed", before)
	}
	defaultCase, defaultClass := testCaseResultsNameBytes(ctx, t, conn)
	if defaultCase == 0 || defaultClass == 0 {
		t.Fatalf("the default-codec name columns read %d and %d compressed bytes: the size is not measured", defaultCase, defaultClass)
	}
	mutations := testCaseResultsMutations(ctx, t, conn)

	result, err := chmigrate.Upgrade(ctx, db, baseline, chain)
	if err != nil || len(result.Applied) != 1 || result.Applied[0] != testCaseResultsNameCodecVersion {
		t.Fatalf("the upgrade after the rollback = %+v, %v; want 174 applied", result, err)
	}
	if got := testCaseResultsCodecs(ctx, t, conn); got["case_name"] != zstd["case_name"] || got["class_name"] != zstd["class_name"] {
		t.Fatalf("after the upgrade again the name codecs are %v, want %v", got, zstd)
	}
	if got := testCaseResultsMutations(ctx, t, conn); got != mutations {
		t.Fatalf("174 queued %d mutation(s) on test_case_results, want none: a codec change is metadata only", got-mutations)
	}
	if got := readTestCaseResults(ctx, t, conn); got != before {
		t.Fatalf("the FINAL read right after 174 is %+v, before it %+v", got, before)
	}

	exec("OPTIMIZE TABLE test_case_results FINAL")
	if got := readTestCaseResults(ctx, t, conn); got != before {
		t.Fatalf("the FINAL read after a merge under ZSTD is %+v, before 174 %+v", got, before)
	}
	zstdCase, zstdClass := testCaseResultsNameBytes(ctx, t, conn)
	if zstdCase >= defaultCase || zstdClass >= defaultClass {
		t.Fatalf("after the merge under ZSTD case_name is %d bytes (default %d) and class_name %d (default %d): want both smaller",
			zstdCase, defaultCase, zstdClass, defaultClass)
	}
	t.Logf("compressed name bytes, default -> ZSTD(3): case_name %d -> %d, class_name %d -> %d", defaultCase, zstdCase, defaultClass, zstdClass)
}
