//go:build integration

package chmigrate_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
	clickhousestore "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// DO NOT MERGE. Executes the train45 ClickHouse size read FORM-T45-CH-1: each statement byte for byte as the FORM text
// from its stmtR line to its end, with the one org prefix swapped to the synthetic f0f0f0f0 (sha256 below = the sha256
// of that text). The database is built by the real chain up to 173 (the live head before the cut), the FORM runs, every
// gate is fired once (cap literal -> 0) and every verdict arm is planted; then 174..177 are applied by the real
// migrator and the FORM runs again on the post-cut shape. The migration claims the FORM header relies on are checked:
// 174 queues no mutation, a second run of the 175 INSERT doubles the rows and keeps min(first_seen_at) per key.
const t45CHSHA256 = "15ab8661a7c517b4d9416e603d3388b8d33f8f8937b3d3bbc2443f9b482ea887"

const t45CHSQL = `-- stmtR (replicas). WANT >= 1 row, one_rows = 1 on every row, one server_version on all rows. N = the row count.
--   STOP: no row, or one_rows != 1.
WITH (SELECT throwIf((SELECT count() FROM clusterAllReplicas('default', system.one)) > 16, 'STOP-COST-GATE')) AS cost_gate
SELECT cityHash64(hostName()) % 1000000 AS replica_tag, count() AS one_rows, toString(version()) AS server_version
FROM clusterAllReplicas('default', system.one)
WHERE cost_gate = 0
GROUP BY replica_tag, server_version
ORDER BY replica_tag;

-- S0 (objects per replica, before the cut). WANT N rows (the stmtR tags). On every row: base_tables = 3,
--   first_seen_table = 0, first_seen_mv = 0, link_reads_table = 0, project_id_index = 0.
--   STOP: base_tables != 3 (a wrong name or another database). Any of the four train45 objects = 1 before the cut = the
--   chain ran in part already: STOP, pm reads schema_migrations before the cut.
WITH (SELECT throwIf((SELECT count() FROM clusterAllReplicas('default', system.one)) > 16, 'STOP-COST-GATE')) AS cost_gate
SELECT t.replica_tag AS replica_tag, t.base_tables AS base_tables, t.first_seen_table AS first_seen_table,
       t.first_seen_mv AS first_seen_mv, t.link_reads_table AS link_reads_table, i.project_id_index AS project_id_index
FROM (
    SELECT cityHash64(hostName()) % 1000000 AS replica_tag,
           countIf(name IN ('work_items', 'work_graph_issue_pr', 'test_case_results')) AS base_tables,
           countIf(name = 'work_graph_issue_pr_first_seen') AS first_seen_table,
           countIf(name = 'work_graph_issue_pr_first_seen_mv') AS first_seen_mv,
           countIf(name = 'work_item_link_reads') AS link_reads_table
    FROM clusterAllReplicas('default', system.tables)
    WHERE database = (SELECT currentDatabase()) AND cost_gate = 0
    GROUP BY replica_tag
) AS t
LEFT JOIN (
    SELECT cityHash64(hostName()) % 1000000 AS replica_tag, count() AS project_id_index
    FROM clusterAllReplicas('default', system.data_skipping_indices)
    WHERE database = (SELECT currentDatabase()) AND table = 'work_items' AND name = 'work_items_project_id_bf' AND cost_gate = 0
    GROUP BY replica_tag
) AS i ON i.replica_tag = t.replica_tag
ORDER BY replica_tag;

-- S1 (CH 176 MATERIALIZE INDEX: work_items active parts per replica). WANT N rows, on every row: parts > 0, rows > 0,
--   open_mutations = 0, index_present = 0, verdict = OK.
--   STOP arms: verdict STOP-OPEN-MUTATION (a not-done mutation on work_items: the MATERIALIZE mutation queues behind it
--   and the hook waits for both); verdict STOP-TIME (est_s > 480); verdict INFO-INDEX-PRESENT before the cut = the chain
--   ran in part (STOP, as S0).
--   READ: est_s = the model time of one MATERIALIZE pass on this replica. project_id_bytes = the column the index build
--   reads (compressed), project_id_raw_bytes uncompressed. max_part_rows / max_part_bytes = the largest single part (one
--   thread). Lock risk: a mutation takes no table lock; readers and writers go on; the risk is time only (ReadTimeout,
--   retry, Job deadline, as the header says).
WITH (SELECT throwIf((SELECT count() FROM clusterAllReplicas('default', system.one)) > 16, 'STOP-COST-GATE')) AS cost_gate
SELECT p.replica_tag AS replica_tag, p.n_parts AS parts, p.n_rows AS rows, p.n_bytes AS bytes_on_disk,
       p.mx_rows AS max_part_rows, p.mx_bytes AS max_part_bytes,
       c.pid_bytes AS project_id_bytes, c.pid_raw AS project_id_raw_bytes,
       m.n_open AS open_mutations, m.n_todo AS mutation_parts_to_do,
       i.idx AS index_present,
       round(p.n_rows / 1000000 + p.mx_rows / 250000 + p.n_parts * 0.2, 1) AS est_s,
       multiIf(m.n_open > 0, 'STOP-OPEN-MUTATION', i.idx > 0, 'INFO-INDEX-PRESENT', est_s > 480, 'STOP-TIME', 'OK') AS verdict
FROM (
    SELECT cityHash64(hostName()) % 1000000 AS replica_tag, count() AS n_parts, sum(rows) AS n_rows, sum(bytes_on_disk) AS n_bytes,
           max(rows) AS mx_rows, max(bytes_on_disk) AS mx_bytes
    FROM clusterAllReplicas('default', system.parts)
    WHERE active AND database = (SELECT currentDatabase()) AND table = 'work_items' AND cost_gate = 0
    GROUP BY replica_tag
) AS p
LEFT JOIN (
    SELECT cityHash64(hostName()) % 1000000 AS replica_tag, sum(column_data_compressed_bytes) AS pid_bytes,
           sum(column_data_uncompressed_bytes) AS pid_raw
    FROM clusterAllReplicas('default', system.parts_columns)
    WHERE active AND database = (SELECT currentDatabase()) AND table = 'work_items' AND column = 'project_id' AND cost_gate = 0
    GROUP BY replica_tag
) AS c ON c.replica_tag = p.replica_tag
LEFT JOIN (
    SELECT cityHash64(hostName()) % 1000000 AS replica_tag, count() AS n_open, sum(parts_to_do) AS n_todo
    FROM clusterAllReplicas('default', system.mutations)
    WHERE database = (SELECT currentDatabase()) AND table = 'work_items' AND NOT is_done AND cost_gate = 0
    GROUP BY replica_tag
) AS m ON m.replica_tag = p.replica_tag
LEFT JOIN (
    SELECT cityHash64(hostName()) % 1000000 AS replica_tag, count() AS idx
    FROM clusterAllReplicas('default', system.data_skipping_indices)
    WHERE database = (SELECT currentDatabase()) AND table = 'work_items' AND name = 'work_items_project_id_bf' AND cost_gate = 0
    GROUP BY replica_tag
) AS i ON i.replica_tag = p.replica_tag
ORDER BY replica_tag;

-- S2 (CH 175 backfill: work_graph_issue_pr active parts per replica). WANT N rows, on every row: parts > 0, rows > 0,
--   first_seen_table = 0, first_seen_mv = 0, verdict = OK.
--   STOP arms: verdict STOP-TIME (est_s > 480); verdict INFO-175-APPLIED before the cut = the chain ran in part (STOP).
--   READ: rows = the rows the INSERT .. SELECT reads (no FINAL: every stored row, merged or not). read_cols_bytes /
--   read_cols_raw_bytes = the five columns it reads (org_id, repo_id, work_item_id, pr_number, last_synced).
--   mem_upper_mib = rows x 200 bytes: the GROUP BY state if every row were its own link key (S4 gives the real key
--   count). Lock risk: CREATE TABLE / MATERIALIZED VIEW are metadata; the INSERT reads with no lock; the risk is time
--   and memory, and the retry rows (header).
WITH (SELECT throwIf((SELECT count() FROM clusterAllReplicas('default', system.one)) > 16, 'STOP-COST-GATE')) AS cost_gate
SELECT p.replica_tag AS replica_tag, p.n_parts AS parts, p.n_rows AS rows, p.n_bytes AS bytes_on_disk,
       p.mx_rows AS max_part_rows, p.mx_bytes AS max_part_bytes,
       c.cols_bytes AS read_cols_bytes, c.cols_raw AS read_cols_raw_bytes,
       o.fs_table AS first_seen_table, o.fs_mv AS first_seen_mv,
       round(p.n_rows * 200 / 1048576) AS mem_upper_mib,
       round(p.n_rows / 1000000 + p.n_parts * 0.05, 1) AS est_s,
       multiIf(o.fs_table > 0 OR o.fs_mv > 0, 'INFO-175-APPLIED', est_s > 480, 'STOP-TIME', 'OK') AS verdict
FROM (
    SELECT cityHash64(hostName()) % 1000000 AS replica_tag, count() AS n_parts, sum(rows) AS n_rows, sum(bytes_on_disk) AS n_bytes,
           max(rows) AS mx_rows, max(bytes_on_disk) AS mx_bytes
    FROM clusterAllReplicas('default', system.parts)
    WHERE active AND database = (SELECT currentDatabase()) AND table = 'work_graph_issue_pr' AND cost_gate = 0
    GROUP BY replica_tag
) AS p
LEFT JOIN (
    SELECT cityHash64(hostName()) % 1000000 AS replica_tag, sum(column_data_compressed_bytes) AS cols_bytes,
           sum(column_data_uncompressed_bytes) AS cols_raw
    FROM clusterAllReplicas('default', system.parts_columns)
    WHERE active AND database = (SELECT currentDatabase()) AND table = 'work_graph_issue_pr'
      AND column IN ('org_id', 'repo_id', 'work_item_id', 'pr_number', 'last_synced') AND cost_gate = 0
    GROUP BY replica_tag
) AS c ON c.replica_tag = p.replica_tag
LEFT JOIN (
    SELECT cityHash64(hostName()) % 1000000 AS replica_tag,
           countIf(name = 'work_graph_issue_pr_first_seen') AS fs_table, countIf(name = 'work_graph_issue_pr_first_seen_mv') AS fs_mv
    FROM clusterAllReplicas('default', system.tables)
    WHERE database = (SELECT currentDatabase()) AND cost_gate = 0
    GROUP BY replica_tag
) AS o ON o.replica_tag = p.replica_tag
ORDER BY replica_tag;

-- S3 (CH 174 INFO: test_case_results, codec change only). WANT N rows, on every row: parts > 0, zstd_cols = 0 before the
--   cut (2 after it). INFO: rows, bytes_on_disk, name_cols_bytes, open_mutations.
--   READ: 174 is MODIFY COLUMN .. CODEC only = table metadata, no mutation (the CI leg proves 0 mutations and the same
--   part names after it); size here is INFO for the background merges that recompress old parts later. No time risk in
--   the hook. zstd_cols = 2 before the cut = 174 ran already (INFO to pm).
WITH (SELECT throwIf((SELECT count() FROM clusterAllReplicas('default', system.one)) > 16, 'STOP-COST-GATE')) AS cost_gate
SELECT p.replica_tag AS replica_tag, p.n_parts AS parts, p.n_rows AS rows, p.n_bytes AS bytes_on_disk,
       c.name_bytes AS name_cols_bytes, k.n_zstd AS zstd_cols, m.n_open AS open_mutations
FROM (
    SELECT cityHash64(hostName()) % 1000000 AS replica_tag, count() AS n_parts, sum(rows) AS n_rows, sum(bytes_on_disk) AS n_bytes
    FROM clusterAllReplicas('default', system.parts)
    WHERE active AND database = (SELECT currentDatabase()) AND table = 'test_case_results' AND cost_gate = 0
    GROUP BY replica_tag
) AS p
LEFT JOIN (
    SELECT cityHash64(hostName()) % 1000000 AS replica_tag, sum(column_data_compressed_bytes) AS name_bytes
    FROM clusterAllReplicas('default', system.parts_columns)
    WHERE active AND database = (SELECT currentDatabase()) AND table = 'test_case_results'
      AND column IN ('case_name', 'class_name') AND cost_gate = 0
    GROUP BY replica_tag
) AS c ON c.replica_tag = p.replica_tag
LEFT JOIN (
    SELECT cityHash64(hostName()) % 1000000 AS replica_tag, countIf(position(compression_codec, 'ZSTD(3)') > 0) AS n_zstd
    FROM clusterAllReplicas('default', system.columns)
    WHERE database = (SELECT currentDatabase()) AND table = 'test_case_results' AND name IN ('case_name', 'class_name')
      AND cost_gate = 0
    GROUP BY replica_tag
) AS k ON k.replica_tag = p.replica_tag
LEFT JOIN (
    SELECT cityHash64(hostName()) % 1000000 AS replica_tag, count() AS n_open
    FROM clusterAllReplicas('default', system.mutations)
    WHERE database = (SELECT currentDatabase()) AND table = 'test_case_results' AND NOT is_done AND cost_gate = 0
    GROUP BY replica_tag
) AS m ON m.replica_tag = p.replica_tag
ORDER BY replica_tag;

-- S4 (CH 175 GROUP BY size: link keys of work_graph_issue_pr, on the replica the route lands on). WANT 1 row:
--   rows_read > 0, orgs = 1, org_rows > 0, verdict = OK.
--   STOP arms: STOP-COST-GATE (code 395) when the table holds > 9,990,000 rows or > 20,000,000,000 bytes: then S2 rows
--   is the size answer and mem_upper_mib the memory bound (pm decision); verdict STOP-ORG (the org control: the prefix
--   names not exactly one org); verdict STOP-MEM (est_group_by_mib > 4096).
--   READ: link_keys_est (uniq, approximate past 65,536 keys) = the rows the backfill writes (one per link key),
--   est_group_by_mib = its GROUP BY state. Work: R + 2P + 1 rows (header).
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_graph_issue_pr')) > 9990000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_graph_issue_pr')) > 20000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT count() AS rows_read,
       uniq(org_id, repo_id, work_item_id, pr_number) AS link_keys_est,
       uniqExactIf(org_id, startsWith(org_id, 'f0f0f0f0')) AS orgs,
       countIf(startsWith(org_id, 'f0f0f0f0')) AS org_rows,
       round(link_keys_est * 200 / 1048576) AS est_group_by_mib,
       multiIf(orgs != 1 OR org_rows = 0, 'STOP-ORG', est_group_by_mib > 4096, 'STOP-MEM', 'OK') AS verdict
FROM work_graph_issue_pr
WHERE cost_gate = 0;
`

const (
	t45Org      = "f0f0f0f0-0045-4600-8000-000000000001"
	t45OrgTwin  = "f0f0f0f0-0045-4600-8000-000000000009"
	t45OrgOther = "e1e1e1e1-0045-4600-8000-000000000002"
	t45Repo     = "45000000-0000-4000-8000-0000000000a1"
	t45Base     = "2001-02-03 04:05:06.000"
)

type t45Result struct {
	columns []string
	rows    [][]string
}

func (r t45Result) col(t *testing.T, row int, column string) string {
	t.Helper()
	for index, name := range r.columns {
		if name == column {
			if row >= len(r.rows) {
				t.Fatalf("no row %d (have %d)", row, len(r.rows))
			}
			return r.rows[row][index]
		}
	}
	t.Fatalf("no column %s in %v", column, r.columns)
	return ""
}

func (r t45Result) num(t *testing.T, row int, column string) float64 {
	t.Helper()
	value, err := strconv.ParseFloat(r.col(t, row, column), 64)
	if err != nil {
		t.Fatalf("column %s row %d: %v", column, row, err)
	}
	return value
}

type t45CH struct {
	ctx   context.Context
	conn  driver.Conn
	stmts map[string]string
}

func t45CHStatements(t *testing.T) ([]string, map[string]string) {
	t.Helper()
	marker := regexp.MustCompile(`^-- (stmtR|S0|S1|S2|S3|S4) `)
	var ids []string
	out := map[string]string{}
	for _, piece := range strings.Split(t45CHSQL, ";\n") {
		statement := strings.TrimSpace(piece)
		if statement == "" {
			continue
		}
		m := marker.FindStringSubmatch(strings.SplitN(statement, "\n", 2)[0])
		if m == nil {
			t.Fatalf("a statement has no marker line:\n%s", statement)
		}
		if _, seen := out[m[1]]; seen {
			t.Fatalf("statement %s twice", m[1])
		}
		ids = append(ids, m[1])
		out[m[1]] = statement
	}
	return ids, out
}

func t45Query(ctx context.Context, conn driver.Conn, statement string) (t45Result, error) {
	rows, err := conn.Query(ctx, statement)
	if err != nil {
		return t45Result{}, err
	}
	defer func() { _ = rows.Close() }()
	result := t45Result{columns: rows.Columns()}
	types := rows.ColumnTypes()
	for rows.Next() {
		dest := make([]any, len(types))
		for index, columnType := range types {
			dest[index] = reflect.New(columnType.ScanType()).Interface()
		}
		if err := rows.Scan(dest...); err != nil {
			return t45Result{}, fmt.Errorf("scan: %w", err)
		}
		row := make([]string, len(dest))
		for index := range dest {
			value := reflect.ValueOf(dest[index]).Elem()
			for value.Kind() == reflect.Pointer && !value.IsNil() {
				value = value.Elem()
			}
			if value.Kind() == reflect.Pointer {
				row[index] = "NULL"
				continue
			}
			row[index] = fmt.Sprint(value.Interface())
		}
		result.rows = append(result.rows, row)
	}
	return result, rows.Err()
}

func (h *t45CH) exec(t *testing.T, statement string) {
	t.Helper()
	if err := h.conn.Exec(h.ctx, statement); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

func (h *t45CH) count(t *testing.T, statement string) uint64 {
	t.Helper()
	var n uint64
	if err := h.conn.QueryRow(h.ctx, statement).Scan(&n); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
	return n
}

func (h *t45CH) text(t *testing.T, id string) string {
	t.Helper()
	statement, ok := h.stmts[id]
	if !ok {
		t.Fatalf("no statement %s", id)
	}
	return statement
}

// t45Mutate replaces old with next; the text must hold old exactly n times.
func t45Mutate(t *testing.T, label, text, old, next string, n int) string {
	t.Helper()
	if got := strings.Count(text, old); got != n {
		t.Fatalf("%s: the text holds %q %d time(s), want %d", label, old, got, n)
	}
	return strings.ReplaceAll(text, old, next)
}

// runText runs one statement, logs "T45CH <label> <id> ..." with its query_log type and read_rows, and returns them.
func (h *t45CH) runText(t *testing.T, label, id, statement string) (t45Result, string, uint64, error) {
	t.Helper()
	comment := fmt.Sprintf("t45ch-%s-%s-%d", id, strings.ReplaceAll(label, " ", "_"), time.Now().UnixNano())
	qctx := clickhouse.Context(h.ctx, clickhouse.WithSettings(clickhouse.Settings{"log_comment": comment}))
	result, err := t45Query(qctx, h.conn, statement)
	h.exec(t, "SYSTEM FLUSH LOGS")
	var typ string
	var readRows uint64
	if qerr := h.conn.QueryRow(h.ctx, "SELECT toString(type), read_rows FROM system.query_log WHERE log_comment = ? AND type != 'QueryStart' ORDER BY event_time_microseconds DESC LIMIT 1", comment).Scan(&typ, &readRows); qerr != nil {
		t.Errorf("T45CH %s %s: no query_log row: %v", label, id, qerr)
	}
	if err != nil {
		t.Logf("T45CH %s %s error type=%s read_rows=%d: %v", label, id, typ, readRows, err)
		return result, typ, readRows, err
	}
	t.Logf("T45CH %s %s type=%s read_rows=%d columns %v", label, id, typ, readRows, result.columns)
	for index, row := range result.rows {
		t.Logf("T45CH %s %s row %d %v", label, id, index, row)
	}
	return result, typ, readRows, nil
}

func (h *t45CH) run(t *testing.T, label, id, statement string) (t45Result, uint64) {
	t.Helper()
	result, _, readRows, err := h.runText(t, label, id, statement)
	if err != nil {
		t.Fatalf("T45CH %s %s: %v", label, id, err)
	}
	return result, readRows
}

// fire sets one cap literal to 0 and wants STOP-COST-GATE (code 395) before any data is read (ExceptionBeforeStart).
func (h *t45CH) fire(t *testing.T, id, capLiteral, zero string) {
	t.Helper()
	statement := t45Mutate(t, "fire "+id, h.text(t, id), capLiteral, zero, 1)
	_, typ, readRows, err := h.runText(t, "fire", id, statement)
	if err == nil || !strings.Contains(err.Error(), "STOP-COST-GATE") || !strings.Contains(err.Error(), "395") {
		t.Errorf("T45CH fire %s %q: err = %v, want code 395 STOP-COST-GATE", id, capLiteral, err)
	}
	if typ != "ExceptionBeforeStart" {
		t.Errorf("T45CH fire %s %q: query_log type %s read_rows %d, want ExceptionBeforeStart", id, capLiteral, typ, readRows)
	}
}

func (h *t45CH) want(t *testing.T, label string, r t45Result, row int, column, want string) {
	t.Helper()
	if got := r.col(t, row, column); got != want {
		t.Errorf("T45CH %s row %d %s = %s, want %s", label, row, column, got, want)
	}
}

func TestFormExecAcpT45ClickHouse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	sum := sha256.Sum256([]byte(t45CHSQL))
	if got := hex.EncodeToString(sum[:]); got != t45CHSHA256 {
		t.Fatalf("FORM text sha256 = %s, want %s", got, t45CHSHA256)
	}
	ids, stmts := t45CHStatements(t)
	if got := strings.Join(ids, ","); got != "stmtR,S0,S1,S2,S3,S4" {
		t.Fatalf("statements = %s", got)
	}

	instance, err := containers.StartClickHouseIsolated(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer closeCancel()
		_ = instance.Close(closeCtx)
	})
	conn, err := clickhousestore.Open(ctx, clickhousestore.DefaultConfig(instance.URI))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	h := &t45CH{ctx: ctx, conn: conn, stmts: stmts}
	var version string
	if err := conn.QueryRow(ctx, "SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("T45CH ClickHouse version %s", version)

	// The chain up to 173 = the live head before the cut; 174..177 come later by the same migrator.
	db, database, err := chmigrate.NewConnDB(ctx, conn)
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
	var pre []chmigrate.ChainFile
	var cut []string
	var insert175 string
	for _, file := range chain {
		number, err := strconv.Atoi(strings.SplitN(file.Version, "_", 2)[0])
		if err != nil {
			t.Fatalf("chain version %q: %v", file.Version, err)
		}
		if number < 174 {
			pre = append(pre, file)
			continue
		}
		cut = append(cut, file.Version)
		if number == 175 {
			for _, statement := range chmigrate.SplitStatements(file.SQL) {
				if strings.HasPrefix(strings.TrimSpace(statement), "INSERT INTO work_graph_issue_pr_first_seen") {
					insert175 = statement
				}
			}
		}
	}
	if len(cut) != 4 || !strings.HasPrefix(cut[0], "174_") || !strings.HasPrefix(cut[3], "177_") || insert175 == "" {
		t.Fatalf("chain above 173 = %v (175 INSERT found %t), want 174..177", cut, insert175 != "")
	}
	if _, err := chmigrate.Upgrade(ctx, db, baseline, pre); err != nil {
		t.Fatalf("upgrade %s to 173: %v", database, err)
	}

	// Fixtures: merges stopped so the part counts hold; three work_items parts, three work_graph_issue_pr parts
	// (1200 rows over 600 link keys of the org, 100 rows over 100 keys of another org), one test_case_results part.
	// Wide parts, as prod's large parts are: a compact part records no per-column sizes in system.parts_columns.
	for _, table := range []string{"work_items", "work_graph_issue_pr", "test_case_results"} {
		h.exec(t, "SYSTEM STOP MERGES "+table)
		h.exec(t, "ALTER TABLE "+table+" MODIFY SETTING min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0")
	}
	h.exec(t, fmt.Sprintf("INSERT INTO work_items (org_id, repo_id, work_item_id, project_id) SELECT '%s', toUUID('%s'), concat('wi-', toString(number)), concat('proj-', toString(number %% 7)) FROM numbers(1000)", t45Org, t45Repo))
	h.exec(t, fmt.Sprintf("INSERT INTO work_items (org_id, repo_id, work_item_id, project_id) SELECT '%s', toUUID('%s'), concat('wi-', toString(number)), concat('proj-', toString(number %% 5)) FROM numbers(1000, 1000)", t45OrgOther, t45Repo))
	h.exec(t, fmt.Sprintf("INSERT INTO work_items (org_id, repo_id, work_item_id, project_id) SELECT '%s', toUUID('%s'), concat('wi-', toString(number)), '' FROM numbers(2000, 500)", t45Org, t45Repo))
	// One INSERT block collapses equal keys of a ReplacingMergeTree (optimize_on_insert), so each copy of a key is its
	// own INSERT: the org's 600 keys twice (a later last_synced the second time), then 100 keys of another org.
	for _, from := range []int{0, 600} {
		h.exec(t, fmt.Sprintf("INSERT INTO work_graph_issue_pr (org_id, repo_id, work_item_id, pr_number, last_synced) SELECT '%s', toUUID('%s'), concat('wi-', toString(number %% 300)), toUInt32(number %% 40), toDateTime64('%s', 3, 'UTC') + toIntervalSecond(number) FROM numbers(%d, 600)", t45Org, t45Repo, t45Base, from))
	}
	h.exec(t, fmt.Sprintf("INSERT INTO work_graph_issue_pr (org_id, repo_id, work_item_id, pr_number, last_synced) SELECT '%s', toUUID('%s'), concat('wi-', toString(number %% 100)), toUInt32(number %% 25), toDateTime64('%s', 3, 'UTC') + toIntervalSecond(number) FROM numbers(100)", t45OrgOther, t45Repo, t45Base))
	h.exec(t, fmt.Sprintf("INSERT INTO test_case_results (org_id, repo_id, run_id, suite_id, case_id, case_name) SELECT '%s', toUUID('%s'), 'run-1', 'suite-1', concat('case-', toString(number)), concat('name-', toString(number)) FROM numbers(300)", t45Org, t45Repo))

	parts := func(table string) string {
		return strconv.FormatUint(h.count(t, "SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = '"+table+"'"), 10)
	}
	wiRows := h.count(t, "SELECT count() FROM work_items")
	prRows := h.count(t, "SELECT count() FROM work_graph_issue_pr")
	keys := h.count(t, "SELECT count() FROM (SELECT DISTINCT org_id, repo_id, work_item_id, pr_number FROM work_graph_issue_pr)")
	if wiRows != 2500 || prRows != 1300 || keys != 700 || parts("work_items") != "3" || parts("work_graph_issue_pr") != "3" {
		t.Fatalf("fixture: work_items %d rows %s parts, work_graph_issue_pr %d rows %s parts, %d keys", wiRows, parts("work_items"), prRows, parts("work_graph_issue_pr"), keys)
	}

	// The FORM before the cut.
	r, _ := h.run(t, "pre", "stmtR", h.text(t, "stmtR"))
	if len(r.rows) != 1 {
		t.Fatalf("stmtR rows = %d, want 1", len(r.rows))
	}
	h.want(t, "pre stmtR", r, 0, "one_rows", "1")
	r, _ = h.run(t, "pre", "S0", h.text(t, "S0"))
	if len(r.rows) != 1 {
		t.Fatalf("S0 rows = %d, want 1", len(r.rows))
	}
	for column, want := range map[string]string{"base_tables": "3", "first_seen_table": "0", "first_seen_mv": "0", "link_reads_table": "0", "project_id_index": "0"} {
		h.want(t, "pre S0", r, 0, column, want)
	}
	r, _ = h.run(t, "pre", "S1", h.text(t, "S1"))
	if len(r.rows) != 1 {
		t.Fatalf("S1 rows = %d, want 1", len(r.rows))
	}
	for column, want := range map[string]string{"parts": "3", "rows": "2500", "max_part_rows": "1000", "open_mutations": "0", "index_present": "0", "verdict": "OK"} {
		h.want(t, "pre S1", r, 0, column, want)
	}
	if r.num(t, 0, "project_id_bytes") <= 0 || r.num(t, 0, "max_part_bytes") <= 0 {
		t.Errorf("pre S1: project_id_bytes %s max_part_bytes %s, want > 0", r.col(t, 0, "project_id_bytes"), r.col(t, 0, "max_part_bytes"))
	}
	if est := r.num(t, 0, "est_s"); est < 0.6 || est > 0.7 {
		t.Errorf("pre S1 est_s = %v, want 2500/1e6 + 1000/250000 + 3 x 0.2 = 0.6 (rounded)", est)
	}
	r, _ = h.run(t, "pre", "S2", h.text(t, "S2"))
	if len(r.rows) != 1 {
		t.Fatalf("S2 rows = %d, want 1", len(r.rows))
	}
	for column, want := range map[string]string{"parts": "3", "rows": "1300", "max_part_rows": "600", "first_seen_table": "0", "first_seen_mv": "0", "verdict": "OK"} {
		h.want(t, "pre S2", r, 0, column, want)
	}
	if r.num(t, 0, "read_cols_bytes") <= 0 {
		t.Errorf("pre S2 read_cols_bytes = %s, want > 0", r.col(t, 0, "read_cols_bytes"))
	}
	r, _ = h.run(t, "pre", "S3", h.text(t, "S3"))
	if len(r.rows) != 1 {
		t.Fatalf("S3 rows = %d, want 1", len(r.rows))
	}
	for column, want := range map[string]string{"parts": "1", "rows": "300", "zstd_cols": "0", "open_mutations": "0"} {
		h.want(t, "pre S3", r, 0, column, want)
	}
	if r.num(t, 0, "name_cols_bytes") <= 0 {
		t.Errorf("pre S3 name_cols_bytes = %s, want > 0", r.col(t, 0, "name_cols_bytes"))
	}
	allParts := h.count(t, "SELECT count() FROM system.parts")
	r, readRows := h.run(t, "pre", "S4", h.text(t, "S4"))
	for column, want := range map[string]string{"rows_read": "1300", "link_keys_est": "700", "orgs": "1", "org_rows": "1200", "verdict": "OK"} {
		h.want(t, "pre S4", r, 0, column, want)
	}
	// PASS-path work: one scan of work_graph_issue_pr plus the gate's two system.parts reads.
	if readRows < prRows || readRows > 2*prRows+2*allParts+1 {
		t.Errorf("pre S4 read_rows = %d, want in [R=%d, 2R + 2P + 1 = %d]", readRows, prRows, 2*prRows+2*allParts+1)
	}

	// Every gate fires before any data is read.
	for _, id := range []string{"stmtR", "S0", "S1", "S2", "S3"} {
		h.fire(t, id, "system.one)) > 16,", "system.one)) > 0,")
	}
	h.fire(t, "S4", "> 9990000\n", "> 0\n")
	h.fire(t, "S4", "> 20000000000,", "> 0,")

	// Planted verdict arms.
	r, _ = h.run(t, "mut_time", "S1", t45Mutate(t, "S1 time", h.text(t, "S1"), "est_s > 480, 'STOP-TIME'", "est_s > 0, 'STOP-TIME'", 1))
	h.want(t, "mut_time S1", r, 0, "verdict", "STOP-TIME")
	r, _ = h.run(t, "mut_time", "S2", t45Mutate(t, "S2 time", h.text(t, "S2"), "est_s > 480, 'STOP-TIME'", "est_s > 0, 'STOP-TIME'", 1))
	h.want(t, "mut_time S2", r, 0, "verdict", "STOP-TIME")
	r, _ = h.run(t, "mut_mem", "S4", t45Mutate(t, "S4 mem", h.text(t, "S4"), "est_group_by_mib > 4096, 'STOP-MEM'", "est_group_by_mib > -1, 'STOP-MEM'", 1))
	h.want(t, "mut_mem S4", r, 0, "verdict", "STOP-MEM")
	r, _ = h.run(t, "mut_org", "S4", t45Mutate(t, "S4 org", h.text(t, "S4"), "'f0f0f0f0'", "'e2e2e2e2'", 2))
	h.want(t, "mut_org S4", r, 0, "orgs", "0")
	h.want(t, "mut_org S4", r, 0, "verdict", "STOP-ORG")
	r, _ = h.run(t, "mut_table", "S0", t45Mutate(t, "S0 table", h.text(t, "S0"), "'test_case_results')) AS base_tables", "'test_case_resultz')) AS base_tables", 1))
	h.want(t, "mut_table S0", r, 0, "base_tables", "2")

	// A mutation that never finishes on work_items (merges are stopped, and its WHERE throws if it ever runs).
	held := clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"mutations_sync": 0}))
	if err := conn.Exec(held, "ALTER TABLE work_items DELETE WHERE throwIf(work_item_id != '', 'T45 HELD MUTATION') = 1"); err != nil {
		t.Fatalf("plant the held mutation: %v", err)
	}
	r, _ = h.run(t, "held_mutation", "S1", h.text(t, "S1"))
	h.want(t, "held_mutation S1", r, 0, "open_mutations", "1")
	h.want(t, "held_mutation S1", r, 0, "verdict", "STOP-OPEN-MUTATION")
	h.exec(t, "KILL MUTATION WHERE database = currentDatabase() AND table = 'work_items'")
	deadline := time.Now().Add(60 * time.Second)
	for h.count(t, "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'work_items' AND NOT is_done") != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the held mutation did not end after KILL MUTATION")
		}
		time.Sleep(500 * time.Millisecond)
	}

	// The cut: 174..177 by the real migrator. 176 needs the merge pool of work_items; 174 is checked on a stopped table.
	tcrParts := func() string {
		var names string
		if err := conn.QueryRow(ctx, "SELECT arrayStringConcat(arraySort(groupArray(name)), ',') FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_case_results'").Scan(&names); err != nil {
			t.Fatal(err)
		}
		return names
	}
	tcrBefore := tcrParts()
	h.exec(t, "SYSTEM START MERGES work_items")
	if _, err := chmigrate.Upgrade(ctx, db, baseline, chain); err != nil {
		t.Fatalf("upgrade %s to the head: %v", database, err)
	}
	if n := h.count(t, "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'test_case_results'"); n != 0 {
		t.Errorf("174 queued %d mutation(s) on test_case_results, want 0 (codec change = metadata only)", n)
	}
	if got := tcrParts(); got != tcrBefore {
		t.Errorf("174 changed the test_case_results parts: %s -> %s", tcrBefore, got)
	}
	if n := h.count(t, "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'work_items' AND NOT is_done"); n != 0 {
		t.Errorf("176 left %d not-done mutation(s) on work_items", n)
	}

	// 175: the backfill holds min(last_synced) per link key; a second run (a Job retry) adds every key again and
	// leaves min(first_seen_at) per key the same.
	h.exec(t, "SYSTEM STOP MERGES work_graph_issue_pr_first_seen")
	perKey := func() string {
		var text string
		if err := conn.QueryRow(ctx, "SELECT toString(groupArray(tuple(org_id, toString(repo_id), work_item_id, pr_number, toString(m)))) FROM (SELECT org_id, repo_id, work_item_id, pr_number, min(first_seen_at) AS m FROM work_graph_issue_pr_first_seen GROUP BY org_id, repo_id, work_item_id, pr_number ORDER BY org_id, repo_id, work_item_id, pr_number)").Scan(&text); err != nil {
			t.Fatal(err)
		}
		return text
	}
	var oracle string
	if err := conn.QueryRow(ctx, "SELECT toString(groupArray(tuple(org_id, toString(repo_id), work_item_id, pr_number, toString(m)))) FROM (SELECT org_id, repo_id, work_item_id, pr_number, min(last_synced) AS m FROM work_graph_issue_pr GROUP BY org_id, repo_id, work_item_id, pr_number ORDER BY org_id, repo_id, work_item_id, pr_number)").Scan(&oracle); err != nil {
		t.Fatal(err)
	}
	firstRun := perKey()
	if firstRun != oracle {
		t.Errorf("175 backfill per key != min(last_synced) per key of work_graph_issue_pr")
	}
	rowsBefore := h.count(t, "SELECT count() FROM work_graph_issue_pr_first_seen")
	h.exec(t, insert175)
	rowsAfter := h.count(t, "SELECT count() FROM work_graph_issue_pr_first_seen")
	if rowsAfter-rowsBefore != keys {
		t.Errorf("175 retry added %d rows, want %d (one per link key)", rowsAfter-rowsBefore, keys)
	}
	if perKey() != firstRun {
		t.Errorf("175 retry changed min(first_seen_at) per key")
	}
	t.Logf("T45CH 175 retry: first_seen rows %d -> %d, keys %d, min per key unchanged", rowsBefore, rowsAfter, keys)

	// The FORM after the cut: the train45 objects are there.
	r, _ = h.run(t, "post", "stmtR", h.text(t, "stmtR"))
	h.want(t, "post stmtR", r, 0, "one_rows", "1")
	r, _ = h.run(t, "post", "S0", h.text(t, "S0"))
	for column, want := range map[string]string{"base_tables": "3", "first_seen_table": "1", "first_seen_mv": "1", "link_reads_table": "1", "project_id_index": "1"} {
		h.want(t, "post S0", r, 0, column, want)
	}
	r, _ = h.run(t, "post", "S1", h.text(t, "S1"))
	h.want(t, "post S1", r, 0, "index_present", "1")
	h.want(t, "post S1", r, 0, "verdict", "INFO-INDEX-PRESENT")
	r, _ = h.run(t, "post", "S2", h.text(t, "S2"))
	h.want(t, "post S2", r, 0, "verdict", "INFO-175-APPLIED")
	r, _ = h.run(t, "post", "S3", h.text(t, "S3"))
	h.want(t, "post S3", r, 0, "zstd_cols", "2")
	r, _ = h.run(t, "post", "S4", h.text(t, "S4"))
	h.want(t, "post S4", r, 0, "verdict", "OK")

	// The org rule: a second org under the prefix makes the control STOP.
	h.exec(t, fmt.Sprintf("INSERT INTO work_graph_issue_pr (org_id, repo_id, work_item_id, pr_number, last_synced) VALUES ('%s', toUUID('%s'), 'wi-twin', 1, toDateTime64('%s', 3, 'UTC'))", t45OrgTwin, t45Repo, t45Base))
	r, _ = h.run(t, "twin_org", "S4", h.text(t, "S4"))
	h.want(t, "twin_org S4", r, 0, "orgs", "2")
	h.want(t, "twin_org S4", r, 0, "verdict", "STOP-ORG")
}
