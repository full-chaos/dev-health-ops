//go:build integration

package chmigrate_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	dhclickhouse "github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/busfactor"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/compoundingrisk"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graphqldate"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/home"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/scoperesolve"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/security"
	clickhousestore "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// DO NOT MERGE. Executes the query_log read FORM-13296-3: each statement byte for byte as the FORM text from its stmtR line
// to its end, with the one org prefix swapped to the synthetic f0f0f0f0 (sha256 below = the sha256 of that text). The four
// window tokens are filled per arm from this server's own clock. The query-api statements the FORM counts are produced by the
// real resolvers of this tree (their source files are pinned by sha256 below), so the markers are checked against the text
// ClickHouse logs for them. Each arm checks the out rows, each gate is fired once (cap literal -> 0), and each marker,
// window, threshold and org rule has a mutant.
const f13296SHA256 = "5136faa51690973f901b7e3565504be1ce49a8bd9fc20772d5baec15c244ab67"

const f13296SQL = `-- stmtR (replicas). WANT >= 1 row, one_rows = 1 on every row, one server_version on all rows. N = the row count.
WITH (SELECT throwIf((SELECT count() FROM clusterAllReplicas('default', system.one)) > 16, 'STOP-COST-GATE')) AS cost_gate
SELECT cityHash64(hostName()) % 1000000 AS replica_tag, count() AS one_rows, toString(version()) AS server_version
FROM clusterAllReplicas('default', system.one)
WHERE cost_gate = 0
GROUP BY replica_tag, server_version
ORDER BY replica_tag;

-- S0 (system.parts of every replica). WANT N rows (the stmtR tags), on every row: ql_parts > 0, head_day_kept = 1. INFO: ql_rows, ql_bytes, all_active_parts.
WITH (SELECT throwIf((SELECT count() FROM clusterAllReplicas('default', system.one)) > 16, 'STOP-COST-GATE')) AS cost_gate
SELECT cityHash64(hostName()) % 1000000 AS replica_tag,
       countIf(database = 'system' AND table = 'query_log' AND max_date >= toDate(toDateTime('<H_START>', 'UTC')) - 1) AS ql_parts,
       sumIf(rows, database = 'system' AND table = 'query_log' AND max_date >= toDate(toDateTime('<H_START>', 'UTC')) - 1) AS ql_rows,
       sumIf(bytes_on_disk, database = 'system' AND table = 'query_log' AND max_date >= toDate(toDateTime('<H_START>', 'UTC')) - 1) AS ql_bytes,
       toString(minIf(min_date, database = 'system' AND table = 'query_log')) AS ql_min_day,
       toUInt8(countIf(database = 'system' AND table = 'query_log') > 0
               AND minIf(min_date, database = 'system' AND table = 'query_log') <= toDate(toDateTime('<H_START>', 'UTC'))) AS head_day_kept,
       count() AS all_active_parts
FROM clusterAllReplicas('default', system.parts)
WHERE active AND cost_gate = 0
GROUP BY replica_tag
ORDER BY replica_tag;

-- ORG1 (the org prefix names ONE org). WANT orgs = 1. INFO: org_rows.
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('repos')) > 5000000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('repos')) > 4000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT uniqExact(org_id) AS orgs, count() AS org_rows
FROM repos
WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0;

-- stmtT3 (per replica: the oldest kept row, the post arm W live and kept, the HC control in W and its hours). WANT (card B4): N rows (the stmtR tags),
--   cut = 0 (log_min_time <= W_START), w_head_rows > 0, w_rows > 0, hc_w > 0, hc_hours = expected_hours. cut = 1 = the card's arm R (w_start_eff).
WITH (SELECT throwIf(
  (SELECT count() FROM clusterAllReplicas('default', system.one)) > 16
  OR (SELECT sum(rows) FROM clusterAllReplicas('default', system.parts) WHERE active AND database = 'system' AND table = 'query_log' AND max_date >= toDate(toDateTime('<H_START>', 'UTC')) - 1) > 9000000
  OR (SELECT sum(bytes_on_disk) FROM clusterAllReplicas('default', system.parts) WHERE active AND database = 'system' AND table = 'query_log' AND max_date >= toDate(toDateTime('<H_START>', 'UTC')) - 1) > 50000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT replica_tag,
       toString(any(lmt)) AS log_min_time,
       any(cut) AS cut,
       toString(any(eff)) AS w_start_eff,
       sumIf(rows_w, incl AND m < eff + INTERVAL 30 MINUTE) AS w_head_rows,
       sumIf(rows_w, incl) AS w_rows,
       sumIf(hc_rows, incl) AS hc_w,
       uniqExactIf(toStartOfHour(m), incl AND hc_rows > 0) AS hc_hours,
       any(dateDiff('hour', toStartOfHour(eff), toStartOfHour(toDateTime('<W_END>', 'UTC') - INTERVAL 1 SECOND)) + 1) AS expected_hours
FROM (
    SELECT replica_tag, m, rows_w, hc_rows, lmt,
           toUInt8(lmt > toDateTime('<W_START>', 'UTC')) AS cut,
           if(cut = 1, toStartOfMinute(lmt) + toIntervalMinute(if(lmt > toStartOfMinute(lmt), 2, 1)), toDateTime('<W_START>', 'UTC')) AS eff,
           toUInt8(cut = 0 OR m >= eff) AS incl
    FROM (
        SELECT replica_tag, m, rows_w, hc_rows, min(min_t) OVER (PARTITION BY replica_tag) AS lmt
        FROM (
            SELECT cityHash64(hostName()) % 1000000 AS replica_tag,
                   toStartOfMinute(toTimeZone(event_time, 'UTC')) AS m,
                   countIf(event_time >= toDateTime('<W_START>', 'UTC') AND event_time < toDateTime('<W_END>', 'UTC')) AS rows_w,
                   countIf(event_time >= toDateTime('<W_START>', 'UTC') AND event_time < toDateTime('<W_END>', 'UTC') AND type = 'QueryFinish' AND is_initial_query = 1
                           AND position(query, concat('SELECT maxOrNull(computed_at) AS last_', 'ingested_at')) > 0) AS hc_rows,
                   toTimeZone(min(event_time), 'UTC') AS min_t
            FROM clusterAllReplicas('default', system.query_log)
            WHERE event_date >= toDate(toDateTime('<H_START>', 'UTC')) - 1 AND event_time < toDateTime('<W_END>', 'UTC')
              AND cost_gate = 0
            GROUP BY replica_tag, m
        )
    )
)
WHERE cost_gate = 0
GROUP BY replica_tag
ORDER BY replica_tag;

-- QB (the read-back: one row per arm x class, 14 rows, over all replicas). WANTs and endings: card section 4 (B5).
WITH (SELECT throwIf(
  (SELECT count() FROM clusterAllReplicas('default', system.one)) > 16
  OR (SELECT sum(rows) FROM clusterAllReplicas('default', system.parts) WHERE active AND database = 'system' AND table = 'query_log' AND max_date >= toDate(toDateTime('<H_START>', 'UTC')) - 1) > 9000000
  OR (SELECT sum(bytes_on_disk) FROM clusterAllReplicas('default', system.parts) WHERE active AND database = 'system' AND table = 'query_log' AND max_date >= toDate(toDateTime('<H_START>', 'UTC')) - 1) > 50000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT g.arm AS arm, g.class AS class,
       q.finished AS finished, q.failed AS failed, q.max_code AS max_code,
       q.p50_ms AS p50_ms, q.p95_ms AS p95_ms, q.max_ms AS max_ms, q.over_2s AS over_2s,
       q.max_read_rows AS max_read_rows, q.zero_result AS zero_result, q.with_repos_final AS with_repos_final,
       q.replicas_with_rows AS replicas_with_rows
FROM (SELECT arrayJoin(['H', 'W']) AS arm, arrayJoin(['BF', 'CR', 'DX', 'HC', 'RX', 'SA', 'SO']) AS class FROM system.one) AS g
LEFT JOIN (
    SELECT arm, class,
           countIf(type = 'QueryFinish') AS finished,
           countIf(type != 'QueryFinish') AS failed,
           max(exception_code) AS max_code,
           quantileExactIf(0.5)(query_duration_ms, type = 'QueryFinish') AS p50_ms,
           quantileExactIf(0.95)(query_duration_ms, type = 'QueryFinish') AS p95_ms,
           maxIf(query_duration_ms, type = 'QueryFinish') AS max_ms,
           countIf(type = 'QueryFinish' AND query_duration_ms > 2000) AS over_2s,
           maxIf(read_rows, type = 'QueryFinish') AS max_read_rows,
           countIf(type = 'QueryFinish' AND result_rows = 0) AS zero_result,
           countIf(type = 'QueryFinish' AND repos_final = 1) AS with_repos_final,
           uniqExact(replica_tag) AS replicas_with_rows
    FROM (
        SELECT cityHash64(hostName()) % 1000000 AS replica_tag, type, exception_code, query_duration_ms, read_rows, result_rows,
               multiIf(event_time >= toDateTime('<H_START>', 'UTC') AND event_time < toDateTime('<H_END>', 'UTC'), 'H',
                       event_time >= toDateTime('<W_START>', 'UTC') AND event_time < toDateTime('<W_END>', 'UTC'), 'W', '') AS arm,
               multiIf(position(query, concat('SELECT maxOrNull(computed_at) AS last_', 'ingested_at')) > 0, 'HC',
                       position(query, concat('FROM git_commit_', 'stats AS gcs FINAL')) > 0, 'BF',
                       sec = 1 AND position(query, concat('sa.descr', 'iption')) > 0, 'SA',
                       sec = 1, 'SO',
                       position(query, concat('argMax(tuple(compounding_', 'risk), computed_at)')) > 0
                         OR position(query, concat('tupleElement(latest_row, 19) AS latest_', 'computed_at')) > 0, 'CR',
                       position(query, concat('SELECT toString(id) AS ', 'hit')) > 0, 'RX',
                       position(query, concat('SELECT author_email AS ', 'hit')) > 0, 'DX', '') AS class,
               toUInt8(position(query, concat('SELECT toString(id) FROM repos', ' FINAL')) > 0) AS repos_final,
               toUInt8(position(query, concat('FROM security_', 'alerts sa FINAL')) > 0 OR position(query, concat('FROM security_', 'alerts AS sa FINAL')) > 0) AS sec
        FROM clusterAllReplicas('default', system.query_log)
        WHERE event_date >= toDate(toDateTime('<H_START>', 'UTC')) - 1
          AND event_time >= toDateTime('<H_START>', 'UTC') AND event_time < toDateTime('<W_END>', 'UTC')
          AND type != 'QueryStart' AND is_initial_query = 1
          AND cost_gate = 0
    )
    WHERE arm != '' AND class != ''
    GROUP BY arm, class
) AS q ON q.arm = g.arm AND q.class = g.class
WHERE cost_gate = 0
ORDER BY arm, class;
`

// The source files of the counted statements, as at the live query-api pin. Another content = the leg did not run those texts.
var f13296Sources = map[string]string{
	"internal/queryapi/busfactor/busfactor.go":       "66ad6c98a6755a901ccecc5645ae95d0d7d83289d92bf535815453e7b4105233",
	"internal/queryapi/security/alerts.go":           "91b74e3990f5ef6b096e041e83e99c15304ba1d104630ba6e27e22410d924895",
	"internal/queryapi/security/overview.go":         "1cf60b7c94dad8c82ae5a3543bd1bd632e51412c37160d2908c9870a03f0d959",
	"internal/queryapi/security/filter.go":           "29e1b2338f399e84a73f9dbf1fdabe327a41e013cbd993e5ad689c6dd8ce439c",
	"internal/queryapi/compoundingrisk/read.go":      "8db672ba4c2057423905f6a05cbe7242e589dfef7e2b98190aaed984c302c647",
	"internal/queryapi/scoperesolve/scoperesolve.go": "64d84b6bbe4f476067e49f44f396ae7a3146efef99d80d58e458a20ea3c75f4d",
	"internal/queryapi/home/queries_freshness.go":    "81dba1f7747e6707dd54073477129ba38c2230522147927e297ec6741764f68a",
	"internal/storage/clickhouse/liverow/liverow.go": "fccbefbae0d3f8d25b933f375e7f9d9e14d9b83c5e31a15ece7cfc478a826799",
}

const (
	f13296Org      = "f0f0f0f0-1329-4600-8000-000000000001"
	f13296OrgTwin  = "f0f0f0f0-1329-4600-8000-000000000009"
	f13296OrgOther = "e1e1e1e1-1329-4600-8000-000000000002"
	f13296RepoA    = "13296000-0000-4000-8000-0000000000a1"
	f13296RepoB    = "13296000-0000-4000-8000-0000000000b2"
	f13296Unknown  = "13296000-0000-4000-8000-0000000000ff"
	f13296Dev      = "nobody@example.invalid"
	f13296Layout   = "2006-01-02 15:04:05"
)

var f13296Classes = []string{"BF", "CR", "DX", "HC", "RX", "SA", "SO"}

type f13296Result struct {
	columns []string
	rows    [][]string
}

type f13296H struct {
	ctx    context.Context
	conn   driver.Conn
	client *dhclickhouse.Client
	stmts  map[string]string
	tokens map[string]string
}

// f13296Count is one QB row as the WANT names it.
type f13296Count struct {
	finished, failed, zero, reposFinal int
}

func f13296Statements(t *testing.T, text string) ([]string, map[string]string) {
	t.Helper()
	marker := regexp.MustCompile(`^-- (stmtR|S0|ORG1|stmtT3|QB) `)
	var ids []string
	out := map[string]string{}
	for _, piece := range strings.Split(text, ";\n") {
		statement := strings.TrimSpace(piece)
		if statement == "" {
			continue
		}
		first := strings.SplitN(statement, "\n", 2)[0]
		m := marker.FindStringSubmatch(first + " ")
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

func f13296Query(ctx context.Context, conn driver.Conn, statement string) (f13296Result, error) {
	rows, err := conn.Query(ctx, statement)
	if err != nil {
		return f13296Result{}, err
	}
	defer func() { _ = rows.Close() }()
	result := f13296Result{columns: rows.Columns()}
	types := rows.ColumnTypes()
	for rows.Next() {
		dest := make([]any, len(types))
		for index, columnType := range types {
			dest[index] = reflect.New(columnType.ScanType()).Interface()
		}
		if err := rows.Scan(dest...); err != nil {
			return f13296Result{}, fmt.Errorf("scan: %w", err)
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

func (h *f13296H) exec(t *testing.T, statement string) {
	t.Helper()
	if err := h.conn.Exec(h.ctx, statement); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

func (h *f13296H) flush(t *testing.T) {
	t.Helper()
	h.exec(t, "SYSTEM FLUSH LOGS")
}

// serverNow is the server clock in UTC (query_log event_time is the server clock).
func (h *f13296H) serverNow(t *testing.T) time.Time {
	t.Helper()
	var text string
	if err := h.conn.QueryRow(h.ctx, "SELECT toString(now(), 'UTC')").Scan(&text); err != nil {
		t.Fatal(err)
	}
	at, err := time.ParseInLocation(f13296Layout, text, time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	return at
}

func (h *f13296H) waitPast(t *testing.T, at time.Time) {
	t.Helper()
	h.waitPastWithin(t, at, 30*time.Second)
}

// waitPastWithin polls the server clock until it passes at, for at most bound, and logs the wait.
func (h *f13296H) waitPastWithin(t *testing.T, at time.Time, bound time.Duration) {
	t.Helper()
	started := time.Now()
	defer func() { t.Logf("F13296 waited %s for the server clock to pass %s", time.Since(started).Round(time.Millisecond), at.Format(f13296Layout)) }()
	deadline := started.Add(bound)
	for !h.serverNow(t).After(at) {
		if time.Now().After(deadline) {
			t.Fatalf("server clock did not pass %s", at.Format(f13296Layout))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func (h *f13296H) text(t *testing.T, id string, tokens map[string]string) string {
	t.Helper()
	statement, ok := h.stmts[id]
	if !ok {
		t.Fatalf("no statement %s", id)
	}
	for name, value := range tokens {
		statement = strings.ReplaceAll(statement, "<"+name+">", value)
	}
	if strings.Contains(statement, "<H_") || strings.Contains(statement, "<W_") {
		t.Fatalf("%s holds an unfilled token", id)
	}
	return statement
}

func f13296Mutate(t *testing.T, label, text, old, next string) string {
	t.Helper()
	if n := strings.Count(text, old); n != 1 {
		t.Fatalf("%s: the text holds %q %d time(s), want 1", label, old, n)
	}
	return strings.Replace(text, old, next, 1)
}

// runText runs a statement and logs its out as "F13296 <label> <id> ..." plus its query_log type and read_rows.
func (h *f13296H) runText(t *testing.T, label, id, statement string) (f13296Result, uint64, error) {
	t.Helper()
	comment := fmt.Sprintf("f13296-form-%s-%s-%d", id, strings.ReplaceAll(label, " ", "_"), time.Now().UnixNano())
	qctx := clickhouse.Context(h.ctx, clickhouse.WithSettings(clickhouse.Settings{"log_comment": comment}))
	result, err := f13296Query(qctx, h.conn, statement)
	h.flush(t)
	var typ string
	var readRows uint64
	if qerr := h.conn.QueryRow(h.ctx, "SELECT toString(type), read_rows FROM system.query_log WHERE log_comment = ? AND type != 'QueryStart' ORDER BY event_time_microseconds DESC LIMIT 1", comment).Scan(&typ, &readRows); qerr != nil {
		t.Errorf("F13296 %s %s: no query_log row: %v", label, id, qerr)
	}
	if err != nil {
		t.Logf("F13296 %s %s error type=%s read_rows=%d: %v", label, id, typ, readRows, err)
		return result, readRows, err
	}
	t.Logf("F13296 %s %s type=%s read_rows=%d columns %v", label, id, typ, readRows, result.columns)
	for index, row := range result.rows {
		t.Logf("F13296 %s %s row %d %v", label, id, index, row)
	}
	return result, readRows, nil
}

func (h *f13296H) run(t *testing.T, label, id, statement string) (f13296Result, uint64) {
	t.Helper()
	result, readRows, err := h.runText(t, label, id, statement)
	if err != nil {
		t.Errorf("F13296 %s %s: %v", label, id, err)
	}
	return result, readRows
}

// fire sets one cap literal of a statement to 0 and wants STOP-COST-GATE before any data is read (ExceptionBeforeStart).
func (h *f13296H) fire(t *testing.T, id, capLiteral string) {
	t.Helper()
	statement := f13296Mutate(t, "fire "+id, h.text(t, id, h.tokens), capLiteral, "> 0")
	comment := fmt.Sprintf("f13296-fire-%s-%d", id, time.Now().UnixNano())
	qctx := clickhouse.Context(h.ctx, clickhouse.WithSettings(clickhouse.Settings{"log_comment": comment}))
	_, err := f13296Query(qctx, h.conn, statement)
	if err == nil || !strings.Contains(err.Error(), "STOP-COST-GATE") {
		t.Errorf("F13296 fire %s %q: err = %v, want STOP-COST-GATE", id, capLiteral, err)
		return
	}
	h.flush(t)
	var typ string
	var readRows uint64
	if err := h.conn.QueryRow(h.ctx, "SELECT toString(type), read_rows FROM system.query_log WHERE log_comment = ? AND type != 'QueryStart' LIMIT 1", comment).Scan(&typ, &readRows); err != nil {
		t.Errorf("F13296 fire %s: no query_log row: %v", id, err)
		return
	}
	t.Logf("F13296 fire %s %q: type=%s read_rows=%d", id, capLiteral, typ, readRows)
	if typ != "ExceptionBeforeStart" {
		t.Errorf("F13296 fire %s %q: query_log type %s, want ExceptionBeforeStart", id, capLiteral, typ)
	}
}

func f13296Col(t *testing.T, r f13296Result, row int, column string) string {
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

func f13296Int(t *testing.T, r f13296Result, row int, column string) int {
	t.Helper()
	value, err := strconv.Atoi(f13296Col(t, r, row, column))
	if err != nil {
		t.Fatalf("column %s row %d: %v", column, row, err)
	}
	return value
}

// wantQB checks the 14 rows (arm H, W x class, in ORDER BY arm, class order) against want; a class missing from want wants 0.
func f13296WantQB(t *testing.T, label string, r f13296Result, want map[string]f13296Count) {
	t.Helper()
	if len(r.rows) != 2*len(f13296Classes) {
		t.Errorf("%s: %d rows, want %d", label, len(r.rows), 2*len(f13296Classes))
		return
	}
	index := 0
	for _, arm := range []string{"H", "W"} {
		for _, class := range f13296Classes {
			if got := f13296Col(t, r, index, "arm") + "/" + f13296Col(t, r, index, "class"); got != arm+"/"+class {
				t.Errorf("%s row %d = %s, want %s/%s", label, index, got, arm, class)
			}
			w := want[arm+"/"+class]
			got := f13296Count{
				finished:   f13296Int(t, r, index, "finished"),
				failed:     f13296Int(t, r, index, "failed"),
				zero:       f13296Int(t, r, index, "zero_result"),
				reposFinal: f13296Int(t, r, index, "with_repos_final"),
			}
			if class != "RX" && class != "DX" {
				got.zero, w.zero = 0, 0
			}
			if got != w {
				t.Errorf("%s %s/%s = %+v, want %+v", label, arm, class, got, w)
			}
			if f13296Int(t, r, index, "over_2s") != 0 && !strings.HasPrefix(label, "mut_over") {
				t.Errorf("%s %s/%s over_2s = %s", label, arm, class, f13296Col(t, r, index, "over_2s"))
			}
			index++
		}
	}
}

// oracle counts query_log rows of one resolver call (its log_comment) by an independent signal: the tables it read.
func (h *f13296H) oracle(t *testing.T, comment, where string) int {
	t.Helper()
	var n uint64
	statement := "SELECT count() FROM system.query_log WHERE log_comment = ? AND type != 'QueryStart' AND is_initial_query = 1 AND " + where
	if err := h.conn.QueryRow(h.ctx, statement, comment).Scan(&n); err != nil {
		t.Fatalf("oracle %s: %v", comment, err)
	}
	return int(n)
}

func f13296Tables(suffix string) string {
	return fmt.Sprintf("arrayExists(x -> endsWith(x, '.%s'), tables)", suffix)
}

func f13296Ctx(ctx context.Context, comment string, extra clickhouse.Settings) context.Context {
	settings := clickhouse.Settings{"log_comment": comment}
	for name, value := range extra {
		settings[name] = value
	}
	return clickhouse.Context(ctx, clickhouse.WithSettings(settings))
}

func f13296Start(t *testing.T) *f13296H {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	t.Cleanup(cancel)
	sum := sha256.Sum256([]byte(f13296SQL))
	if got := hex.EncodeToString(sum[:]); got != f13296SHA256 {
		t.Fatalf("sha256 of the embedded text = %s, want %s", got, f13296SHA256)
	}
	for _, m := range regexp.MustCompile(`startsWith\((?:[a-z]+\.)?org_id, '([^']*)'\)`).FindAllStringSubmatch(f13296SQL, -1) {
		if m[1] != "f0f0f0f0" {
			t.Fatalf("the embedded text holds an org prefix other than the synthetic f0f0f0f0")
		}
	}
	if got, want := len(regexp.MustCompile(`\bquery\b`).FindAllString(f13296SQL, -1)), strings.Count(f13296SQL, "position(query, "); got != want {
		t.Fatalf("the text names the query column %d times, %d of them inside position(query, ...): it must never select it", got, want)
	}
	if strings.Contains(f13296SQL, "formatted_query") {
		t.Fatalf("the text names formatted_query")
	}
	for path, want := range f13296Sources {
		body, err := os.ReadFile(filepath.Join("..", "..", path))
		if err != nil {
			t.Fatal(err)
		}
		got := sha256.Sum256(body)
		if hex.EncodeToString(got[:]) != want {
			t.Fatalf("%s sha256 = %s, want %s (the live query-api pin)", path, hex.EncodeToString(got[:]), want)
		}
	}
	ids, stmts := f13296Statements(t, f13296SQL)
	if got := strings.Join(ids, ","); got != "stmtR,S0,ORG1,stmtT3,QB" {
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
	chschema.Apply(ctx, t, instance)
	conn, err := clickhousestore.Open(ctx, clickhousestore.DefaultConfig(instance.URI))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client, err := dhclickhouse.NewClickHouseQueryClientWithOptions(dhclickhouse.Options{DSN: instance.URI})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	h := &f13296H{ctx: ctx, conn: conn, client: client, stmts: stmts}
	var version string
	if err := conn.QueryRow(ctx, "SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("F13296 ClickHouse version %s", version)
	for _, row := range []struct{ id, repo, org string }{
		{f13296RepoA, "acme/api", f13296Org},
		{f13296RepoB, "other/api", f13296OrgOther},
	} {
		h.exec(t, fmt.Sprintf("INSERT INTO repos (id, repo, created_at, last_synced, org_id, provider) VALUES ('%s', '%s', '2026-07-01 10:00:00.000', '2026-07-01 10:00:00.000', '%s', 'github')", row.id, row.repo, row.org))
	}
	return h
}

// calls runs the resolvers of one arm; each call carries its own log_comment. It returns the comments by call name.
func (h *f13296H) calls(t *testing.T, arm string, names []string) map[string]string {
	t.Helper()
	comments := map[string]string{}
	now := time.Now().UTC()
	day := graphqldate.New(time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC))
	for _, name := range names {
		comment := fmt.Sprintf("f13296-call-%s-%s-%d", arm, name, time.Now().UnixNano())
		comments[name] = comment
		ctx := f13296Ctx(h.ctx, comment, nil)
		var err error
		switch name {
		case "home":
			// The HC statement runs whatever the other home reads answer: its count is checked, the answer is not.
			if _, homeErr := home.BuildResponse(ctx, h.client, nil, f13296Org, home.DefaultFilters(), now); homeErr != nil {
				t.Logf("F13296 call %s home: %v", arm, homeErr)
			}
		case "bf":
			_, err = busfactor.Resolve(ctx, h.client, f13296Org, nil, now)
		case "bffail":
			_, err = busfactor.Resolve(f13296Ctx(h.ctx, comment, clickhouse.Settings{"max_columns_to_read": 1}), h.client, f13296Org, nil, now)
			if err == nil {
				t.Errorf("F13296 call %s %s: no error, want a refused statement", arm, name)
			}
			err = nil
		case "alerts":
			_, err = security.ResolveAlerts(ctx, h.client, f13296Org, nil, nil)
		case "overview":
			_, err = security.ResolveOverview(ctx, h.client, f13296Org, nil)
		case "crday":
			_, err = compoundingrisk.Resolve(ctx, h.client, f13296Org, &model.CompoundingRiskFilterInput{Breakout: model.CompoundingRiskScopeRepo, RepoIds: []string{f13296RepoA}, TrendDays: 7}, now)
		case "crrows":
			_, err = compoundingrisk.Resolve(ctx, h.client, f13296Org, &model.CompoundingRiskFilterInput{Day: &day, Breakout: model.CompoundingRiskScopeRepo, RepoIds: []string{f13296RepoA}, TrendDays: 7}, now)
		case "rxknown", "rxunknown", "dxunknown":
			level, id, want := "repo", f13296RepoA, false
			if name == "rxunknown" {
				id, want = f13296Unknown, true
			}
			if name == "dxunknown" {
				level, id, want = "developer", f13296Dev, true
			}
			var unresolved bool
			unresolved, err = scoperesolve.Unresolved(ctx, h.client, f13296Org, level, []string{id})
			if err == nil && unresolved != want {
				t.Errorf("F13296 call %s %s: unresolved = %v, want %v", arm, name, unresolved, want)
			}
		default:
			t.Fatalf("no call %s", name)
		}
		if err != nil {
			t.Errorf("F13296 call %s %s: %v", arm, name, err)
		}
	}
	return comments
}

// TestFormExecAcp13296QueryLog runs every FORM-13296-1 statement on the head schema. One subtest per arm.
func TestFormExecAcp13296QueryLog(t *testing.T) {
	h := f13296Start(t)

	hStart := h.serverNow(t).Add(-2 * time.Second)
	hNames := []string{"home", "bf", "bffail", "alerts", "overview", "crday", "crrows", "rxknown", "rxunknown", "dxunknown"}
	hc := h.calls(t, "H", hNames)
	hEnd := h.serverNow(t).Add(time.Second)
	h.waitPast(t, hEnd)
	wStart := h.serverNow(t)
	wNames := []string{"home", "bf", "rxunknown"}
	wc := h.calls(t, "W", wNames)
	wEnd := h.serverNow(t).Add(time.Second)
	h.waitPast(t, wEnd.Add(time.Second))
	h.flush(t)
	h.tokens = map[string]string{
		"H_START": hStart.Format(f13296Layout), "H_END": hEnd.Format(f13296Layout),
		"W_START": wStart.Format(f13296Layout), "W_END": wEnd.Format(f13296Layout),
	}
	t.Logf("F13296 tokens %v", h.tokens)

	// The independent count: per call, the rows that read the class table (query_log tables), never the FORM markers.
	sum := func(comments map[string]string, names []string, where string) int {
		n := 0
		for _, name := range names {
			if comment, ok := comments[name]; ok {
				n += h.oracle(t, comment, where)
			}
		}
		return n
	}
	finish := "type = 'QueryFinish' AND "
	want := map[string]f13296Count{}
	for arm, comments := range map[string]map[string]string{"H": hc, "W": wc} {
		want[arm+"/BF"] = f13296Count{
			finished: sum(comments, []string{"bf"}, finish+f13296Tables("git_commit_stats")),
			failed:   sum(comments, []string{"bffail"}, "type != 'QueryFinish'"),
		}
		want[arm+"/SA"] = f13296Count{finished: sum(comments, []string{"alerts"}, finish+f13296Tables("security_alerts"))}
		want[arm+"/SO"] = f13296Count{finished: sum(comments, []string{"overview"}, finish+f13296Tables("security_alerts"))}
		want[arm+"/CR"] = f13296Count{
			finished:   sum(comments, []string{"crday", "crrows"}, finish+f13296Tables("compounding_risk_daily")),
			reposFinal: sum(comments, []string{"crday", "crrows"}, finish+f13296Tables("compounding_risk_daily")+" AND "+f13296Tables("repos")),
		}
		want[arm+"/RX"] = f13296Count{
			finished: sum(comments, []string{"rxknown", "rxunknown"}, "type = 'QueryFinish'"),
			zero:     sum(comments, []string{"rxknown", "rxunknown"}, "type = 'QueryFinish' AND result_rows = 0"),
		}
		want[arm+"/DX"] = f13296Count{
			finished: sum(comments, []string{"dxunknown"}, "type = 'QueryFinish'"),
			zero:     sum(comments, []string{"dxunknown"}, "type = 'QueryFinish' AND result_rows = 0"),
		}
		homeCalls := 0
		if _, ok := comments["home"]; ok {
			homeCalls = 1
		}
		// HC: one fetchLastIngestedAt per BuildResponse (home/builder.go:308); its table repo_metrics_daily is read by other home reads too.
		want[arm+"/HC"] = f13296Count{finished: homeCalls}
	}
	// The code-argued counts the oracle must also equal: busfactor 1 statement (busfactor.go:271), alerts 1 (alerts.go),
	// overview 4 (overview.go:30-45), compounding risk 3 (latestDay; latestRows + repoTrend), scope reads 1 each (scoperesolve.go:77).
	codeArgued := map[string]f13296Count{
		"H/BF": {1, 1, 0, 0}, "H/SA": {1, 0, 0, 0}, "H/SO": {4, 0, 0, 0}, "H/CR": {3, 0, 0, 3},
		"H/RX": {2, 0, 1, 0}, "H/DX": {1, 0, 1, 0}, "H/HC": {1, 0, 0, 0},
		"W/BF": {1, 0, 0, 0}, "W/RX": {1, 0, 1, 0}, "W/HC": {1, 0, 0, 0},
	}
	for _, arm := range []string{"H", "W"} {
		for _, class := range f13296Classes {
			key := arm + "/" + class
			if want[key] != codeArgued[key] {
				t.Errorf("F13296 oracle %s = %+v, code-argued %+v", key, want[key], codeArgued[key])
			}
		}
	}
	t.Logf("F13296 want %v", want)
	failCode := h.oracleCode(t, hc["bffail"])

	t.Run("arm_PASS", func(t *testing.T) {
		r, _ := h.run(t, "arm_PASS", "stmtR", h.text(t, "stmtR", h.tokens))
		if len(r.rows) != 1 || f13296Col(t, r, 0, "one_rows") != "1" || f13296Col(t, r, 0, "server_version") != f13296Version(t, h) {
			t.Errorf("stmtR = %v, want 1 row, one_rows 1, the server version", r.rows)
		}
		s0, _ := h.run(t, "arm_PASS", "S0", h.text(t, "S0", h.tokens))
		if len(s0.rows) != 1 || f13296Int(t, s0, 0, "ql_parts") < 1 || f13296Col(t, s0, 0, "head_day_kept") != "1" {
			t.Errorf("S0 = %v, want 1 row, ql_parts > 0, head_day_kept 1", s0.rows)
		}
		o, _ := h.run(t, "arm_PASS", "ORG1", h.text(t, "ORG1", h.tokens))
		if len(o.rows) != 1 || f13296Col(t, o, 0, "orgs") != "1" || f13296Col(t, o, 0, "org_rows") != "1" {
			t.Errorf("ORG1 = %v, want orgs 1, org_rows 1", o.rows)
		}
		st, _ := h.run(t, "arm_PASS", "stmtT3", h.text(t, "stmtT3", h.tokens))
		if len(st.rows) != 1 || f13296Col(t, st, 0, "cut") != "0" || f13296Col(t, st, 0, "w_start_eff") != h.tokens["W_START"] ||
			f13296Col(t, st, 0, "log_min_time") > h.tokens["W_START"] || f13296Int(t, st, 0, "w_head_rows") < 1 || f13296Int(t, st, 0, "w_rows") < 1 ||
			f13296Int(t, st, 0, "hc_w") != want["W/HC"].finished || f13296Int(t, st, 0, "hc_hours") < 1 ||
			f13296Col(t, st, 0, "hc_hours") != f13296Col(t, st, 0, "expected_hours") {
			t.Errorf("stmtT3 = %v, want 1 row, cut 0, w_start_eff = W_START, log_min_time <= W_START, w_head_rows and w_rows > 0, hc_w %d, hc_hours = expected_hours", st.rows, want["W/HC"].finished)
		}
		// The bound is read right before QB: the log grows with every statement this test runs.
		s0b, _ := h.run(t, "arm_PASS_bound", "S0", h.text(t, "S0", h.tokens))
		qb, readRows := h.run(t, "arm_PASS", "QB", h.text(t, "QB", h.tokens))
		f13296WantQB(t, "arm_PASS", qb, want)
		if got := f13296Col(t, qb, 0, "max_code"); got != strconv.Itoa(failCode) || failCode == 0 {
			t.Errorf("QB H/BF max_code = %s, want the refused statement's code %d (non-zero)", got, failCode)
		}
		// PASS-path work: the scan reads at most the query_log part rows S0 counts, plus the gate's system.parts and system.one
		// rows (the gate is referenced twice: 2 x (2 parts reads + system.one)), plus the rows logged between the two reads.
		bound := uint64(f13296Int(t, s0b, 0, "ql_rows")+4*f13296Int(t, s0b, 0, "all_active_parts")) + 256
		t.Logf("F13296 QB read_rows %d bound %d", readRows, bound)
		if readRows > bound {
			t.Errorf("QB read_rows %d > bound %d", readRows, bound)
		}
	})

	t.Run("selfmatch", func(t *testing.T) {
		// A window that holds every FORM run above: the FORM's own logged text matches no class.
		tokens := map[string]string{}
		for name, value := range h.tokens {
			tokens[name] = value
		}
		later := h.serverNow(t).Add(time.Second)
		tokens["W_END"] = later.Format(f13296Layout)
		h.waitPast(t, later)
		h.flush(t)
		qb, _ := h.run(t, "selfmatch", "QB", h.text(t, "QB", tokens))
		f13296WantQB(t, "selfmatch", qb, want)
	})

	t.Run("fire", func(t *testing.T) {
		h.fire(t, "stmtR", "> 16")
		h.fire(t, "S0", "> 16")
		h.fire(t, "ORG1", "> 5000000")
		h.fire(t, "ORG1", "> 4000000000")
		for _, id := range []string{"stmtT3", "QB"} {
			h.fire(t, id, "> 16")
			h.fire(t, id, "> 9000000")
			h.fire(t, id, "> 50000000000")
		}
	})

	t.Run("mutants", func(t *testing.T) {
		base := h.text(t, "QB", h.tokens)
		zero := func(classes ...string) map[string]f13296Count {
			out := map[string]f13296Count{}
			for key, value := range want {
				out[key] = value
			}
			for _, class := range classes {
				out["H/"+class] = f13296Count{}
				out["W/"+class] = f13296Count{}
			}
			return out
		}
		cases := []struct {
			label, old, next string
			want             map[string]f13296Count
		}{
			{"mut_hc", "'ingested_at')", "'ingested_ax')", zero("HC")},
			{"mut_bf", "'stats AS gcs FINAL')", "'stats AS gcs FINAX')", zero("BF")},
			{"mut_so", "sec = 1, 'SO'", "sec = 2, 'SO'", zero("SO")},
			// CI logs the re-serialized form (AS sa): the AS arm kills SA and SO, the code-form arm changes nothing here.
			{"mut_sec_as", "'alerts AS sa FINAL')", "'alerts AS sa FINAX')", zero("SA", "SO")},
			{"mut_sec_code_form", "'alerts sa FINAL')", "'alerts sa FINAX')", want},
			{"mut_rx", "concat('SELECT toString(id) AS ', 'hit')", "concat('SELECT toString(id) AS ', 'hix')", zero("RX")},
			{"mut_dx", "concat('SELECT author_email AS ', 'hit')", "concat('SELECT author_email AS ', 'hix')", zero("DX")},
		}
		sa := zero("SA")
		sa["H/SO"] = f13296Count{finished: want["H/SO"].finished + want["H/SA"].finished}
		cases = append(cases, struct {
			label, old, next string
			want             map[string]f13296Count
		}{"mut_sa_description", "concat('sa.descr', 'iption')", "concat('sa.descr', 'iptiox')", sa})
		crArgMax := zero()
		crArgMax["H/CR"] = f13296Count{finished: 1, reposFinal: 1}
		cases = append(cases, struct {
			label, old, next string
			want             map[string]f13296Count
		}{"mut_cr_argmax", "'risk), computed_at)')", "'risk), computed_ax)')", crArgMax})
		crLatest := zero()
		crLatest["H/CR"] = f13296Count{finished: 2, reposFinal: 2}
		cases = append(cases, struct {
			label, old, next string
			want             map[string]f13296Count
		}{"mut_cr_latest", "'computed_at')) > 0, 'CR'", "'computed_ax')) > 0, 'CR'", crLatest})
		reposFinal := zero()
		reposFinal["H/CR"] = f13296Count{finished: want["H/CR"].finished}
		cases = append(cases, struct {
			label, old, next string
			want             map[string]f13296Count
		}{"mut_repos_final", "'SELECT toString(id) FROM repos', ' FINAL')", "'SELECT toString(id) FROM repos', ' FINAX')", reposFinal})
		zeroResult := zero()
		zeroResult["H/RX"] = f13296Count{finished: want["H/RX"].finished, zero: want["H/RX"].finished - want["H/RX"].zero}
		zeroResult["W/RX"] = f13296Count{finished: want["W/RX"].finished, zero: want["W/RX"].finished - want["W/RX"].zero}
		zeroResult["H/DX"] = f13296Count{finished: want["H/DX"].finished}
		cases = append(cases, struct {
			label, old, next string
			want             map[string]f13296Count
		}{"mut_zero_result", "result_rows = 0", "result_rows = 1", zeroResult})
		for _, c := range cases {
			c := c
			t.Run(c.label, func(t *testing.T) {
				qb, _ := h.run(t, c.label, "QB", f13296Mutate(t, c.label, base, c.old, c.next))
				f13296WantQB(t, c.label, qb, c.want)
			})
		}
		t.Run("mut_over_2s", func(t *testing.T) {
			qb, _ := h.run(t, "mut_over_2s", "QB", f13296Mutate(t, "mut_over_2s", base, "query_duration_ms > 2000", "query_duration_ms >= 0"))
			for index := range qb.rows {
				if f13296Col(t, qb, index, "over_2s") != f13296Col(t, qb, index, "finished") {
					t.Errorf("mut_over_2s row %d over_2s %s != finished %s", index, f13296Col(t, qb, index, "over_2s"), f13296Col(t, qb, index, "finished"))
				}
			}
		})
		t.Run("mut_window_w_empty", func(t *testing.T) {
			tokens := map[string]string{"H_START": h.tokens["H_START"], "H_END": h.tokens["H_END"], "W_START": h.tokens["W_START"], "W_END": h.tokens["W_START"]}
			w := map[string]f13296Count{}
			for key, value := range want {
				if strings.HasPrefix(key, "H/") {
					w[key] = value
				}
			}
			qb, _ := h.run(t, "mut_window_w_empty", "QB", h.text(t, "QB", tokens))
			f13296WantQB(t, "mut_window_w_empty", qb, w)
		})
		t.Run("mut_window_h_empty", func(t *testing.T) {
			tokens := map[string]string{"H_START": h.tokens["H_START"], "H_END": h.tokens["H_START"], "W_START": h.tokens["W_START"], "W_END": h.tokens["W_END"]}
			w := map[string]f13296Count{}
			for key, value := range want {
				if strings.HasPrefix(key, "W/") {
					w[key] = value
				}
			}
			qb, _ := h.run(t, "mut_window_h_empty", "QB", h.text(t, "QB", tokens))
			f13296WantQB(t, "mut_window_h_empty", qb, w)
		})
		t.Run("mut_head_day", func(t *testing.T) {
			hStart, err := time.ParseInLocation(f13296Layout, h.tokens["H_START"], time.UTC)
			if err != nil {
				t.Fatal(err)
			}
			tokens := map[string]string{}
			for name, value := range h.tokens {
				tokens[name] = value
			}
			tokens["H_START"] = hStart.AddDate(0, 0, -3).Format(f13296Layout)
			s0, _ := h.run(t, "mut_head_day", "S0", h.text(t, "S0", tokens))
			if len(s0.rows) != 1 || f13296Col(t, s0, 0, "head_day_kept") != "0" {
				t.Errorf("mut_head_day S0 = %v, want head_day_kept 0", s0.rows)
			}
		})
		t.Run("mut_hc_w_zero", func(t *testing.T) {
			st, _ := h.run(t, "mut_hc_w_zero", "stmtT3", f13296Mutate(t, "mut_hc_w_zero", h.text(t, "stmtT3", h.tokens), "'ingested_at')) > 0) AS hc_rows", "'ingested_ax')) > 0) AS hc_rows"))
			if len(st.rows) != 1 || f13296Col(t, st, 0, "hc_w") != "0" || f13296Col(t, st, 0, "hc_hours") == f13296Col(t, st, 0, "expected_hours") {
				t.Errorf("mut_hc_w_zero stmtT3 = %v, want hc_w 0 and hc_hours != expected_hours (the B4 WANT misses)", st.rows)
			}
		})
		t.Run("mut_org", func(t *testing.T) {
			o, _ := h.run(t, "mut_org_prefix", "ORG1", f13296Mutate(t, "mut_org_prefix", h.text(t, "ORG1", h.tokens), "'f0f0f0f0'", "'f0f0f0f1'"))
			if len(o.rows) != 1 || f13296Col(t, o, 0, "orgs") != "0" {
				t.Errorf("mut_org_prefix ORG1 = %v, want orgs 0", o.rows)
			}
			h.exec(t, fmt.Sprintf("INSERT INTO repos (id, repo, created_at, last_synced, org_id, provider) VALUES ('%s', 'twin/api', '2026-07-01 10:00:00.000', '2026-07-01 10:00:00.000', '%s', 'github')", f13296Unknown, f13296OrgTwin))
			o, _ = h.run(t, "mut_org_twin", "ORG1", h.text(t, "ORG1", h.tokens))
			if len(o.rows) != 1 || f13296Col(t, o, 0, "orgs") != "2" {
				t.Errorf("mut_org_twin ORG1 = %v, want orgs 2", o.rows)
			}
		})
	})

	t.Run("armR", func(t *testing.T) { f13296ArmR(t, h) })
}

// f13296ArmR plants log_min_time > W_START (W_START a day before the log starts): stmtT3 must say cut 1 and the card's
// refill W_START = log_min_time rounded up to the minute + 1 min; QB then runs on that window and counts the HC control.
func f13296ArmR(t *testing.T, h *f13296H) {
	tokens := map[string]string{}
	for name, value := range h.tokens {
		tokens[name] = value
	}
	hStart, err := time.ParseInLocation(f13296Layout, h.tokens["H_START"], time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	tokens["W_START"] = hStart.AddDate(0, 0, -1).Format(f13296Layout)
	var lmtText string
	if err := h.conn.QueryRow(h.ctx, "SELECT toString(toTimeZone(min(event_time), 'UTC')) FROM system.query_log").Scan(&lmtText); err != nil {
		t.Fatal(err)
	}
	lmt, err := time.ParseInLocation(f13296Layout, lmtText, time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	eff := lmt.Truncate(time.Minute).Add(time.Minute)
	if !lmt.Equal(lmt.Truncate(time.Minute)) {
		eff = eff.Add(time.Minute)
	}
	// w_start_eff is up to 2 min after log_min_time (ceil-minute + 1 min): a 150 s bound with margin.
	h.waitPastWithin(t, eff.Add(time.Second), 150*time.Second)
	rc := h.calls(t, "R", []string{"home"})
	end := h.serverNow(t).Add(time.Second)
	h.waitPast(t, end.Add(time.Second))
	h.flush(t)
	tokens["W_END"] = end.Format(f13296Layout)
	st, _ := h.run(t, "armR", "stmtT3", h.text(t, "stmtT3", tokens))
	if len(st.rows) != 1 || f13296Col(t, st, 0, "cut") != "1" || f13296Col(t, st, 0, "log_min_time") != lmtText ||
		f13296Col(t, st, 0, "w_start_eff") != eff.Format(f13296Layout) || f13296Int(t, st, 0, "w_head_rows") < 1 || f13296Int(t, st, 0, "w_rows") < 1 ||
		f13296Int(t, st, 0, "hc_w") < 1 || f13296Col(t, st, 0, "hc_hours") != f13296Col(t, st, 0, "expected_hours") {
		t.Errorf("armR stmtT3 = %v, want cut 1, log_min_time %s, w_start_eff %s, w_head_rows, w_rows, hc_w > 0, hc_hours = expected_hours", st.rows, lmtText, eff.Format(f13296Layout))
	}
	tokens["W_START"] = eff.Format(f13296Layout)
	qb, _ := h.run(t, "armR", "QB", h.text(t, "QB", tokens))
	if len(qb.rows) != 2*len(f13296Classes) {
		t.Fatalf("armR QB: %d rows", len(qb.rows))
	}
	homeRows := h.oracle(t, rc["home"], "type = 'QueryFinish'")
	t.Logf("F13296 armR eff %s home rows %d", eff.Format(f13296Layout), homeRows)
	for index := range qb.rows {
		if f13296Col(t, qb, index, "arm") == "W" && f13296Col(t, qb, index, "class") == "HC" && f13296Int(t, qb, index, "finished") < 1 {
			t.Errorf("armR QB W/HC finished = %s, want >= 1 (the R home call)", f13296Col(t, qb, index, "finished"))
		}
		if f13296Int(t, qb, index, "failed") != 0 && f13296Col(t, qb, index, "class") != "BF" {
			t.Errorf("armR QB row %d failed = %s", index, f13296Col(t, qb, index, "failed"))
		}
	}
}

// oracleCode is the exception code of the refused statement of one call.
func (h *f13296H) oracleCode(t *testing.T, comment string) int {
	t.Helper()
	var code int32
	if err := h.conn.QueryRow(h.ctx, "SELECT max(exception_code) FROM system.query_log WHERE log_comment = ? AND type != 'QueryStart' AND type != 'QueryFinish'", comment).Scan(&code); err != nil {
		t.Fatalf("oracle code: %v", err)
	}
	t.Logf("F13296 refused statement code %d", code)
	return int(code)
}

func f13296Version(t *testing.T, h *f13296H) string {
	t.Helper()
	var v string
	if err := h.conn.QueryRow(h.ctx, "SELECT toString(version())").Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}
