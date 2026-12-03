//go:build integration

package chmigrate_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	clickhousestore "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// DO NOT MERGE. Executes the prod read CH-LIVE-3.sql (lane fcs-card6, CARD-LIVE-5) on the head schema: each statement byte
// for byte as CH-LIVE-3.f0.sql (comment block cut, every prod literal swapped to a synthetic one; the sha256 below is the
// sha256 of that text). Each row plants a fixture per WANT arm and checks the out columns, fires its cost gate once
// (rows cap literal -> 0) and runs org / window mutants. S4 (query_log) runs with its 4 window literals filled per arm
// from the arm's own clock (the only CI change of that text).
const card6CHSHA256 = "114e230b9ebd04cdcef845b310605e9730bf99a8828e32012c38c50ecc523052"

const card6CHSQL = `-- SR replica

SELECT count() AS replicas, uniqExact(h) AS hosts
FROM (SELECT hostName() AS h FROM clusterAllReplicas('default', system.one));

-- S0 INFO
SELECT l.t AS table_name, p.hosts AS hosts, p.max_rows AS table_rows, p.max_bytes AS disk_bytes
FROM (SELECT arrayJoin(['deployments', 'git_pull_requests', 'repo_metrics_daily', 'repos']) AS t FROM system.one) AS l
LEFT JOIN (
    SELECT tb, uniqExact(h) AS hosts, max(r) AS max_rows, max(b) AS max_bytes
    FROM (
        SELECT hostName() AS h, table AS tb, sum(rows) AS r, sum(bytes_on_disk) AS b
        FROM clusterAllReplicas('default', system.parts)
        WHERE active AND database = currentDatabase() AND table IN ('deployments', 'git_pull_requests', 'repo_metrics_daily', 'repos')
        GROUP BY h, tb
    )
    GROUP BY tb
) AS p ON p.tb = l.t
ORDER BY table_name;

-- S1 ORG-1
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('repos')) > 5000000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('repos')) > 4000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT uniqExact(org_id) AS orgs, count() AS org_rows
FROM repos
WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0;

-- S2 CHAOS-9606
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('deployments', 'repos')) > 9000000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('deployments', 'repos')) > 4000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT p.repo_provider AS provider,
       uniqExact(d.org_id) AS orgs,
       countIf(d.ls >= toDateTime64('2026-08-02 10:30:00', 3, 'UTC') AND d.ls < toDateTime64('2026-08-03 05:00:00', 3, 'UTC')) AS rows_post,
       countIf(d.ls >= toDateTime64('2026-08-02 10:30:00', 3, 'UTC') AND d.ls < toDateTime64('2026-08-03 05:00:00', 3, 'UTC') AND match(d.sha, '^[0-9a-f]{40}$')) AS post_sha40,
       countIf(d.ls >= toDateTime64('2026-08-02 10:30:00', 3, 'UTC') AND d.ls < toDateTime64('2026-08-03 05:00:00', 3, 'UTC') AND d.sha = '') AS post_empty,
       countIf(d.ls >= toDateTime64('2026-08-02 10:30:00', 3, 'UTC') AND d.ls < toDateTime64('2026-08-03 05:00:00', 3, 'UTC') AND d.sha != '' AND NOT match(d.sha, '^[0-9a-f]{40}$')) AS post_other,
       uniqExactIf(d.repo_id, d.ls >= toDateTime64('2026-08-02 10:30:00', 3, 'UTC') AND d.ls < toDateTime64('2026-08-03 05:00:00', 3, 'UTC')) AS repos_post,
       countIf(d.ls >= toDateTime64('2026-07-26 00:00:00', 3, 'UTC') AND d.ls < toDateTime64('2026-08-02 10:20:00', 3, 'UTC')) AS rows_hist,
       countIf(d.ls >= toDateTime64('2026-07-26 00:00:00', 3, 'UTC') AND d.ls < toDateTime64('2026-08-02 10:20:00', 3, 'UTC') AND d.sha = '') AS hist_empty,
       countIf(d.ls >= toDateTime64('2026-08-02 10:20:00', 3, 'UTC') AND d.ls < toDateTime64('2026-08-02 10:30:00', 3, 'UTC')) AS rows_gap
FROM (SELECT org_id, repo_id, last_synced AS ls, commit_sha AS sha FROM deployments
      WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) AS d
LEFT JOIN (SELECT org_id, id, argMax(provider, last_synced) AS repo_provider FROM repos
           WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 GROUP BY org_id, id) AS p
  ON p.org_id = d.org_id AND p.id = d.repo_id
WHERE cost_gate = 0
GROUP BY provider
ORDER BY provider;

-- S3 CHAOS-9034
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('repo_metrics_daily', 'git_pull_requests')) > 6000000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('repo_metrics_daily', 'git_pull_requests')) > 8000000000,
  'STOP-COST-GATE')) AS cost_gate,
  (SELECT tuple(countIf(prs_merged > 0), countIf(prs_merged > 0 AND revert_rate IS NULL), countIf(revert_rate IS NOT NULL))
   FROM repo_metrics_daily
   WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0
     AND computed_at >= toDateTime('2026-08-02 01:00:00', 'UTC') AND computed_at < toDateTime('2026-08-02 10:20:00', 'UTC')) AS hist
SELECT count() AS rows_post, uniqExact(org_id) AS orgs, uniqExact(day) AS days_post, toString(max(day)) AS last_day,
       countIf(prs_merged > 0) AS merged_rows,
       countIf(prs_merged > 0 AND revert_rate IS NOT NULL) AS measured,
       countIf(revert_rate > 0) AS rate_pos,
       countIf(prs_merged > 0 AND revert_rate IS NULL AND text_stable > 0) AS null_with_text,
       countIf(revert_rate IS NOT NULL AND (prs_merged = 0 OR text_all = 0)) AS measured_without_text,
       countIf(revert_rate IS NOT NULL AND (revert_rate < 0 OR revert_rate > 1)) AS out_of_range,
       countIf(prs_merged > 0 AND revert_rate IS NULL AND text_all = 0) AS null_no_text,
       countIf(prs_merged != merged_prs) AS merged_count_differs,
       countIf(synced_after > 0) AS rows_pr_synced_after,
       tupleElement(hist, 1) AS hist_merged_rows, tupleElement(hist, 2) AS hist_null_merged, tupleElement(hist, 3) AS hist_measured
FROM (
    SELECT r.org_id AS org_id, r.repo_id AS repo_id, r.day AS day, r.computed_at AS computed_at, r.prs_merged AS prs_merged, r.revert_rate AS revert_rate,
           countIf(g.number > 0) AS merged_prs,
           countIf(g.number > 0 AND g.has_text = 1) AS text_all,
           countIf(g.number > 0 AND g.has_text = 1 AND g.ls < r.computed_at) AS text_stable,
           countIf(g.number > 0 AND g.ls >= r.computed_at) AS synced_after
    FROM (SELECT org_id, repo_id, day, computed_at, prs_merged, revert_rate FROM repo_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0
            AND computed_at >= toDateTime('2026-08-03 01:00:00', 'UTC') AND computed_at < toDateTime('2026-08-03 05:00:00', 'UTC')) AS r
    LEFT JOIN (SELECT repo_id, number, toDate(merged_at, 'UTC') AS mday, match(ifNull(body, ''), '\\S') AS has_text, last_synced AS ls
               FROM git_pull_requests FINAL
               WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND merged_at IS NOT NULL) AS g
      ON g.repo_id = r.repo_id AND g.mday = r.day
    WHERE cost_gate = 0
    GROUP BY org_id, repo_id, day, computed_at, prs_merged, revert_rate
)
WHERE cost_gate = 0;

-- S4 CHAOS-14650
WITH (SELECT throwIf(
  (SELECT count() FROM clusterAllReplicas('default', system.one)) > 16
  OR (SELECT sum(rows) FROM clusterAllReplicas('default', system.parts) WHERE active AND database = 'system' AND table = 'query_log' AND max_date >= toDate('2026-07-26')) > 9000000
  OR (SELECT sum(bytes_on_disk) FROM clusterAllReplicas('default', system.parts) WHERE active AND database = 'system' AND table = 'query_log' AND max_date >= toDate('2026-07-26')) > 100000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT count() AS window_rows,
       countIf(tcl) AS tcl_reads,
       countIf(is_old AND event_time >= toDateTime('2026-07-26 00:00:00', 'UTC') AND event_time < toDateTime('2026-08-02 10:20:00', 'UTC')) AS hist_old,
       countIf(is_new AND event_time >= toDateTime('2026-07-26 00:00:00', 'UTC') AND event_time < toDateTime('2026-08-02 10:20:00', 'UTC')) AS hist_new,
       countIf(is_new AND event_time >= toDateTime('2026-08-02 10:30:00', 'UTC') AND event_time < toDateTime('2026-08-03 05:00:00', 'UTC')) AS post_new,
       countIf(is_old AND event_time >= toDateTime('2026-08-02 10:30:00', 'UTC') AND event_time < toDateTime('2026-08-03 05:00:00', 'UTC')) AS post_old,
       countIf(is_new AND event_time >= toDateTime('2026-08-02 10:30:00', 'UTC') AND event_time < toDateTime('2026-08-03 05:00:00', 'UTC') AND exception_code != 0) AS post_new_err,
       countIf((is_new OR is_old) AND event_time >= toDateTime('2026-08-02 10:20:00', 'UTC') AND event_time < toDateTime('2026-08-02 10:30:00', 'UTC')) AS gap_rows
FROM (
    SELECT event_time, exception_code,
           query_kind = 'Select' AND length(tables) = 1 AND endsWith(tables[1], '.team_cognitive_load_daily') AS tcl,
           arraySort(arrayMap(c -> splitByChar('.', c)[-1], columns)) AS cs,
           tcl AND cs = ['after_hours_commit_ratio', 'computed_at', 'context_spread_count', 'day', 'org_id', 'pr_interruption_load', 'review_request_load', 'sample_author_count', 'team_id', 'weekend_commit_ratio'] AS is_new,
           tcl AND cs = ['after_hours_commit_ratio', 'computed_at', 'context_spread_count', 'day', 'org_id', 'pr_interruption_load', 'review_request_load', 'team_id', 'weekend_commit_ratio'] AS is_old
    FROM clusterAllReplicas('default', system.query_log)
    WHERE event_date >= toDate('2026-07-26') AND event_time >= toDateTime('2026-07-26 00:00:00', 'UTC') AND event_time < toDateTime('2026-08-03 05:00:00', 'UTC')
      AND type != 'QueryStart' AND is_initial_query = 1 AND cost_gate = 0
)
WHERE cost_gate = 0;
`

const (
	card6Org     = "f0f0f0f0-c4d1-4000-8000-000000000001"
	card6Other   = "e0e0e0e0-c4d1-4000-8000-000000000002"
	card6OtherF0 = "f0f0f0f0-c4d1-4000-8000-000000000009"
	card6RepoGH  = "11111111-c4d1-4000-8000-0000000000b1"
	card6RepoGL  = "11111111-c4d1-4000-8000-0000000000b2"
	card6RepoNo  = "11111111-c4d1-4000-8000-0000000000b3"
	card6SHA     = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"
	card6SHA2    = "0f1e2d3c4b5a69788796a5b4c3d2e1f001234567"
)

// card6NewCode / card6OldCode: the fetchTeamCognitiveLoad statement as the code sends it (ops ff988eb12f6e
// internal/queryapi/cognitiveload/cognitiveload.go:662-686) and as it was before cbda0980387b (its parent), byte for byte.
const card6NewCode = `
        SELECT
            day,
            tupleElement(latest_row, 1) AS pr_interruption_load,
            tupleElement(latest_row, 2) AS context_spread_count,
            tupleElement(latest_row, 3) AS review_request_load,
            tupleElement(latest_row, 4) AS after_hours_commit_ratio,
            tupleElement(latest_row, 5) AS weekend_commit_ratio,
            tupleElement(latest_row, 6) AS sample_author_count
        FROM (
            SELECT
                day,
                argMax(
                    tuple(
                        pr_interruption_load,
                        context_spread_count,
                        review_request_load,
                        after_hours_commit_ratio,
                        weekend_commit_ratio,
                        sample_author_count
                    ),
                    computed_at
                ) AS latest_row
            FROM team_cognitive_load_daily
            WHERE org_id = {org_id:String}
              AND team_id = {team_id:String}
              AND day >= {since_date:Date}
              AND day <= {until_date:Date}
            GROUP BY day
        )
        ORDER BY day`

const card6OldCode = `
        SELECT
            day,
            tupleElement(latest_row, 1) AS pr_interruption_load,
            tupleElement(latest_row, 2) AS context_spread_count,
            tupleElement(latest_row, 3) AS review_request_load,
            tupleElement(latest_row, 4) AS after_hours_commit_ratio,
            tupleElement(latest_row, 5) AS weekend_commit_ratio
        FROM (
            SELECT
                day,
                argMax(
                    tuple(
                        pr_interruption_load,
                        context_spread_count,
                        review_request_load,
                        after_hours_commit_ratio,
                        weekend_commit_ratio
                    ),
                    computed_at
                ) AS latest_row
            FROM team_cognitive_load_daily
            WHERE org_id = {org_id:String}
              AND team_id = {team_id:String}
              AND day >= {since_date:Date}
              AND day <= {until_date:Date}
            GROUP BY day
        )
        ORDER BY day`

const card6OtherCode = `
        SELECT day AS developer_author_day
        FROM (
            SELECT day, argMax(sample_author_count, computed_at) AS authors
            FROM team_cognitive_load_daily
            WHERE org_id = {org_id:String}
              AND team_id = {team_id:String}
              AND day >= {since_date:Date}
              AND day <= {until_date:Date}
            GROUP BY day
        )
        WHERE authors > 0
        ORDER BY developer_author_day`

// card6SupersetCode reads the 6-tuple columns and contributing_repo_count (the retracted-days read reads that superset).
const card6SupersetCode = `
        SELECT day
        FROM team_cognitive_load_daily
        WHERE org_id = {org_id:String}
          AND team_id = {team_id:String}
          AND day >= {since_date:Date}
          AND day <= {until_date:Date}
        GROUP BY day
        HAVING max(pr_interruption_load) + max(context_spread_count) + max(review_request_load) + max(contributing_repo_count) + max(sample_author_count) = 0
          AND max(ifNull(after_hours_commit_ratio, 0)) + max(ifNull(weekend_commit_ratio, 0)) = 0
          AND max(computed_at) > 0`

type card6Result struct {
	columns []string
	rows    [][]string
}

type card6CH struct {
	ctx   context.Context
	conn  driver.Conn
	stmts map[string]string
}

func card6Statements(t *testing.T, text string) ([]string, map[string]string) {
	t.Helper()
	marker := regexp.MustCompile(`^-- (S[0-9A-Z]+) `)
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

func card6Query(ctx context.Context, conn driver.Conn, statement string) (card6Result, error) {
	rows, err := conn.Query(ctx, statement)
	if err != nil {
		return card6Result{}, err
	}
	defer func() { _ = rows.Close() }()
	result := card6Result{columns: rows.Columns()}
	types := rows.ColumnTypes()
	for rows.Next() {
		dest := make([]any, len(types))
		for index, columnType := range types {
			dest[index] = reflect.New(columnType.ScanType()).Interface()
		}
		if err := rows.Scan(dest...); err != nil {
			return card6Result{}, fmt.Errorf("scan: %w", err)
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

func (h *card6CH) exec(t *testing.T, statement string) {
	t.Helper()
	if err := h.conn.Exec(h.ctx, statement); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

func (h *card6CH) truncate(t *testing.T, tables ...string) {
	t.Helper()
	for _, table := range tables {
		h.exec(t, "TRUNCATE TABLE "+table)
	}
}

func (h *card6CH) text(t *testing.T, id string) string {
	t.Helper()
	statement, ok := h.stmts[id]
	if !ok {
		t.Fatalf("no statement %s", id)
	}
	return statement
}

func (h *card6CH) run(t *testing.T, label, id string) card6Result {
	t.Helper()
	return h.runText(t, label, id, h.text(t, id))
}

// runText executes a statement text and logs its out as "CARD6 <label> <id> ..." and its read_rows (query_log by log_comment).
func (h *card6CH) runText(t *testing.T, label, id, statement string) card6Result {
	t.Helper()
	comment := fmt.Sprintf("card6-%s-%s-%d", id, strings.ReplaceAll(label, " ", "_"), time.Now().UnixNano())
	qctx := clickhouse.Context(h.ctx, clickhouse.WithSettings(clickhouse.Settings{"log_comment": comment}))
	result, err := card6Query(qctx, h.conn, statement)
	if err != nil {
		t.Errorf("CARD6 %s %s: %v", label, id, err)
		return result
	}
	t.Logf("CARD6 %s %s columns %v", label, id, result.columns)
	for index, row := range result.rows {
		t.Logf("CARD6 %s %s row %d %v", label, id, index, row)
	}
	if err := h.conn.Exec(h.ctx, "SYSTEM FLUSH LOGS"); err == nil {
		var readRows uint64
		if err := h.conn.QueryRow(h.ctx, "SELECT sum(read_rows) FROM system.query_log WHERE log_comment = ? AND type = 'QueryFinish'", comment).Scan(&readRows); err == nil {
			t.Logf("CARD6 %s %s read_rows %d", label, id, readRows)
		}
	}
	return result
}

// want checks columns of one out row.
func (h *card6CH) want(t *testing.T, label string, r card6Result, row int, want map[string]string) {
	t.Helper()
	if row >= len(r.rows) {
		t.Errorf("%s: %d row(s), want a row %d", label, len(r.rows), row)
		return
	}
	for column, value := range want {
		found := false
		for index, name := range r.columns {
			if name != column {
				continue
			}
			found = true
			if got := r.rows[row][index]; got != value {
				t.Errorf("%s row %d %s = %s, want %s", label, row, column, got, value)
			}
		}
		if !found {
			t.Errorf("%s: no column %s in %v", label, column, r.columns)
		}
	}
}

func (h *card6CH) rows(t *testing.T, label string, r card6Result, n int) {
	t.Helper()
	if len(r.rows) != n {
		t.Errorf("%s: %d row(s), want %d", label, len(r.rows), n)
	}
}

func (h *card6CH) mutate(t *testing.T, id, old, next string) string {
	t.Helper()
	text := h.text(t, id)
	if n := strings.Count(text, old); n != 1 {
		t.Fatalf("%s holds %q %d time(s), want 1", id, old, n)
	}
	return strings.Replace(text, old, next, 1)
}

// fire sets the rows cap literal of id to 0 and wants STOP-COST-GATE with no data table read (ExceptionBeforeStart).
func (h *card6CH) fire(t *testing.T, id, capLiteral string) {
	t.Helper()
	statement := h.mutate(t, id, capLiteral, "> 0")
	comment := fmt.Sprintf("card6-fire-%s-%d", id, time.Now().UnixNano())
	qctx := clickhouse.Context(h.ctx, clickhouse.WithSettings(clickhouse.Settings{"log_comment": comment}))
	_, err := card6Query(qctx, h.conn, statement)
	if err == nil || !strings.Contains(err.Error(), "STOP-COST-GATE") {
		t.Errorf("CARD6 fire %s: err = %v, want STOP-COST-GATE", id, err)
		return
	}
	t.Logf("CARD6 fire %s: %v", id, err)
	if err := h.conn.Exec(h.ctx, "SYSTEM FLUSH LOGS"); err == nil {
		var typ string
		var readRows uint64
		if err := h.conn.QueryRow(h.ctx, "SELECT toString(type), read_rows FROM system.query_log WHERE log_comment = ? AND type != 'QueryStart' LIMIT 1", comment).Scan(&typ, &readRows); err == nil {
			t.Logf("CARD6 fire %s query_log type=%s read_rows=%d", id, typ, readRows)
			if typ != "ExceptionBeforeStart" {
				t.Errorf("CARD6 fire %s: query_log type %s, want ExceptionBeforeStart", id, typ)
			}
		}
	}
}

var card6Tables = []string{"deployments", "git_pull_requests", "repo_metrics_daily", "repos"}

func card6Start(t *testing.T) *card6CH {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	t.Cleanup(cancel)
	instance, err := containers.StartClickHouse(ctx)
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
	sum := sha256.Sum256([]byte(card6CHSQL))
	if got := hex.EncodeToString(sum[:]); got != card6CHSHA256 {
		t.Fatalf("sha256 of the embedded text = %s, want %s (CH-LIVE-3.f0.sql)", got, card6CHSHA256)
	}
	for _, m := range regexp.MustCompile(`startsWith\((?:[a-z]+\.)?org_id, '([^']*)'\)`).FindAllStringSubmatch(card6CHSQL, -1) {
		if m[1] != "f0f0f0f0" {
			t.Fatalf("the embedded text holds an org prefix other than the synthetic f0f0f0f0")
		}
	}
	ids, stmts := card6Statements(t, card6CHSQL)
	if got := strings.Join(ids, ","); got != "SR,S0,S1,S2,S3,S4" {
		t.Fatalf("statements = %s", got)
	}
	h := &card6CH{ctx: ctx, conn: conn, stmts: stmts}
	var version string
	if err := conn.QueryRow(ctx, "SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("CARD6 ClickHouse version %s", version)
	for _, table := range append([]string{"team_cognitive_load_daily"}, card6Tables...) {
		h.exec(t, "SYSTEM STOP MERGES "+table)
	}
	return h
}

func (h *card6CH) repo(t *testing.T, org, id, provider string) {
	t.Helper()
	h.exec(t, fmt.Sprintf("INSERT INTO repos (id, repo, created_at, last_synced, org_id, provider) VALUES ('%s', 'acme/r', '2026-07-01 10:00:00.000', '2026-07-01 10:00:00.000', '%s', '%s')", id, org, provider))
}

func (h *card6CH) dep(t *testing.T, org, repo, id, synced, sha string) {
	t.Helper()
	h.exec(t, fmt.Sprintf("INSERT INTO deployments (repo_id, deployment_id, last_synced, org_id, commit_sha) VALUES ('%s', '%s', '%s', '%s', '%s')", repo, id, synced, org, sha))
}

// rmd plants one repo_metrics_daily row; rate is a SQL value (NULL or a number).
func (h *card6CH) rmd(t *testing.T, org, repo, day, computed string, merged int, rate string) {
	t.Helper()
	h.exec(t, fmt.Sprintf("INSERT INTO repo_metrics_daily (repo_id, day, computed_at, org_id, prs_merged, revert_rate) VALUES ('%s', '%s', '%s', '%s', %d, %s)", repo, day, computed, org, merged, rate))
}

// pr plants one git_pull_requests row; merged and body are SQL values.
func (h *card6CH) pr(t *testing.T, org, repo string, number int, merged, body, synced string) {
	t.Helper()
	h.exec(t, fmt.Sprintf("INSERT INTO git_pull_requests (repo_id, number, created_at, merged_at, body, last_synced, org_id) VALUES ('%s', %d, '2026-07-30 10:00:00.000', %s, %s, '%s', '%s')", repo, number, merged, body, synced, org))
}

// TestFormExecFcsCard6CH runs every CH-LIVE-3 statement. One subtest per statement and WANT arm.
func TestFormExecFcsCard6CH(t *testing.T) {
	h := card6Start(t)
	t.Run("SR_S0_S1", func(t *testing.T) { card6Meta(t, h) })
	t.Run("S2_9606", func(t *testing.T) { card6Row9606(t, h) })
	t.Run("S3_9034", func(t *testing.T) { card6Row9034(t, h) })
	t.Run("S4_14650", func(t *testing.T) { card6Row14650(t, h) })
}

func card6Meta(t *testing.T, h *card6CH) {
	plant := func(t *testing.T, skip string) {
		h.truncate(t, card6Tables...)
		if skip != "deployments" {
			h.dep(t, card6Org, card6RepoGH, "d-1", "2026-08-01 10:00:00.000", "")
		}
		if skip != "git_pull_requests" {
			h.pr(t, card6Org, card6RepoGH, 1, "NULL", "NULL", "2026-08-01 10:00:00.000")
		}
		if skip != "repo_metrics_daily" {
			h.rmd(t, card6Org, card6RepoGH, "2026-08-01", "2026-08-01 10:00:00", 0, "NULL")
		}
		if skip != "repos" {
			h.repo(t, card6Org, card6RepoGH, "github")
		}
	}
	t.Run("arm_PASS", func(t *testing.T) {
		plant(t, "")
		sr := h.run(t, "arm_PASS", "SR")
		h.want(t, "SR PASS", sr, 0, map[string]string{"replicas": "1", "hosts": "1"})
		s0 := h.run(t, "arm_PASS", "S0")
		h.rows(t, "S0 PASS", s0, len(card6Tables))
		for index, table := range card6Tables {
			h.want(t, "S0 PASS "+table, s0, index, map[string]string{"table_name": table, "hosts": "1", "table_rows": "1"})
		}
		s1 := h.run(t, "arm_PASS", "S1")
		h.want(t, "S1 PASS", s1, 0, map[string]string{"orgs": "1", "org_rows": "1"})
	})
	t.Run("arm_FAIL", func(t *testing.T) {
		plant(t, "repos")
		s0 := h.run(t, "arm_FAIL", "S0")
		h.want(t, "S0 FAIL repos", s0, 3, map[string]string{"table_name": "repos", "hosts": "0", "table_rows": "0"})
		s1 := h.run(t, "arm_FAIL", "S1")
		h.want(t, "S1 FAIL", s1, 0, map[string]string{"orgs": "0", "org_rows": "0"})
	})
	t.Run("mutant_org_prefix", func(t *testing.T) {
		h.truncate(t, "repos")
		h.repo(t, card6Org, card6RepoGH, "github")
		h.repo(t, card6OtherF0, card6RepoGL, "github")
		s1 := h.run(t, "mutant_org_prefix", "S1")
		h.want(t, "S1 mutant org prefix", s1, 0, map[string]string{"orgs": "2", "org_rows": "2"})
	})
	t.Run("mutant_other_org", func(t *testing.T) {
		h.truncate(t, "repos")
		h.repo(t, card6Org, card6RepoGH, "github")
		h.repo(t, card6Other, card6RepoGL, "github")
		s1 := h.run(t, "mutant_other_org", "S1")
		h.want(t, "S1 mutant other org", s1, 0, map[string]string{"orgs": "1", "org_rows": "1"})
	})
	t.Run("fire", func(t *testing.T) { h.fire(t, "S1", "> 5000000") })
}

// CHAOS-9606 (S2). Windows of the swapped text: hist [2026-07-26 00:00:00, 2026-08-02 10:20:00), gap [10:20:00, 10:30:00),
// post [2026-08-02 10:30:00, 2026-08-03 05:00:00).
func card6Row9606(t *testing.T, h *card6CH) {
	reset := func(t *testing.T) {
		h.truncate(t, "deployments", "repos")
		h.repo(t, card6Org, card6RepoGH, "github")
		h.repo(t, card6Org, card6RepoGL, "gitlab")
	}
	zero := map[string]string{"rows_post": "0", "post_sha40": "0", "post_empty": "0", "post_other": "0", "repos_post": "0", "rows_hist": "0", "hist_empty": "0", "rows_gap": "0"}
	with := func(over map[string]string) map[string]string {
		out := map[string]string{"orgs": "1"}
		for k, v := range zero {
			out[k] = v
		}
		for k, v := range over {
			out[k] = v
		}
		return out
	}
	t.Run("arm_PASS", func(t *testing.T) {
		reset(t)
		h.dep(t, card6Org, card6RepoGH, "d-0", "2026-08-01 09:00:00.000", "")
		h.dep(t, card6Org, card6RepoGH, "d-1", "2026-08-02 12:00:00.000", card6SHA)
		h.dep(t, card6Org, card6RepoGL, "d-2", "2026-08-02 13:00:00.000", card6SHA2)
		r := h.run(t, "PASS", "S2")
		h.rows(t, "PASS", r, 2)
		h.want(t, "PASS github", r, 0, with(map[string]string{"provider": "github", "rows_post": "1", "post_sha40": "1", "repos_post": "1", "rows_hist": "1", "hist_empty": "1"}))
		h.want(t, "PASS gitlab", r, 1, with(map[string]string{"provider": "gitlab", "rows_post": "1", "post_sha40": "1", "repos_post": "1"}))
	})
	t.Run("arm_FAIL_empty", func(t *testing.T) {
		reset(t)
		h.dep(t, card6Org, card6RepoGH, "d-1", "2026-08-02 12:00:00.000", card6SHA)
		h.dep(t, card6Org, card6RepoGH, "d-2", "2026-08-02 12:05:00.000", "")
		r := h.run(t, "FAIL_empty", "S2")
		h.rows(t, "FAIL_empty", r, 1)
		h.want(t, "FAIL_empty github", r, 0, with(map[string]string{"provider": "github", "rows_post": "2", "post_sha40": "1", "post_empty": "1", "repos_post": "1"}))
	})
	t.Run("arm_FAIL_other", func(t *testing.T) {
		reset(t)
		h.dep(t, card6Org, card6RepoGL, "d-1", "2026-08-02 12:00:00.000", "a1b2c3d")
		h.dep(t, card6Org, card6RepoGL, "d-2", "2026-08-02 12:05:00.000", strings.ToUpper(card6SHA))
		r := h.run(t, "FAIL_other", "S2")
		h.rows(t, "FAIL_other", r, 1)
		h.want(t, "FAIL_other gitlab", r, 0, with(map[string]string{"provider": "gitlab", "rows_post": "2", "post_other": "2", "repos_post": "1"}))
	})
	t.Run("arm_NOT_EXERCISED", func(t *testing.T) {
		reset(t)
		h.dep(t, card6Org, card6RepoGH, "d-0", "2026-08-01 09:00:00.000", "")
		r := h.run(t, "NOT_EXERCISED", "S2")
		h.rows(t, "NOT_EXERCISED", r, 1)
		h.want(t, "NOT_EXERCISED github", r, 0, with(map[string]string{"provider": "github", "rows_hist": "1", "hist_empty": "1"}))
	})
	t.Run("mutant_window", func(t *testing.T) {
		reset(t)
		h.dep(t, card6Org, card6RepoGH, "d-1", "2026-07-25 23:59:59.999", "")
		h.dep(t, card6Org, card6RepoGH, "d-2", "2026-08-02 10:20:00.000", "")
		h.dep(t, card6Org, card6RepoGH, "d-3", "2026-08-02 10:29:59.999", "")
		h.dep(t, card6Org, card6RepoGH, "d-4", "2026-08-02 10:30:00.000", card6SHA)
		h.dep(t, card6Org, card6RepoGH, "d-5", "2026-08-03 05:00:00.000", "")
		r := h.run(t, "mutant_window", "S2")
		h.rows(t, "mutant_window", r, 1)
		h.want(t, "mutant_window github", r, 0, with(map[string]string{"provider": "github", "rows_post": "1", "post_sha40": "1", "repos_post": "1", "rows_gap": "2"}))
	})
	t.Run("mutant_other_org", func(t *testing.T) {
		reset(t)
		h.repo(t, card6Other, card6RepoGH, "github")
		h.dep(t, card6Org, card6RepoGH, "d-1", "2026-08-02 12:00:00.000", card6SHA)
		h.dep(t, card6Other, card6RepoGH, "d-9", "2026-08-02 12:00:00.000", "")
		r := h.run(t, "mutant_other_org", "S2")
		h.rows(t, "mutant_other_org", r, 1)
		h.want(t, "mutant_other_org github", r, 0, with(map[string]string{"provider": "github", "rows_post": "1", "post_sha40": "1", "repos_post": "1"}))
	})
	t.Run("mutant_no_repo_row", func(t *testing.T) {
		reset(t)
		h.dep(t, card6Org, card6RepoNo, "d-1", "2026-08-02 12:00:00.000", "")
		h.dep(t, card6Org, card6RepoGH, "d-2", "2026-08-02 12:00:00.000", card6SHA)
		r := h.run(t, "mutant_no_repo_row", "S2")
		h.rows(t, "mutant_no_repo_row", r, 2)
		h.want(t, "mutant_no_repo_row ''", r, 0, with(map[string]string{"provider": "", "rows_post": "1", "post_empty": "1", "repos_post": "1"}))
		h.want(t, "mutant_no_repo_row github", r, 1, with(map[string]string{"provider": "github", "rows_post": "1", "post_sha40": "1", "repos_post": "1"}))
	})
	t.Run("fire", func(t *testing.T) { h.fire(t, "S2", "> 9000000") })
}

// CHAOS-9034 (S3). Post window: computed_at in [2026-08-03 01:00:00, 05:00:00); hist: [2026-08-02 01:00:00, 10:20:00).
func card6Row9034(t *testing.T, h *card6CH) {
	const day, merged, post, synced = "2026-08-02", "'2026-08-02 09:00:00.000'", "2026-08-03 01:10:00", "2026-08-02 12:00:00.000"
	reset := func(t *testing.T) {
		h.truncate(t, "repo_metrics_daily", "git_pull_requests")
		h.rmd(t, card6Org, card6RepoGH, "2026-08-01", "2026-08-02 02:00:00", 1, "NULL")
	}
	base := map[string]string{"rows_post": "1", "orgs": "1", "days_post": "1", "last_day": day, "merged_rows": "1", "measured": "0", "rate_pos": "0",
		"null_with_text": "0", "measured_without_text": "0", "out_of_range": "0", "null_no_text": "0", "merged_count_differs": "0", "rows_pr_synced_after": "0",
		"hist_merged_rows": "1", "hist_null_merged": "1", "hist_measured": "0"}
	with := func(over map[string]string) map[string]string {
		out := map[string]string{}
		for k, v := range base {
			out[k] = v
		}
		for k, v := range over {
			out[k] = v
		}
		return out
	}
	t.Run("arm_PASS", func(t *testing.T) {
		reset(t)
		h.pr(t, card6Org, card6RepoGH, 11, merged, "'This reverts PR #7'", synced)
		h.pr(t, card6Org, card6RepoGH, 12, merged, "'fix the build'", synced)
		h.rmd(t, card6Org, card6RepoGH, day, post, 2, "0.5")
		r := h.run(t, "PASS", "S3")
		h.want(t, "PASS", r, 0, with(map[string]string{"measured": "1", "rate_pos": "1"}))
	})
	t.Run("arm_FAIL_null_with_text", func(t *testing.T) {
		reset(t)
		h.pr(t, card6Org, card6RepoGH, 11, merged, "'fix the build'", synced)
		h.rmd(t, card6Org, card6RepoGH, day, post, 1, "NULL")
		r := h.run(t, "FAIL_null_with_text", "S3")
		h.want(t, "FAIL_null_with_text", r, 0, with(map[string]string{"null_with_text": "1"}))
	})
	t.Run("arm_FAIL_measured_without_text", func(t *testing.T) {
		reset(t)
		h.pr(t, card6Org, card6RepoGH, 11, merged, "NULL", synced)
		h.pr(t, card6Org, card6RepoGH, 12, merged, "' \t\n '", synced)
		h.rmd(t, card6Org, card6RepoGH, day, post, 2, "0")
		r := h.run(t, "FAIL_measured_without_text", "S3")
		h.want(t, "FAIL_measured_without_text", r, 0, with(map[string]string{"measured": "1", "measured_without_text": "1"}))
	})
	t.Run("arm_FAIL_range", func(t *testing.T) {
		reset(t)
		h.pr(t, card6Org, card6RepoGH, 11, merged, "'fix'", synced)
		h.rmd(t, card6Org, card6RepoGH, day, post, 1, "1.5")
		r := h.run(t, "FAIL_range", "S3")
		h.want(t, "FAIL_range", r, 0, with(map[string]string{"measured": "1", "rate_pos": "1", "out_of_range": "1"}))
	})
	t.Run("arm_NOT_EXERCISED", func(t *testing.T) {
		reset(t)
		h.pr(t, card6Org, card6RepoGH, 11, merged, "''", synced)
		h.pr(t, card6Org, card6RepoGH, 12, merged, "NULL", synced)
		h.rmd(t, card6Org, card6RepoGH, day, post, 2, "NULL")
		r := h.run(t, "NOT_EXERCISED", "S3")
		h.want(t, "NOT_EXERCISED", r, 0, with(map[string]string{"null_no_text": "1"}))
	})
	t.Run("arm_INCONCLUSIVE", func(t *testing.T) {
		reset(t)
		h.pr(t, card6Org, card6RepoGH, 11, merged, "'fix'", synced)
		h.rmd(t, card6Org, card6RepoGH, day, "2026-08-03 00:59:59", 1, "NULL")
		h.rmd(t, card6Org, card6RepoGH, day, "2026-08-03 05:00:00", 1, "NULL")
		r := h.run(t, "INCONCLUSIVE", "S3")
		h.want(t, "INCONCLUSIVE", r, 0, with(map[string]string{"rows_post": "0", "orgs": "0", "days_post": "0", "last_day": "1970-01-01", "merged_rows": "0"}))
	})
	t.Run("mutant_nbsp_body_is_text", func(t *testing.T) {
		reset(t)
		h.pr(t, card6Org, card6RepoGH, 11, merged, "unhex('C2A0')", synced)
		h.rmd(t, card6Org, card6RepoGH, day, post, 1, "0")
		r := h.run(t, "mutant_nbsp", "S3")
		h.want(t, "mutant_nbsp", r, 0, with(map[string]string{"measured": "1"}))
	})
	t.Run("mutant_pr_synced_after", func(t *testing.T) {
		reset(t)
		h.pr(t, card6Org, card6RepoGH, 11, merged, "'fix'", "2026-08-03 02:00:00.000")
		h.rmd(t, card6Org, card6RepoGH, day, post, 1, "NULL")
		r := h.run(t, "mutant_pr_synced_after", "S3")
		h.want(t, "mutant_pr_synced_after", r, 0, with(map[string]string{"rows_pr_synced_after": "1"}))
	})
	t.Run("mutant_other_day_and_org", func(t *testing.T) {
		reset(t)
		h.pr(t, card6Org, card6RepoGH, 11, "'2026-08-01 09:00:00.000'", "'fix'", synced)
		h.pr(t, card6Org, card6RepoGH, 12, merged, "NULL", synced)
		h.pr(t, card6Other, card6RepoGH, 13, merged, "'fix'", synced)
		h.rmd(t, card6Org, card6RepoGH, day, post, 1, "NULL")
		h.rmd(t, card6Other, card6RepoGH, day, post, 1, "NULL")
		r := h.run(t, "mutant_other_day_and_org", "S3")
		h.want(t, "mutant_other_day_and_org", r, 0, with(map[string]string{"null_no_text": "1"}))
	})
	t.Run("fire", func(t *testing.T) { h.fire(t, "S3", "> 6000000") })
}

// card6Read executes a cognitiveload statement the way the client sends it: the text as is, the values as
// native-protocol query parameters (dev-health-go clickhouse v0.49.0 client.go:187-188, WithParameters).
func (h *card6CH) card6Read(t *testing.T, statement string) {
	t.Helper()
	qctx := clickhouse.Context(h.ctx, clickhouse.WithParameters(clickhouse.Parameters{
		"org_id": card6Org, "team_id": "team-a1", "since_date": "2026-08-01", "until_date": "2026-08-07"}))
	rows, err := h.conn.Query(qctx, statement)
	if err != nil {
		t.Fatalf("cognitiveload read: %v", err)
	}
	for rows.Next() {
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("cognitiveload read rows: %v", err)
	}
	_ = rows.Close()
}

// card6Tick waits until the wall clock is in a later second than every event so far and returns that second.
func card6Tick() time.Time {
	time.Sleep(1100 * time.Millisecond)
	return time.Now().UTC().Truncate(time.Second)
}

// card6S4 runs S4 with its windows filled from the arm's clock: hist [hs, start), gap [start, kp), post [kp, end).
func (h *card6CH) card6S4(t *testing.T, label string, hs, start, kp, end time.Time) card6Result {
	t.Helper()
	h.exec(t, "SYSTEM FLUSH LOGS")
	text := h.text(t, "S4")
	f := func(v time.Time) string { return v.Format("2006-01-02 15:04:05") }
	for _, sub := range []struct {
		old, next string
		n         int
	}{
		{"2026-07-26 00:00:00", f(hs), 3},
		{"'2026-07-26'", "'" + hs.Format("2006-01-02") + "'", 3},
		{"2026-08-02 10:20:00", f(start), 3},
		{"2026-08-02 10:30:00", f(kp), 4},
		{"2026-08-03 05:00:00", f(end), 4},
	} {
		if n := strings.Count(text, sub.old); n != sub.n {
			t.Fatalf("S4 holds %q %d time(s), want %d", sub.old, n, sub.n)
		}
		text = strings.ReplaceAll(text, sub.old, sub.next)
	}
	t.Logf("CARD6 %s S4 windows hist [%s, %s) gap [%s, %s) post [%s, %s)", label, f(hs), f(start), f(start), f(kp), f(kp), f(end))
	return h.runText(t, label, "S4", text)
}

// CHAOS-14650 (S4): query_log rows of the named-team read, by the exact column set of the one table read (no text read).
func card6Row14650(t *testing.T, h *card6CH) {
	type phase []string
	arm := func(t *testing.T, label string, hist, gap, post phase) card6Result {
		hs := card6Tick()
		for _, s := range hist {
			h.card6Read(t, s)
		}
		start := card6Tick()
		for _, s := range gap {
			h.card6Read(t, s)
		}
		kp := card6Tick()
		for _, s := range post {
			h.card6Read(t, s)
		}
		end := card6Tick().Add(time.Second)
		return h.card6S4(t, label, hs, start, kp, end)
	}
	want := func(over map[string]string) map[string]string {
		out := map[string]string{"hist_old": "0", "hist_new": "0", "post_new": "0", "post_old": "0", "post_new_err": "0", "gap_rows": "0"}
		for k, v := range over {
			out[k] = v
		}
		return out
	}
	t.Run("arm_PASS", func(t *testing.T) {
		r := arm(t, "PASS", phase{card6OldCode, card6OldCode}, nil, phase{card6NewCode, card6NewCode})
		h.want(t, "PASS", r, 0, want(map[string]string{"hist_old": "2", "post_new": "2"}))
	})
	t.Run("arm_FAIL", func(t *testing.T) {
		r := arm(t, "FAIL", phase{card6OldCode}, nil, phase{card6NewCode, card6OldCode})
		h.want(t, "FAIL", r, 0, want(map[string]string{"hist_old": "1", "post_new": "1", "post_old": "1"}))
	})
	t.Run("arm_NOT_EXERCISED", func(t *testing.T) {
		r := arm(t, "NOT_EXERCISED", phase{card6OldCode}, nil, nil)
		h.want(t, "NOT_EXERCISED", r, 0, want(map[string]string{"hist_old": "1"}))
	})
	t.Run("arm_INCONCLUSIVE", func(t *testing.T) {
		r := arm(t, "INCONCLUSIVE", nil, nil, nil)
		h.want(t, "INCONCLUSIVE", r, 0, want(nil))
	})
	t.Run("mutant_gap", func(t *testing.T) {
		r := arm(t, "mutant_gap", phase{card6OldCode}, phase{card6NewCode, card6OldCode}, phase{card6NewCode})
		h.want(t, "mutant_gap", r, 0, want(map[string]string{"hist_old": "1", "post_new": "1", "gap_rows": "2"}))
	})
	t.Run("mutant_other_statement", func(t *testing.T) {
		r := arm(t, "mutant_other_statement", phase{card6OldCode, card6OtherCode}, nil, phase{card6OtherCode})
		h.want(t, "mutant_other_statement", r, 0, want(map[string]string{"hist_old": "1"}))
	})
	t.Run("mutant_superset_read", func(t *testing.T) {
		r := arm(t, "mutant_superset_read", phase{card6OldCode, card6SupersetCode}, nil, phase{card6SupersetCode, card6NewCode})
		h.want(t, "mutant_superset_read", r, 0, want(map[string]string{"hist_old": "1", "post_new": "1"}))
	})
	t.Run("mutant_new_before_roll", func(t *testing.T) {
		r := arm(t, "mutant_new_before_roll", phase{card6OldCode, card6NewCode}, nil, phase{card6NewCode})
		h.want(t, "mutant_new_before_roll", r, 0, want(map[string]string{"hist_old": "1", "hist_new": "1", "post_new": "1"}))
	})
	t.Run("fire", func(t *testing.T) { h.fire(t, "S4", "> 9000000") })
}
