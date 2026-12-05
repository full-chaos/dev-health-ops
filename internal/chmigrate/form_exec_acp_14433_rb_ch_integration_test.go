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

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
	clickhousestore "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// DO NOT MERGE. Executes the CHAOS-14433 read-back FORM-14433-rb-2 on the real chain head: every statement byte for byte
// as the FORM text from its stmtR line to its end, with two swaps only (the org prefix -> f0f0f0f0, one fixed day shift);
// rb14433SHA256 = the sha256 of that swapped text. Fixtures in ci_pipeline_runs with merges stopped; every statement runs on
// its pass path, every gate is fired once (cap literal -> 0, code 395 before any data), and the org, provider and window
// rules are mutated.
const rb14433SHA256 = "c9432056623c6f7464391bd784d3376f1d44d168f0768b215574a4aefa7bc9cd"

const rb14433SQL = `-- stmtR replica count; WANT 1 row, replicas >= 1 (N recorded)
WITH (SELECT throwIf((SELECT count() FROM system.one) != 1, 'STOP-COST-GATE')) AS cost_gate
SELECT count() AS replicas FROM clusterAllReplicas('default', system.one) WHERE cost_gate = 0;

-- S0 the read table; WANT 1 row, table ci_pipeline_runs, parts > 0, rows > 0 (rows > 19000000 = S1 and S2 stop at their gate)
WITH (SELECT throwIf((SELECT count() FROM system.one) != 1, 'STOP-COST-GATE')) AS cost_gate
SELECT table, count() AS parts, sum(rows) AS rows, sum(bytes_on_disk) AS bytes_on_disk, max(rows) AS max_part_rows
FROM system.parts
WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs' AND cost_gate = 0
GROUP BY table;

-- S1 rows written per full UTC hour of the GitHub runs phase, org prefix only; WANT the 3 OFF hours runs > 0, orgs = 1 on every row
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') > 19000000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') > 4000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT toString(toStartOfHour(last_synced)) AS hour, count() AS row_versions, uniqExact(repo_id, run_id) AS runs, uniqExact(org_id) AS orgs
FROM ci_pipeline_runs
WHERE startsWith(org_id, 'f0f0f0f0') AND provider = 'github_actions'
  AND last_synced >= toDateTime64('2001-02-03 12:00:00', 3, 'UTC') AND last_synced < toStartOfHour(now('UTC'))
  AND cost_gate = 0
GROUP BY hour
ORDER BY hour;

-- S2 org-count gate of W1, counts only (no org id); WANT orgs_all = 1 AND orgs_prefix = 1 (else W1 = INFO)
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') > 19000000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') > 4000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT uniqExact(org_id) AS orgs_all, uniqExactIf(org_id, startsWith(org_id, 'f0f0f0f0')) AS orgs_prefix, count() AS row_versions
FROM ci_pipeline_runs
WHERE provider = 'github_actions'
  AND last_synced >= toDateTime64('2001-02-03 12:00:00', 3, 'UTC') AND last_synced < toStartOfHour(now('UTC'))
  AND cost_gate = 0;
`

const (
	rb14433Org      = "f0f0f0f0-1443-4300-8000-000000000001"
	rb14433OrgTwin  = "f0f0f0f0-1443-4300-8000-000000000009"
	rb14433OrgOther = "e1e1e1e1-1443-4300-8000-000000000002"
	rb14433Repo     = "14433000-0000-4000-8000-0000000000a1"
)

type rb14433Result struct {
	columns []string
	rows    [][]string
}

func (r rb14433Result) col(t *testing.T, row int, column string) string {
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

type rb14433CH struct {
	ctx   context.Context
	conn  driver.Conn
	stmts map[string]string
}

func rb14433Statements(t *testing.T) ([]string, map[string]string) {
	t.Helper()
	marker := regexp.MustCompile(`^-- (stmtR|S0|S1|S2) `)
	var ids []string
	out := map[string]string{}
	for _, piece := range strings.Split(rb14433SQL, ";\n") {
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

func rb14433Query(ctx context.Context, conn driver.Conn, statement string) (rb14433Result, error) {
	rows, err := conn.Query(ctx, statement)
	if err != nil {
		return rb14433Result{}, err
	}
	defer func() { _ = rows.Close() }()
	result := rb14433Result{columns: rows.Columns()}
	types := rows.ColumnTypes()
	for rows.Next() {
		dest := make([]any, len(types))
		for index, columnType := range types {
			dest[index] = reflect.New(columnType.ScanType()).Interface()
		}
		if err := rows.Scan(dest...); err != nil {
			return rb14433Result{}, fmt.Errorf("scan: %w", err)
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

func (h *rb14433CH) exec(t *testing.T, statement string) {
	t.Helper()
	if err := h.conn.Exec(h.ctx, statement); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

func (h *rb14433CH) count(t *testing.T, statement string) uint64 {
	t.Helper()
	var n uint64
	if err := h.conn.QueryRow(h.ctx, statement).Scan(&n); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
	return n
}

func (h *rb14433CH) text(t *testing.T, id string) string {
	t.Helper()
	statement, ok := h.stmts[id]
	if !ok {
		t.Fatalf("no statement %s", id)
	}
	return statement
}

// rb14433Mutate replaces old with next; the text must hold old exactly n times.
func rb14433Mutate(t *testing.T, label, text, old, next string, n int) string {
	t.Helper()
	if got := strings.Count(text, old); got != n {
		t.Fatalf("%s: the text holds %q %d time(s), want %d", label, old, got, n)
	}
	return strings.ReplaceAll(text, old, next)
}

// runText runs one statement, logs "RB14433CH <label> <id> ..." with its query_log type and read_rows, and returns them.
func (h *rb14433CH) runText(t *testing.T, label, id, statement string) (rb14433Result, string, uint64, error) {
	t.Helper()
	comment := fmt.Sprintf("rb14433ch-%s-%s-%d", id, strings.ReplaceAll(label, " ", "_"), time.Now().UnixNano())
	qctx := clickhouse.Context(h.ctx, clickhouse.WithSettings(clickhouse.Settings{"log_comment": comment}))
	result, err := rb14433Query(qctx, h.conn, statement)
	h.exec(t, "SYSTEM FLUSH LOGS")
	var typ string
	var readRows uint64
	if qerr := h.conn.QueryRow(h.ctx, "SELECT toString(type), read_rows FROM system.query_log WHERE log_comment = ? AND type != 'QueryStart' ORDER BY event_time_microseconds DESC LIMIT 1", comment).Scan(&typ, &readRows); qerr != nil {
		t.Errorf("RB14433CH %s %s: no query_log row: %v", label, id, qerr)
	}
	if err != nil {
		t.Logf("RB14433CH %s %s error type=%s read_rows=%d: %v", label, id, typ, readRows, err)
		return result, typ, readRows, err
	}
	t.Logf("RB14433CH %s %s type=%s read_rows=%d columns %v", label, id, typ, readRows, result.columns)
	for index, row := range result.rows {
		t.Logf("RB14433CH %s %s row %d %v", label, id, index, row)
	}
	return result, typ, readRows, nil
}

func (h *rb14433CH) run(t *testing.T, label, id, statement string) (rb14433Result, uint64) {
	t.Helper()
	result, _, readRows, err := h.runText(t, label, id, statement)
	if err != nil {
		t.Fatalf("RB14433CH %s %s: %v", label, id, err)
	}
	return result, readRows
}

// fire sets one cap literal to 0 and wants STOP-COST-GATE (code 395) before any data is read (ExceptionBeforeStart).
func (h *rb14433CH) fire(t *testing.T, id, capLiteral, zero string) {
	t.Helper()
	statement := rb14433Mutate(t, "fire "+id, h.text(t, id), capLiteral, zero, 1)
	_, typ, readRows, err := h.runText(t, "fire", id, statement)
	if err == nil || !strings.Contains(err.Error(), "STOP-COST-GATE") || !strings.Contains(err.Error(), "395") {
		t.Errorf("RB14433CH fire %s %q: err = %v, want code 395 STOP-COST-GATE", id, capLiteral, err)
	}
	if typ != "ExceptionBeforeStart" {
		t.Errorf("RB14433CH fire %s %q: query_log type %s read_rows %d, want ExceptionBeforeStart", id, capLiteral, typ, readRows)
	}
}

func (h *rb14433CH) want(t *testing.T, label string, r rb14433Result, row int, column, want string) {
	t.Helper()
	if got := r.col(t, row, column); got != want {
		t.Errorf("RB14433CH %s row %d %s = %s, want %s", label, row, column, got, want)
	}
}

// wantHours checks S1: one row per hour, in order, with the hour cut to "YYYY-MM-DD HH" and row_versions / runs / orgs.
func (h *rb14433CH) wantHours(t *testing.T, label string, r rb14433Result, want [][4]string) {
	t.Helper()
	if len(r.rows) != len(want) {
		t.Errorf("RB14433CH %s rows = %d, want %d", label, len(r.rows), len(want))
		return
	}
	for index, w := range want {
		if got := r.col(t, index, "hour"); len(got) < 13 || got[:13] != w[0] {
			t.Errorf("RB14433CH %s row %d hour = %q, want the prefix %q", label, index, got, w[0])
		}
		h.want(t, label, r, index, "row_versions", w[1])
		h.want(t, label, r, index, "runs", w[2])
		h.want(t, label, r, index, "orgs", w[3])
	}
}

func (h *rb14433CH) insert(t *testing.T, org, provider, base string, from, n int) {
	t.Helper()
	h.exec(t, fmt.Sprintf("INSERT INTO ci_pipeline_runs (org_id, repo_id, run_id, provider, started_at, last_synced) SELECT '%s', toUUID('%s'), concat('run-', toString(number)), '%s', toDateTime64('%s', 3, 'UTC'), toDateTime64('%s', 3, 'UTC') + toIntervalSecond(number - %d) FROM numbers(%d, %d)", org, rb14433Repo, provider, base, base, from, from, n))
}

func TestFormExecAcp14433RbClickHouse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	sum := sha256.Sum256([]byte(rb14433SQL))
	if got := hex.EncodeToString(sum[:]); got != rb14433SHA256 {
		t.Fatalf("FORM text sha256 = %s, want %s", got, rb14433SHA256)
	}
	ids, stmts := rb14433Statements(t)
	if got := strings.Join(ids, ","); got != "stmtR,S0,S1,S2" {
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
	h := &rb14433CH{ctx: ctx, conn: conn, stmts: stmts}
	var version string
	if err := conn.QueryRow(ctx, "SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("RB14433CH ClickHouse version %s", version)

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
	if _, err := chmigrate.Upgrade(ctx, db, baseline, chain); err != nil {
		t.Fatalf("upgrade %s to the head: %v", database, err)
	}

	// Fixtures, one part per INSERT (merges stopped; one INSERT block would collapse equal keys): before the window
	// (excluded), hour 12 = 25 runs + 5 of them again later in the hour (30 row versions), hour 13 = 20 runs + 9 rows of
	// another provider (excluded), hour 14 = 10 runs, the next day 01 = 40 runs.
	h.exec(t, "SYSTEM STOP MERGES ci_pipeline_runs")
	h.insert(t, rb14433Org, "github_actions", "2001-02-03 11:30:00", 500, 7)
	h.insert(t, rb14433Org, "github_actions", "2001-02-03 12:00:00", 0, 25)
	h.insert(t, rb14433Org, "github_actions", "2001-02-03 12:30:00", 0, 5)
	h.insert(t, rb14433Org, "github_actions", "2001-02-03 13:00:00", 100, 20)
	h.insert(t, rb14433Org, "gitlab_ci", "2001-02-03 13:00:00", 200, 9)
	h.insert(t, rb14433Org, "github_actions", "2001-02-03 14:00:00", 300, 10)
	h.insert(t, rb14433Org, "github_actions", "2001-02-04 01:00:00", 400, 40)
	total := h.count(t, "SELECT count() FROM ci_pipeline_runs")
	parts := h.count(t, "SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs'")
	if total != 116 || parts != 7 {
		t.Fatalf("fixture: ci_pipeline_runs %d rows %d parts, want 116 rows 7 parts", total, parts)
	}
	allParts := h.count(t, "SELECT count() FROM system.parts")
	base := [][4]string{{"2001-02-03 12", "30", "25", "1"}, {"2001-02-03 13", "20", "20", "1"}, {"2001-02-03 14", "10", "10", "1"}, {"2001-02-04 01", "40", "40", "1"}}

	r, _ := h.run(t, "pass", "stmtR", h.text(t, "stmtR"))
	if len(r.rows) != 1 {
		t.Fatalf("stmtR rows = %d, want 1", len(r.rows))
	}
	h.want(t, "pass stmtR", r, 0, "replicas", "1")
	r, _ = h.run(t, "pass", "S0", h.text(t, "S0"))
	if len(r.rows) != 1 {
		t.Fatalf("S0 rows = %d, want 1", len(r.rows))
	}
	for column, want := range map[string]string{"table": "ci_pipeline_runs", "parts": "7", "rows": "116", "max_part_rows": "40"} {
		h.want(t, "pass S0", r, 0, column, want)
	}
	r, readRows := h.run(t, "pass", "S1", h.text(t, "S1"))
	h.wantHours(t, "pass S1", r, base)
	// PASS-path work: at most one scan of ci_pipeline_runs plus the gate's two system.parts reads.
	if readRows == 0 || readRows > total+2*allParts+1 {
		t.Errorf("pass S1 read_rows = %d, want in [1, R + 2P + 1 = %d]", readRows, total+2*allParts+1)
	}
	r, readRows = h.run(t, "pass", "S2", h.text(t, "S2"))
	for column, want := range map[string]string{"orgs_all": "1", "orgs_prefix": "1", "row_versions": "100"} {
		h.want(t, "pass S2", r, 0, column, want)
	}
	if readRows == 0 || readRows > total+2*allParts+1 {
		t.Errorf("pass S2 read_rows = %d, want in [1, R + 2P + 1 = %d]", readRows, total+2*allParts+1)
	}

	// Every gate fires before any data is read.
	for _, id := range []string{"stmtR", "S0"} {
		h.fire(t, id, "!= 1, 'STOP-COST-GATE'", "!= 0, 'STOP-COST-GATE'")
	}
	for _, id := range []string{"S1", "S2"} {
		h.fire(t, id, "> 19000000\n", "> 0\n")
		h.fire(t, id, "> 4000000000,", "> 0,")
	}

	// Rule mutants: the org prefix, the provider literal (the plan -1 text 'github' reads 0), the window start.
	r, _ = h.run(t, "mut_org", "S1", rb14433Mutate(t, "S1 org", h.text(t, "S1"), "'f0f0f0f0'", "'e2e2e2e2'", 1))
	h.wantHours(t, "mut_org S1", r, nil)
	r, _ = h.run(t, "mut_provider", "S1", rb14433Mutate(t, "S1 provider", h.text(t, "S1"), "provider = 'github_actions'", "provider = 'github'", 1))
	h.wantHours(t, "mut_provider S1", r, nil)
	r, _ = h.run(t, "mut_window", "S1", rb14433Mutate(t, "S1 window", h.text(t, "S1"), "'2001-02-03 12:00:00'", "'2001-02-03 13:00:00'", 1))
	h.wantHours(t, "mut_window S1", r, base[1:])
	r, _ = h.run(t, "mut_provider", "S2", rb14433Mutate(t, "S2 provider", h.text(t, "S2"), "provider = 'github_actions'", "provider = 'github'", 1))
	for column, want := range map[string]string{"orgs_all": "0", "orgs_prefix": "0", "row_versions": "0"} {
		h.want(t, "mut_provider S2", r, 0, column, want)
	}
	r, _ = h.run(t, "mut_org", "S2", rb14433Mutate(t, "S2 org", h.text(t, "S2"), "'f0f0f0f0'", "'e2e2e2e2'", 1))
	h.want(t, "mut_org S2", r, 0, "orgs_all", "1")
	h.want(t, "mut_org S2", r, 0, "orgs_prefix", "0")

	// Another org with GitHub rows in the window: S1 does not move (prefix), S2 counts 2 orgs (W1 = INFO).
	h.insert(t, rb14433OrgOther, "github_actions", "2001-02-03 13:10:00", 600, 3)
	r, _ = h.run(t, "other_org", "S1", h.text(t, "S1"))
	h.wantHours(t, "other_org S1", r, base)
	r, _ = h.run(t, "other_org", "S2", h.text(t, "S2"))
	for column, want := range map[string]string{"orgs_all": "2", "orgs_prefix": "1", "row_versions": "103"} {
		h.want(t, "other_org S2", r, 0, column, want)
	}
	// A second org under the prefix: the ORG-1 control of S1 shows orgs = 2 on its hour, S2 orgs_prefix = 2.
	h.insert(t, rb14433OrgTwin, "github_actions", "2001-02-03 13:20:00", 700, 2)
	r, _ = h.run(t, "twin_org", "S1", h.text(t, "S1"))
	h.wantHours(t, "twin_org S1", r, [][4]string{base[0], {"2001-02-03 13", "22", "22", "2"}, base[2], base[3]})
	r, _ = h.run(t, "twin_org", "S2", h.text(t, "S2"))
	for column, want := range map[string]string{"orgs_all": "3", "orgs_prefix": "2", "row_versions": "105"} {
		h.want(t, "twin_org S2", r, 0, column, want)
	}
}
