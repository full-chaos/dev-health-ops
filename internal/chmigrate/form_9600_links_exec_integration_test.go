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
)

// DO NOT MERGE. Throwaway CI exec proof of a prod read form (CHAOS-9600). form9600 is the form file with its one
// org prefix literal swapped to the synthetic f0f0f0f0 (every occurrence, nothing else changed); the swapped sha256 is
// pinned. Synthetic rows only.
const (
	form9600SHA256   = "e9d4539a7461c6bd5c3c06a9a9db1256da0fc9eb6e293bf77b65448f6aec6c4c"
	form9600Prefix   = "f0f0f0f0"
	form9600OtherOrg = "e1e1e1e1"
	form9600NoOrg    = "ffffffff"
	form9600RowsCap  = ") > 19000000"
	form9600BytesCap = ") > 4000000000"
	form9600PartsCap = ") > 100000,"
	form9600OneGate  = "!= 1, 'STOP-ONE-GATE'"
)

const form9600 = `-- FORM-9600-LINKS-1 (ClickHouse, prod, read-only). CHAOS-9600 step 1. Base: PLAN-bl-large-3.md a978fd9edc67 section CHAOS-9600 (draft text).
-- Shape: FORM-TEMPLATE-5.md 7fb32b16d35d (a) ClickHouse. SELECT only. No SET, no SETTINGS, no EXPLAIN, no FORMAT, no write.
-- Status: EXECUTED on a CI leg only (synthetic rows, schema at the chain head): EXEC-PROOF-FORM-9600-LINKS-1.md. Prod: NOT RUN.
-- What: the Jira link wordings that prod stores in work_item_dependencies under relationship_type 'other', with rows and pairs,
--   so the build (step 2) maps exactly "is caused by" and "causes" and nothing else.
-- Writer cites at ops 7e3f35fa02a4, internal/providersync/jira_work_items_rows.go:
--   ends "jira:" + key :565 :577 (item id :134), raw wording = link type outward / inward text, else its name :555-562,
--   relationship_semantics_version 'canonical-blocks.v2' :787, jiraRelationship gives 'other' for every other wording :792-806.
-- Output: counts, days, writer vocabulary words, and (stmt4 only) Jira link-type names cut to 40 chars. No id in full, no query text.
-- Org rule: one 8-hex ORG-1 prefix on the only FROM of each data statement, startsWith(org_id, ...). stmt1 = ORG-1, WANT orgs = 1.
--
-- CUT RULE (how to split this file into calls): one statement per call, in file order. A statement ends at the first line
--   whose text, with its trailing "--" comment part cut off, ends with a semicolon. No semicolon is in a string or a comment.
--   The comment lines above a statement go with it. Six statements: stmtR, stmt0, stmt1, stmt2, stmt3, stmt4.
-- RUN RULE: each statement once, in order. A SQL error (STOP-ONE-GATE and STOP-COST-GATE included) = STOP. A timeout = STOP,
--   no re-run. A WANT miss = STOP the rest, acp reads. stmt4 is OPTIONAL: acp can drop it, no other statement uses its result.
--
-- COST GATE: stmt1 to stmt4 each start with a scalar-subquery throwIf over system.parts of work_item_dependencies:
--   rows > 19,000,000 OR bytes on disk > 4,000,000,000 OR active parts > 100,000 = 'STOP-COST-GATE'. The engine runs it once,
--   at analysis, before any table read. cost_gate = 0 is in the WHERE of the one FROM. stmtR and stmt0 are gated on system.one.
-- WORK MATH (R = stmt0 part_rows, P = stmt0 parts, budget 20,000,000 rows per statement):
--   stmt1..stmt4 each read work_item_dependencies x 1 (no FINAL, no JOIN, no CTE, no data scalar subquery, no IN subquery)
--   + the gate reads system.parts x 3 (3P) + system.one x 1:  R + 3P + 1 <= 19,000,000 + 300,000 + 1 = 19,300,001 < 20,000,000.
--   stmt0 reads system.parts x 1 + system.one x 1 = P + 1. stmtR reads system.one once per replica + 1 = N + 1.
--   No statement reads a table through clusterAllReplicas but stmtR (system.one), so N does not scale stmt0..stmt4.
--   read_rows WANT (client "Processed N rows" or query_log read_rows): stmt1..stmt4 each <= R + 3P + 2. A miss = STOP, acp reads.

-- stmtR replica count. WANT replicas >= 1. Record N (read the replica rule in the md).
WITH (SELECT throwIf((SELECT count() FROM system.one) != 1, 'STOP-ONE-GATE')) AS cost_gate
SELECT count() AS replicas
FROM clusterAllReplicas('default', system.one)
WHERE cost_gate = 0;

-- stmt0 S0 sizes, system.parts only. WANT 1 row, part_rows > 0, parts > 0. part_rows > 19,000,000 or parts > 100,000 =
--   the stmt1..stmt4 gates STOP: the FORM then gets a day bound (-2).
WITH (SELECT throwIf((SELECT count() FROM system.one) != 1, 'STOP-ONE-GATE')) AS cost_gate
SELECT table, sum(rows) AS part_rows, sum(bytes_on_disk) AS part_bytes, count() AS parts
FROM system.parts
WHERE active AND database = currentDatabase() AND table IN ('work_item_dependencies') AND cost_gate = 0
GROUP BY table;

-- stmt1 ORG-1. WANT orgs = 1 and org_rows > 0 (org_rows <= stmt0 part_rows).
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_dependencies')) > 19000000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_dependencies')) > 4000000000
  OR (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_dependencies')) > 100000,
  'STOP-COST-GATE')) AS cost_gate
SELECT uniqExact(org_id) AS orgs, count() AS org_rows
FROM work_item_dependencies
WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0;

-- stmt2 CONTROL: the org's Jira dependency rows (both ends "jira:") by semantics version and stored type.
--   WANT >= 1 row with semantics = 'canonical-blocks.v2' (writer literal :787) and rows_all_versions > 0, else STOP
--   (no Jira link rows to map). INFO: the 'other' rows summed over semantics = stmt3 other_rows. rows_all_versions counts
--   unmerged versions too (ReplacingMergeTree, no FINAL), pairs = distinct (source, target).
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_dependencies')) > 19000000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_dependencies')) > 4000000000
  OR (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_dependencies')) > 100000,
  'STOP-COST-GATE')) AS cost_gate
SELECT relationship_semantics_version AS semantics, relationship_type, count() AS rows_all_versions,
  uniqExact(source_work_item_id, target_work_item_id) AS pairs, toDate(max(last_synced)) AS last_day
FROM work_item_dependencies
WHERE startsWith(org_id, 'f0f0f0f0')
  AND startsWith(source_work_item_id, 'jira:') AND startsWith(target_work_item_id, 'jira:')
  AND cost_gate = 0
GROUP BY semantics, relationship_type
ORDER BY semantics, relationship_type
LIMIT 50;

-- stmt3 the two owner names: exact match after lowerUTF8 + trimBoth, on the org's stored 'other' Jira rows.
--   WANT 1 row, other_rows = the stmt2 'other' rows summed over semantics. rows_* and pairs_* may be 0 (0 = prod stores
--   that name nowhere today). rows_other_cause_words = other wordings that hold "cause" (e.g. "was caused by"): they stay
--   'other' in the build. other_names = the count of every other wording (stmt4 lists them).
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_dependencies')) > 19000000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_dependencies')) > 4000000000
  OR (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_dependencies')) > 100000,
  'STOP-COST-GATE')) AS cost_gate, lowerUTF8(trimBoth(relationship_type_raw)) AS n
SELECT count() AS other_rows,
  countIf(n = 'is caused by') AS rows_is_caused_by,
  uniqExactIf(source_work_item_id, target_work_item_id, n = 'is caused by') AS pairs_is_caused_by,
  countIf(n = 'causes') AS rows_causes,
  uniqExactIf(source_work_item_id, target_work_item_id, n = 'causes') AS pairs_causes,
  countIf(n NOT IN ('is caused by', 'causes') AND position(n, 'cause') > 0) AS rows_other_cause_words,
  uniqExactIf(n, n NOT IN ('is caused by', 'causes') AND position(n, 'cause') > 0) AS other_cause_words,
  countIf(n NOT IN ('is caused by', 'causes')) AS rows_other_names,
  uniqExactIf(n, n NOT IN ('is caused by', 'causes')) AS other_names
FROM work_item_dependencies
WHERE startsWith(org_id, 'f0f0f0f0') AND relationship_type = 'other'
  AND startsWith(source_work_item_id, 'jira:') AND startsWith(target_work_item_id, 'jira:')
  AND cost_gate = 0;

-- stmt4 OPTIONAL (acp may drop it): the stored 'other' wordings = Jira link-type names (site configuration words, not issue
--   text), lowerUTF8 + trimBoth, cut to 40 chars, top 50 by rows. WANT <= 50 rows. When stmt3 other_names + the exact names
--   found <= 50: sum(rows_all_versions) = stmt3 other_rows.
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_dependencies')) > 19000000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_dependencies')) > 4000000000
  OR (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_dependencies')) > 100000,
  'STOP-COST-GATE')) AS cost_gate, leftUTF8(lowerUTF8(trimBoth(relationship_type_raw)), 40) AS link_name
SELECT link_name, count() AS rows_all_versions,
  uniqExact(source_work_item_id, target_work_item_id) AS pairs, toDate(max(last_synced)) AS last_day
FROM work_item_dependencies
WHERE startsWith(org_id, 'f0f0f0f0') AND relationship_type = 'other'
  AND startsWith(source_work_item_id, 'jira:') AND startsWith(target_work_item_id, 'jira:')
  AND cost_gate = 0
GROUP BY link_name
ORDER BY rows_all_versions DESC, link_name
LIMIT 50;
`

// Org f0f0f0f0 holds every arm, org e1e1e1e1 holds the same first pair (cross-org control). Merges are stopped and the
// second version of jira:ACME-1 -> jira:ACME-2 is its own INSERT, so it stays an unmerged version.
var form9600Fixture = []string{
	"SYSTEM STOP MERGES work_item_dependencies",
	`INSERT INTO work_item_dependencies (source_work_item_id, target_work_item_id, relationship_type, relationship_type_raw, last_synced, org_id, relationship_semantics_version) VALUES
('jira:ACME-1', 'jira:ACME-2', 'other', 'is caused by', '2026-08-01 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-3', 'jira:ACME-4', 'other', 'Is Caused By', '2026-08-02 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-2', 'jira:ACME-1', 'other', ' Causes ', '2026-08-03 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-5', 'jira:ACME-6', 'other', 'was caused by', '2026-08-03 11:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-7', 'jira:ACME-8', 'other', 'clones', '2026-08-02 11:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-8', 'jira:ACME-7', 'other', 'is cloned by', '2026-08-02 12:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-9', 'jira:ACME-10', 'other', 'Custom Link Name That Runs Past Forty Characters', '2026-08-04 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-11', 'jira:ACME-12', 'blocks', 'blocks', '2026-08-04 11:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-13', 'jira:ACME-12', 'relates_to', 'relates to', '2026-08-04 12:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-14', 'jira:ACME-15', 'other', 'causes', '2026-07-20 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'legacy.v1'),
('gh:acme/widget#1', 'gh:acme/widget#2', 'other', 'causes', '2026-08-06 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-16', 'gh:acme/widget#3', 'other', 'causes', '2026-08-06 11:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2')`,
	`INSERT INTO work_item_dependencies (source_work_item_id, target_work_item_id, relationship_type, relationship_type_raw, last_synced, org_id, relationship_semantics_version) VALUES
('jira:ACME-1', 'jira:ACME-2', 'other', 'is caused by', '2026-08-05 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2')`,
	`INSERT INTO work_item_dependencies (source_work_item_id, target_work_item_id, relationship_type, relationship_type_raw, last_synced, org_id, relationship_semantics_version) VALUES
('jira:ACME-1', 'jira:ACME-2', 'other', 'is caused by', '2026-08-01 09:00:00.000', 'e1e1e1e1-0000-4000-8000-000000000002', 'canonical-blocks.v2'),
('jira:ACME-20', 'jira:ACME-21', 'other', 'is caused by', '2026-08-01 09:30:00.000', 'e1e1e1e1-0000-4000-8000-000000000002', 'canonical-blocks.v2'),
('jira:ACME-22', 'jira:ACME-23', 'other', 'clones', '2026-08-01 09:45:00.000', 'e1e1e1e1-0000-4000-8000-000000000002', 'canonical-blocks.v2')`,
}

type form9600Statement struct{ label, text string }

// form9600Split is the form's CUT RULE: a statement ends at the first line whose code part (line comment cut off) ends
// with a semicolon. It fails on a semicolon in a comment part.
func form9600Split(t *testing.T, body string) []form9600Statement {
	t.Helper()
	var out []form9600Statement
	var chunk []string
	for _, line := range strings.Split(body, "\n") {
		chunk = append(chunk, line)
		code := strings.TrimSpace(chmigrate.StripLineComments(line))
		if comment := strings.TrimPrefix(line, chmigrate.StripLineComments(line)); strings.Contains(comment, ";") {
			t.Fatalf("a semicolon in a comment: %q", line)
		}
		if strings.Count(code, ";") > 1 || (strings.Contains(code, ";") && !strings.HasSuffix(code, ";")) {
			t.Fatalf("a semicolon inside a code line: %q", line)
		}
		if !strings.HasSuffix(code, ";") {
			continue
		}
		label := ""
		for _, l := range chunk {
			if s := strings.TrimSpace(l); strings.HasPrefix(s, "-- stmt") {
				label = strings.Fields(strings.TrimPrefix(s, "-- "))[0]
				break
			}
		}
		text := strings.TrimSuffix(strings.TrimRight(strings.Join(chunk, "\n"), " \t\n"), ";")
		out = append(out, form9600Statement{label: label, text: text})
		chunk = nil
	}
	if rest := strings.TrimSpace(chmigrate.StripLineComments(strings.Join(chunk, "\n"))); rest != "" {
		t.Fatalf("text after the last statement: %q", rest)
	}
	return out
}

func form9600Render(v any) string {
	value := reflect.ValueOf(v)
	for value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return "NULL"
		}
		value = value.Elem()
	}
	if ts, ok := value.Interface().(time.Time); ok {
		return ts.UTC().Format("2006-01-02")
	}
	return fmt.Sprint(value.Interface())
}

type form9600Result struct {
	cols     []string
	rows     []map[string]string
	readRows uint64
	err      error
}

func form9600Run(ctx context.Context, conn driver.Conn, text, comment string) form9600Result {
	var res form9600Result
	qctx := clickhouse.Context(ctx,
		clickhouse.WithSettings(clickhouse.Settings{"log_comment": comment}),
		clickhouse.WithProgress(func(p *clickhouse.Progress) { res.readRows += p.Rows }))
	rows, err := conn.Query(qctx, text)
	if err != nil {
		res.err = err
		return res
	}
	defer func() { _ = rows.Close() }()
	res.cols = rows.Columns()
	types := rows.ColumnTypes()
	for rows.Next() {
		cells := make([]any, len(types))
		for i, ct := range types {
			cells[i] = reflect.New(ct.ScanType()).Interface()
		}
		if err := rows.Scan(cells...); err != nil {
			res.err = err
			return res
		}
		row := map[string]string{}
		for i, name := range res.cols {
			row[name] = form9600Render(cells[i])
		}
		res.rows = append(res.rows, row)
	}
	res.err = rows.Err()
	return res
}

func form9600Line(label string, row map[string]string, cols []string) string {
	parts := make([]string, 0, len(cols))
	for _, c := range cols {
		parts = append(parts, c+"="+row[c])
	}
	return label + " ROW " + strings.Join(parts, " ")
}

func TestForm9600LinksExecutesAtTheChainHead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	sum := sha256.Sum256([]byte(form9600))
	if got := hex.EncodeToString(sum[:]); got != form9600SHA256 {
		t.Fatalf("form sha256 = %s, want %s", got, form9600SHA256)
	}
	if n := strings.Count(form9600, form9600Prefix); n != 4 {
		t.Fatalf("org prefix literal %d times, want 4 (stmt1..stmt4)", n)
	}
	statements := form9600Split(t, form9600)
	byLabel := map[string]string{}
	labels := make([]string, 0, len(statements))
	for _, s := range statements {
		labels = append(labels, s.label)
		byLabel[s.label] = s.text
	}
	if strings.Join(labels, ",") != "stmtR,stmt0,stmt1,stmt2,stmt3,stmt4" {
		t.Fatalf("form statements = %v", labels)
	}
	banned := regexp.MustCompile(`(?i)\b(SET|SETTINGS|EXPLAIN|FORMAT|INSERT|ALTER|DROP|CREATE|TRUNCATE|OPTIMIZE|FINAL)\b`)
	gated := []string{"stmt1", "stmt2", "stmt3", "stmt4"}
	for _, s := range statements {
		code := chmigrate.StripLineComments(s.text)
		if m := banned.FindString(code); m != "" {
			t.Fatalf("%s holds %q", s.label, m)
		}
		if n := strings.Count(code, "cost_gate = 0"); n != 1 {
			t.Fatalf("%s: cost_gate = 0 %d times, want 1", s.label, n)
		}
	}
	for _, label := range []string{"stmtR", "stmt0"} {
		if n := strings.Count(byLabel[label], form9600OneGate); n != 1 {
			t.Fatalf("%s: %d system.one gates, want 1", label, n)
		}
	}
	for _, label := range gated {
		text := byLabel[label]
		for _, c := range []string{form9600RowsCap, form9600BytesCap, form9600PartsCap, "'STOP-COST-GATE'", "FROM work_item_dependencies", "startsWith(org_id, '" + form9600Prefix + "')"} {
			if n := strings.Count(text, c); n != 1 {
				t.Fatalf("%s: %q %d times, want 1", label, c, n)
			}
		}
		if n := strings.Count(text, "table IN ('work_item_dependencies')"); n != 3 {
			t.Fatalf("%s: gate table list %d times, want 3", label, n)
		}
		if n := strings.Count(chmigrate.StripLineComments(text), "FROM "); n != 4 {
			t.Fatalf("%s: %d FROM, want 4 (3 gate reads of system.parts + 1 data read)", label, n)
		}
	}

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
	result, err := chmigrate.Upgrade(ctx, db, baseline, chain)
	if err != nil {
		t.Fatalf("real chain: %v", err)
	}
	var version string
	if err := conn.QueryRow(ctx, "SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("FORM9600 schema head %s, ClickHouse %s, swapped form sha256 %s", result.Head, version, form9600SHA256)
	for _, statement := range form9600Fixture {
		if err := conn.Exec(ctx, statement); err != nil {
			t.Fatalf("fixture: %v\n%s", err, statement)
		}
	}

	stamp := time.Now().UnixNano()
	run := func(label, text, arm string) form9600Result {
		return form9600Run(ctx, conn, text, fmt.Sprintf("form9600-%s-%s-%d", label, arm, stamp))
	}
	num := func(s string) uint64 {
		n, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			t.Fatalf("not a count: %q", s)
		}
		return n
	}

	// PASS path at the real caps.
	pass := map[string]form9600Result{}
	for _, s := range statements {
		res := run(s.label, s.text, "pass")
		if res.err != nil {
			t.Fatalf("%s: SQL error: %v", s.label, res.err)
		}
		for _, row := range res.rows {
			t.Log(form9600Line(s.label, row, res.cols))
		}
		t.Logf("%s rows=%d read_rows=%d", s.label, len(res.rows), res.readRows)
		pass[s.label] = res
	}
	if got := pass["stmtR"].rows; len(got) != 1 || num(got[0]["replicas"]) < 1 {
		t.Errorf("stmtR = %v, want 1 row, replicas >= 1", got)
	}
	s0 := pass["stmt0"].rows
	if len(s0) != 1 || s0[0]["table"] != "work_item_dependencies" {
		t.Fatalf("stmt0 = %v, want 1 row for work_item_dependencies", s0)
	}
	r, p := num(s0[0]["part_rows"]), num(s0[0]["parts"])
	if r != 16 || p != 3 {
		t.Errorf("stmt0 part_rows=%d parts=%d, want 16 and 3 (3 unmerged inserts)", r, p)
	}
	bound := r + 3*p + 2
	for _, label := range gated {
		if got := pass[label].readRows; got > bound {
			t.Errorf("%s: read_rows %d over R + 3P + 2 = %d", label, got, bound)
		}
	}

	type want struct {
		label string
		rows  []map[string]string
	}
	check := func(arm string, w want, res form9600Result) {
		t.Helper()
		if res.err != nil {
			t.Errorf("%s %s: SQL error: %v", arm, w.label, res.err)
			return
		}
		if len(res.rows) != len(w.rows) {
			t.Errorf("%s %s: %d rows %v, want %d", arm, w.label, len(res.rows), res.rows, len(w.rows))
			return
		}
		for i, row := range w.rows {
			for k, v := range row {
				if res.rows[i][k] != v {
					t.Errorf("%s %s row %d: %s = %s, want %s", arm, w.label, i, k, res.rows[i][k], v)
				}
			}
		}
	}
	zero3 := map[string]string{"other_rows": "0", "rows_is_caused_by": "0", "pairs_is_caused_by": "0", "rows_causes": "0",
		"pairs_causes": "0", "rows_other_cause_words": "0", "other_cause_words": "0", "rows_other_names": "0", "other_names": "0"}
	link := func(name, rows, pairs, day string) map[string]string {
		return map[string]string{"link_name": name, "rows_all_versions": rows, "pairs": pairs, "last_day": day}
	}
	typ := func(sem, rel, rows, pairs, day string) map[string]string {
		return map[string]string{"semantics": sem, "relationship_type": rel, "rows_all_versions": rows, "pairs": pairs, "last_day": day}
	}
	check("pass", want{"stmt1", []map[string]string{{"orgs": "1", "org_rows": "13"}}}, pass["stmt1"])
	check("pass", want{"stmt2", []map[string]string{
		typ("canonical-blocks.v2", "blocks", "1", "1", "2026-08-04"),
		typ("canonical-blocks.v2", "other", "8", "7", "2026-08-05"),
		typ("canonical-blocks.v2", "relates_to", "1", "1", "2026-08-04"),
		typ("legacy.v1", "other", "1", "1", "2026-07-20"),
	}}, pass["stmt2"])
	check("pass", want{"stmt3", []map[string]string{{"other_rows": "9", "rows_is_caused_by": "3", "pairs_is_caused_by": "2",
		"rows_causes": "2", "pairs_causes": "2", "rows_other_cause_words": "1", "other_cause_words": "1",
		"rows_other_names": "4", "other_names": "4"}}}, pass["stmt3"])
	check("pass", want{"stmt4", []map[string]string{
		link("is caused by", "3", "2", "2026-08-05"),
		link("causes", "2", "2", "2026-08-03"),
		link("clones", "1", "1", "2026-08-02"),
		link("custom link name that runs past forty ch", "1", "1", "2026-08-04"),
		link("is cloned by", "1", "1", "2026-08-02"),
		link("was caused by", "1", "1", "2026-08-03"),
	}}, pass["stmt4"])

	// Mutants: each edit must hit the text, and each must move the answer.
	mutate := func(label, from, to string) string {
		t.Helper()
		text := byLabel[label]
		if !strings.Contains(text, from) {
			t.Fatalf("mutant %s: %q not in the statement", label, from)
		}
		return strings.ReplaceAll(text, from, to)
	}
	orgLit := "'" + form9600Prefix + "'"
	for _, m := range []struct {
		arm, from, to string
		wants         []want
	}{
		{"M-org-none", orgLit, "'" + form9600NoOrg + "'", []want{
			{"stmt1", []map[string]string{{"orgs": "0", "org_rows": "0"}}},
			{"stmt2", nil},
			{"stmt3", []map[string]string{zero3}},
			{"stmt4", nil},
		}},
		{"M-org-other", orgLit, "'" + form9600OtherOrg + "'", []want{
			{"stmt1", []map[string]string{{"orgs": "1", "org_rows": "3"}}},
			{"stmt2", []map[string]string{typ("canonical-blocks.v2", "other", "3", "3", "2026-08-01")}},
			{"stmt3", []map[string]string{{"other_rows": "3", "rows_is_caused_by": "2", "pairs_is_caused_by": "2", "rows_causes": "0",
				"pairs_causes": "0", "rows_other_cause_words": "0", "other_cause_words": "0", "rows_other_names": "1", "other_names": "1"}}},
			{"stmt4", []map[string]string{link("is caused by", "2", "2", "2026-08-01"), link("clones", "1", "1", "2026-08-01")}},
		}},
		{"M-type", "relationship_type = 'other'", "relationship_type = 'other_mutant'", []want{
			{"stmt3", []map[string]string{zero3}},
			{"stmt4", nil},
		}},
		{"M-jira", "'jira:'", "'xjira:'", []want{
			{"stmt2", nil},
			{"stmt3", []map[string]string{zero3}},
			{"stmt4", nil},
		}},
		{"M-jira-drop", "AND startsWith(source_work_item_id, 'jira:') AND startsWith(target_work_item_id, 'jira:')", "", []want{
			{"stmt3", []map[string]string{{"other_rows": "11", "rows_is_caused_by": "3", "pairs_is_caused_by": "2", "rows_causes": "4",
				"pairs_causes": "4", "rows_other_cause_words": "1", "other_cause_words": "1", "rows_other_names": "4", "other_names": "4"}}},
		}},
		{"M-norm", "lowerUTF8(trimBoth(relationship_type_raw))", "relationship_type_raw", []want{
			{"stmt3", []map[string]string{{"other_rows": "9", "rows_is_caused_by": "2", "pairs_is_caused_by": "1", "rows_causes": "1",
				"pairs_causes": "1", "rows_other_cause_words": "1", "other_cause_words": "1", "rows_other_names": "6", "other_names": "6"}}},
		}},
	} {
		for _, w := range m.wants {
			res := run(w.label, mutate(w.label, m.from, m.to), m.arm)
			for _, row := range res.rows {
				t.Log(m.arm + " " + form9600Line(w.label, row, res.cols))
			}
			t.Logf("%s %s rows=%d err=%v", m.arm, w.label, len(res.rows), res.err)
			check(m.arm, w, res)
		}
	}

	// Gate fires: ONE cap literal lowered to 0, the rest byte for byte. WANT code 395 with the gate text, and the query
	// log types it ExceptionBeforeStart with no data row read.
	type fire struct{ label, cap, comment string }
	var fires []fire
	fireOne := func(label, capName, from, to, wantText string) {
		t.Helper()
		comment := fmt.Sprintf("form9600-%s-gate-%s-%d", label, capName, stamp)
		res := form9600Run(ctx, conn, mutate(label, from, to), comment)
		if res.err == nil || !strings.Contains(res.err.Error(), wantText) || !strings.Contains(res.err.Error(), "395") {
			t.Errorf("GATE %s %s: err = %v, want code 395 %s", label, capName, res.err, wantText)
			return
		}
		t.Logf("GATE %s %s fired: client read_rows=%d error: %s", label, capName, res.readRows, strings.SplitN(res.err.Error(), "\n", 2)[0])
		fires = append(fires, fire{label, capName, comment})
	}
	fireOne("stmtR", "one", form9600OneGate, "!= 0, 'STOP-ONE-GATE'", "STOP-ONE-GATE")
	fireOne("stmt0", "one", form9600OneGate, "!= 0, 'STOP-ONE-GATE'", "STOP-ONE-GATE")
	for _, label := range gated {
		fireOne(label, "rows", form9600RowsCap, ") > 0", "STOP-COST-GATE")
		fireOne(label, "bytes", form9600BytesCap, ") > 0", "STOP-COST-GATE")
		fireOne(label, "parts", form9600PartsCap, ") > 0,", "STOP-COST-GATE")
	}
	if len(fires) != 14 {
		t.Errorf("gates fired %d times, want 14", len(fires))
	}
	if err := conn.Exec(ctx, "SYSTEM FLUSH LOGS"); err != nil {
		t.Fatalf("query log not readable: %v", err)
	}
	logRows := func(comment string) ([]string, uint64) {
		t.Helper()
		rows, err := conn.Query(ctx, `SELECT toString(type), read_rows FROM system.query_log
			WHERE log_comment = ? AND is_initial_query AND type != 'QueryStart' ORDER BY event_time_microseconds`, comment)
		if err != nil {
			t.Fatalf("query log: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var types []string
		var read uint64
		for rows.Next() {
			var kind string
			var n uint64
			if err := rows.Scan(&kind, &n); err != nil {
				t.Fatalf("query log scan: %v", err)
			}
			types = append(types, kind)
			read += n
		}
		return types, read
	}
	for _, f := range fires {
		types, read := logRows(f.comment)
		t.Logf("GATE %s %s query_log types=%v read_rows=%d", f.label, f.cap, types, read)
		if len(types) != 1 || types[0] != "ExceptionBeforeStart" {
			t.Errorf("GATE %s %s: query_log types %v, want [ExceptionBeforeStart]", f.label, f.cap, types)
		}
		limit := 3*p + 1
		if f.cap == "one" {
			limit = 2
		}
		if read > limit {
			t.Errorf("GATE %s %s: query_log read_rows %d, want <= %d (gate reads only)", f.label, f.cap, read, limit)
		}
	}
	for _, label := range gated {
		types, read := logRows(fmt.Sprintf("form9600-%s-pass-%d", label, stamp))
		t.Logf("PASS %s query_log types=%v read_rows=%d bound=%d", label, types, read, bound)
		if len(types) != 1 || types[0] != "QueryFinish" || read > bound {
			t.Errorf("PASS %s: query_log types %v read_rows %d, want [QueryFinish] and <= %d", label, types, read, bound)
		}
	}
}
