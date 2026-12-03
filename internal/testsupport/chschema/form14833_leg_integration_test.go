//go:build integration

package chschema

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	clickhousestore "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// FORM-14833-1 exec leg (throwaway, never merged). form14833 is the run copy of the FORM with ONE swap: its org
// prefix is replaced by f0f0f0f0. Every other literal is the run copy's own.
const form14833SHA256 = "b4645a8abb90e9ffdb4908275ac40241b1b460dffd2440d20be1ec2be1cfd8d9"

const form14833 = `-- FORM-14833-1 (ClickHouse, prod, SELECT only). lane-14833 (acr-mcp lead), 2026-12-03. ops pin 17b1bd0f3 (main at the rebase of #7345).
-- WHAT: count, for the app org, the GitHub pull-request -> issue relates_to keys of work_item_dependencies whose survivor can be a text
--   row although a native closing-reference row was written for the same key (CHAOS-14833, code-argued: the survivor of one INSERT
--   was the last row in byte order; "resolves..." sorts after "github_closing_reference", "fixes..." / "closes..." sort before it).
-- TABLE: work_item_dependencies = ReplacingMergeTree(last_synced), ORDER BY (org_id, source_work_item_id, target_work_item_id,
--   relationship_type) (baseline head.json). Writer literals: source 'ghpr:' (github_work_items_rows.go:658), relationship_type
--   'relates_to' and raw 'github_closing_reference' (rows.go:964), text raw = lowercased keyword match (rows.go:1025, regex :894).
--   Native raw kinds = issueprlinks.DefaultAdmissions (issueprlinks.go:226-232).
-- OUTPUT: counts only. No ids, no raw text, no query text. 8-HEX LITERALS: only 'f0f0f0f0' (the org prefix).
-- REPLICAS: no system table other than system.one / system.parts is read. The data table's parts are read LOCAL (shared storage).
-- NO SET, NO SETTINGS, NO EXPLAIN. RUN: one statement per call, in file order, each ONCE. Any WANT miss = STOP.
-- WORK (budget 20,000,000 rows per statement; R = active rows of work_item_dependencies, P = its active parts; gates cap P <= 1000):
--   S0 / stmtR: system tables only. ORG1: R <= 19,000,000. stmt1 (no FINAL): R <= 19,000,000.
--   stmt2 (FINAL reads a part up to twice): 2R + 2P + 1 <= 2 x 9,990,000 + 2,000 + 1 = 19,982,001 < 20,000,000.
--   Each gate reads system.parts rows of one table only (P rows, 3 scalar reads).

-- stmtR (replicas, 1 row). WANT replicas >= 1 (record N). Gate: N <= 16.
WITH (SELECT throwIf((SELECT count() FROM clusterAllReplicas('default', system.one)) > 16, 'STOP-COST-GATE')) AS cost_gate
SELECT count() AS replicas FROM clusterAllReplicas('default', system.one) WHERE cost_gate = 0;

-- S0 (system.parts only, local). WANT 1 row, table = 'work_item_dependencies', rows > 0. Record R, bytes, P.
WITH (SELECT throwIf((SELECT count() FROM system.one) != 1, 'STOP-COST-GATE')) AS cost_gate
SELECT table, sum(rows) AS rows, sum(bytes_on_disk) AS bytes, count() AS active_parts
FROM system.parts WHERE active AND database = currentDatabase() AND table = 'work_item_dependencies' AND cost_gate = 0
GROUP BY table;

-- ORG1 (the org prefix names ONE org). WANT orgs = 1, else STOP: no stmt1 / stmt2.
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table = 'work_item_dependencies') > 19000000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table = 'work_item_dependencies') > 8589934592
  OR (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'work_item_dependencies') > 1000,
  'STOP-COST-GATE')) AS cost_gate
SELECT uniqExact(org_id) AS orgs FROM work_item_dependencies WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0;

-- stmt1 (unmerged ties, no FINAL): PR -> issue relates_to keys whose newest last_synced holds BOTH a native row and a text row in
-- parts not yet merged. WANT orgs = 1 and keys > 0. tie_keys / tie_keys_resolves: INFO counts (keys whose survivor is still open;
-- a later merge keeps the last-inserted row).
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table = 'work_item_dependencies') > 19000000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table = 'work_item_dependencies') > 8589934592
  OR (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'work_item_dependencies') > 1000,
  'STOP-COST-GATE')) AS cost_gate
SELECT uniqExact(org_id) AS orgs, count() AS keys, countIf(native_top AND text_top) AS tie_keys,
  countIf(native_top AND resolves_top) AS tie_keys_resolves
FROM (
  SELECT org_id, source_work_item_id, target_work_item_id, max(last_synced) AS top,
    groupArray((last_synced, relationship_type_raw)) AS versions,
    arrayExists(v -> v.1 = top AND v.2 IN ('linear_attachment', 'github_closing_reference', 'jira_dev_status', 'gitlab_closing_reference'), versions) AS native_top,
    arrayExists(v -> v.1 = top AND v.2 NOT IN ('linear_attachment', 'github_closing_reference', 'jira_dev_status', 'gitlab_closing_reference'), versions) AS text_top,
    arrayExists(v -> v.1 = top AND startsWith(v.2, 'resolves'), versions) AS resolves_top
  FROM work_item_dependencies
  WHERE startsWith(org_id, 'f0f0f0f0') AND relationship_type = 'relates_to' AND startsWith(source_work_item_id, 'ghpr:') AND cost_gate = 0
  GROUP BY org_id, source_work_item_id, target_work_item_id
) WHERE cost_gate = 0;

-- stmt2 (FINAL survivors of the same keys, by tier). WANT orgs = 1; CONTROL native_survivors > 0 (else STOP: the filter reads nothing
-- the writer stores). INFO: resolves_survivors = upper bound of wrong survivors (code-argued: GitHub records a closing reference for
-- "Resolves #N" on a PR to the default branch, so most such keys also had a native row). fixes / closes survivors: text rows that
-- can only survive when no native row was in the same INSERT (they sort before it).
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table = 'work_item_dependencies') > 9990000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table = 'work_item_dependencies') > 8589934592
  OR (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'work_item_dependencies') > 1000,
  'STOP-COST-GATE')) AS cost_gate
SELECT uniqExact(org_id) AS orgs, count() AS survivors,
  countIf(relationship_type_raw IN ('linear_attachment', 'github_closing_reference', 'jira_dev_status', 'gitlab_closing_reference')) AS native_survivors,
  countIf(startsWith(relationship_type_raw, 'resolves')) AS resolves_survivors,
  countIf(startsWith(relationship_type_raw, 'fixes')) AS fixes_survivors,
  countIf(startsWith(relationship_type_raw, 'closes')) AS closes_survivors,
  countIf(relationship_type_raw NOT IN ('linear_attachment', 'github_closing_reference', 'jira_dev_status', 'gitlab_closing_reference')
    AND NOT startsWith(relationship_type_raw, 'resolves') AND NOT startsWith(relationship_type_raw, 'fixes')
    AND NOT startsWith(relationship_type_raw, 'closes')) AS other_survivors
FROM work_item_dependencies FINAL
WHERE startsWith(org_id, 'f0f0f0f0') AND relationship_type = 'relates_to' AND startsWith(source_work_item_id, 'ghpr:') AND cost_gate = 0;
`

const (
	form14833OrgA = "f0f0f0f0-0000-4000-8000-000000000001"
	form14833OrgB = "f0f0f0f1-0000-4000-8000-000000000002"
)

type form14833Env struct {
	ctx      context.Context
	conn     driver.Conn
	run      string
	seq      int
	rows     uint64
	parts    uint64
	allParts uint64
}

func form14833Statements(t *testing.T) []string {
	t.Helper()
	var kept []string
	for _, line := range strings.Split(form14833, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "--") {
			continue
		}
		kept = append(kept, line)
	}
	var statements []string
	for _, part := range strings.Split(strings.Join(kept, "\n"), ";") {
		if text := strings.TrimSpace(part); text != "" {
			statements = append(statements, text)
		}
	}
	if len(statements) != 5 {
		t.Fatalf("FORM statements = %d, want 5 (stmtR, S0, ORG1, stmt1, stmt2)", len(statements))
	}
	return statements
}

func (env *form14833Env) comment(label string) string {
	env.seq++
	return fmt.Sprintf("form14833_%s_%s_%d", env.run, label, env.seq)
}

// capture runs the statement wrapped in an outer select of the named columns and returns its rows as text.
func (env *form14833Env) capture(t *testing.T, statement, columns string) string {
	t.Helper()
	rows, err := env.conn.Query(env.ctx, "SELECT toString(tuple("+columns+")) FROM ("+statement+")")
	if err != nil {
		t.Fatalf("capture: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			t.Fatal(err)
		}
		out = append(out, value)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(out, ";")
}

// runRaw runs the statement text as pm runs it, tagged by a log_comment the test sets on the connection context.
func (env *form14833Env) runRaw(statement, comment string) error {
	ctx := clickhouse.Context(env.ctx, clickhouse.WithSettings(clickhouse.Settings{"log_comment": comment}))
	rows, err := env.conn.Query(ctx, statement)
	if err != nil {
		return err
	}
	defer rows.Close()
	read := 0
	for rows.Next() {
		read++
	}
	if read == 0 && rows.Err() == nil {
		return errors.New("statement returned no row")
	}
	return rows.Err()
}

type form14833LogRow struct {
	kind     string
	readRows uint64
}

func (env *form14833Env) logRow(t *testing.T, comment string) form14833LogRow {
	t.Helper()
	if err := env.conn.Exec(env.ctx, "SYSTEM FLUSH LOGS"); err != nil {
		t.Fatalf("flush logs: %v", err)
	}
	var row form14833LogRow
	if err := env.conn.QueryRow(env.ctx, `SELECT toString(type), read_rows FROM system.query_log
WHERE log_comment = ? AND type != 'QueryStart' ORDER BY event_time_microseconds DESC LIMIT 1`, comment).Scan(&row.kind, &row.readRows); err != nil {
		t.Fatalf("query_log row of %s: %v", comment, err)
	}
	return row
}

func form14833Seed(t *testing.T, env *form14833Env) {
	t.Helper()
	at := "2026-01-15 12:00:00.000"
	earlier := "2026-01-15 11:00:00.000"
	row := func(org, source, target, relationship, raw, synced string) string {
		return fmt.Sprintf("('%s','%s','%s','%s','%s')", source, target, relationship, raw, synced+"','"+org)
	}
	insert := "INSERT INTO work_item_dependencies (source_work_item_id, target_work_item_id, relationship_type, relationship_type_raw, last_synced, org_id) VALUES "
	first := []string{
		row(form14833OrgA, "ghpr:example-org/example-repo#1", "gh:example-org/example-repo#11", "relates_to", "github_closing_reference", at),
		row(form14833OrgA, "ghpr:example-org/example-repo#2", "gh:example-org/example-repo#12", "relates_to", "github_closing_reference", at),
		row(form14833OrgA, "ghpr:example-org/example-repo#3", "gh:example-org/example-repo#13", "relates_to", "fixes #13", at),
		row(form14833OrgA, "ghpr:example-org/example-repo#4", "gh:example-org/example-repo#14", "relates_to", "closes #14", earlier),
		row(form14833OrgA, "ghpr:example-org/example-repo#5", "extkey:ABC-1", "relates_to", "external_issue_key", at),
		row(form14833OrgB, "ghpr:example-org/example-repo#1", "gh:example-org/example-repo#11", "relates_to", "github_closing_reference", at),
		row(form14833OrgA, "ghpr:example-org/example-repo#6", "gh:example-org/example-repo#16", "blocks", "blocks #16", at),
		row(form14833OrgA, "gh:example-org/example-repo#20", "gh:example-org/example-repo#21", "relates_to", "resolves #21", at),
	}
	second := []string{
		row(form14833OrgA, "ghpr:example-org/example-repo#1", "gh:example-org/example-repo#11", "relates_to", "resolves #11", at),
		row(form14833OrgB, "ghpr:example-org/example-repo#1", "gh:example-org/example-repo#11", "relates_to", "resolves #11", at),
		row(form14833OrgA, "ghpr:example-org/example-repo#4", "gh:example-org/example-repo#14", "relates_to", "github_closing_reference", at),
	}
	if err := env.conn.Exec(env.ctx, "SYSTEM STOP MERGES work_item_dependencies"); err != nil {
		t.Fatalf("stop merges: %v", err)
	}
	for _, values := range [][]string{first, second} {
		if err := env.conn.Exec(env.ctx, insert+strings.Join(values, ", ")); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
	if err := env.conn.QueryRow(env.ctx, `SELECT sum(rows), count() FROM system.parts
WHERE active AND database = currentDatabase() AND table = 'work_item_dependencies'`).Scan(&env.rows, &env.parts); err != nil {
		t.Fatal(err)
	}
	if env.rows != 11 || env.parts != 2 {
		t.Fatalf("seed: rows %d parts %d, want 11 rows in 2 parts (merges stopped)", env.rows, env.parts)
	}
	if err := env.conn.QueryRow(env.ctx, `SELECT count() FROM system.parts WHERE active AND database = currentDatabase()`).Scan(&env.allParts); err != nil {
		t.Fatal(err)
	}
}

func TestForm14833LegIntegration(t *testing.T) {
	sum := sha256.Sum256([]byte(form14833))
	if got := hex.EncodeToString(sum[:]); got != form14833SHA256 {
		t.Fatalf("FORM copy sha256 %s, want %s", got, form14833SHA256)
	}
	statements := form14833Statements(t)
	stmtR, s0, org1, stmt1, stmt2 := statements[0], statements[1], statements[2], statements[3], statements[4]

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	t.Cleanup(cancel)
	instance, err := containers.StartClickHouseIsolated(ctx)
	if err != nil {
		t.Fatalf("start ClickHouse: %v", err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	Apply(ctx, t, instance)
	conn, err := clickhousestore.Open(ctx, clickhousestore.DefaultConfig(instance.URI))
	if err != nil {
		t.Fatalf("open ClickHouse: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	env := &form14833Env{ctx: ctx, conn: conn, run: fmt.Sprintf("%d", time.Now().UnixNano())}
	form14833Seed(t, env)
	t.Logf("fixture R=%d P=%d all_parts=%d", env.rows, env.parts, env.allParts)

	stmt1Columns := "orgs, keys, tie_keys, tie_keys_resolves"
	stmt2Columns := "orgs, survivors, native_survivors, resolves_survivors, fixes_survivors, closes_survivors, other_survivors"
	wants := []struct {
		name, statement, columns, want string
	}{
		{"stmtR", stmtR, "replicas", "(1)"},
		{"S0", s0, "table, rows, active_parts", fmt.Sprintf("('work_item_dependencies',%d,%d)", env.rows, env.parts)},
		{"ORG1", org1, "orgs", "(1)"},
		{"stmt1", stmt1, stmt1Columns, "(1,5,1,1)"},
		{"stmt2", stmt2, stmt2Columns, "(1,5,2,1,1,0,1)"},
	}
	for _, want := range wants {
		if got := env.capture(t, want.statement, want.columns); got != want.want {
			t.Errorf("WANT %s: got %s, want %s", want.name, got, want.want)
		} else {
			t.Logf("WANT %s ok: %s", want.name, got)
		}
	}

	// Mutants: each rule of each data statement changes its output on the fixture.
	native := "'github_closing_reference', "
	mutants := []struct {
		name, statement, columns, from, to string
	}{
		{"ORG1 org prefix widened", org1, "orgs", "'f0f0f0f0'", "'f0f0f0f'"},
		{"stmt1 org prefix widened", stmt1, stmt1Columns, "'f0f0f0f0'", "'f0f0f0f'"},
		{"stmt1 relationship_type", stmt1, stmt1Columns, "relationship_type = 'relates_to'", "relationship_type = 'blocks'"},
		{"stmt1 PR source prefix", stmt1, stmt1Columns, "'ghpr:'", "'gh'"},
		{"stmt1 native list", stmt1, stmt1Columns, native, ""},
		{"stmt1 resolves literal", stmt1, stmt1Columns, "'resolves'", "'resolvez'"},
		{"stmt2 org prefix widened", stmt2, stmt2Columns, "'f0f0f0f0'", "'f0f0f0f'"},
		{"stmt2 relationship_type", stmt2, stmt2Columns, "relationship_type = 'relates_to'", "relationship_type = 'blocks'"},
		{"stmt2 PR source prefix", stmt2, stmt2Columns, "'ghpr:'", "'gh'"},
		{"stmt2 native list", stmt2, stmt2Columns, native, ""},
		{"stmt2 resolves literal", stmt2, stmt2Columns, "'resolves'", "'resolvez'"},
		{"stmt2 FINAL dropped", stmt2, stmt2Columns, "work_item_dependencies FINAL", "work_item_dependencies"},
	}
	for _, mutant := range mutants {
		if !strings.Contains(mutant.statement, mutant.from) {
			t.Errorf("mutant %s: %q not in the statement", mutant.name, mutant.from)
			continue
		}
		base := env.capture(t, mutant.statement, mutant.columns)
		mutated := env.capture(t, strings.ReplaceAll(mutant.statement, mutant.from, mutant.to), mutant.columns)
		if base == mutated {
			t.Errorf("mutant %s: output unchanged %s", mutant.name, base)
		} else {
			t.Logf("mutant %s ok: %s -> %s", mutant.name, base, mutated)
		}
	}

	// Gate fires: each statement with its cap literal set so the gate trips. WANT code 395 STOP-COST-GATE before start.
	gateBound := 3*env.allParts + 3
	fires := []struct {
		name, statement, from, to string
	}{
		{"stmtR", stmtR, "> 16", "> 0"},
		{"S0", s0, "!= 1", "!= 0"},
		{"ORG1", org1, "> 19000000", "> 0"},
		{"stmt1", stmt1, "> 19000000", "> 0"},
		{"stmt2", stmt2, "> 9990000", "> 0"},
	}
	for _, fire := range fires {
		if strings.Count(fire.statement, fire.from) != 1 {
			t.Errorf("gate %s: cap literal %q is not in the statement exactly once", fire.name, fire.from)
			continue
		}
		comment := env.comment("gate_" + fire.name)
		err := env.runRaw(strings.Replace(fire.statement, fire.from, fire.to, 1), comment)
		var exception *clickhouse.Exception
		if !errors.As(err, &exception) || exception.Code != 395 || !strings.Contains(exception.Message, "STOP-COST-GATE") {
			t.Errorf("gate %s: err %v, want code 395 STOP-COST-GATE", fire.name, err)
			continue
		}
		logged := env.logRow(t, comment)
		if logged.kind != "ExceptionBeforeStart" || logged.readRows > gateBound {
			t.Errorf("gate %s: query_log %s read_rows %d, want ExceptionBeforeStart and read_rows <= %d", fire.name, logged.kind, logged.readRows, gateBound)
		} else {
			t.Logf("gate %s ok: %s read_rows %d (bound %d)", fire.name, logged.kind, logged.readRows, gateBound)
		}
	}

	// Pass path: caps real, each statement completes; read_rows within the work math on fixture sizes.
	gates := 3*env.allParts + 3
	bounds := []struct {
		name, statement string
		bound           uint64
	}{
		{"stmtR", stmtR, gates},
		{"S0", s0, gates},
		{"ORG1", org1, env.rows + gates},
		{"stmt1", stmt1, env.rows + gates},
		{"stmt2", stmt2, 2*env.rows + 2*env.parts + 1 + gates},
	}
	for _, pass := range bounds {
		comment := env.comment("pass_" + pass.name)
		if err := env.runRaw(pass.statement, comment); err != nil {
			t.Errorf("pass %s: %v", pass.name, err)
			continue
		}
		logged := env.logRow(t, comment)
		if logged.kind != "QueryFinish" || logged.readRows > pass.bound {
			t.Errorf("pass %s: query_log %s read_rows %d, want QueryFinish and read_rows <= %d", pass.name, logged.kind, logged.readRows, pass.bound)
		} else {
			t.Logf("pass %s ok: read_rows %d (bound %d)", pass.name, logged.readRows, pass.bound)
		}
	}
}
