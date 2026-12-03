//go:build integration

package pgmigrate_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/pgmigrate"
)

// DO NOT MERGE. Executes the train45 PostgreSQL size and lock read FORM-T45-PG-1: each statement byte for byte as the
// FORM text from its BEGIN line to its ROLLBACK, with the one org prefix swapped to the synthetic f0f0f0f0 (sha256 below
// = the sha256 of that text), in one transaction over the simple protocol as psql sends it. The database is built by the
// real chain up to 0172 (the live head before the cut); the FORM runs, every STOP cast and verdict arm is planted, 0174
// is shown to fail on a dependent view (the S4 arm), and after 0173..0175 the FORM runs again on the post-cut shape.
const t45PGSHA256 = "1020d769ce21193009bff740697fd490fb7efdcb17b397b79cb15b6bb3361348"

const t45PGSQL = `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;

-- G0 (catalog gate + ORG-1). WANT 1 row, cost_gate_ok = 0.
--   STOP: the cast error 'STOP-G0 orgs=<n> tables=<n> max_bytes=<n>' (aborts the transaction, ON_ERROR_STOP ends the
--   file) when the org prefix names not exactly 1 org, a table is missing, or one table's heap + TOAST > 512 MiB. A
--   STOP-G0 on max_bytes is itself the size answer: over the S1 bound, pm decision.
WITH orgs AS (SELECT count(*) AS n FROM public.organizations o WHERE starts_with(o.id::text, 'f0f0f0f0')),
rel AS (SELECT c.relname, pg_relation_size(c.oid)::bigint AS heap_bytes,
               CASE WHEN c.reltoastrelid = 0 THEN 0 ELSE pg_relation_size(c.reltoastrelid)::bigint END AS toast_bytes
        FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'public' AND c.relkind = 'r' AND c.relname IN ('invoices', 'invoice_line_items', 'refunds')),
agg AS (SELECT count(*) AS tables, coalesce(max(heap_bytes + toast_bytes), 0) AS max_bytes FROM rel)
SELECT CASE WHEN orgs.n = 1 AND agg.tables = 3 AND agg.max_bytes <= 536870912 THEN 0
            ELSE ('STOP-G0 orgs=' || orgs.n || ' tables=' || agg.tables || ' max_bytes=' || agg.max_bytes)::int
       END AS cost_gate_ok
FROM orgs CROSS JOIN agg;

-- S1 (sizes, catalog only). WANT 3 rows (invoice_line_items, invoices, refunds): target_cols = 2 / 4 / 1,
--   int4_cols_left = target_cols (before the cut; 0 after it), invalid_indexes = 0, verdict = OK.
--   STOP arms: verdict STOP-SIZE (total_bytes > 268435456 = 256 MiB, the bound in the header); target_cols off = a
--   column name or type changed since the pin; int4_cols_left = 0 before the cut = the revision ran already.
--   READ: total_bytes = what the rewrite writes again (heap + TOAST + every index), index_count = indexes rebuilt,
--   est_rewrite_s = model lock hold time. reltuples_info is a planner statistic (INFO only, -1 = never analyzed).
SELECT c.relname AS table_name,
       pg_relation_size(c.oid) AS heap_bytes,
       CASE WHEN c.reltoastrelid = 0 THEN 0 ELSE pg_total_relation_size(c.reltoastrelid) END AS toast_bytes,
       pg_indexes_size(c.oid) AS index_bytes,
       pg_total_relation_size(c.oid) AS total_bytes,
       (SELECT count(*) FROM pg_catalog.pg_index i WHERE i.indrelid = c.oid) AS index_count,
       (SELECT count(*) FROM pg_catalog.pg_index i WHERE i.indrelid = c.oid AND NOT i.indisvalid) AS invalid_indexes,
       c.reltuples::bigint AS reltuples_info,
       (SELECT count(*) FROM pg_catalog.pg_attribute a
         WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attname = ANY (t.cols)) AS target_cols,
       (SELECT count(*) FROM pg_catalog.pg_attribute a
         WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attname = ANY (t.cols)
           AND a.atttypid = 'pg_catalog.int4'::regtype) AS int4_cols_left,
       round(pg_total_relation_size(c.oid) / 10485760.0, 1) AS est_rewrite_s,
       CASE WHEN pg_total_relation_size(c.oid) > 268435456 THEN 'STOP-SIZE' ELSE 'OK' END AS verdict
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
JOIN (VALUES ('invoices', ARRAY['amount_due', 'amount_paid', 'amount_remaining', 'attempt_count']::name[]),
             ('invoice_line_items', ARRAY['amount', 'quantity']::name[]),
             ('refunds', ARRAY['amount']::name[])) AS t(relname, cols) ON t.relname = c.relname
WHERE n.nspname = 'public' AND c.relkind = 'r'
ORDER BY table_name;

-- S2 (row-count bound, reads each table once, LIMIT 5,000,001). WANT 3 rows, rows_bound <= 5000000 on each.
--   STOP: the cast error 'STOP-S2 <table> rows=<n>' when a table holds more than 5,000,000 rows (pm decision, as STOP-SIZE).
--   READ: rows the rewrite copies. Bound by G0 (<= 512 MiB heap + TOAST per table).
SELECT x.table_name,
       CASE WHEN x.n <= 5000000 THEN x.n ELSE ('STOP-S2 ' || x.table_name || ' rows=' || x.n)::bigint END AS rows_bound
FROM (SELECT 'invoices' AS table_name, (SELECT count(*) FROM (SELECT 1 FROM public.invoices LIMIT 5000001) s) AS n
      UNION ALL
      SELECT 'invoice_line_items', (SELECT count(*) FROM (SELECT 1 FROM public.invoice_line_items LIMIT 5000001) s)
      UNION ALL
      SELECT 'refunds', (SELECT count(*) FROM (SELECT 1 FROM public.refunds LIMIT 5000001) s)) AS x
ORDER BY x.table_name;

-- S3 (lock picture at read time; this session excluded). WANT 1 row: long_xact_on_tables = 0,
--   idle_in_xact_on_tables = 0, waiting_locks = 0, verdict = OK.
--   STOP arm: verdict STOP-LOCK (a session older than 60 s, or idle in transaction, holds a lock on one of the three
--   tables): the ALTER would wait behind it with no lock_timeout and block billing behind itself. pm decision.
--   INFO for the roll-minute recheck: other_lock_pids, idle_in_xact_db_info, oldest_xact_s_db_info (seconds).
--   Output = counts and seconds only: no query text, no user or client names.
WITH tgt AS (SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = 'public' AND c.relkind = 'r' AND c.relname IN ('invoices', 'invoice_line_items', 'refunds')),
lk AS (SELECT l.pid, l.granted FROM pg_catalog.pg_locks l
       WHERE l.locktype = 'relation' AND l.relation IN (SELECT oid FROM tgt) AND l.pid <> pg_backend_pid()
         AND l.database = (SELECT d.oid FROM pg_catalog.pg_database d WHERE d.datname = current_database())),
s AS (SELECT (SELECT count(DISTINCT pid) FROM lk) AS other_lock_pids,
             (SELECT count(*) FROM lk WHERE NOT granted) AS waiting_locks,
             (SELECT count(DISTINCT a.pid) FROM pg_catalog.pg_stat_activity a
               WHERE a.pid IN (SELECT pid FROM lk) AND a.xact_start < now() - interval '60 seconds') AS long_xact_on_tables,
             (SELECT count(DISTINCT a.pid) FROM pg_catalog.pg_stat_activity a
               WHERE a.pid IN (SELECT pid FROM lk) AND a.state LIKE 'idle in transaction%') AS idle_in_xact_on_tables,
             (SELECT count(*) FROM pg_catalog.pg_stat_activity a
               WHERE a.datname = current_database() AND a.pid <> pg_backend_pid() AND a.state LIKE 'idle in transaction%') AS idle_in_xact_db_info,
             (SELECT coalesce(max(extract(epoch FROM now() - a.xact_start)), 0)::bigint FROM pg_catalog.pg_stat_activity a
               WHERE a.datname = current_database() AND a.pid <> pg_backend_pid() AND a.xact_start IS NOT NULL) AS oldest_xact_s_db_info)
SELECT s.other_lock_pids, s.waiting_locks, s.long_xact_on_tables, s.idle_in_xact_on_tables,
       s.idle_in_xact_db_info, s.oldest_xact_s_db_info,
       CASE WHEN s.long_xact_on_tables = 0 AND s.idle_in_xact_on_tables = 0 AND s.waiting_locks = 0 THEN 'OK' ELSE 'STOP-LOCK' END AS verdict
FROM s;

-- S4 (objects that make ALTER COLUMN TYPE fail or that it rebuilds). WANT 3 rows: view_rule_deps = 0, policy_deps = 0,
--   trigger_deps = 0, verdict = OK. INFO: index_deps, constraint_deps (rebuilt by the ALTER, no failure).
--   STOP arm: verdict STOP-DEPENDENT: a view / rule, a policy or a trigger reads a target column; the ALTER then fails
--   ("cannot alter type of a column used by a view or rule"), the hook fails and the Job retries the same failure.
SELECT t.relname AS table_name,
       count(*) FILTER (WHERE d.classid = 'pg_catalog.pg_rewrite'::regclass) AS view_rule_deps,
       count(*) FILTER (WHERE d.classid = 'pg_catalog.pg_policy'::regclass) AS policy_deps,
       count(*) FILTER (WHERE d.classid = 'pg_catalog.pg_trigger'::regclass) AS trigger_deps,
       count(*) FILTER (WHERE d.classid = 'pg_catalog.pg_class'::regclass) AS index_deps,
       count(*) FILTER (WHERE d.classid = 'pg_catalog.pg_constraint'::regclass) AS constraint_deps,
       CASE WHEN count(*) FILTER (WHERE d.classid IN ('pg_catalog.pg_rewrite'::regclass, 'pg_catalog.pg_policy'::regclass,
                                                       'pg_catalog.pg_trigger'::regclass)) = 0
            THEN 'OK' ELSE 'STOP-DEPENDENT' END AS verdict
FROM (SELECT c.relname, c.oid, a.attnum
      FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
      JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
      JOIN (VALUES ('invoices', ARRAY['amount_due', 'amount_paid', 'amount_remaining', 'attempt_count']::name[]),
                   ('invoice_line_items', ARRAY['amount', 'quantity']::name[]),
                   ('refunds', ARRAY['amount']::name[])) AS v(relname, cols) ON v.relname = c.relname AND a.attname = ANY (v.cols)
      WHERE n.nspname = 'public' AND c.relkind = 'r') AS t
LEFT JOIN pg_catalog.pg_depend d
       ON d.refclassid = 'pg_catalog.pg_class'::regclass AND d.refobjid = t.oid AND d.refobjsubid = t.attnum
GROUP BY t.relname
ORDER BY table_name;

ROLLBACK;
`

const (
	t45PGOrg      = "f0f0f0f0-0045-4600-8000-000000000001"
	t45PGOrgTwin  = "f0f0f0f0-0045-4600-8000-000000000009"
	t45PGOrgOther = "e1e1e1e1-0045-4600-8000-000000000002"
)

var t45PGOrder = []string{"BEGIN", "G0", "S1", "S2", "S3", "S4", "ROLLBACK"}

type t45PGResult struct {
	columns []string
	rows    [][]string
}

func (r t45PGResult) col(t *testing.T, row int, column string) string {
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

func t45PGStatements(t *testing.T) map[string]string {
	t.Helper()
	marker := regexp.MustCompile(`^-- (G0|S1|S2|S3|S4) `)
	var ids []string
	out := map[string]string{}
	for _, piece := range strings.Split(t45PGSQL, ";\n") {
		statement := strings.TrimSpace(piece)
		if statement == "" {
			continue
		}
		first := strings.SplitN(statement, "\n", 2)[0]
		id := ""
		switch {
		case strings.HasPrefix(first, "BEGIN "):
			id = "BEGIN"
		case first == "ROLLBACK":
			id = "ROLLBACK"
		default:
			if m := marker.FindStringSubmatch(first); m != nil {
				id = m[1]
			}
		}
		if id == "" {
			t.Fatalf("a statement has no marker line:\n%s", statement)
		}
		if _, seen := out[id]; seen {
			t.Fatalf("statement %s twice", id)
		}
		ids = append(ids, id)
		out[id] = statement
	}
	if got := strings.Join(ids, ","); got != strings.Join(t45PGOrder, ",") {
		t.Fatalf("statements = %s", got)
	}
	return out
}

func t45PGMutate(t *testing.T, label, text, old, next string) string {
	t.Helper()
	if n := strings.Count(text, old); n != 1 {
		t.Fatalf("%s: the text holds %q %d time(s), want 1", label, old, n)
	}
	return strings.Replace(text, old, next, 1)
}

// t45PGForm runs the FORM (or the named ids of it, BEGIN and ROLLBACK always) in order on one connection, stops at the
// first error as psql -v ON_ERROR_STOP=1 does, and ends the transaction. mut replaces a statement text by id.
func t45PGForm(ctx context.Context, t *testing.T, conn *pgx.Conn, label string, stmts map[string]string, mut map[string]string, only ...string) (map[string]t45PGResult, string, error) {
	t.Helper()
	keep := map[string]bool{"BEGIN": true, "ROLLBACK": true}
	for _, id := range only {
		keep[id] = true
	}
	out := map[string]t45PGResult{}
	for _, id := range t45PGOrder {
		if len(only) > 0 && !keep[id] {
			continue
		}
		statement := stmts[id]
		if text, ok := mut[id]; ok {
			statement = text
		}
		rows, err := conn.Query(ctx, statement, pgx.QueryExecModeSimpleProtocol)
		if err != nil {
			_, _ = conn.Exec(ctx, "ROLLBACK", pgx.QueryExecModeSimpleProtocol)
			t.Logf("T45PG %s %s error: %v", label, id, err)
			return out, id, err
		}
		result := t45PGResult{}
		for _, field := range rows.FieldDescriptions() {
			result.columns = append(result.columns, field.Name)
		}
		for rows.Next() {
			values, err := rows.Values()
			if err != nil {
				rows.Close()
				t.Fatalf("T45PG %s %s values: %v", label, id, err)
			}
			row := make([]string, len(values))
			for index, value := range values {
				row[index] = fmt.Sprint(value)
			}
			result.rows = append(result.rows, row)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			_, _ = conn.Exec(ctx, "ROLLBACK", pgx.QueryExecModeSimpleProtocol)
			t.Logf("T45PG %s %s error: %v", label, id, err)
			return out, id, err
		}
		t.Logf("T45PG %s %s columns %v", label, id, result.columns)
		for index, row := range result.rows {
			t.Logf("T45PG %s %s row %d %v", label, id, index, row)
		}
		out[id] = result
	}
	return out, "", nil
}

func t45PGWant(t *testing.T, label string, r t45PGResult, row int, column, want string) {
	t.Helper()
	if got := r.col(t, row, column); got != want {
		t.Errorf("T45PG %s row %d %s = %s, want %s", label, row, column, got, want)
	}
}

func t45PGExec(ctx context.Context, t *testing.T, conn *pgx.Conn, statement string) {
	t.Helper()
	if _, err := conn.Exec(ctx, statement); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

// t45PGStop runs the FORM with one mutation and wants it to stop at id with an error holding every want text.
func t45PGStop(ctx context.Context, t *testing.T, conn *pgx.Conn, label string, stmts, mut map[string]string, id string, wants ...string) {
	t.Helper()
	_, at, err := t45PGForm(ctx, t, conn, label, stmts, mut)
	if err == nil || at != id {
		t.Errorf("T45PG %s: stopped at %q err %v, want a STOP at %s", label, at, err, id)
		return
	}
	for _, want := range wants {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("T45PG %s: err %v, want it to hold %q", label, err, want)
		}
	}
}

func TestFormExecAcpT45Postgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	sum := sha256.Sum256([]byte(t45PGSQL))
	if got := hex.EncodeToString(sum[:]); got != t45PGSHA256 {
		t.Fatalf("FORM text sha256 = %s, want %s", got, t45PGSHA256)
	}
	stmts := t45PGStatements(t)

	chain, err := pgmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	baseline, err := pgmigrate.LoadBaseline()
	if err != nil {
		t.Fatal(err)
	}
	k := len(pgmigrate.ChainThrough(chain, "0172"))
	if k+3 > len(chain) || chain[k].Revision != "0173" || chain[k+1].Revision != "0174" || chain[k+2].Revision != "0175" {
		t.Fatalf("the chain above 0172 does not start 0173, 0174, 0175 (k=%d, len=%d)", k, len(chain))
	}
	d := newDownInstance(t)
	uri := d.at(t, k)
	conn := connect(t, uri)
	defer func() { _ = conn.Close(context.Background()) }()

	// Fixtures: two orgs (one under the prefix), 40 invoices, 80 line items, 15 refunds.
	t45PGExec(ctx, t, conn, fmt.Sprintf("INSERT INTO public.organizations (id, slug, name) VALUES ('%s', 't45-a', 'T45 A'), ('%s', 't45-b', 'T45 B')", t45PGOrg, t45PGOrgOther))
	t45PGExec(ctx, t, conn, fmt.Sprintf("INSERT INTO public.invoices (id, org_id, stripe_invoice_id, stripe_customer_id, status, amount_due) SELECT gen_random_uuid(), '%s', 'in_t45_' || g, 'cus_t45', 'paid', 100 * g FROM generate_series(1, 40) AS g", t45PGOrg))
	t45PGExec(ctx, t, conn, "INSERT INTO public.invoice_line_items (id, invoice_id, amount) SELECT gen_random_uuid(), i.id, 10 FROM public.invoices i CROSS JOIN generate_series(1, 2)")
	t45PGExec(ctx, t, conn, fmt.Sprintf("INSERT INTO public.refunds (id, org_id, stripe_refund_id, stripe_charge_id, amount) SELECT gen_random_uuid(), '%s', 're_t45_' || g, 'ch_t45_' || g, 5 * g FROM generate_series(1, 15) AS g", t45PGOrg))

	// The FORM before the cut.
	out, at, err := t45PGForm(ctx, t, conn, "pre", stmts, nil)
	if err != nil {
		t.Fatalf("pre: stopped at %s: %v", at, err)
	}
	t45PGWant(t, "pre G0", out["G0"], 0, "cost_gate_ok", "0")
	s1 := out["S1"]
	if len(s1.rows) != 3 {
		t.Fatalf("pre S1 rows = %d, want 3", len(s1.rows))
	}
	for row, want := range []struct{ table, cols string }{{"invoice_line_items", "2"}, {"invoices", "4"}, {"refunds", "1"}} {
		t45PGWant(t, "pre S1", s1, row, "table_name", want.table)
		t45PGWant(t, "pre S1", s1, row, "target_cols", want.cols)
		t45PGWant(t, "pre S1", s1, row, "int4_cols_left", want.cols)
		t45PGWant(t, "pre S1", s1, row, "invalid_indexes", "0")
		t45PGWant(t, "pre S1", s1, row, "verdict", "OK")
		if s1.col(t, row, "index_count") == "0" || s1.col(t, row, "total_bytes") == "0" {
			t.Errorf("pre S1 %s: index_count %s total_bytes %s, want > 0", want.table, s1.col(t, row, "index_count"), s1.col(t, row, "total_bytes"))
		}
	}
	for row, want := range []struct{ table, rows string }{{"invoice_line_items", "80"}, {"invoices", "40"}, {"refunds", "15"}} {
		t45PGWant(t, "pre S2", out["S2"], row, "table_name", want.table)
		t45PGWant(t, "pre S2", out["S2"], row, "rows_bound", want.rows)
	}
	for column, want := range map[string]string{"other_lock_pids": "0", "waiting_locks": "0", "long_xact_on_tables": "0", "idle_in_xact_on_tables": "0", "verdict": "OK"} {
		t45PGWant(t, "pre S3", out["S3"], 0, column, want)
	}
	if len(out["S4"].rows) != 3 {
		t.Fatalf("pre S4 rows = %d, want 3", len(out["S4"].rows))
	}
	for row := 0; row < 3; row++ {
		for column, want := range map[string]string{"view_rule_deps": "0", "policy_deps": "0", "trigger_deps": "0", "verdict": "OK"} {
			t45PGWant(t, "pre S4", out["S4"], row, column, want)
		}
	}

	// G0 STOP casts read the counted values (a constant cast would fold and stop the pass run above).
	t45PGStop(ctx, t, conn, "mut_org", stmts, map[string]string{"G0": t45PGMutate(t, "G0 org", stmts["G0"], "'f0f0f0f0'", "'e2e2e2e2'")}, "G0", "STOP-G0 orgs=0 tables=3")
	t45PGStop(ctx, t, conn, "mut_table", stmts, map[string]string{"G0": t45PGMutate(t, "G0 table", stmts["G0"], "'refunds')),\nagg", "'refundz')),\nagg")}, "G0", "STOP-G0 orgs=1 tables=2")
	t45PGStop(ctx, t, conn, "mut_bytes", stmts, map[string]string{"G0": t45PGMutate(t, "G0 bytes", stmts["G0"], "agg.max_bytes <= 536870912", "agg.max_bytes <= 0")}, "G0", "STOP-G0 orgs=1 tables=3 max_bytes=")
	t45PGExec(ctx, t, conn, fmt.Sprintf("INSERT INTO public.organizations (id, slug, name) VALUES ('%s', 't45-twin', 'T45 twin')", t45PGOrgTwin))
	t45PGStop(ctx, t, conn, "twin_org", stmts, nil, "G0", "STOP-G0 orgs=2 tables=3")
	t45PGExec(ctx, t, conn, fmt.Sprintf("DELETE FROM public.organizations WHERE id = '%s'", t45PGOrgTwin))

	// S1 size bound and S2 row bound.
	out, at, err = t45PGForm(ctx, t, conn, "mut_size", stmts, map[string]string{"S1": t45PGMutate(t, "S1 size", stmts["S1"], "> 268435456 THEN 'STOP-SIZE'", "> 0 THEN 'STOP-SIZE'")})
	if err != nil {
		t.Fatalf("mut_size: stopped at %s: %v", at, err)
	}
	for row := 0; row < 3; row++ {
		t45PGWant(t, "mut_size S1", out["S1"], row, "verdict", "STOP-SIZE")
	}
	t45PGStop(ctx, t, conn, "mut_rows", stmts, map[string]string{"S2": t45PGMutate(t, "S2 rows", stmts["S2"], "WHEN x.n <= 5000000", "WHEN x.n <= 50")}, "S2", "STOP-S2 invoice_line_items rows=80")

	// S3: a session idle in a transaction that read invoices, then one more waiting for ACCESS EXCLUSIVE behind it.
	holder := connect(t, uri)
	defer func() { _ = holder.Close(context.Background()) }()
	t45PGExec(ctx, t, holder, "BEGIN")
	t45PGExec(ctx, t, holder, "SELECT count(*) FROM public.invoices")
	time.Sleep(50 * time.Millisecond)
	out, at, err = t45PGForm(ctx, t, conn, "idle_holder", stmts, nil)
	if err != nil {
		t.Fatalf("idle_holder: stopped at %s: %v", at, err)
	}
	for column, want := range map[string]string{"other_lock_pids": "1", "long_xact_on_tables": "0", "idle_in_xact_on_tables": "1", "verdict": "STOP-LOCK"} {
		t45PGWant(t, "idle_holder S3", out["S3"], 0, column, want)
	}
	out, at, err = t45PGForm(ctx, t, conn, "mut_long", stmts, map[string]string{"S3": t45PGMutate(t, "S3 long", stmts["S3"], "interval '60 seconds'", "interval '0 seconds'")})
	if err != nil {
		t.Fatalf("mut_long: stopped at %s: %v", at, err)
	}
	t45PGWant(t, "mut_long S3", out["S3"], 0, "long_xact_on_tables", "1")
	waiter := connect(t, uri)
	defer func() { _ = waiter.Close(context.Background()) }()
	waited := make(chan error, 1)
	go func() {
		_, err := waiter.Exec(ctx, "BEGIN; LOCK TABLE public.invoices IN ACCESS EXCLUSIVE MODE; ROLLBACK")
		waited <- err
	}()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var n int
		if err := conn.QueryRow(ctx, "SELECT count(*) FROM pg_catalog.pg_locks WHERE locktype = 'relation' AND relation = 'public.invoices'::regclass AND NOT granted").Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the ACCESS EXCLUSIVE request did not queue")
		}
		time.Sleep(100 * time.Millisecond)
	}
	// S2 would queue behind the ACCESS EXCLUSIVE request (as on prod: statement_timeout); S3 alone reads the queue.
	out, at, err = t45PGForm(ctx, t, conn, "waiter", stmts, nil, "S3")
	if err != nil {
		t.Fatalf("waiter: stopped at %s: %v", at, err)
	}
	for column, want := range map[string]string{"other_lock_pids": "2", "waiting_locks": "1", "verdict": "STOP-LOCK"} {
		t45PGWant(t, "waiter S3", out["S3"], 0, column, want)
	}
	t45PGExec(ctx, t, holder, "ROLLBACK")
	if err := <-waited; err != nil {
		t.Fatalf("waiter: %v", err)
	}

	// S4: a view, a policy and a trigger on target columns; the view makes 0174 fail as the arm says.
	t45PGExec(ctx, t, conn, "CREATE VIEW public.t45_v AS SELECT amount_due FROM public.invoices")
	t45PGExec(ctx, t, conn, "CREATE POLICY t45_p ON public.refunds USING (amount > 0)")
	t45PGExec(ctx, t, conn, "CREATE FUNCTION public.t45_tf() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'")
	t45PGExec(ctx, t, conn, "CREATE TRIGGER t45_tr BEFORE UPDATE ON public.invoice_line_items FOR EACH ROW WHEN (NEW.quantity > 0) EXECUTE FUNCTION public.t45_tf()")
	out, at, err = t45PGForm(ctx, t, conn, "dependents", stmts, nil)
	if err != nil {
		t.Fatalf("dependents: stopped at %s: %v", at, err)
	}
	for _, want := range []struct {
		row    int
		column string
	}{{0, "trigger_deps"}, {1, "view_rule_deps"}, {2, "policy_deps"}} {
		if got := out["S4"].col(t, want.row, want.column); got == "0" {
			t.Errorf("T45PG dependents S4 row %d %s = 0, want > 0", want.row, want.column)
		}
		t45PGWant(t, "dependents S4", out["S4"], want.row, "verdict", "STOP-DEPENDENT")
	}
	t45PGExec(ctx, t, conn, "DROP TRIGGER t45_tr ON public.invoice_line_items")
	t45PGExec(ctx, t, conn, "DROP FUNCTION public.t45_tf()")
	t45PGExec(ctx, t, conn, "DROP POLICY t45_p ON public.refunds")
	_, err = pgmigrate.Upgrade(ctx, connect(t, uri), baseline, chain)
	if err == nil || !strings.Contains(err.Error(), "view or rule") {
		t.Errorf("upgrade with the view: err %v, want 0174 to fail on the view", err)
	}
	t45PGExec(ctx, t, conn, "DROP VIEW public.t45_v")

	// The cut: 0173..0175 by the real migrator, then the FORM after it.
	if _, err := pgmigrate.Upgrade(ctx, connect(t, uri), baseline, chain); err != nil {
		t.Fatalf("upgrade to the head: %v", err)
	}
	out, at, err = t45PGForm(ctx, t, conn, "post", stmts, nil)
	if err != nil {
		t.Fatalf("post: stopped at %s: %v", at, err)
	}
	for row, want := range []struct{ table, cols string }{{"invoice_line_items", "2"}, {"invoices", "4"}, {"refunds", "1"}} {
		t45PGWant(t, "post S1", out["S1"], row, "table_name", want.table)
		t45PGWant(t, "post S1", out["S1"], row, "target_cols", want.cols)
		t45PGWant(t, "post S1", out["S1"], row, "int4_cols_left", "0")
	}
	t45PGWant(t, "post S3", out["S3"], 0, "verdict", "OK")
}
