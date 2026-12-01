//go:build integration

package externalrecompute

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgschema"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DO NOT MERGE. Executes the prod read PG-LIVE-2.sql (lanes fcs-card1, fcs-card4) as psql would: one connection, every statement in
// file order, BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY .. ROLLBACK. The text is PG-LIVE-1.f0.sql (comment block cut
// to its first words, every prod literal swapped to a synthetic one; the sha256 below is the sha256 of that text). Each row
// plants a fixture per WANT arm and checks the out columns. G0 is fired once per cap (cap literal -> 0, WANT STOP-G0).
const card1PGSHA256 = "8149b3190c1d6cc84aa0181581e08bd1112f6e1d20271c883843e7b004eb9002"

const card1PGSQL = `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;

-- P0 G0
WITH orgs AS (
  SELECT count(*)::int AS n FROM public.organizations AS o WHERE starts_with(o.id::text, 'f0f0f0f0')
),
rel AS (
  SELECT c.relname::text AS relname,
         pg_relation_size(c.oid)::bigint AS heap_bytes,
         CASE WHEN c.reltoastrelid = 0::oid THEN 0 ELSE pg_relation_size(c.reltoastrelid)::bigint END AS toast_bytes
  FROM pg_catalog.pg_class AS c
  JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
  WHERE n.nspname = 'public' AND c.relkind = 'r'
    AND c.relname IN ('organizations', 'sync_runs', 'sync_run_units')
),
g AS (
  SELECT orgs.n AS orgs_matched,
         (SELECT count(*)::int FROM rel) AS tables_found,
         (SELECT max(rel.heap_bytes + rel.toast_bytes) FROM rel WHERE rel.relname = 'sync_run_units') AS units_bytes,
         (SELECT max(rel.heap_bytes + rel.toast_bytes) FROM rel WHERE rel.relname = 'sync_runs') AS runs_bytes,
         (SELECT max(rel.heap_bytes + rel.toast_bytes) FROM rel WHERE rel.relname = 'organizations') AS orgs_bytes
  FROM orgs
)
SELECT g.*,
       CASE WHEN g.orgs_matched = 1
                 AND g.tables_found = 3
                 AND g.units_bytes <= 2147483648
                 AND g.runs_bytes <= 536870912
                 AND g.orgs_bytes <= 268435456
            THEN 0
            ELSE ('STOP-G0 orgs=' || g.orgs_matched || ' tables=' || g.tables_found
                  || ' units=' || COALESCE(g.units_bytes, -2) || ' runs=' || COALESCE(g.runs_bytes, -2)
                  || ' orgs_b=' || COALESCE(g.orgs_bytes, -2))::int
       END AS cost_gate_ok
FROM g;

-- P1 ORG-1
SELECT count(DISTINCT run.org_id)::int AS orgs
FROM public.sync_runs AS run
WHERE starts_with(run.org_id::text, 'f0f0f0f0');

-- P2 CHAOS-8963
WITH role AS (
  SELECT pr.oid FROM pg_catalog.pg_roles AS pr WHERE pr.rolname = 'devhealth_api'
),
v AS (
  SELECT has_table_privilege(role.oid, 'public.users', 'INSERT') AS tbl_insert,
         has_table_privilege(role.oid, 'public.users', 'UPDATE') AS tbl_update,
         has_any_column_privilege(role.oid, 'public.users', 'INSERT') AS any_col_insert,
         has_any_column_privilege(role.oid, 'public.users', 'UPDATE') AS any_col_update,
         (SELECT count(*)::int FROM pg_catalog.pg_attribute AS a
           WHERE a.attrelid = 'public.users'::regclass AND a.attnum > 0 AND NOT a.attisdropped
             AND a.attname = ANY (ARRAY['id','email','username','password_hash','full_name','avatar_url','auth_provider','auth_provider_id',
                                        'sso_provider_id','is_active','is_verified','token_version','last_login_at','created_at','updated_at'])
             AND has_column_privilege(role.oid, a.attrelid, a.attnum, 'INSERT')) AS ins_cols,
         (SELECT count(*)::int FROM pg_catalog.pg_attribute AS a
           WHERE a.attrelid = 'public.users'::regclass AND a.attnum > 0 AND NOT a.attisdropped
             AND a.attname = ANY (ARRAY['email','username','password_hash','full_name','avatar_url','is_active','is_verified','token_version',
                                        'last_login_at','updated_at'])
             AND has_column_privilege(role.oid, a.attrelid, a.attnum, 'UPDATE')) AS upd_cols,
         (SELECT count(*)::int FROM pg_catalog.pg_attribute AS a
           WHERE a.attrelid = 'public.users'::regclass AND a.attnum > 0 AND NOT a.attisdropped AND a.attname = 'is_superuser'
             AND (has_column_privilege(role.oid, a.attrelid, a.attnum, 'INSERT') OR has_column_privilege(role.oid, a.attrelid, a.attnum, 'UPDATE'))) AS su_cols
  FROM role
),
agg AS (
  SELECT (SELECT count(*)::int FROM role) AS role_found,
         COALESCE(bool_or(v.tbl_insert), false) AS tbl_insert,
         COALESCE(bool_or(v.tbl_update), false) AS tbl_update,
         COALESCE(bool_or(v.any_col_insert), false) AS any_col_insert,
         COALESCE(bool_or(v.any_col_update), false) AS any_col_update,
         COALESCE(max(v.ins_cols), 0)::int AS owned_insert_cols_held_of_15,
         COALESCE(max(v.upd_cols), 0)::int AS owned_update_cols_held_of_10,
         COALESCE(max(v.su_cols), 0)::int AS is_superuser_writable
  FROM v
)
SELECT agg.*,
       CASE WHEN agg.role_found <> 1 THEN 'STOP-ROLE'
            WHEN agg.tbl_insert AND agg.tbl_update THEN 'PASS-TABLE'
            WHEN agg.owned_insert_cols_held_of_15 = 15 AND agg.owned_update_cols_held_of_10 = 10 THEN 'PASS-COLUMN'
            ELSE 'FAIL' END AS verdict
FROM agg;

-- P3 CHAOS-14304
SELECT
  (SELECT count(*)::int FROM public.sync_runs AS run
    WHERE starts_with(run.org_id::text, 'f0f0f0f0')
      AND (run.triggered_by = 'backfill' OR run.mode = 'backfill')) AS backfill_runs_all,
  (SELECT count(*)::int FROM public.sync_run_units AS unit
    WHERE starts_with(unit.org_id::text, 'f0f0f0f0')) AS units_all;

-- P4 CHAOS-14304
SELECT count(*)::int AS open_backfill_runs
FROM public.sync_runs AS run
WHERE starts_with(run.org_id::text, 'f0f0f0f0')
  AND run.status <> ALL (ARRAY['success', 'partial_failed', 'failed'])
  AND (run.triggered_by = 'backfill' OR run.mode = 'backfill');

-- P5 CHAOS-14304
SELECT unit.provider, unit.cost_class, unit.status, count(*)::int AS n
FROM public.sync_runs AS run
JOIN public.sync_run_units AS unit ON unit.sync_run_id = run.id
WHERE starts_with(run.org_id::text, 'f0f0f0f0') AND starts_with(unit.org_id::text, 'f0f0f0f0')
  AND run.status <> ALL (ARRAY['success', 'partial_failed', 'failed'])
  AND (run.triggered_by = 'backfill' OR run.mode = 'backfill')
  AND unit.status IN ('planned', 'retrying')
GROUP BY unit.provider, unit.cost_class, unit.status
ORDER BY unit.provider, unit.cost_class, unit.status;

-- P6 CHAOS-14304
SELECT unit.provider, unit.cost_class, count(*)::int AS active,
       (count(*) FILTER (WHERE run.triggered_by = 'backfill' OR run.mode = 'backfill'))::int AS active_backfill
FROM public.sync_run_units AS unit
LEFT JOIN public.sync_runs AS run
  ON run.id = unit.sync_run_id AND starts_with(run.org_id::text, 'f0f0f0f0')
WHERE starts_with(unit.org_id::text, 'f0f0f0f0')
  AND ((unit.status = 'dispatching' AND unit.updated_at > now() - interval '900 seconds')
    OR (unit.status = 'running' AND (unit.lease_expires_at IS NULL OR unit.lease_expires_at > now())))
  AND (unit.provider, unit.cost_class) IN (
    SELECT wait.provider, wait.cost_class
    FROM public.sync_runs AS wrun
    JOIN public.sync_run_units AS wait ON wait.sync_run_id = wrun.id
    WHERE starts_with(wrun.org_id::text, 'f0f0f0f0') AND starts_with(wait.org_id::text, 'f0f0f0f0')
      AND wrun.status <> ALL (ARRAY['success', 'partial_failed', 'failed'])
      AND (wrun.triggered_by = 'backfill' OR wrun.mode = 'backfill')
      AND wait.status IN ('planned', 'retrying'))
GROUP BY unit.provider, unit.cost_class
ORDER BY unit.provider, unit.cost_class;

-- P7 CHAOS-14468
SELECT count(DISTINCT r.id)::int AS runs_n,
       count(*) FILTER (WHERE lower(btrim(x.dataset_key)) = 'cicd')::int AS long_n,
       count(*) FILTER (WHERE lower(btrim(x.dataset_key)) IN ('prs', 'commits', 'deployments', 'security'))::int AS short_n
FROM public.sync_runs AS r
JOIN public.sync_run_units AS x ON x.sync_run_id = r.id AND x.org_id = r.org_id
WHERE starts_with(r.org_id::text, 'f0f0f0f0') AND starts_with(x.org_id::text, 'f0f0f0f0')
  AND r.triggered_by = 'schedule'
  AND r.created_at >= timestamptz '2026-08-02 11:00:00+00'
  AND lower(btrim(x.provider)) = 'github' AND x.cost_class = 'medium';

-- P8 CHAOS-14468
WITH runs AS (
  SELECT r.id, r.created_at
  FROM public.sync_runs AS r
  WHERE starts_with(r.org_id::text, 'f0f0f0f0')
    AND r.triggered_by = 'schedule'
    AND r.created_at >= timestamptz '2026-08-02 11:00:00+00'
),
u AS (
  SELECT x.id, x.sync_run_id, lower(btrim(x.dataset_key)) AS dk, x.attempts,
         CASE WHEN x.status IN ('success', 'failed') THEN x.updated_at ELSE now() END AS ends_at,
         CASE WHEN x.status IN ('success', 'failed') AND x.duration_seconds IS NOT NULL
              THEN x.updated_at - make_interval(secs => x.duration_seconds) END AS est_start
  FROM public.sync_run_units AS x
  JOIN runs ON runs.id = x.sync_run_id
  WHERE starts_with(x.org_id::text, 'f0f0f0f0')
    AND lower(btrim(x.provider)) = 'github' AND x.cost_class = 'medium'
),
lng AS (
  SELECT q.sync_run_id,
         count(*)::int AS n_long,
         max(q.attempts)::int AS long_attempts_max,
         min(q.ends_at) AS first_long_end,
         (array_agg(q.id ORDER BY q.id))[2] AS l2_id,
         min(q.ends_at) FILTER (WHERE q.rk <= 2) AS pair_first_end
  FROM (SELECT u.*, row_number() OVER (PARTITION BY u.sync_run_id ORDER BY u.id) AS rk FROM u WHERE u.dk = 'cicd') AS q
  GROUP BY q.sync_run_id
),
sh AS (
  SELECT u.id, u.sync_run_id, u.est_start
  FROM u
  WHERE u.dk IN ('prs', 'commits', 'deployments', 'security') AND u.est_start IS NOT NULL
),
pr AS (
  SELECT left(l.sync_run_id::text, 8) AS run8,
         to_char(rn.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD') AS run_day,
         l.n_long, l.long_attempts_max,
         count(s.id)::int AS n_short,
         (count(s.id) FILTER (WHERE l.l2_id IS NOT NULL AND s.id > l.l2_id))::int AS n_short_behind_2_long,
         (count(s.id) FILTER (WHERE l.l2_id IS NOT NULL AND s.id > l.l2_id AND s.est_start < l.pair_first_end))::int AS n_strict,
         (count(s.id) FILTER (WHERE s.est_start < l.first_long_end))::int AS n_loose
  FROM lng AS l
  JOIN runs AS rn ON rn.id = l.sync_run_id
  LEFT JOIN sh AS s ON s.sync_run_id = l.sync_run_id
  GROUP BY l.sync_run_id, rn.created_at, l.n_long, l.long_attempts_max
)
SELECT pr.*,
       CASE WHEN (count(*) FILTER (WHERE pr.n_short_behind_2_long > 0) OVER ()) = 0 THEN 'NOT EXERCISED'
            WHEN (count(*) FILTER (WHERE pr.n_strict > 0) OVER ()) >= 1 THEN 'PASS'
            ELSE 'FAIL' END AS verdict
FROM pr
ORDER BY pr.run_day, pr.run8;

-- P9 CHAOS-14485
SELECT count(*)::int AS backfill_units_since_1120
FROM public.sync_run_units AS u
JOIN public.sync_runs AS r ON r.id = u.sync_run_id AND r.org_id = u.org_id
WHERE starts_with(u.org_id::text, 'f0f0f0f0') AND starts_with(r.org_id::text, 'f0f0f0f0')
  AND r.triggered_by = 'backfill' AND lower(btrim(u.provider)) = 'github' AND lower(btrim(u.dataset_key)) = 'cicd'
  AND u.created_at >= timestamptz '2026-07-31 00:00:00+00';

-- P10 CHAOS-14485
WITH res(src8, day) AS (
  VALUES ('a1a1a1a1', date '2026-05-31'), ('a1a1a1a1', date '2026-06-04'), ('a1a1a1a1', date '2026-06-05'), ('a1a1a1a1', date '2026-06-06'),
         ('a1a1a1a1', date '2026-06-12'), ('a1a1a1a1', date '2026-06-29'), ('a1a1a1a1', date '2026-07-14'), ('a1a1a1a1', date '2026-07-15'),
         ('a1a1a1a1', date '2026-07-16'), ('a1a1a1a1', date '2026-07-17'), ('a1a1a1a1', date '2026-07-29'), ('a1a1a1a1', date '2026-07-30'),
         ('a1a1a1a1', date '2026-07-31'), ('b2b2b2b2', date '2026-07-31')
),
bu AS (
  SELECT u.id, left(u.source_id::text, 8) AS src8, u.since_at, u.before_at, u.status,
         CASE WHEN u.status <> 'success' THEN NULL
              WHEN u.result IS NULL THEN false
              WHEN pg_input_is_valid(u.result::text, 'jsonb') THEN COALESCE(jsonb_path_exists(u.result::jsonb, '$.incomplete[*]'), false)
              ELSE NULL END AS has_incomplete
  FROM public.sync_run_units AS u
  JOIN public.sync_runs AS r ON r.id = u.sync_run_id AND r.org_id = u.org_id
  WHERE starts_with(u.org_id::text, 'f0f0f0f0') AND starts_with(r.org_id::text, 'f0f0f0f0')
    AND r.triggered_by = 'backfill'
    AND lower(btrim(u.provider)) = 'github' AND lower(btrim(u.dataset_key)) = 'cicd'
    AND u.created_at >= timestamptz '2026-08-02 10:30:00+00'
    AND left(u.source_id::text, 8) IN ('a1a1a1a1', 'b2b2b2b2')
),
pr AS (
  SELECT res.src8, to_char(res.day, 'YYYY-MM-DD') AS day,
         (count(bu.id) FILTER (WHERE bu.status = 'success'))::int AS n_success,
         (count(bu.id) FILTER (WHERE bu.status = 'failed'))::int AS n_failed,
         (count(bu.id) FILTER (WHERE bu.status NOT IN ('success', 'failed')))::int AS n_open,
         (count(bu.id) FILTER (WHERE bu.status = 'success' AND bu.has_incomplete IS TRUE))::int AS n_incomplete,
         (count(bu.id) FILTER (WHERE bu.status = 'success' AND bu.has_incomplete IS NULL))::int AS n_unreadable
  FROM res
  LEFT JOIN bu ON bu.src8 = res.src8
              AND bu.since_at <= (res.day::timestamp AT TIME ZONE 'UTC')
              AND bu.before_at >= (((res.day + 1)::timestamp AT TIME ZONE 'UTC') - interval '1 microsecond')
  GROUP BY res.src8, res.day
)
SELECT pr.*,
       CASE WHEN (sum(pr.n_incomplete + pr.n_unreadable) OVER ()) > 0 THEN 'FAIL'
            WHEN (count(*) FILTER (WHERE pr.n_success = 0) OVER ()) > 0 THEN 'NOT EXERCISED'
            ELSE 'PASS' END AS verdict
FROM pr
ORDER BY pr.src8, pr.day;

-- P11 CHAOS-14485
SELECT left(u.source_id::text, 8) AS src8, to_char(u.since_at AT TIME ZONE 'UTC', 'YYYY-MM-DD') AS since_day, count(*)::int AS units
FROM public.sync_run_units AS u
JOIN public.sync_runs AS r ON r.id = u.sync_run_id AND r.org_id = u.org_id
WHERE starts_with(u.org_id::text, 'f0f0f0f0') AND starts_with(r.org_id::text, 'f0f0f0f0')
  AND r.triggered_by = 'backfill'
  AND lower(btrim(u.provider)) = 'github' AND lower(btrim(u.dataset_key)) = 'cicd'
  AND u.created_at >= timestamptz '2026-08-02 10:30:00+00'
  AND u.status = 'success'
  AND CASE WHEN u.result IS NOT NULL AND pg_input_is_valid(u.result::text, 'jsonb')
           THEN COALESCE(jsonb_path_exists(u.result::jsonb,
                '$.incomplete[*] ? (@.cause == "page_budget_exhausted" && (@.component == "run_inventory" || @.component == "artifact_inventory"))'), false)
           ELSE false END
GROUP BY 1, 2
ORDER BY 1, 2;

-- P12 CHAOS-14394
WITH rel AS (
  SELECT pg_relation_size(c.oid)::bigint
         + CASE WHEN c.reltoastrelid = 0::oid THEN 0 ELSE pg_relation_size(c.reltoastrelid)::bigint END AS outbox_bytes
  FROM pg_catalog.pg_class AS c
  JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
  WHERE n.nspname = 'public' AND c.relkind = 'r' AND c.relname = 'sync_dispatch_outbox'
),
gate AS (
  SELECT CASE WHEN (SELECT count(*) FROM rel) = 1 AND (SELECT max(rel.outbox_bytes) FROM rel) <= 1073741824 THEN 0
              ELSE ('STOP-G12 outbox_found=' || (SELECT count(*) FROM rel)
                    || ' outbox_bytes=' || COALESCE((SELECT max(rel.outbox_bytes) FROM rel), -2))::int
         END AS gate_ok
),
older AS (
  SELECT r.id, r.created_at, (r.triggered_by = 'backfill' OR r.mode = 'backfill') AS bf,
         (SELECT count(*)::int FROM public.sync_run_units AS w
           WHERE w.sync_run_id = r.id AND starts_with(w.org_id::text, 'f0f0f0f0')
             AND w.status IN ('planned', 'retrying')) AS waiting_all,
         (SELECT count(*)::int FROM public.sync_run_units AS w
           WHERE w.sync_run_id = r.id AND starts_with(w.org_id::text, 'f0f0f0f0')
             AND w.provider = 'github' AND w.cost_class = 'medium' AND w.status = 'planned') AS gm_planned
  FROM public.sync_runs AS r
  CROSS JOIN gate
  WHERE gate.gate_ok = 0
    AND starts_with(r.org_id::text, 'f0f0f0f0')
    AND r.status <> ALL (ARRAY['success', 'partial_failed', 'failed'])
    AND r.created_at < now() - interval '600 seconds'
    AND NOT EXISTS (
      SELECT 1 FROM public.sync_run_units AS c
      WHERE c.sync_run_id = r.id AND starts_with(c.org_id::text, 'f0f0f0f0')
        AND c.provider = 'github' AND c.cost_class = 'medium'
        AND (c.status <> 'planned' OR c.attempts > 0))
    AND EXISTS (
      SELECT 1 FROM public.sync_dispatch_outbox AS o
      WHERE o.sync_run_id = r.id AND starts_with(o.org_id::text, 'f0f0f0f0')
        AND o.kind = 'dispatch_sync_run' AND o.status = 'pending' AND o.last_error IS NULL
        AND o.available_at > now() - interval '600 seconds' AND o.available_at <= now() + interval '600 seconds')
),
fin AS MATERIALIZED (
  SELECT nr.id, nr.created_at, (nr.triggered_by = 'backfill' OR nr.mode = 'backfill') AS nbf, max(nu.updated_at) AS last_fin
  FROM public.sync_runs AS nr
  JOIN public.sync_run_units AS nu ON nu.sync_run_id = nr.id
  WHERE starts_with(nr.org_id::text, 'f0f0f0f0') AND starts_with(nu.org_id::text, 'f0f0f0f0')
    AND nu.provider = 'github' AND nu.cost_class = 'medium' AND nu.status = 'success'
    AND nu.updated_at > timestamptz '2026-08-02 10:30:00+00'
  GROUP BY nr.id, nr.created_at, nbf
),
judged AS (
  SELECT older.id,
         EXISTS (
           SELECT 1 FROM fin
           WHERE (fin.created_at, fin.id) > (older.created_at, older.id)
             AND (NOT older.bf OR fin.nbf)
             AND fin.last_fin > older.created_at + interval '600 seconds') AS newer_finished
  FROM older
  WHERE older.gm_planned >= 2 AND older.waiting_all <= 256
)
SELECT (SELECT gate.gate_ok FROM gate) AS gate_ok,
       (SELECT count(*)::int FROM older) AS older_never_claimed,
       (SELECT count(*)::int FROM older WHERE older.gm_planned < 2 OR older.waiting_all > 256) AS older_out_of_rule,
       count(*)::int AS older_held,
       (count(*) FILTER (WHERE judged.newer_finished))::int AS stranded,
       CASE WHEN count(*) = 0 THEN 'NOT EXERCISED'
            WHEN count(*) FILTER (WHERE judged.newer_finished) > 0 THEN 'FAIL'
            ELSE 'PASS' END AS verdict
FROM judged;

ROLLBACK;
`

const (
	card1PGOrg   = "f0f0f0f0-c4d1-4000-8000-000000000001"
	card1PGOther = "e0e0e0e0-c4d1-4000-8000-000000000002"
)

type card1PGResult struct {
	columns []string
	rows    [][]string
}

type card1PG struct {
	ctx   context.Context
	pool  *pgxpool.Pool
	order []string
	stmts map[string]string
}

func card1PGStatements(t *testing.T, text string) ([]string, map[string]string) {
	t.Helper()
	marker := regexp.MustCompile(`^-- (P[0-9]+) `)
	var order []string
	out := map[string]string{}
	for _, piece := range strings.Split(text, ";\n") {
		statement := strings.TrimSpace(piece)
		if statement == "" {
			continue
		}
		first := strings.SplitN(statement, "\n", 2)[0]
		id := ""
		switch {
		case strings.HasPrefix(statement, "BEGIN"):
			id = "BEGIN"
		case statement == "ROLLBACK":
			id = "ROLLBACK"
		default:
			m := marker.FindStringSubmatch(first + " ")
			if m == nil {
				t.Fatalf("a statement has no marker line:\n%s", statement)
			}
			id = m[1]
		}
		if _, seen := out[id]; seen {
			t.Fatalf("statement %s twice", id)
		}
		order = append(order, id)
		out[id] = statement
	}
	return order, out
}

// exec runs a fixture statement. A failure ends the test.
func (h *card1PG) exec(t *testing.T, statement string, args ...any) {
	t.Helper()
	if _, err := h.pool.Exec(h.ctx, statement, args...); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

// runFile runs the file (with the replacements old -> next applied once each, for a mutant or a gate fire) as psql does:
// one connection, in file order, stop at the first error. It returns the out of each statement by id and the error.
func (h *card1PG) runFile(t *testing.T, label string, replace ...string) (map[string]card1PGResult, error) {
	t.Helper()
	conn, err := h.pool.Acquire(h.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	outs := map[string]card1PGResult{}
	for _, id := range h.order {
		statement := h.stmts[id]
		for i := 0; i+1 < len(replace); i += 2 {
			if strings.Contains(statement, replace[i]) {
				statement = strings.Replace(statement, replace[i], replace[i+1], 1)
			}
		}
		rows, err := conn.Query(h.ctx, statement)
		if err != nil {
			_, _ = conn.Exec(h.ctx, "ROLLBACK")
			t.Logf("CARD1PG %s %s error: %v", label, id, err)
			return outs, fmt.Errorf("%s: %w", id, err)
		}
		var result card1PGResult
		for _, field := range rows.FieldDescriptions() {
			result.columns = append(result.columns, field.Name)
		}
		for rows.Next() {
			values, err := rows.Values()
			if err != nil {
				rows.Close()
				_, _ = conn.Exec(h.ctx, "ROLLBACK")
				return outs, fmt.Errorf("%s: values: %w", id, err)
			}
			row := make([]string, len(values))
			for index, value := range values {
				if value == nil {
					row[index] = "NULL"
				} else {
					row[index] = fmt.Sprint(value)
				}
			}
			result.rows = append(result.rows, row)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			_, _ = conn.Exec(h.ctx, "ROLLBACK")
			t.Logf("CARD1PG %s %s error: %v", label, id, err)
			return outs, fmt.Errorf("%s: %w", id, err)
		}
		if id != "BEGIN" && id != "ROLLBACK" {
			t.Logf("CARD1PG %s %s columns %v", label, id, result.columns)
			for index, row := range result.rows {
				t.Logf("CARD1PG %s %s row %d %v", label, id, index, row)
			}
		}
		outs[id] = result
	}
	return outs, nil
}

// run is runFile with no replacement. An error is a test error.
func (h *card1PG) run(t *testing.T, label string) map[string]card1PGResult {
	t.Helper()
	outs, err := h.runFile(t, label)
	if err != nil {
		t.Errorf("CARD1PG %s: %v", label, err)
	}
	return outs
}

// cell returns column col of row 0 of r ("" when absent).
func (r card1PGResult) cell(col string) string {
	if len(r.rows) == 0 {
		return ""
	}
	for index, name := range r.columns {
		if name == col {
			return r.rows[0][index]
		}
	}
	return ""
}

// want checks columns of one out row.
func (h *card1PG) want(t *testing.T, label string, r card1PGResult, row int, want map[string]string) {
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

// truncate empties fixture tables (CASCADE) between arms.
func (h *card1PG) truncate(t *testing.T, tables ...string) {
	t.Helper()
	h.exec(t, "TRUNCATE TABLE "+strings.Join(tables, ", ")+" CASCADE")
}

func card1StartPG(t *testing.T) *card1PG {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	t.Cleanup(cancel)
	instance := pgschema.Start(ctx, t)
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer closeCancel()
		_ = instance.Close(closeCtx)
	})
	pool, err := pgxpool.New(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	sum := sha256.Sum256([]byte(card1PGSQL))
	if got := hex.EncodeToString(sum[:]); got != card1PGSHA256 {
		t.Fatalf("sha256 of the embedded text = %s, want %s (PG-LIVE-2.f0.sql)", got, card1PGSHA256)
	}
	prefixes := regexp.MustCompile(`starts_with\([a-z_.]+::text, '([^']*)'\)`).FindAllStringSubmatch(card1PGSQL, -1)
	if len(prefixes) == 0 {
		t.Fatalf("the embedded text holds no org prefix")
	}
	for _, m := range prefixes {
		if m[1] != "f0f0f0f0" {
			t.Fatalf("the embedded text holds an org prefix other than the synthetic f0f0f0f0")
		}
	}
	if !strings.Contains(card1PGSQL, "IN ('a1a1a1a1', 'b2b2b2b2')") {
		t.Fatalf("the embedded text holds source prefixes other than the synthetic a1a1a1a1 / b2b2b2b2")
	}
	order, stmts := card1PGStatements(t, card1PGSQL)
	if got := strings.Join(order, ","); got != "BEGIN,P0,P1,P2,P3,P4,P5,P6,P7,P8,P9,P10,P11,P12,ROLLBACK" {
		t.Fatalf("statements = %s", got)
	}
	var version string
	if err := pool.QueryRow(ctx, "SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("CARD1PG %s", version)
	return &card1PG{ctx: ctx, pool: pool, order: order, stmts: stmts}
}

// TestFormExecFcsCard1PG runs PG-LIVE-1 end to end per WANT arm. One subtest per row and arm.
func TestFormExecFcsCard1PG(t *testing.T) {
	h := card1StartPG(t)
	t.Run("P0_gate", func(t *testing.T) { card1PGRowGate(t, h) })
	t.Run("P2_8963", func(t *testing.T) { card1PGRow8963(t, h) })
	t.Run("P3_P6_14304", func(t *testing.T) { card1PGRow14304(t, h) })
	t.Run("P7_P8_14468", func(t *testing.T) { card1PGRow14468(t, h) })
	t.Run("P9_P11_14485", func(t *testing.T) { card1PGRow14485(t, h) })
	t.Run("P12_14394", func(t *testing.T) { card1PGRow14394(t, h) })
}
