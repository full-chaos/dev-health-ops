//go:build integration

package adminops

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DO NOT MERGE (CHAOS-14919 FORM exec leg). formExec14919SQL is FORM-14919-3.f0.pg.sql: the lane FORM with its org
// prefix swapped to f0f0f0f0 and nothing else (its sha256 is checked). The cell runs every statement in one READ ONLY
// transaction on a fresh database at the head chain over synthetic rows only: the pass path, every cap of every
// statement's gate fired, the org STOP, mutants (another org, a fresh watermark, both sides of the 3-day edge, the key
// kinds, the 24-row bound, the terminal-status and dataset filters, the walk count, the budget-blocked flag, the json
// guard), the stmt2 detoast gate fired, the plan shape and the smallest sync_run_units tuple.
const formExec14919SHA256 = "7f8716ffd7d01a268e3ffee5ed5f6c38eacf41caaee02ffa8a5424301689ebcc"

const formExec14919SQL = `-- FORM-14919-3 (lane chaos 14919 form) = FORM-14919-2 (714d557bd281) + the acp read form-14919-acp-1.md (a7e09984a848)
--   changes: X1 a detoast gate in stmt2 (pg_column_size of the newest-24 results, before any result is read); X2
--   unavailable_reason printed split at ':' (prefix code + class code, each through the code regex).
-- -2 = FORM-14919-1 cut to section F of the acp read plan-14919-acp-1.md (24547fa409bf).
-- PostgreSQL main DB (devhealth), READ ONLY. CHAOS-14919: the GitHub and GitLab cicd/tests units whose watermark is older
-- than 3 days (the pinned units): per (source, dataset) the newest 24 TERMINAL sync_run_units rows (status, error
-- category, window, walk count, budget-blocked flag, incomplete pairs, skip counts, synced counts), the watermarks of
-- both dataset keys, integration_datasets.unavailable_reason, and every stale watermark of the org by provider + dataset.
-- Changes from -1: GitLab sources too; 24 terminal rows (status success / failed) per (source, dataset), not 10 of any
-- status; new fields cat, cause_class, span_h, walk, blk, pipelines, cases, open_reread, open_cap, trunc, items,
-- items_overflow; integration_datasets (dataset switch + unavailable_reason) in stmt1 and in every gate; at most 20
-- stale sources; dropped att, dur_s, err, retry, mode, skipped, marker_causes, cause_overflow.
-- Shape: lane-scratch/pm-guard/FORM-TEMPLATE-5.md, PostgreSQL form (b). One transaction REPEATABLE READ READ ONLY, ends
-- ROLLBACK. No SET, no EXPLAIN, no write. Run with psql -X -A -F"|" -v ON_ERROR_STOP=1 -f - (pm run line of the template).
-- Output: counts, booleans, days and hours, 8-char id cuts and closed-vocabulary codes only (every text code passes
-- the regex ^[a-z0-9_.-]{1,64}$ or prints "other"). No external id, name, error text or stored JSON text is selected.
-- Org: prefix f0f0f0f0 by starts_with on every FROM with org_id; ORG-1 in every gate.
-- Code at the prod workers pin (sha in the lane report):
--   window start = the unit's own watermark: internal/scheduler/sync/planner.go:986-1007 (lookup :996, key source
--     ExternalID + dataset key); load: internal/scheduler/sync/materializer.go:2323-2330 (rows with last_synced_at only).
--   watermark row: sync_watermarks.source_id = integration_sources.external_id (claim.SourceExternalID),
--     internal/providersync/repository_postgres.go:313-317 + upsertWatermarkSQL :1770.
--   chunked testops route, providers "github" / "gitlab", datasets "cicd" / "tests":
--     internal/providersync/execution_registry.go:524-525; GitHub withhold rule chunked_final_watermark.go:55-70.
--   terminal statuses: 'success' repository_postgres.go:1416, 'failed' :1642 (failure document :1072, keys error_category,
--     cause_class); the planner's own lookback reads the newest 24 terminal units per (source, dataset):
--     internal/providersync/testops_window_narrowing.go:21 (24) and :47-64 (TestOpsBudgetBlockedUnitsSQL: success AND an
--     incomplete element with cause page_budget_exhausted and component run_inventory or artifact_inventory =
--     budget-blocked; literals github_tests_reports.go:400-402). blk below is that predicate.
--   narrowing log: INFO "sync.plan.testops_window_narrowed" internal/scheduler/sync/planner.go:919 (scheduler log, not in
--     PostgreSQL); its input budget_blocked_units = the sum of blk over the 24 rows.
--   GitHub result keys: github_tests_chunked_route.go:1631-1659, github_tests_run_listing.go:24-27; GitLab:
--     gitlab_tests_chunked_route.go:764-779 (inventory_truncated, skipped_items, skipped_items_overflow).
--   integration_datasets.unavailable_reason writers: repository_postgres.go:1729 (category provider_dataset_unavailable,
--     lease.go:74, from :1129-1131) and the failure-streak stamp "needs_attention:<cause class>" (repository_postgres.go:
--     1840-1841, failure_streak.go:15, :93-94); cleared by a success :1742. Printed as split_part(reason, ':', 1) and, when
--     the value holds ':', ':' || split_part(reason, ':', 2), each part through the code regex (else "other").
--   budget-blocked unavailable log: WARN "sync.materializer.testops_budget_blocked_unavailable" (log read, not in
--     PostgreSQL; run beside the FORM).
--   sync_run_units.result is type json: every key read goes through the guard
--     CASE WHEN pg_input_is_valid(result::text, 'jsonb') (a stored \u0000 prints json=bad, never its text).
-- COST GATE (every statement, the same CTE "gate"; reads pg_catalog sizes, then ONE count of organizations only when its
--   heap is under the cap; a STOP is the named cast error 22P02 "STOP-GATE stmtN ..." whose text holds the org count and
--   the sizes; ON_ERROR_STOP ends the file). Each data-table read in the statement is gated by the pseudo-constant
--   qual (SELECT gate.ok FROM gate) = 0, so the gate's InitPlan runs (and STOPs) before the scan starts.
--   Caps (pg_relation_size, file bytes; reltuples / relpages are not read): organizations heap 16777216 (2048 pages),
--   sync_watermarks heap 67108864 (8192 pages), integration_sources heap 50331648 (6144 pages), integration_datasets
--   heap 33554432 (4096 pages), sync_run_units heap 1610612736 (196608 pages), sync_run_units TOAST 17179869184 (TOAST
--   values are read only for the <= 24 printed rows per (source, dataset)).
-- WORK MATH (pass path; every table at most ONE scan per statement: MATERIALIZED CTEs, sync_run_units read by one scan
--   with source_id = ANY(array of the stale sources), no join loop over it; the 24-row cut is applied after that one
--   scan, so it does not change the bound). Rows bound per heap page: 291 (MaxHeapTuplesPerPage) for organizations /
--   sync_watermarks / integration_sources / integration_datasets; 64 for sync_run_units (its smallest tuple is 148
--   bytes with the 4-byte line pointer: 55 per page; the CI cell measures it on the head schema).
--   stmt0: organizations 2048 x 291 = 595,968 rows.
--   stmt1: 595,968 + sync_watermarks 8192 x 291 = 2,383,872 + integration_sources 6144 x 291 = 1,787,904
--     + integration_datasets 4096 x 291 = 1,191,936 -> 5,959,680 rows.
--   stmt2: 595,968 + 2,383,872 + 1,787,904 + sync_run_units 196608 x 64 = 12,582,912 -> 17,350,656 rows <= 20,000,000.
--   stmt2 DETOAST GATE (CTE detoast_gate, MATERIALIZED, over the runs rows with k <= 24, before newest reads any result):
--     sum(pg_column_size(result)) <= 12582912 (12 MiB) and max <= 1048576 (1 MiB); pg_column_size reads the stored size
--     from the datum / TOAST pointer, no TOAST fetch. Else the named cast error 22P02 "STOP-GATE stmt2 detoast sum=<s>
--     max=<m>". newest holds (SELECT detoast_gate.ok FROM detoast_gate) = 0, so the gate runs before any rj.
--     Detoasted bytes = 2 reads (pg_input_is_valid of result::text, then result::jsonb) x sum x the compression factor:
--     uncompressed json = factor 1 -> <= 24 MiB; at a pglz factor of 4 -> <= 96 MiB; at 10 -> <= 240 MiB (stated bound).
--   stmt3, stmt4: 595,968 + 2,383,872 + 1,787,904 = 4,767,744 rows.
-- OUT (psql -A prints the column name "line", the rows, then "(N rows)"):
--   stmt0 WANT exactly "G0|0|orgs=1".
--   stmt1 INFO: one line per GitHub / GitLab source with a cicd or tests watermark older than 3 days (oldest first, at
--     most 20; stale_sources = all): "WM|src=<8>|provider=<p>|int=<8>|enabled=<0/1>|cicd_age_d=<d|none>|tests_age_d=<d|none>
--     |ds_cicd=<on|off|none>|ds_tests=<on|off|none>|unav_cicd=<code|none>|unav_tests=<code|none>|stale_sources=<n>".
--   stmt2 INFO: per WM source and dataset (cicd, tests), its newest 24 terminal units, newest first (k = 1..24):
--     "RUN|src=<8>|ds=|k=|unit=<8>|status=|cat=|cause_class=|done_age_d=|since_age_d=|before_age_d=|span_h=|walk=|blk=<0/1>
--     |json=<ok|bad|null>|complete=|incomplete=<component:cause:count,...>|markers=|markers_overflow=|cause_count=<cause=n,...>
--     |pipelines=|cases=|open_reread=|open_cap=|trunc=<component,...>|items=|items_overflow=" (done_age_d = age of
--     updated_at; span_h = before_at - since_at in hours; walk = rows in the same run of equal since_at among the 24).
--   stmt3 INFO: "ALL|provider=<p|none|multi>|ds=<dataset>|stale=<n>|stale_enabled=<n>|null_wm=<n>|max_stale_age_d=<d|none>"
--     per provider + dataset of every watermark of the org with a stale (> 3 days) or NULL watermark.
--   stmt4 control: "C1|wm_rows=<n>|wm_null=<n>|wm_stale=<n>|github_src=<n>|gitlab_src=<n>". WANT wm_rows > 0 and
--     github_src > 0.
-- Key cuts: src = integration_sources.id, int = integrations.id (via integration_sources.integration_id), unit =
--   sync_run_units.id. External ids (repository names) are never printed.

BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;

-- stmt0 G0 gate and ORG-1. WANT exactly "G0|0|orgs=1".
WITH gate AS MATERIALIZED (
SELECT z.orgs,
       CASE WHEN z.orgs = 1
             AND z.org_heap <= 16777216
             AND z.wm_heap <= 67108864
             AND z.src_heap <= 50331648
             AND z.ds_heap <= 33554432
             AND z.sru_heap <= 1610612736
             AND z.sru_toast <= 17179869184
            THEN 0
            ELSE concat('STOP-GATE stmt0 orgs=', z.orgs, ' org_heap=', z.org_heap, ' wm_heap=', z.wm_heap,
                        ' src_heap=', z.src_heap, ' ds_heap=', z.ds_heap, ' sru_heap=', z.sru_heap,
                        ' sru_toast=', z.sru_toast)::int
       END AS ok
FROM (SELECT CASE WHEN pg_relation_size(to_regclass('public.organizations')) <= 16777216
                  THEN (SELECT count(*) FROM public.organizations o WHERE starts_with(o.id::text, 'f0f0f0f0'))
             END AS orgs,
             pg_relation_size(to_regclass('public.organizations')) AS org_heap,
             pg_relation_size(to_regclass('public.sync_watermarks')) AS wm_heap,
             pg_relation_size(to_regclass('public.integration_sources')) AS src_heap,
             pg_relation_size(to_regclass('public.integration_datasets')) AS ds_heap,
             pg_relation_size(to_regclass('public.sync_run_units')) AS sru_heap,
             (SELECT coalesce(sum(pg_relation_size(c.reltoastrelid)), 0) FROM pg_catalog.pg_class c
              WHERE c.oid = to_regclass('public.sync_run_units') AND c.reltoastrelid <> 0) AS sru_toast) z
)
SELECT 'G0|' || gate.ok || '|orgs=' || gate.orgs AS line
FROM gate;

-- stmt1 WM: GitHub / GitLab sources with a cicd or tests watermark older than 3 days, with their dataset rows. INFO.
WITH gate AS MATERIALIZED (
SELECT z.orgs,
       CASE WHEN z.orgs = 1
             AND z.org_heap <= 16777216
             AND z.wm_heap <= 67108864
             AND z.src_heap <= 50331648
             AND z.ds_heap <= 33554432
             AND z.sru_heap <= 1610612736
             AND z.sru_toast <= 17179869184
            THEN 0
            ELSE concat('STOP-GATE stmt1 orgs=', z.orgs, ' org_heap=', z.org_heap, ' wm_heap=', z.wm_heap,
                        ' src_heap=', z.src_heap, ' ds_heap=', z.ds_heap, ' sru_heap=', z.sru_heap,
                        ' sru_toast=', z.sru_toast)::int
       END AS ok
FROM (SELECT CASE WHEN pg_relation_size(to_regclass('public.organizations')) <= 16777216
                  THEN (SELECT count(*) FROM public.organizations o WHERE starts_with(o.id::text, 'f0f0f0f0'))
             END AS orgs,
             pg_relation_size(to_regclass('public.organizations')) AS org_heap,
             pg_relation_size(to_regclass('public.sync_watermarks')) AS wm_heap,
             pg_relation_size(to_regclass('public.integration_sources')) AS src_heap,
             pg_relation_size(to_regclass('public.integration_datasets')) AS ds_heap,
             pg_relation_size(to_regclass('public.sync_run_units')) AS sru_heap,
             (SELECT coalesce(sum(pg_relation_size(c.reltoastrelid)), 0) FROM pg_catalog.pg_class c
              WHERE c.oid = to_regclass('public.sync_run_units') AND c.reltoastrelid <> 0) AS sru_toast) z
),
wm AS MATERIALIZED (
SELECT w.id, w.org_id, w.source_id, w.dataset_key, w.last_synced_at
FROM public.sync_watermarks w
WHERE (SELECT gate.ok FROM gate) = 0
  AND starts_with(w.org_id, 'f0f0f0f0')
  AND w.dataset_key IN ('cicd', 'tests')
),
src AS MATERIALIZED (
SELECT s.id, s.org_id, s.external_id, s.integration_id, s.is_enabled, lower(s.provider) AS provider
FROM public.integration_sources s
WHERE (SELECT gate.ok FROM gate) = 0
  AND starts_with(s.org_id, 'f0f0f0f0')
  AND lower(s.provider) IN ('github', 'gitlab')
),
per_src AS (
SELECT src.id, src.provider, src.integration_id, src.is_enabled,
       max(wm.last_synced_at) FILTER (WHERE wm.dataset_key = 'cicd') AS wm_cicd,
       max(wm.last_synced_at) FILTER (WHERE wm.dataset_key = 'tests') AS wm_tests
FROM src
JOIN wm ON wm.org_id = src.org_id AND wm.source_id = src.external_id
GROUP BY src.id, src.provider, src.integration_id, src.is_enabled
),
stale AS MATERIALIZED (
SELECT p.id, p.provider, p.integration_id, p.is_enabled, p.wm_cicd, p.wm_tests, count(*) OVER () AS n_stale
FROM per_src p
WHERE p.wm_cicd < now() - interval '3 days' OR p.wm_tests < now() - interval '3 days'
ORDER BY least(p.wm_cicd, p.wm_tests), p.id
LIMIT 20
),
ds AS MATERIALIZED (
SELECT d.integration_id, d.dataset_key, d.is_enabled, d.unavailable_reason
FROM public.integration_datasets d
WHERE (SELECT gate.ok FROM gate) = 0
  AND starts_with(d.org_id, 'f0f0f0f0')
  AND d.dataset_key IN ('cicd', 'tests')
)
SELECT 'WM|src=' || left(t.id::text, 8) || '|provider=' || CASE WHEN t.provider IS NULL THEN 'none' WHEN t.provider ~ '^[a-z0-9_.-]{1,64}$' THEN t.provider ELSE 'other' END
       || '|int=' || left(t.integration_id::text, 8)
       || '|enabled=' || t.is_enabled::int
       || '|cicd_age_d=' || coalesce(round((extract(epoch FROM (now() - t.wm_cicd)) / 86400)::numeric, 2)::text, 'none')
       || '|tests_age_d=' || coalesce(round((extract(epoch FROM (now() - t.wm_tests)) / 86400)::numeric, 2)::text, 'none')
       || '|ds_cicd=' || coalesce((SELECT CASE WHEN count(*) = 0 THEN NULL WHEN bool_or(ds.is_enabled) THEN 'on' ELSE 'off' END
                FROM ds WHERE ds.integration_id = t.integration_id AND ds.dataset_key = 'cicd'), 'none')
       || '|ds_tests=' || coalesce((SELECT CASE WHEN count(*) = 0 THEN NULL WHEN bool_or(ds.is_enabled) THEN 'on' ELSE 'off' END
                FROM ds WHERE ds.integration_id = t.integration_id AND ds.dataset_key = 'tests'), 'none')
       || '|unav_cicd=' || coalesce((SELECT string_agg(DISTINCT CASE WHEN split_part(ds.unavailable_reason, ':', 1) IS NULL THEN 'none' WHEN split_part(ds.unavailable_reason, ':', 1) ~ '^[a-z0-9_.-]{1,64}$' THEN split_part(ds.unavailable_reason, ':', 1) ELSE 'other' END
                                   || CASE WHEN strpos(ds.unavailable_reason, ':') > 0 THEN ':' || CASE WHEN split_part(ds.unavailable_reason, ':', 2) IS NULL THEN 'none' WHEN split_part(ds.unavailable_reason, ':', 2) ~ '^[a-z0-9_.-]{1,64}$' THEN split_part(ds.unavailable_reason, ':', 2) ELSE 'other' END ELSE '' END, ',')
                FROM ds WHERE ds.integration_id = t.integration_id AND ds.dataset_key = 'cicd'
                 AND ds.unavailable_reason IS NOT NULL), 'none')
       || '|unav_tests=' || coalesce((SELECT string_agg(DISTINCT CASE WHEN split_part(ds.unavailable_reason, ':', 1) IS NULL THEN 'none' WHEN split_part(ds.unavailable_reason, ':', 1) ~ '^[a-z0-9_.-]{1,64}$' THEN split_part(ds.unavailable_reason, ':', 1) ELSE 'other' END
                                   || CASE WHEN strpos(ds.unavailable_reason, ':') > 0 THEN ':' || CASE WHEN split_part(ds.unavailable_reason, ':', 2) IS NULL THEN 'none' WHEN split_part(ds.unavailable_reason, ':', 2) ~ '^[a-z0-9_.-]{1,64}$' THEN split_part(ds.unavailable_reason, ':', 2) ELSE 'other' END ELSE '' END, ',')
                FROM ds WHERE ds.integration_id = t.integration_id AND ds.dataset_key = 'tests'
                 AND ds.unavailable_reason IS NOT NULL), 'none')
       || '|stale_sources=' || t.n_stale AS line
FROM stale t
ORDER BY least(t.wm_cicd, t.wm_tests), t.id;

-- stmt2 RUN: the newest 24 terminal sync_run_units rows per (stmt1 source, dataset cicd / tests). INFO.
WITH gate AS MATERIALIZED (
SELECT z.orgs,
       CASE WHEN z.orgs = 1
             AND z.org_heap <= 16777216
             AND z.wm_heap <= 67108864
             AND z.src_heap <= 50331648
             AND z.ds_heap <= 33554432
             AND z.sru_heap <= 1610612736
             AND z.sru_toast <= 17179869184
            THEN 0
            ELSE concat('STOP-GATE stmt2 orgs=', z.orgs, ' org_heap=', z.org_heap, ' wm_heap=', z.wm_heap,
                        ' src_heap=', z.src_heap, ' ds_heap=', z.ds_heap, ' sru_heap=', z.sru_heap,
                        ' sru_toast=', z.sru_toast)::int
       END AS ok
FROM (SELECT CASE WHEN pg_relation_size(to_regclass('public.organizations')) <= 16777216
                  THEN (SELECT count(*) FROM public.organizations o WHERE starts_with(o.id::text, 'f0f0f0f0'))
             END AS orgs,
             pg_relation_size(to_regclass('public.organizations')) AS org_heap,
             pg_relation_size(to_regclass('public.sync_watermarks')) AS wm_heap,
             pg_relation_size(to_regclass('public.integration_sources')) AS src_heap,
             pg_relation_size(to_regclass('public.integration_datasets')) AS ds_heap,
             pg_relation_size(to_regclass('public.sync_run_units')) AS sru_heap,
             (SELECT coalesce(sum(pg_relation_size(c.reltoastrelid)), 0) FROM pg_catalog.pg_class c
              WHERE c.oid = to_regclass('public.sync_run_units') AND c.reltoastrelid <> 0) AS sru_toast) z
),
wm AS MATERIALIZED (
SELECT w.id, w.org_id, w.source_id, w.dataset_key, w.last_synced_at
FROM public.sync_watermarks w
WHERE (SELECT gate.ok FROM gate) = 0
  AND starts_with(w.org_id, 'f0f0f0f0')
  AND w.dataset_key IN ('cicd', 'tests')
),
src AS MATERIALIZED (
SELECT s.id, s.org_id, s.external_id, s.integration_id, s.is_enabled, lower(s.provider) AS provider
FROM public.integration_sources s
WHERE (SELECT gate.ok FROM gate) = 0
  AND starts_with(s.org_id, 'f0f0f0f0')
  AND lower(s.provider) IN ('github', 'gitlab')
),
per_src AS (
SELECT src.id, src.provider, src.integration_id, src.is_enabled,
       max(wm.last_synced_at) FILTER (WHERE wm.dataset_key = 'cicd') AS wm_cicd,
       max(wm.last_synced_at) FILTER (WHERE wm.dataset_key = 'tests') AS wm_tests
FROM src
JOIN wm ON wm.org_id = src.org_id AND wm.source_id = src.external_id
GROUP BY src.id, src.provider, src.integration_id, src.is_enabled
),
stale AS MATERIALIZED (
SELECT p.id, p.provider, p.integration_id, p.is_enabled, p.wm_cicd, p.wm_tests, count(*) OVER () AS n_stale
FROM per_src p
WHERE p.wm_cicd < now() - interval '3 days' OR p.wm_tests < now() - interval '3 days'
ORDER BY least(p.wm_cicd, p.wm_tests), p.id
LIMIT 20
),
runs AS MATERIALIZED (
SELECT u.id, u.source_id, u.dataset_key, u.status, u.updated_at, u.since_at, u.before_at, u.result,
       row_number() OVER (PARTITION BY u.source_id, u.dataset_key ORDER BY u.updated_at DESC, u.id DESC) AS k
FROM public.sync_run_units u
WHERE (SELECT gate.ok FROM gate) = 0
  AND starts_with(u.org_id, 'f0f0f0f0')
  AND u.source_id = ANY (ARRAY(SELECT stale.id FROM stale))
  AND u.dataset_key IN ('cicd', 'tests')
  AND u.status IN ('success', 'failed')
),
detoast_gate AS MATERIALIZED (
SELECT CASE WHEN z.s <= 12582912 AND z.m <= 1048576 THEN 0
            ELSE ('STOP-GATE stmt2 detoast sum=' || z.s || ' max=' || z.m)::int
       END AS ok
FROM (SELECT coalesce(sum(pg_column_size(r.result)), 0) AS s, coalesce(max(pg_column_size(r.result)), 0) AS m
      FROM runs r
      WHERE r.k <= 24) z
),
newest AS MATERIALIZED (
SELECT r.id, r.source_id, r.dataset_key, r.k, r.status, r.updated_at, r.since_at, r.before_at,
       r.result IS NULL AS no_result,
       CASE WHEN r.result IS NULL THEN NULL WHEN pg_input_is_valid(r.result::text, 'jsonb') THEN r.result::jsonb END AS rj,
       r.k - row_number() OVER (PARTITION BY r.source_id, r.dataset_key, r.since_at ORDER BY r.updated_at DESC, r.id DESC) AS isl
FROM runs r
WHERE (SELECT detoast_gate.ok FROM detoast_gate) = 0
  AND r.k <= 24
)
SELECT 'RUN|src=' || left(t.source_id::text, 8) || '|ds=' || CASE WHEN t.dataset_key IS NULL THEN 'none' WHEN t.dataset_key ~ '^[a-z0-9_.-]{1,64}$' THEN t.dataset_key ELSE 'other' END
       || '|k=' || t.k || '|unit=' || left(t.id::text, 8)
       || '|status=' || CASE WHEN t.status IS NULL THEN 'none' WHEN t.status ~ '^[a-z0-9_.-]{1,64}$' THEN t.status ELSE 'other' END
       || '|cat=' || CASE WHEN (t.rj ->> 'error_category') IS NULL THEN 'none' WHEN (t.rj ->> 'error_category') ~ '^[a-z0-9_.-]{1,64}$' THEN (t.rj ->> 'error_category') ELSE 'other' END
       || '|cause_class=' || CASE WHEN (t.rj ->> 'cause_class') IS NULL THEN 'none' WHEN (t.rj ->> 'cause_class') ~ '^[a-z0-9_.-]{1,64}$' THEN (t.rj ->> 'cause_class') ELSE 'other' END
       || '|done_age_d=' || coalesce(round((extract(epoch FROM (now() - t.updated_at)) / 86400)::numeric, 2)::text, 'none')
       || '|since_age_d=' || coalesce(round((extract(epoch FROM (now() - t.since_at)) / 86400)::numeric, 2)::text, 'none')
       || '|before_age_d=' || coalesce(round((extract(epoch FROM (now() - t.before_at)) / 86400)::numeric, 2)::text, 'none')
       || '|span_h=' || coalesce(round((extract(epoch FROM (t.before_at - t.since_at)) / 3600)::numeric, 1)::text, 'none')
       || '|walk=' || t.walk
       || '|blk=' || CASE WHEN t.status = 'success' AND EXISTS (
            SELECT 1 FROM jsonb_array_elements(CASE WHEN jsonb_typeof(t.rj -> 'incomplete') = 'array' THEN t.rj -> 'incomplete' ELSE '[]'::jsonb END) AS b(v)
            WHERE b.v ->> 'cause' = 'page_budget_exhausted' AND b.v ->> 'component' IN ('run_inventory', 'artifact_inventory'))
          THEN 1 ELSE 0 END
       || '|json=' || CASE WHEN t.no_result THEN 'null' WHEN t.rj IS NULL THEN 'bad' ELSE 'ok' END
       || '|complete=' || CASE WHEN jsonb_typeof(t.rj -> 'reports_complete') IN ('number', 'boolean') THEN (t.rj -> 'reports_complete')::text ELSE 'none' END
       || '|incomplete=' || coalesce((
            SELECT string_agg(CASE WHEN (e.v ->> 'component') IS NULL THEN 'none' WHEN (e.v ->> 'component') ~ '^[a-z0-9_.-]{1,64}$' THEN (e.v ->> 'component') ELSE 'other' END || ':' || CASE WHEN (e.v ->> 'cause') IS NULL THEN 'none' WHEN (e.v ->> 'cause') ~ '^[a-z0-9_.-]{1,64}$' THEN (e.v ->> 'cause') ELSE 'other' END || ':'
                              || CASE WHEN jsonb_typeof(e.v -> 'count') = 'number' THEN e.v ->> 'count' ELSE 'none' END,
                              ',' ORDER BY e.n)
            FROM jsonb_array_elements(CASE WHEN jsonb_typeof(t.rj -> 'incomplete') = 'array' THEN t.rj -> 'incomplete' ELSE '[]'::jsonb END) WITH ORDINALITY AS e(v, n)), 'none')
       || '|markers=' || CASE WHEN jsonb_typeof(t.rj -> 'skipped_artifacts') = 'array' THEN jsonb_array_length(t.rj -> 'skipped_artifacts')::text ELSE 'none' END
       || '|markers_overflow=' || CASE WHEN jsonb_typeof(t.rj -> 'skipped_artifacts_overflow') IN ('number', 'boolean') THEN (t.rj -> 'skipped_artifacts_overflow')::text ELSE 'none' END
       || '|cause_count=' || coalesce((
            SELECT string_agg(CASE WHEN kv.k IS NULL THEN 'none' WHEN kv.k ~ '^[a-z0-9_.-]{1,64}$' THEN kv.k ELSE 'other' END || '=' || CASE WHEN jsonb_typeof(kv.v) = 'number' THEN kv.v::text ELSE 'none' END, ',' ORDER BY kv.k)
            FROM jsonb_each(CASE WHEN jsonb_typeof(t.rj -> 'skipped_artifact_cause_count') = 'object' THEN t.rj -> 'skipped_artifact_cause_count' ELSE '{}'::jsonb END) AS kv(k, v)), 'none')
       || '|pipelines=' || CASE WHEN jsonb_typeof(t.rj -> 'pipeline_runs_synced') IN ('number', 'boolean') THEN (t.rj -> 'pipeline_runs_synced')::text ELSE 'none' END
       || '|cases=' || CASE WHEN jsonb_typeof(t.rj -> 'test_cases_synced') IN ('number', 'boolean') THEN (t.rj -> 'test_cases_synced')::text ELSE 'none' END
       || '|open_reread=' || CASE WHEN jsonb_typeof(t.rj -> 'open_runs_reread') IN ('number', 'boolean') THEN (t.rj -> 'open_runs_reread')::text ELSE 'none' END
       || '|open_cap=' || CASE WHEN jsonb_typeof(t.rj -> 'open_runs_cap_reached') IN ('number', 'boolean') THEN (t.rj -> 'open_runs_cap_reached')::text ELSE 'none' END
       || '|trunc=' || coalesce((
            SELECT string_agg(CASE WHEN (x.v #>> '{}') IS NULL THEN 'none' WHEN (x.v #>> '{}') ~ '^[a-z0-9_.-]{1,64}$' THEN (x.v #>> '{}') ELSE 'other' END, ',' ORDER BY x.n)
            FROM jsonb_array_elements(CASE WHEN jsonb_typeof(t.rj -> 'inventory_truncated') = 'array' THEN t.rj -> 'inventory_truncated' ELSE '[]'::jsonb END) WITH ORDINALITY AS x(v, n)), 'none')
       || '|items=' || CASE WHEN jsonb_typeof(t.rj -> 'skipped_items') = 'array' THEN jsonb_array_length(t.rj -> 'skipped_items')::text ELSE 'none' END
       || '|items_overflow=' || CASE WHEN jsonb_typeof(t.rj -> 'skipped_items_overflow') IN ('number', 'boolean') THEN (t.rj -> 'skipped_items_overflow')::text ELSE 'none' END AS line
FROM (SELECT n.*, count(*) OVER (PARTITION BY n.source_id, n.dataset_key, n.since_at, n.isl) AS walk
      FROM newest n) t
ORDER BY t.source_id, t.dataset_key, t.k;

-- stmt3 ALL: every watermark of the org (any provider) older than 3 days or NULL, by provider + dataset. INFO.
WITH gate AS MATERIALIZED (
SELECT z.orgs,
       CASE WHEN z.orgs = 1
             AND z.org_heap <= 16777216
             AND z.wm_heap <= 67108864
             AND z.src_heap <= 50331648
             AND z.ds_heap <= 33554432
             AND z.sru_heap <= 1610612736
             AND z.sru_toast <= 17179869184
            THEN 0
            ELSE concat('STOP-GATE stmt3 orgs=', z.orgs, ' org_heap=', z.org_heap, ' wm_heap=', z.wm_heap,
                        ' src_heap=', z.src_heap, ' ds_heap=', z.ds_heap, ' sru_heap=', z.sru_heap,
                        ' sru_toast=', z.sru_toast)::int
       END AS ok
FROM (SELECT CASE WHEN pg_relation_size(to_regclass('public.organizations')) <= 16777216
                  THEN (SELECT count(*) FROM public.organizations o WHERE starts_with(o.id::text, 'f0f0f0f0'))
             END AS orgs,
             pg_relation_size(to_regclass('public.organizations')) AS org_heap,
             pg_relation_size(to_regclass('public.sync_watermarks')) AS wm_heap,
             pg_relation_size(to_regclass('public.integration_sources')) AS src_heap,
             pg_relation_size(to_regclass('public.integration_datasets')) AS ds_heap,
             pg_relation_size(to_regclass('public.sync_run_units')) AS sru_heap,
             (SELECT coalesce(sum(pg_relation_size(c.reltoastrelid)), 0) FROM pg_catalog.pg_class c
              WHERE c.oid = to_regclass('public.sync_run_units') AND c.reltoastrelid <> 0) AS sru_toast) z
),
wm AS MATERIALIZED (
SELECT w.id, w.org_id, w.source_id, w.dataset_key, w.last_synced_at
FROM public.sync_watermarks w
WHERE (SELECT gate.ok FROM gate) = 0
  AND starts_with(w.org_id, 'f0f0f0f0')
),
src AS MATERIALIZED (
SELECT s.org_id, s.external_id, lower(s.provider) AS provider, s.is_enabled
FROM public.integration_sources s
WHERE (SELECT gate.ok FROM gate) = 0
  AND starts_with(s.org_id, 'f0f0f0f0')
),
per_wm AS (
SELECT wm.id, wm.dataset_key, wm.last_synced_at,
       CASE count(DISTINCT src.provider) WHEN 0 THEN 'none' WHEN 1 THEN max(src.provider) ELSE 'multi' END AS provider,
       coalesce(bool_or(src.is_enabled), false) AS enabled
FROM wm
LEFT JOIN src ON src.org_id = wm.org_id AND src.external_id = wm.source_id
GROUP BY wm.id, wm.dataset_key, wm.last_synced_at
),
grp AS (
SELECT CASE WHEN p.provider IS NULL THEN 'none' WHEN p.provider ~ '^[a-z0-9_.-]{1,64}$' THEN p.provider ELSE 'other' END AS provider, CASE WHEN p.dataset_key IS NULL THEN 'none' WHEN p.dataset_key ~ '^[a-z0-9_.-]{1,64}$' THEN p.dataset_key ELSE 'other' END AS ds,
       count(*) FILTER (WHERE p.last_synced_at < now() - interval '3 days') AS n_stale,
       count(*) FILTER (WHERE p.last_synced_at < now() - interval '3 days' AND p.enabled) AS n_stale_enabled,
       count(*) FILTER (WHERE p.last_synced_at IS NULL) AS n_null,
       min(p.last_synced_at) FILTER (WHERE p.last_synced_at < now() - interval '3 days') AS oldest
FROM per_wm p
GROUP BY 1, 2
)
SELECT 'ALL|provider=' || grp.provider || '|ds=' || grp.ds || '|stale=' || grp.n_stale
       || '|stale_enabled=' || grp.n_stale_enabled || '|null_wm=' || grp.n_null
       || '|max_stale_age_d=' || coalesce(round((extract(epoch FROM (now() - grp.oldest)) / 86400)::numeric, 2)::text, 'none') AS line
FROM grp
WHERE grp.n_stale > 0 OR grp.n_null > 0
ORDER BY grp.provider, grp.ds;

-- stmt4 C1 control: watermark rows of the org and its GitHub / GitLab sources. WANT wm_rows > 0 and github_src > 0.
WITH gate AS MATERIALIZED (
SELECT z.orgs,
       CASE WHEN z.orgs = 1
             AND z.org_heap <= 16777216
             AND z.wm_heap <= 67108864
             AND z.src_heap <= 50331648
             AND z.ds_heap <= 33554432
             AND z.sru_heap <= 1610612736
             AND z.sru_toast <= 17179869184
            THEN 0
            ELSE concat('STOP-GATE stmt4 orgs=', z.orgs, ' org_heap=', z.org_heap, ' wm_heap=', z.wm_heap,
                        ' src_heap=', z.src_heap, ' ds_heap=', z.ds_heap, ' sru_heap=', z.sru_heap,
                        ' sru_toast=', z.sru_toast)::int
       END AS ok
FROM (SELECT CASE WHEN pg_relation_size(to_regclass('public.organizations')) <= 16777216
                  THEN (SELECT count(*) FROM public.organizations o WHERE starts_with(o.id::text, 'f0f0f0f0'))
             END AS orgs,
             pg_relation_size(to_regclass('public.organizations')) AS org_heap,
             pg_relation_size(to_regclass('public.sync_watermarks')) AS wm_heap,
             pg_relation_size(to_regclass('public.integration_sources')) AS src_heap,
             pg_relation_size(to_regclass('public.integration_datasets')) AS ds_heap,
             pg_relation_size(to_regclass('public.sync_run_units')) AS sru_heap,
             (SELECT coalesce(sum(pg_relation_size(c.reltoastrelid)), 0) FROM pg_catalog.pg_class c
              WHERE c.oid = to_regclass('public.sync_run_units') AND c.reltoastrelid <> 0) AS sru_toast) z
),
wm AS MATERIALIZED (
SELECT w.id, w.org_id, w.source_id, w.dataset_key, w.last_synced_at
FROM public.sync_watermarks w
WHERE (SELECT gate.ok FROM gate) = 0
  AND starts_with(w.org_id, 'f0f0f0f0')
),
src AS MATERIALIZED (
SELECT s.org_id, s.external_id, lower(s.provider) AS provider, s.is_enabled
FROM public.integration_sources s
WHERE (SELECT gate.ok FROM gate) = 0
  AND starts_with(s.org_id, 'f0f0f0f0')
)
SELECT 'C1|wm_rows=' || (SELECT count(*) FROM wm)
       || '|wm_null=' || (SELECT count(*) FROM wm WHERE wm.last_synced_at IS NULL)
       || '|wm_stale=' || (SELECT count(*) FROM wm WHERE wm.last_synced_at < now() - interval '3 days')
       || '|github_src=' || (SELECT count(*) FROM src WHERE src.provider = 'github')
       || '|gitlab_src=' || (SELECT count(*) FROM src WHERE src.provider = 'gitlab') AS line;

ROLLBACK;
`

type formExec14919Piece struct {
	id, text string
}

// formExec14919Pieces splits the FORM as psql runs it: a statement ends at a SQL line (not a "--" comment line) that
// ends with ";". A data statement is named by its first comment line "-- stmtN "; BEGIN and ROLLBACK by their own word.
func formExec14919Pieces(t *testing.T, text string) []formExec14919Piece {
	t.Helper()
	statementID := regexp.MustCompile(`^stmt[0-4]$`)
	var pieces []formExec14919Piece
	seen := map[string]bool{}
	var current []string
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "--") || !strings.HasSuffix(strings.TrimRight(line, " "), ";") {
			current = append(current, line)
			continue
		}
		current = append(current, strings.TrimSuffix(strings.TrimRight(line, " "), ";"))
		statement := strings.TrimSpace(strings.Join(current, "\n"))
		current = nil
		id := ""
		for _, line := range strings.Split(statement, "\n") {
			if fields := strings.Fields(line); strings.HasPrefix(line, "--") && id == "" && len(fields) > 1 && statementID.MatchString(fields[1]) {
				id = fields[1]
			}
		}
		sqlText := strings.TrimSpace(formExec14919SQLLines(statement))
		switch {
		case strings.HasPrefix(sqlText, "BEGIN "):
			id = "BEGIN"
		case sqlText == "ROLLBACK":
			id = "ROLLBACK"
		}
		if id == "" || seen[id] {
			t.Fatalf("a piece with no id, or id %q twice:\n%s", id, statement)
		}
		seen[id] = true
		pieces = append(pieces, formExec14919Piece{id: id, text: statement})
	}
	if strings.TrimSpace(formExec14919SQLLines(strings.Join(current, "\n"))) != "" {
		t.Fatalf("SQL after the last statement:\n%s", strings.Join(current, "\n"))
	}
	return pieces
}

// formExec14919SQLLines is the SQL of a piece without its comment lines.
func formExec14919SQLLines(text string) string {
	var out strings.Builder
	for _, line := range strings.Split(text, "\n") {
		if !strings.HasPrefix(line, "--") {
			out.WriteString(line + "\n")
		}
	}
	return out.String()
}

// formExec14919Lines runs one statement and returns its one text column, row by row. A NULL line fails the scan.
func formExec14919Lines(ctx context.Context, conn *pgx.Conn, statement string) ([]string, error) {
	rows, err := conn.Query(ctx, statement)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			return nil, err
		}
		lines = append(lines, line)
	}
	return lines, rows.Err()
}

// formExec14919Run runs the pieces in order in one transaction, as pm runs the file. replaceID/from/to change one
// statement in a test copy (every occurrence of from, which must occur). It returns the lines by id, or the first
// error (then the transaction is rolled back, as ON_ERROR_STOP ends the file).
func formExec14919Run(ctx context.Context, t *testing.T, conn *pgx.Conn, pieces []formExec14919Piece, replaceID, from, to string) (map[string][]string, error) {
	t.Helper()
	results := map[string][]string{}
	for _, piece := range pieces {
		text := piece.text
		if piece.id == replaceID {
			if !strings.Contains(text, from) {
				t.Fatalf("%s does not hold %q", piece.id, from)
			}
			text = strings.ReplaceAll(text, from, to)
		}
		if piece.id == "BEGIN" || piece.id == "ROLLBACK" {
			if _, err := conn.Exec(ctx, text); err != nil {
				t.Fatalf("%s: %v", piece.id, err)
			}
			continue
		}
		lines, err := formExec14919Lines(ctx, conn, text)
		if err != nil {
			if _, rollbackErr := conn.Exec(ctx, "ROLLBACK"); rollbackErr != nil {
				t.Fatalf("ROLLBACK after %s: %v", piece.id, rollbackErr)
			}
			return results, fmt.Errorf("%s: %w", piece.id, err)
		}
		results[piece.id] = lines
	}
	return results, nil
}

// formExec14919PlanScans reads an EXPLAIN (ANALYZE, FORMAT JSON) plan (run by the TEST only, never by the FORM) and
// returns, per table: [0] its scan nodes, [1] their largest actual loop count, [2] the nodes with no ancestor that
// holds a One-Time Filter (the gate qual).
func formExec14919PlanScans(t *testing.T, raw []byte) map[string][3]float64 {
	t.Helper()
	var plans []map[string]any
	if err := json.Unmarshal(raw, &plans); err != nil {
		t.Fatalf("plan: %v", err)
	}
	out := map[string][3]float64{}
	var walk func(node map[string]any, gated bool)
	walk = func(node map[string]any, gated bool) {
		if _, ok := node["One-Time Filter"]; ok {
			gated = true
		}
		if relation, ok := node["Relation Name"].(string); ok {
			loops, _ := node["Actual Loops"].(float64)
			seen := out[relation]
			seen[0]++
			if loops > seen[1] {
				seen[1] = loops
			}
			if !gated {
				seen[2]++
			}
			out[relation] = seen
		}
		children, _ := node["Plans"].([]any)
		for _, child := range children {
			if c, ok := child.(map[string]any); ok {
				walk(c, gated)
			}
		}
	}
	for _, plan := range plans {
		if root, ok := plan["Plan"].(map[string]any); ok {
			walk(root, false)
		}
	}
	return out
}

// formExec14919Verbs lists the write and session verbs in SQL as whole words, any case, outside quoted literals: a json
// key such as 'inventory_truncated' or a column such as updated_at is not a verb.
func formExec14919Verbs(sql string) []string {
	literals := regexp.MustCompile(`'[^']*'`)
	verbs := regexp.MustCompile(`(?i)\b(SET|INSERT|UPDATE|DELETE|MERGE|EXPLAIN|COPY|CREATE|DROP|ALTER|TRUNCATE|GRANT|REVOKE|VACUUM|ANALYZE|LOCK|CALL)\b`)
	return verbs.FindAllString(literals.ReplaceAllString(sql, "''"), -1)
}

// TestFormExec14919WatermarkReadListsTheStaleTestOpsUnits. Synthetic org f0f0f0f0-..., other org e0e0e0e0-....
// Org sources: A github acme/stale-a (cicd 10 d, tests 9 d; 30 terminal cicd units, one running, one tests unit, one prs
// unit), B github acme/edge-old (cicd 3 d 10 min), C github acme/edge-new (cicd 2 d 23 h 50 min), D github acme/fresh
// (cicd 1 d, tests NULL), E github acme/prs-only (prs 7 d), F gitlab 4242 (disabled, cicd 8 d), H jira JIRA-1 (cicd
// 6 d); a watermark acme/gone (cicd 5 d) with no source. Other org: G github acme/stale-a (cicd 20 d) with two units,
// one with a TOASTed result; A's rank-6 cicd unit holds a TOASTed result too (the detoast gate reads it). A's units hold a json result with a stored NUL escape and a fake secret, a failure document
// with the secret, codes outside the vocabulary, and provider ids.
func TestFormExec14919WatermarkReadListsTheStaleTestOpsUnits(t *testing.T) {
	ctx := context.Background()
	db := startDatabase(t)
	conn := db.conn

	sum := sha256.Sum256([]byte(formExec14919SQL))
	if got := hex.EncodeToString(sum[:]); got != formExec14919SHA256 {
		t.Fatalf("sha256 of the embedded text = %s, want %s (FORM-14919-3.f0.pg.sql)", got, formExec14919SHA256)
	}
	const prefix = "f0f0f0f0"
	pieces := formExec14919Pieces(t, formExec14919SQL)
	var ids []string
	sqlAll := ""
	for _, piece := range pieces {
		ids = append(ids, piece.id)
		sqlLines := formExec14919SQLLines(piece.text)
		sqlAll += sqlLines
		if prefixes, filters := strings.Count(sqlLines, "'"+prefix+"'"), strings.Count(sqlLines, "starts_with("); prefixes != filters {
			t.Errorf("%s: %d org prefix(es) for %d starts_with filter(s)", piece.id, prefixes, filters)
		}
		if verbs := formExec14919Verbs(sqlLines); len(verbs) != 0 {
			t.Errorf("%s holds the verb(s) %v", piece.id, verbs)
		}
		if !strings.HasPrefix(piece.id, "stmt") {
			continue
		}
		if !strings.Contains(sqlLines, "'STOP-GATE "+piece.id+" orgs='") {
			t.Errorf("%s: no gate of its own", piece.id)
		}
		for _, table := range []string{"public.sync_run_units u", "public.sync_watermarks w", "public.integration_sources s", "public.integration_datasets d"} {
			if n := strings.Count(sqlLines, "FROM "+table); n > 1 {
				t.Errorf("%s reads %s %d times", piece.id, table, n)
			}
		}
	}
	if got := strings.Join(ids, ","); got != "BEGIN,stmt0,stmt1,stmt2,stmt3,stmt4,ROLLBACK" {
		t.Fatalf("pieces = %s", got)
	}
	// The verb guard itself: key and column names that hold a verb's letters pass, planted verbs fail.
	for _, clean := range []string{"SELECT 'x' AS inventory_truncated, r.inventory_truncated, t.updated_at FROM t", "SELECT 'TRUNCATE x; DELETE' AS line", "SELECT t.rj -> 'inventory_truncated' FROM t"} {
		if verbs := formExec14919Verbs(clean); len(verbs) != 0 {
			t.Errorf("verb guard: %q reads as holding %v", clean, verbs)
		}
	}
	for _, planted := range []string{"TRUNCATE x", "truncate x", "SELECT 1;\nDELETE FROM x", "SET LOCAL statement_timeout = 0", "UPDATE x SET y = 1"} {
		if verbs := formExec14919Verbs(planted); len(verbs) == 0 {
			t.Errorf("verb guard: planted %q passes", planted)
		}
	}
	literals := strings.Count(sqlAll, "'[]'::jsonb") + strings.Count(sqlAll, "'{}'::jsonb")
	if casts := strings.Count(sqlAll, "::jsonb"); casts != literals+1 {
		t.Errorf("%d jsonb casts, want the %d literals and ONE guarded cast", casts, literals)
	}
	if !strings.Contains(sqlAll, "WHEN pg_input_is_valid(r.result::text, 'jsonb') THEN r.result::jsonb END") {
		t.Error("the result cast is not behind the pg_input_is_valid guard")
	}

	const org, other = prefix + "-1491-4000-8000-000000000001", "e0e0e0e0-1491-4000-8000-000000000002"
	const secret = "zz9-fake-secret-token-zz9"
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := conn.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	uid := func(kind string, n int) string { return fmt.Sprintf("%s%06x-1491-4000-8000-%012x", kind, n, n) }
	for _, o := range []string{org, other} {
		exec(`INSERT INTO organizations (id, slug, name, tier, is_active, created_at, updated_at)
VALUES ($1::uuid, 'org-' || $1::text, 'org', 'enterprise', true, now(), now())`, o)
	}
	integration := func(n int, orgID, provider string) {
		exec(`INSERT INTO integrations (id, org_id, provider, name, config, is_active, created_at, updated_at)
VALUES ($1::uuid, $2, $3, 'fx', '{}'::json, true, now(), now())`, uid("1a", n), orgID, provider)
	}
	datasets := 0
	dataset := func(integrationN int, orgID, key string, reason any) {
		datasets++
		exec(`INSERT INTO integration_datasets (id, org_id, integration_id, dataset_key, is_enabled, options, unavailable_reason)
VALUES ($1::uuid, $2, $3::uuid, $4, true, '{}'::json, $5::text)`, uid("da", datasets), orgID, uid("1a", integrationN), key, reason)
	}
	source := func(n, integrationN int, orgID, provider, externalID string, enabled bool) {
		exec(`INSERT INTO integration_sources (id, org_id, integration_id, provider, source_type, external_id, name, full_name, metadata, is_enabled, discovered_at, last_seen_at)
VALUES ($1::uuid, $2, $3::uuid, $4, 'repo', $5, $5, $5, '{}'::json, $6, now(), now())`, uid("5a", n), orgID, uid("1a", integrationN), provider, externalID, enabled)
	}
	watermarks := 0
	watermark := func(orgID, sourceKey, key string, age any) {
		watermarks++
		exec(`INSERT INTO sync_watermarks (id, org_id, repo_id, target, source_id, dataset_key, last_synced_at, updated_at)
VALUES ($1::uuid, $2, $3, $4, $3, $4, now() - $5::text::interval, now())`, uid("c0", watermarks), orgID, sourceKey, key, age)
	}
	run := func(n, integrationN int, orgID string) {
		exec(`INSERT INTO sync_runs (id, org_id, integration_id, triggered_by, mode, status, total_units, completed_units, failed_units, created_at)
VALUES ($1::uuid, $2, $3::uuid, 'schedule', 'incremental', 'running', 0, 0, 0, now())`, uid("7b", n), orgID, uid("1a", integrationN))
	}
	// One base instant for every unit, so units of one window hold the same since_at (the walk count reads equality).
	var base string
	if err := conn.QueryRow(ctx, `SELECT now()::text`).Scan(&base); err != nil {
		t.Fatal(err)
	}
	unit := func(n, sourceN, integrationN, runN int, orgID, key, status string, hours int, since string, errText, result any) {
		exec(`INSERT INTO sync_run_units (id, org_id, sync_run_id, integration_id, source_id, provider, dataset_key, cost_class, mode, since_at, before_at, status, attempts, duration_seconds, error, result, created_at, updated_at)
VALUES ($1::uuid, $2, $3::uuid, $4::uuid, $5::uuid, 'github', $6, 'heavy', 'incremental', $12::text::timestamptz - $7::text::interval, $12::text::timestamptz - interval '1 hour', $8, 1, 60, $9::text, $10::text::json, $12::text::timestamptz - $11::text::interval, $12::text::timestamptz - $11::text::interval)`,
			uid("b1", n), orgID, uid("7b", runN), uid("1a", integrationN), uid("5a", sourceN), key, since, status, errText, result, fmt.Sprintf("%d hours", hours), base)
	}
	integration(1, org, "github")
	integration(2, org, "gitlab")
	integration(3, other, "github")
	integration(4, org, "jira")
	dataset(1, org, "cicd", "needs_attention:provider_unit_exhausted")
	dataset(1, org, "tests", "provider_dataset_unavailable")
	dataset(1, org, "prs", "provider_dataset_unavailable")
	dataset(2, org, "cicd", "Weird Reason")
	dataset(3, other, "cicd", nil)
	source(1, 1, org, "github", "acme/stale-a", true)
	source(2, 1, org, "github", "acme/edge-old", true)
	source(3, 1, org, "github", "acme/edge-new", true)
	source(4, 1, org, "github", "acme/fresh", true)
	source(5, 1, org, "github", "acme/prs-only", true)
	source(6, 2, org, "gitlab", "4242", false)
	source(7, 3, other, "github", "acme/stale-a", true)
	source(8, 4, org, "jira", "JIRA-1", true)
	watermark(org, "acme/stale-a", "cicd", "10 days")
	watermark(org, "acme/stale-a", "tests", "9 days")
	watermark(org, "acme/edge-old", "cicd", "3 days 10 minutes")
	watermark(org, "acme/edge-new", "cicd", "2 days 23 hours 50 minutes")
	watermark(org, "acme/fresh", "cicd", "1 day")
	watermark(org, "acme/fresh", "tests", nil)
	watermark(org, "acme/prs-only", "prs", "7 days")
	watermark(org, "4242", "cicd", "8 days")
	watermark(org, "acme/gone", "cicd", "5 days")
	watermark(org, "JIRA-1", "cicd", "6 days")
	watermark(other, "acme/stale-a", "cicd", "20 days")
	run(1, 1, org)
	run(2, 3, other)
	// Provider ids and names in the markers, a NUL escape the json type stores and jsonb refuses (22P05) next to a
	// fake secret, a failure document with the secret, and codes outside the vocabulary: none of their text may reach
	// any output or error of the FORM.
	const unavailable = `{"reports_complete": false, "reports_skipped": 2, "incomplete": [{"component": "report_member", "cause": "artifact_unavailable", "count": 2}], "skipped_artifacts": [{"run_id": "99887766", "artifact_id": "55443322", "name": "junit-a", "cause": "artifact_unavailable"}, {"run_id": "99887767", "artifact_id": "55443323", "name": "junit-b", "cause": "artifact_unavailable"}], "skipped_artifacts_overflow": 0, "skipped_artifact_cause_count": {"artifact_unavailable": 2}, "skipped_artifact_cause_overflow": {"artifact_unavailable": false}, "pipeline_runs_synced": 40, "test_cases_synced": 9000, "open_runs_reread": 3, "open_runs_cap_reached": false}`
	const nul = `{"reports_complete": true, "x": "\u0000", "token": "` + secret + `"}`
	const failure = `{"error_category": "report_cap", "cause_class": "Bad Class!", "cause_detail": {"text": "` + secret + `"}}`
	const odd = `{"reports_complete": false, "incomplete": [{"component": "run_inventory", "cause": "page_budget_exhausted", "count": 1}, {"component": "report_member", "cause": "Bad Cause!", "count": 1}], "skipped_artifacts": [], "skipped_artifacts_overflow": 3, "skipped_artifact_cause_count": {"Bad Cause!": 1}, "pipeline_runs_synced": 0, "test_cases_synced": 0, "open_runs_reread": 0, "open_runs_cap_reached": true}`
	const complete = `{"reports_complete": true, "incomplete": [], "skipped_artifacts": [], "skipped_artifacts_overflow": 0, "skipped_artifact_cause_count": {}, "pipeline_runs_synced": 2, "test_cases_synced": 10, "open_runs_reread": 0, "open_runs_cap_reached": false}`
	const gitlab = `{"reports_complete": false, "inventory_truncated": ["pipelines"], "skipped_items": [{"run_id": 99887768, "component": "junit", "cap_bytes": 1}], "skipped_items_overflow": 0, "pipeline_runs_synced": 5, "test_cases_synced": 50}`
	unit(1, 1, 1, 1, org, "cicd", "success", 2, "10 days", nil, unavailable)
	unit(2, 1, 1, 1, org, "cicd", "success", 4, "10 days", nil, nul)
	unit(3, 1, 1, 1, org, "cicd", "failed", 6, "10 days", secret+" at https://example.invalid/?sig=zz9", failure)
	unit(4, 1, 1, 1, org, "cicd", "running", 8, "10 days", nil, nil)
	unit(5, 1, 1, 1, org, "cicd", "success", 10, "11 days", nil, odd)
	for r := 5; r <= 30; r++ {
		unit(r+1, 1, 1, 1, org, "cicd", "success", 2*r+2, "12 days", nil, complete)
	}
	unit(32, 1, 1, 1, org, "tests", "success", 5, "9 days", nil, complete)
	unit(33, 1, 1, 1, org, "prs", "success", 1, "10 days", nil, complete)
	unit(34, 2, 1, 1, org, "cicd", "success", 5, "3 days 10 minutes", nil, complete)
	unit(35, 3, 1, 1, org, "cicd", "success", 5, "3 days", nil, complete)
	unit(36, 4, 1, 1, org, "cicd", "success", 5, "3 days", nil, complete)
	unit(37, 6, 2, 1, org, "cicd", "success", 7, "8 days", nil, gitlab)
	unit(38, 7, 3, 2, other, "cicd", "success", 1, "20 days", nil, unavailable)
	unit(39, 7, 3, 2, other, "cicd", "success", 2, "20 days", nil, complete)
	// A result past the TOAST threshold (128,000 hex chars), so the TOAST size the gate reads is not 0.
	exec(`UPDATE sync_run_units SET result = json_build_object('reports_complete', true, 'pad', (SELECT string_agg(md5(i::text), '') FROM generate_series(1, 4000) AS i)) WHERE id = $1::uuid`, uid("b1", 39))
	// The same pad on A's rank-6 unit (in the scanned org, inside the newest 24): its printed line stays the complete one.
	exec(`UPDATE sync_run_units SET result = ($2::text::jsonb || jsonb_build_object('pad', (SELECT string_agg(md5(i::text), '') FROM generate_series(1, 4000) AS i)))::json WHERE id = $1::uuid`, uid("b1", 7), complete)
	var toasted int
	if err := conn.QueryRow(ctx, `SELECT pg_column_size(result) FROM sync_run_units WHERE id = $1::uuid`, uid("b1", 7)).Scan(&toasted); err != nil {
		t.Fatal(err)
	}
	t.Logf("rank-6 unit stored result size: %d bytes", toasted)
	if toasted <= 2032 {
		t.Errorf("rank-6 unit stored result size %d, want past the TOAST threshold", toasted)
	}
	for _, table := range []string{"organizations", "integrations", "integration_datasets", "integration_sources", "sync_runs", "sync_watermarks", "sync_run_units"} {
		exec(`ANALYZE ` + table)
	}

	leak := func(label string, results map[string][]string, err error) {
		t.Helper()
		var all strings.Builder
		for _, lines := range results {
			all.WriteString(strings.Join(lines, "\n") + "\n")
		}
		if err != nil {
			all.WriteString(err.Error() + "\n")
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) {
				all.WriteString(pgErr.Detail + "\n" + pgErr.Where + "\n" + pgErr.Hint)
			}
		}
		for _, stored := range []string{secret, "zz9", `\u0000`, "junit", "example.invalid", "acme/", "JIRA-1", "99887766", "55443322", "99887768", "Bad Cause", "Bad Class", "Weird Reason", "c4ca4238a0b9"} {
			if strings.Contains(all.String(), stored) {
				t.Errorf("%s: the output or an error holds stored text %q", label, stored)
			}
		}
	}

	results, err := formExec14919Run(ctx, t, conn, pieces, "", "", "")
	leak("pass", results, err)
	if err != nil {
		t.Fatal(err)
	}
	statements := []string{"stmt0", "stmt1", "stmt2", "stmt3", "stmt4"}
	for _, stmt := range statements {
		for _, line := range results[stmt] {
			t.Logf("FORM-14919-3 %s %s", stmt, line)
		}
	}
	const allNone = "complete=none|incomplete=none|markers=none|markers_overflow=none|cause_count=none|pipelines=none|cases=none|open_reread=none|open_cap=none|trunc=none|items=none|items_overflow=none"
	const completeRest = "complete=true|incomplete=none|markers=0|markers_overflow=0|cause_count=none|pipelines=2|cases=10|open_reread=0|open_cap=false|trunc=none|items=none|items_overflow=none"
	runLine := func(src, key string, k int, unitCut, status, category, causeClass, done, since, span string, walk, blk int, jsonFlag, rest string) string {
		return fmt.Sprintf("RUN|src=%s|ds=%s|k=%d|unit=%s|status=%s|cat=%s|cause_class=%s|done_age_d=%s|since_age_d=%s|before_age_d=0.04|span_h=%s|walk=%d|blk=%d|json=%s|%s",
			src, key, k, unitCut, status, category, causeClass, done, since, span, walk, blk, jsonFlag, rest)
	}
	want := map[string][]string{}
	want["stmt0"] = []string{"G0|0|orgs=1"}
	want["stmt1"] = []string{
		"WM|src=5a000001|provider=github|int=1a000001|enabled=1|cicd_age_d=10.00|tests_age_d=9.00|ds_cicd=on|ds_tests=on|unav_cicd=needs_attention:provider_unit_exhausted|unav_tests=provider_dataset_unavailable|stale_sources=3",
		"WM|src=5a000006|provider=gitlab|int=1a000002|enabled=0|cicd_age_d=8.00|tests_age_d=none|ds_cicd=on|ds_tests=none|unav_cicd=other|unav_tests=none|stale_sources=3",
		"WM|src=5a000002|provider=github|int=1a000001|enabled=1|cicd_age_d=3.01|tests_age_d=none|ds_cicd=on|ds_tests=on|unav_cicd=needs_attention:provider_unit_exhausted|unav_tests=provider_dataset_unavailable|stale_sources=3",
	}
	want["stmt2"] = []string{
		runLine("5a000001", "cicd", 1, "b1000001", "success", "none", "none", "0.08", "10.00", "239.0", 3, 0, "ok", "complete=false|incomplete=report_member:artifact_unavailable:2|markers=2|markers_overflow=0|cause_count=artifact_unavailable=2|pipelines=40|cases=9000|open_reread=3|open_cap=false|trunc=none|items=none|items_overflow=none"),
		runLine("5a000001", "cicd", 2, "b1000002", "success", "none", "none", "0.17", "10.00", "239.0", 3, 0, "bad", allNone),
		runLine("5a000001", "cicd", 3, "b1000003", "failed", "report_cap", "other", "0.25", "10.00", "239.0", 3, 0, "ok", allNone),
		runLine("5a000001", "cicd", 4, "b1000005", "success", "none", "none", "0.42", "11.00", "263.0", 1, 1, "ok", "complete=false|incomplete=run_inventory:page_budget_exhausted:1,report_member:other:1|markers=0|markers_overflow=3|cause_count=other=1|pipelines=0|cases=0|open_reread=0|open_cap=true|trunc=none|items=none|items_overflow=none"),
	}
	for r := 5; r <= 24; r++ {
		hours := 2*r + 2
		want["stmt2"] = append(want["stmt2"], runLine("5a000001", "cicd", r, fmt.Sprintf("b1%06x", r+1), "success", "none", "none", fmt.Sprintf("%.2f", float64(hours)/24), "12.00", "287.0", 20, 0, "ok", completeRest))
	}
	want["stmt2"] = append(want["stmt2"],
		runLine("5a000001", "tests", 1, "b1000020", "success", "none", "none", "0.21", "9.00", "215.0", 1, 0, "ok", completeRest),
		runLine("5a000002", "cicd", 1, "b1000022", "success", "none", "none", "0.21", "3.01", "71.2", 1, 0, "ok", completeRest),
		runLine("5a000006", "cicd", 1, "b1000025", "success", "none", "none", "0.29", "8.00", "191.0", 1, 0, "ok", "complete=false|incomplete=none|markers=none|markers_overflow=none|cause_count=none|pipelines=5|cases=50|open_reread=none|open_cap=none|trunc=pipelines|items=1|items_overflow=0"),
	)
	want["stmt3"] = []string{
		"ALL|provider=github|ds=cicd|stale=2|stale_enabled=2|null_wm=0|max_stale_age_d=10.00",
		"ALL|provider=github|ds=prs|stale=1|stale_enabled=1|null_wm=0|max_stale_age_d=7.00",
		"ALL|provider=github|ds=tests|stale=1|stale_enabled=1|null_wm=1|max_stale_age_d=9.00",
		"ALL|provider=gitlab|ds=cicd|stale=1|stale_enabled=0|null_wm=0|max_stale_age_d=8.00",
		"ALL|provider=jira|ds=cicd|stale=1|stale_enabled=1|null_wm=0|max_stale_age_d=6.00",
		"ALL|provider=none|ds=cicd|stale=1|stale_enabled=0|null_wm=0|max_stale_age_d=5.00",
	}
	want["stmt4"] = []string{"C1|wm_rows=10|wm_null=1|wm_stale=7|github_src=5|gitlab_src=1"}
	for _, stmt := range statements {
		if got, w := strings.Join(results[stmt], "\n"), strings.Join(want[stmt], "\n"); got != w {
			t.Errorf("%s =\n%s\nwant\n%s", stmt, got, w)
		}
	}

	// Mutation cells on the same rows: each changes its statement's lines.
	for _, mutant := range []struct {
		name, id, from, to string
	}{
		{"stmt1-other-org", "stmt1", prefix, "e0e0e0e0"},
		{"stmt1-fresh-counts", "stmt1", "interval '3 days'", "interval '0 days'"},
		{"stmt1-edge-old-side", "stmt1", "interval '3 days'", "interval '3 days 20 minutes'"},
		{"stmt1-edge-new-side", "stmt1", "interval '3 days'", "interval '2 days 23 hours 40 minutes'"},
		{"stmt1-any-provider", "stmt1", "\n  AND lower(s.provider) IN ('github', 'gitlab')", ""},
		{"stmt1-key-kind", "stmt1", "wm.source_id = src.external_id", "wm.source_id = src.id::text"},
		{"stmt1-dataset-key-kind", "stmt1", "ds.integration_id = t.integration_id", "ds.integration_id = t.id"},
		{"stmt2-other-org", "stmt2", prefix, "e0e0e0e0"},
		{"stmt2-fresh-counts", "stmt2", "interval '3 days'", "interval '0 days'"},
		{"stmt2-more-rows", "stmt2", "r.k <= 24", "r.k <= 30"},
		{"stmt2-any-dataset", "stmt2", "\n  AND u.dataset_key IN ('cicd', 'tests')", ""},
		{"stmt2-any-status", "stmt2", "\n  AND u.status IN ('success', 'failed')", ""},
		{"stmt2-key-kind", "stmt2", "u.source_id = ANY", "u.integration_id = ANY"},
		{"stmt2-walk-whole-window", "stmt2", "PARTITION BY n.source_id, n.dataset_key, n.since_at, n.isl", "PARTITION BY n.source_id, n.dataset_key"},
		{"stmt2-blk-other-cause", "stmt2", "b.v ->> 'cause' = 'page_budget_exhausted'", "b.v ->> 'cause' = 'listing_saturated'"},
		{"stmt3-other-org", "stmt3", prefix, "e0e0e0e0"},
		{"stmt3-fresh-counts", "stmt3", "interval '3 days'", "interval '0 days'"},
		{"stmt3-key-kind", "stmt3", "src.external_id = wm.source_id", "src.external_id = wm.id::text"},
		{"stmt4-other-org", "stmt4", prefix, "e0e0e0e0"},
		{"stmt4-fresh-counts", "stmt4", "interval '3 days'", "interval '0 days'"},
	} {
		mutated, err := formExec14919Run(ctx, t, conn, pieces, mutant.id, mutant.from, mutant.to)
		leak("MUTANT "+mutant.name, mutated, err)
		if err != nil {
			t.Fatalf("MUTANT %s: %v", mutant.name, err)
		}
		before, after := strings.Join(results[mutant.id], "\n"), strings.Join(mutated[mutant.id], "\n")
		t.Logf("MUTANT %s: %s =\n%s", mutant.name, mutant.id, after)
		if after == before {
			t.Errorf("MUTANT %s SURVIVED", mutant.name)
		}
	}

	// The jsonb cast without the guard errors on the stored NUL (22P05): the rows hold what the guard exists for.
	if _, err := formExec14919Run(ctx, t, conn, pieces, "stmt2", "CASE WHEN r.result IS NULL THEN NULL WHEN pg_input_is_valid(r.result::text, 'jsonb') THEN r.result::jsonb END", "r.result::jsonb"); err == nil {
		t.Error("MUTANT unguarded-json-cast: no error, want 22P05")
	} else {
		var castErr *pgconn.PgError
		if !errors.As(err, &castErr) || castErr.Code != "22P05" {
			t.Errorf("MUTANT unguarded-json-cast: err = %v, want 22P05", err)
		} else {
			t.Logf("MUTANT unguarded-json-cast: fired %s", castErr.Code)
		}
	}

	// Each gate fires in its own statement: every cap literal set to -1 in a test copy of that statement, and a prefix
	// that names no organization. WANT the named cast error 22P02 "STOP-GATE stmtN orgs=..." before that statement
	// returns a line; its text holds sizes and the org count only.
	toastSize := regexp.MustCompile(`sru_toast=([0-9]+)`)
	for _, stmt := range statements {
		for _, cell := range []struct{ from, to, want string }{
			{"16777216", "-1", "org_heap="},
			{"67108864", "-1", "wm_heap="},
			{"50331648", "-1", "src_heap="},
			{"33554432", "-1", "ds_heap="},
			{"1610612736", "-1", "sru_heap="},
			{"17179869184", "-1", "sru_toast="},
			{"starts_with(o.id::text, '" + prefix + "')", "starts_with(o.id::text, 'f0f0f0f1')", "orgs=0 "},
		} {
			fired, err := formExec14919Run(ctx, t, conn, pieces, stmt, cell.from, cell.to)
			leak("GATE "+stmt+" "+cell.from, fired, err)
			var pgErr *pgconn.PgError
			if err == nil || !errors.As(err, &pgErr) || pgErr.Code != "22P02" || !strings.Contains(pgErr.Message, "STOP-GATE "+stmt+" orgs=") || !strings.Contains(pgErr.Message, cell.want) {
				t.Errorf("GATE %s %s -> %s: err = %v, want 22P02 STOP-GATE %s with %q", stmt, cell.from, cell.to, err, stmt, cell.want)
				continue
			}
			if _, ran := fired[stmt]; ran {
				t.Errorf("GATE %s %s: the statement returned lines", stmt, cell.from)
			}
			if match := toastSize.FindStringSubmatch(pgErr.Message); match == nil || match[1] == "0" {
				t.Errorf("GATE %s %s: the TOAST size read is %v, want > 0", stmt, cell.from, match)
			}
			t.Logf("GATE %s %s -> %s: fired: %s", stmt, cell.from, cell.to, pgErr.Message)
		}
	}

	// The stmt2 detoast gate: each of its caps set to -1 in a test copy fires 22P02 "STOP-GATE stmt2 detoast sum=..."
	// before stmt2 returns a line (and before any result is read); its text holds the stored sizes only.
	detoastSizes := regexp.MustCompile(`detoast sum=([0-9]+) max=([0-9]+)`)
	for _, cell := range []struct{ from, to string }{
		{"z.s <= 12582912", "z.s <= -1"},
		{"z.m <= 1048576", "z.m <= -1"},
	} {
		fired, err := formExec14919Run(ctx, t, conn, pieces, "stmt2", cell.from, cell.to)
		leak("DETOAST "+cell.from, fired, err)
		var pgErr *pgconn.PgError
		if err == nil || !errors.As(err, &pgErr) || pgErr.Code != "22P02" || !strings.Contains(pgErr.Message, "STOP-GATE stmt2 detoast sum=") {
			t.Errorf("DETOAST %s -> %s: err = %v, want 22P02 STOP-GATE stmt2 detoast", cell.from, cell.to, err)
			continue
		}
		if _, ran := fired["stmt2"]; ran {
			t.Errorf("DETOAST %s: stmt2 returned lines", cell.from)
		}
		if match := detoastSizes.FindStringSubmatch(pgErr.Message); match == nil || len(match[2]) < 4 {
			t.Errorf("DETOAST %s: the sizes read are %v, want the TOASTed row's stored size (>= 1000 bytes) as max", cell.from, match)
		}
		t.Logf("DETOAST %s -> %s: fired: %s", cell.from, cell.to, pgErr.Message)
	}

	// Pass path: each statement reads every data table with at most ONE scan node of at most one loop, and each such
	// scan sits under the gate's One-Time Filter. EXPLAIN ANALYZE runs in this TEST only.
	for _, piece := range pieces {
		if !strings.HasPrefix(piece.id, "stmt") {
			continue
		}
		var raw []byte
		if err := conn.QueryRow(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+formExec14919SQLLines(piece.text)).Scan(&raw); err != nil {
			t.Fatalf("%s explain: %v", piece.id, err)
		}
		for table, seen := range formExec14919PlanScans(t, raw) {
			t.Logf("%s plan: %s scanned by %v node(s), max loops %v, ungated %v", piece.id, table, seen[0], seen[1], seen[2])
			switch table {
			case "sync_run_units", "sync_watermarks", "integration_sources", "integration_datasets":
				if seen[0] != 1 || seen[1] > 1 || seen[2] != 0 {
					t.Errorf("%s reads %s with %v scan node(s), up to %v loops, %v ungated: want one gated scan of at most one loop", piece.id, table, seen[0], seen[1], seen[2])
				}
			}
		}
	}

	// The smallest sync_run_units tuple at the head schema (every NOT NULL text empty, every nullable column NULL):
	// the work math bounds the table at 64 rows per heap page.
	exec(`CREATE TEMP TABLE formexec14919_min (LIKE public.sync_run_units INCLUDING DEFAULTS)`)
	exec(`INSERT INTO formexec14919_min (id, org_id, sync_run_id, integration_id, source_id, provider, dataset_key, cost_class, mode, status, attempts, created_at, updated_at)
SELECT gen_random_uuid(), '', gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), '', '', '', '', '', 0, now(), now() FROM generate_series(1, 5000)`)
	var perPage int
	if err := conn.QueryRow(ctx, `SELECT max(b.n)::int FROM (SELECT (ctid::text::point)[0] AS block, count(*) AS n FROM formexec14919_min GROUP BY 1) AS b`).Scan(&perPage); err != nil {
		t.Fatal(err)
	}
	t.Logf("smallest sync_run_units tuple: %d rows per heap page", perPage)
	if perPage > 64 {
		t.Errorf("%d sync_run_units rows fit one heap page, the work math bounds 64", perPage)
	}
}
