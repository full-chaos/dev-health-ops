-- Read of the ask_dev grants that migration 0171 copied on prod (CHAOS-14922). READ ONLY, one REPEATABLE READ transaction, ends
-- ROLLBACK, no SET, writes and removes nothing. It runs only after revision 0171: every statement that needs the copy time stops
-- without the 0171 row of the migration ledger public.dho_chain_applied.
--
-- T is the applied_at of the 0171 ledger row. The migrator writes that row with the default now() in the same transaction that
-- applies 0171 (sql/0163: applied_at DEFAULT now(); apply.go recordLedger), so T is the now() of 0171 itself. No time literal.
-- What 0171 wrote (sql/0171_copy_legacy_ask_dev_grant_to_ask_dev.sql):
--   override rows: an ask_dev row that copies is_enabled, expires_at, config, reason, created_by, updated_by, created_at and
--     updated_at from the organization's agent_context_runtime row (the copy, and the deny mirror with is_enabled false). Match:
--     the same organization, the ask_dev row equal to the legacy row on all of those columns (config by md5 of its text). 0171 is
--     the only writer that copies created_at and updated_at; a later write moves updated_at, so that row drops out.
--   license JSON: ask_dev = the legacy value, updated_at = now(). Match: both keys, equal json text, updated_at = T.
--   bundles: ask_dev added beside the legacy key, updated_at = now(). Match: both keys, updated_at = T.
-- A license or bundle that held both keys before 0171, or that a later write changed, is not a copy: it is counted in the INFO
-- columns license_both_keys_not_t and bundle_both_keys_not_t, never listed as a copy.
--
-- Output: one text column "line" per row, "KIND|key=value|...". Org id and bundle id cut to 8 hex; times in UTC to the second;
-- booleans, json types and counts. No full id, no name, no email, no JSON value.
-- ORG-1 exception (as the S0 census and the S3 gate): the copied orgs are not known before the read, so there is no org-prefix filter.
--
-- Every statement starts with its own cost gate over exactly the tables it reads: pg_total_relation_size (metadata, reads no row)
-- of each table at most 32 MiB (33554432), else the cast of a STOP text that holds the measured size s.sz (a value read at run
-- time, so the planner cannot fold it) aborts the transaction. The data is read in a LATERAL under the gate row.
-- Work math (8 KiB pages, at most 4096 pages per table; every multi-use CTE is MATERIALIZED, so each table is read once):
--   stmt0 feature_flags + dho_chain_applied = 8192; stmt1 feature_flags = 4096; stmt2 feature_flags + org_feature_overrides = 8192;
--   stmt3 org_licenses + dho_chain_applied = 8192; stmt4 feature_bundles + plan_feature_bundles + dho_chain_applied = 12288;
--   stmt5 feature_flags + org_feature_overrides + org_licenses + feature_bundles + dho_chain_applied = 20480 pages (160 MiB).
--
-- NUL guard: features_override and features are type json and are never cast to jsonb. A stored NUL escape (strpos on the text,
-- the census guard) puts the row in kind 'nul': counted, never parsed. config is compared as md5(config::text), with no parse.
--
-- Venue and role: the venue of the 0171 read-back: the PRIMARY Postgres (not a replica), database devhealth, the role
-- that read dho_chain_applied there. Another role gets "permission denied" on dho_chain_applied (0163 grants no application role)
-- = STOP. The full run line is on the run card, not here.
-- Run flags: psql -X -q -A -F"|" -v ON_ERROR_STOP=1 -f - (one call, one snapshot). Print shape per statement: the header line
-- "line", the data lines, then "(1 row)" or "(N rows)". The WANT lines are on the run card.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
-- stmt0 G0: the cost gate, the 0171 ledger row and both flag rows. WANT G0|cost_gate_ok=0.
WITH gate AS MATERIALIZED (
  SELECT s.sz, CASE WHEN s.sz > 33554432 THEN ('STOP-COST-GATE stmt0 bytes=' || s.sz::text)::int ELSE 0 END AS ok
  FROM (SELECT greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass), pg_total_relation_size('public.org_licenses'::regclass), pg_total_relation_size('public.feature_bundles'::regclass), pg_total_relation_size('public.plan_feature_bundles'::regclass), pg_total_relation_size('public.dho_chain_applied'::regclass)) AS sz) s),
m AS MATERIALIZED (
  SELECT count(*) AS n FROM gate CROSS JOIN LATERAL (SELECT 1 FROM public.dho_chain_applied d WHERE gate.ok = 0 AND d.revision = '0171') x),
f AS MATERIALIZED (
  SELECT count(*) AS n FROM gate CROSS JOIN LATERAL (SELECT 1 FROM public.feature_flags f
    WHERE gate.ok = 0 AND f.key IN ('agent_context_runtime', 'ask_dev')) x),
gm AS MATERIALIZED (
  SELECT CASE WHEN m.n = 1 AND f.n = 2 THEN 0 ELSE ('STOP-G stmt0 m0171=' || m.n || ' flags=' || f.n)::int END AS ok FROM m CROSS JOIN f)
SELECT 'G0|cost_gate_ok=' || gm.ok AS line FROM gm;
-- stmt1 F: control, both flag rows. WANT F|flag_rows=2|rows_two=true.
WITH gate AS MATERIALIZED (
  SELECT s.sz, CASE WHEN s.sz > 33554432 THEN ('STOP-COST-GATE stmt1 bytes=' || s.sz::text)::int ELSE 0 END AS ok
  FROM (SELECT greatest(pg_total_relation_size('public.feature_flags'::regclass)) AS sz) s)
SELECT 'F|flag_rows=' || count(*) || '|rows_two=' || (count(*) = 2) AS line
FROM gate CROSS JOIN LATERAL (SELECT f.key FROM public.feature_flags f WHERE gate.ok = 0 AND f.key IN ('agent_context_runtime', 'ask_dev')) f;
-- stmt2 OV: one line per ask_dev override row that 0171 copied (kind copy_allow, or copy_deny_or_mirror for is_enabled false).
WITH gate AS MATERIALIZED (
  SELECT s.sz, CASE WHEN s.sz > 33554432 THEN ('STOP-COST-GATE stmt2 bytes=' || s.sz::text)::int ELSE 0 END AS ok
  FROM (SELECT greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass)) AS sz) s),
flags AS MATERIALIZED (
  SELECT f.key, f.id FROM gate CROSS JOIN LATERAL (SELECT f.key, f.id FROM public.feature_flags f
    WHERE gate.ok = 0 AND f.key IN ('agent_context_runtime', 'ask_dev')) f),
ov AS MATERIALIZED (
  SELECT o.org_id, fl.key, o.is_enabled, o.expires_at, md5(coalesce(o.config::text, '')) AS cfg, o.reason, o.created_by, o.updated_by,
    o.created_at, o.updated_at
  FROM gate CROSS JOIN LATERAL (SELECT o.* FROM public.org_feature_overrides o WHERE gate.ok = 0) o JOIN flags fl ON fl.id = o.feature_id)
SELECT 'OV|org8=' || left(a.org_id::text, 8)
  || '|kind=' || CASE WHEN a.is_enabled THEN 'copy_allow' ELSE 'copy_deny_or_mirror' END
  || '|ask_is_enabled=' || a.is_enabled || '|legacy_is_enabled=' || l.is_enabled
  || '|expires_at=' || coalesce(to_char(a.expires_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'), '-')
  || '|created_at=' || to_char(a.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') || '|updated_at=' || to_char(a.updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS line
FROM ov a JOIN ov l ON l.org_id = a.org_id AND l.key = 'agent_context_runtime'
WHERE a.key = 'ask_dev' AND a.is_enabled = l.is_enabled AND a.created_at = l.created_at AND a.updated_at = l.updated_at
    AND a.created_by IS NOT DISTINCT FROM l.created_by AND a.updated_by IS NOT DISTINCT FROM l.updated_by
    AND a.reason IS NOT DISTINCT FROM l.reason AND a.expires_at IS NOT DISTINCT FROM l.expires_at AND a.cfg = l.cfg
ORDER BY 1;
-- stmt3 LIC: one line per license whose ask_dev key 0171 copied (both keys, equal json text, updated_at = T).
WITH gate AS MATERIALIZED (
  SELECT s.sz, CASE WHEN s.sz > 33554432 THEN ('STOP-COST-GATE stmt3 bytes=' || s.sz::text)::int ELSE 0 END AS ok
  FROM (SELECT greatest(pg_total_relation_size('public.org_licenses'::regclass), pg_total_relation_size('public.dho_chain_applied'::regclass)) AS sz) s),
t AS MATERIALIZED (
  SELECT d.applied_at FROM gate CROSS JOIN LATERAL (SELECT d.applied_at FROM public.dho_chain_applied d WHERE gate.ok = 0 AND d.revision = '0171') d),
gt AS MATERIALIZED (
  SELECT CASE WHEN c.n = 1 THEN 0 ELSE ('STOP-G stmt3 t_rows=' || c.n)::int END AS ok FROM (SELECT count(*) AS n FROM t) c),
lic0 AS MATERIALIZED (
  SELECT l.org_id, l.managed_by, l.expires_at, l.created_at, l.updated_at, l.features_override AS fo,
    CASE WHEN strpos(l.features_override::text, '\u0000') > 0 THEN 'nul'
         WHEN json_typeof(l.features_override) = 'object' THEN 'object' ELSE 'other' END AS kind
  FROM gt CROSS JOIN LATERAL (SELECT * FROM public.org_licenses l WHERE gt.ok = 0) l),
lic AS MATERIALIZED (
  SELECT org_id, managed_by, expires_at, created_at, updated_at,
    CASE WHEN kind = 'object' THEN fo -> 'agent_context_runtime' END AS v_leg,
    CASE WHEN kind = 'object' THEN fo -> 'ask_dev' END AS v_ask
  FROM lic0)
SELECT 'LIC|org8=' || left(lic.org_id::text, 8) || '|stripe_managed=' || (lic.managed_by = 'stripe')
  || '|ask_json_type=' || json_typeof(lic.v_ask) || '|is_enabled=' || CASE WHEN lic.v_ask IS NULL THEN NULL ELSE NOT (json_typeof(lic.v_ask) = 'null' OR lic.v_ask::text IN ('false', '""')
      OR (json_typeof(lic.v_ask) = 'number' AND lic.v_ask::text ~ '^-?0+(\.0+)?([eE][+-]?[0-9]+)?$')
      OR (json_typeof(lic.v_ask) = 'array' AND lic.v_ask::text ~ '^\[\s*\]$')
      OR (json_typeof(lic.v_ask) = 'object' AND lic.v_ask::text ~ '^\{\s*\}$')) END
  || '|expires_at=' || coalesce(to_char(lic.expires_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'), '-')
  || '|created_at=' || to_char(lic.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') || '|updated_at=' || to_char(lic.updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS line
FROM lic CROSS JOIN t
WHERE lic.v_leg IS NOT NULL AND lic.v_ask IS NOT NULL AND lic.v_ask::text = lic.v_leg::text AND lic.updated_at = t.applied_at
ORDER BY 1;
-- stmt4 BUN: one line per bundle that 0171 changed (both keys, updated_at = T), with its plan link count.
WITH gate AS MATERIALIZED (
  SELECT s.sz, CASE WHEN s.sz > 33554432 THEN ('STOP-COST-GATE stmt4 bytes=' || s.sz::text)::int ELSE 0 END AS ok
  FROM (SELECT greatest(pg_total_relation_size('public.feature_bundles'::regclass), pg_total_relation_size('public.plan_feature_bundles'::regclass), pg_total_relation_size('public.dho_chain_applied'::regclass)) AS sz) s),
t AS MATERIALIZED (
  SELECT d.applied_at FROM gate CROSS JOIN LATERAL (SELECT d.applied_at FROM public.dho_chain_applied d WHERE gate.ok = 0 AND d.revision = '0171') d),
gt AS MATERIALIZED (
  SELECT CASE WHEN c.n = 1 THEN 0 ELSE ('STOP-G stmt4 t_rows=' || c.n)::int END AS ok FROM (SELECT count(*) AS n FROM t) c),
b0 AS MATERIALIZED (
  SELECT b.id, b.created_at, b.updated_at, b.features,
    CASE WHEN strpos(b.features::text, '\u0000') > 0 THEN 'nul' ELSE json_typeof(b.features) END AS kind
  FROM gt CROSS JOIN LATERAL (SELECT * FROM public.feature_bundles b WHERE gt.ok = 0) b),
b AS MATERIALIZED (
  SELECT id, kind, created_at, updated_at,
    CASE kind WHEN 'object' THEN (features -> 'agent_context_runtime') IS NOT NULL
      WHEN 'array' THEN EXISTS (SELECT 1 FROM json_array_elements(features) e WHERE e::text = '"agent_context_runtime"') ELSE false END AS has_leg,
    CASE kind WHEN 'object' THEN (features -> 'ask_dev') IS NOT NULL
      WHEN 'array' THEN EXISTS (SELECT 1 FROM json_array_elements(features) e WHERE e::text = '"ask_dev"') ELSE false END AS has_ask
  FROM b0),
links AS MATERIALIZED (
  SELECT p.bundle_id, count(*) AS plans FROM gt CROSS JOIN LATERAL (SELECT p.bundle_id FROM public.plan_feature_bundles p WHERE gt.ok = 0) p
  GROUP BY p.bundle_id)
SELECT 'BUN|bundle8=' || left(b.id::text, 8) || '|kind=' || b.kind || '|plan_links=' || coalesce(links.plans, 0)
  || '|created_at=' || to_char(b.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') || '|updated_at=' || to_char(b.updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS line
FROM b CROSS JOIN t LEFT JOIN links ON links.bundle_id = b.id
WHERE b.has_leg AND b.has_ask AND b.updated_at = t.applied_at
ORDER BY 1;
-- stmt5 K: the counts per source. copied_orgs = override copies UNION license copies.
WITH gate AS MATERIALIZED (
  SELECT s.sz, CASE WHEN s.sz > 33554432 THEN ('STOP-COST-GATE stmt5 bytes=' || s.sz::text)::int ELSE 0 END AS ok
  FROM (SELECT greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass), pg_total_relation_size('public.org_licenses'::regclass), pg_total_relation_size('public.feature_bundles'::regclass), pg_total_relation_size('public.dho_chain_applied'::regclass)) AS sz) s),
t AS MATERIALIZED (
  SELECT d.applied_at FROM gate CROSS JOIN LATERAL (SELECT d.applied_at FROM public.dho_chain_applied d WHERE gate.ok = 0 AND d.revision = '0171') d),
gt AS MATERIALIZED (
  SELECT CASE WHEN c.n = 1 THEN 0 ELSE ('STOP-G stmt5 t_rows=' || c.n)::int END AS ok FROM (SELECT count(*) AS n FROM t) c),
flags AS MATERIALIZED (
  SELECT f.key, f.id FROM gate CROSS JOIN LATERAL (SELECT f.key, f.id FROM public.feature_flags f
    WHERE gate.ok = 0 AND f.key IN ('agent_context_runtime', 'ask_dev')) f),
ov AS MATERIALIZED (
  SELECT o.org_id, fl.key, o.is_enabled, o.expires_at, md5(coalesce(o.config::text, '')) AS cfg, o.reason, o.created_by, o.updated_by,
    o.created_at, o.updated_at
  FROM gate CROSS JOIN LATERAL (SELECT o.* FROM public.org_feature_overrides o WHERE gate.ok = 0) o JOIN flags fl ON fl.id = o.feature_id),
ovc AS MATERIALIZED (
  SELECT a.org_id FROM ov a JOIN ov l ON l.org_id = a.org_id AND l.key = 'agent_context_runtime'
  WHERE a.key = 'ask_dev' AND a.is_enabled = l.is_enabled AND a.created_at = l.created_at AND a.updated_at = l.updated_at
    AND a.created_by IS NOT DISTINCT FROM l.created_by AND a.updated_by IS NOT DISTINCT FROM l.updated_by
    AND a.reason IS NOT DISTINCT FROM l.reason AND a.expires_at IS NOT DISTINCT FROM l.expires_at AND a.cfg = l.cfg),
lic0 AS MATERIALIZED (
  SELECT l.org_id, l.updated_at, l.features_override AS fo,
    CASE WHEN strpos(l.features_override::text, '\u0000') > 0 THEN 'nul'
         WHEN json_typeof(l.features_override) = 'object' THEN 'object' ELSE 'other' END AS kind
  FROM gt CROSS JOIN LATERAL (SELECT * FROM public.org_licenses l WHERE gt.ok = 0) l),
lic AS MATERIALIZED (
  SELECT org_id, updated_at,
    CASE WHEN kind = 'object' THEN fo -> 'agent_context_runtime' END AS v_leg,
    CASE WHEN kind = 'object' THEN fo -> 'ask_dev' END AS v_ask
  FROM lic0),
licc AS MATERIALIZED (
  SELECT lic.org_id FROM lic CROSS JOIN t WHERE lic.v_leg IS NOT NULL AND lic.v_ask IS NOT NULL AND lic.v_ask::text = lic.v_leg::text AND lic.updated_at = t.applied_at),
b0 AS MATERIALIZED (
  SELECT b.updated_at, b.features,
    CASE WHEN strpos(b.features::text, '\u0000') > 0 THEN 'nul' ELSE json_typeof(b.features) END AS kind
  FROM gt CROSS JOIN LATERAL (SELECT * FROM public.feature_bundles b WHERE gt.ok = 0) b),
b AS MATERIALIZED (
  SELECT kind, updated_at,
    CASE kind WHEN 'object' THEN (features -> 'agent_context_runtime') IS NOT NULL
      WHEN 'array' THEN EXISTS (SELECT 1 FROM json_array_elements(features) e WHERE e::text = '"agent_context_runtime"') ELSE false END AS has_leg,
    CASE kind WHEN 'object' THEN (features -> 'ask_dev') IS NOT NULL
      WHEN 'array' THEN EXISTS (SELECT 1 FROM json_array_elements(features) e WHERE e::text = '"ask_dev"') ELSE false END AS has_ask
  FROM b0)
SELECT 'K|override_copy_rows=' || (SELECT count(*) FROM ovc)
  || '|override_copy_orgs=' || (SELECT count(DISTINCT org_id) FROM ovc)
  || '|ask_override_rows_total=' || (SELECT count(*) FROM ov WHERE key = 'ask_dev')
  || '|license_copy_rows=' || (SELECT count(*) FROM licc)
  || '|license_legacy_without_ask=' || (SELECT count(*) FROM lic WHERE v_leg IS NOT NULL AND v_ask IS NULL)
  || '|license_both_keys_not_t=' || ((SELECT count(*) FROM lic WHERE v_leg IS NOT NULL AND v_ask IS NOT NULL) - (SELECT count(*) FROM licc))
  || '|bundle_copy_rows=' || (SELECT count(*) FROM b CROSS JOIN t WHERE b.has_leg AND b.has_ask AND b.updated_at = t.applied_at)
  || '|bundle_both_keys_not_t=' || ((SELECT count(*) FROM b WHERE has_leg AND has_ask) - (SELECT count(*) FROM b CROSS JOIN t WHERE b.has_leg AND b.has_ask AND b.updated_at = t.applied_at))
  || '|copied_orgs=' || (SELECT count(*) FROM (SELECT org_id FROM ovc UNION SELECT org_id FROM licc) u)
  || '|nul_licenses=' || (SELECT count(*) FROM lic0 WHERE kind = 'nul')
  || '|nul_bundles=' || (SELECT count(*) FROM b0 WHERE kind = 'nul') AS line
FROM gt WHERE gt.ok = 0;
ROLLBACK;
