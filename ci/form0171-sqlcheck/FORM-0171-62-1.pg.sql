-- FORM-0171-62-1 (acp-train43, 2026-12-02, PRE; NEEDS ACP READ before any run) = the STEP 362 post-roll WANT read of pgmigrate 0171
--   (ops 0fa2c2403c8b, internal/pgmigrate/sql/0171_copy_legacy_ask_dev_grant_to_ask_dev.sql, CHAOS-14804): the copy wrote the ask_dev
--   override rows of the 2 override orgs that S0 counted (pm-guard/s0-12292/S0-OUT-1.txt d8251699c2a2: cand_orgs 2, c1_total 2,
--   c1_override 2, c1_license 0, c6_active_enabled 2, c6_active_disabled 0, c6_expired 0, c5_ask_only 0, flag_rows 2).
-- POST-ROLL ONLY: every statement's gate needs the 0171 row of the migration ledger public.dho_chain_applied (0163; one row per
--   chain revision, written in the revision's own transaction). On the pre-roll shape (0170, no 0171 row) the read STOPs at stmt0.
-- READ ONLY; reads public.feature_flags (the 2 flag ids), public.org_feature_overrides (the grant rows) and the ledger row; catalog
--   sizes only otherwise. No org id literal; output = counts only (no id, no name). PostgreSQL main DB (devhealth).
-- One transaction REPEATABLE READ READ ONLY, ends ROLLBACK. No SET. No write.
-- Scope: the override path only. S0 counted c1_license 0 and c4 bundles 0, so 0171's license JSON and bundle writes have no S0 org;
--   they are not read here.
-- Classes mirror S0 / 0171 (cls CTE): a legacy override row is ACTIVE when expires_at IS NULL or > now(); an active enabled legacy row
--   is the override grant (0171 copies it: INSERT ... SELECT is_enabled, expires_at, config, reason, created_by, updated_by,
--   created_at, updated_at FROM the legacy row, ON CONFLICT DO NOTHING).
-- Cost gate: EVERY statement starts with gate g: pg_total_relation_size (metadata, reads no row) of the 3 tables it reads <= 32 MiB
--   (33554432), else the ::int cast of the non-constant STOP text aborts the transaction (run with ON_ERROR_STOP). The data is read in
--   a LATERAL under the gate row. Pass path per statement: each table read once, <= 3 x 4096 pages; org_feature_overrides is the
--   only multi-row read (S0: 2 legacy rows). Row bound: stmt0 1, stmt1 1.
-- WANT (post-roll): "G0|0"; "OV|legacy_rows=2|legacy_active_enabled_orgs=2|legacy_active_disabled_orgs=0|legacy_expired_rows=0|ask_rows=2|copied_orgs=2|override_orgs_with_ask_dev=2|override_orgs_without_ask_dev=0|ask_without_legacy=0".
--   legacy_rows 2 = S0's legacy rows (c6 2 + 0 + 0): the legacy rows are unchanged. copied_orgs = orgs whose ask_dev row equals their
--   active enabled legacy row in every copied column. ask_without_legacy 0 = no org without a legacy row got an ask_dev row.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;

-- stmt0 G0. WANT exactly "G0|0".
WITH g AS MATERIALIZED (
  SELECT CASE WHEN greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass), pg_total_relation_size('public.dho_chain_applied'::regclass)) <= 33554432
         THEN 0 ELSE concat('STOP-COST-GATE stmt0 bytes=', greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass), pg_total_relation_size('public.dho_chain_applied'::regclass)))::int END AS ok),
m AS MATERIALIZED (
  SELECT count(*) AS n0171 FROM g CROSS JOIN LATERAL (SELECT 1 FROM public.dho_chain_applied d WHERE g.ok = 0 AND d.revision = '0171') x),
f AS MATERIALIZED (
  SELECT f.key, f.id FROM g CROSS JOIN LATERAL (SELECT f.key, f.id FROM public.feature_flags f
    WHERE g.ok = 0 AND f.key IN ('agent_context_runtime', 'ask_dev')) f),
gm AS MATERIALIZED (
  SELECT CASE WHEN (SELECT n0171 FROM m) = 1 AND (SELECT count(*) FROM f) = 2 THEN 0
         ELSE concat('STOP-G stmt0 m0171=', (SELECT n0171 FROM m), ' flags=', (SELECT count(*) FROM f))::int END AS ok)
SELECT 'G0|' || gm.ok AS line FROM gm;

-- stmt1 OV: the override grant rows of the 2 flags, counts only. WANT exactly the OV line of the header.
WITH g AS MATERIALIZED (
  SELECT CASE WHEN greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass), pg_total_relation_size('public.dho_chain_applied'::regclass)) <= 33554432
         THEN 0 ELSE concat('STOP-COST-GATE stmt1 bytes=', greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass), pg_total_relation_size('public.dho_chain_applied'::regclass)))::int END AS ok),
m AS MATERIALIZED (
  SELECT count(*) AS n0171 FROM g CROSS JOIN LATERAL (SELECT 1 FROM public.dho_chain_applied d WHERE g.ok = 0 AND d.revision = '0171') x),
f AS MATERIALIZED (
  SELECT f.key, f.id FROM g CROSS JOIN LATERAL (SELECT f.key, f.id FROM public.feature_flags f
    WHERE g.ok = 0 AND f.key IN ('agent_context_runtime', 'ask_dev')) f),
gm AS MATERIALIZED (
  SELECT CASE WHEN (SELECT n0171 FROM m) = 1 AND (SELECT count(*) FROM f) = 2 THEN 0
         ELSE concat('STOP-G stmt1 m0171=', (SELECT n0171 FROM m), ' flags=', (SELECT count(*) FROM f))::int END AS ok),
o AS MATERIALIZED (
  SELECT f.key, o.org_id, o.is_enabled, o.expires_at, o.config::text AS config, o.reason, o.created_by, o.updated_by, o.created_at, o.updated_at
  FROM gm CROSS JOIN LATERAL (SELECT o.* FROM public.org_feature_overrides o WHERE gm.ok = 0) o JOIN f ON f.id = o.feature_id),
leg AS (SELECT * FROM o WHERE key = 'agent_context_runtime'),
ask AS (SELECT * FROM o WHERE key = 'ask_dev'),
legae AS (SELECT * FROM leg a WHERE (a.is_enabled AND (a.expires_at IS NULL OR a.expires_at > now())))
SELECT 'OV|legacy_rows=' || (SELECT count(*) FROM leg)
       || '|legacy_active_enabled_orgs=' || (SELECT count(DISTINCT org_id) FROM legae)
       || '|legacy_active_disabled_orgs=' || (SELECT count(DISTINCT org_id) FROM leg a WHERE NOT a.is_enabled AND (a.expires_at IS NULL OR a.expires_at > now()))
       || '|legacy_expired_rows=' || (SELECT count(*) FROM leg a WHERE a.expires_at IS NOT NULL AND a.expires_at <= now())
       || '|ask_rows=' || (SELECT count(*) FROM ask)
       || '|copied_orgs=' || (SELECT count(DISTINCT l.org_id) FROM legae l JOIN ask a ON a.org_id = l.org_id AND a.is_enabled = l.is_enabled
            AND a.expires_at IS NOT DISTINCT FROM l.expires_at AND a.config IS NOT DISTINCT FROM l.config AND a.reason IS NOT DISTINCT FROM l.reason
            AND a.created_by IS NOT DISTINCT FROM l.created_by AND a.updated_by IS NOT DISTINCT FROM l.updated_by
            AND a.created_at = l.created_at AND a.updated_at = l.updated_at)
       || '|override_orgs_with_ask_dev=' || (SELECT count(DISTINCT l.org_id) FROM legae l WHERE EXISTS (SELECT 1 FROM ask a WHERE a.org_id = l.org_id AND (a.is_enabled AND (a.expires_at IS NULL OR a.expires_at > now()))))
       || '|override_orgs_without_ask_dev=' || (SELECT count(DISTINCT l.org_id) FROM legae l WHERE NOT EXISTS (SELECT 1 FROM ask a WHERE a.org_id = l.org_id AND (a.is_enabled AND (a.expires_at IS NULL OR a.expires_at > now()))))
       || '|ask_without_legacy=' || (SELECT count(DISTINCT a.org_id) FROM ask a WHERE NOT EXISTS (SELECT 1 FROM leg l WHERE l.org_id = a.org_id)) AS line
FROM gm
WHERE gm.ok = 0;

ROLLBACK;
