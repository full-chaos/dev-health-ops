-- S3 gate of the retired agent_context_runtime grant (CHAOS-14807, parent CHAOS-12292): the read that runs before the roll that
-- removes the agent_context_runtime side of every ops ACR decision. READ ONLY, one REPEATABLE READ transaction, ends ROLLBACK,
-- no SET. It runs only after revision 0171 (the copy of the legacy grant to ask_dev) is applied: stmt0 and stmt1 stop without
-- the 0171 row of the migration ledger public.dho_chain_applied.
--
-- It counts two things. Either above 0 is a STOP:
--   (a) a_after_t: org_feature_overrides rows on the agent_context_runtime feature id made at or after T, where T is the
--       applied_at of the 0171 ledger row (written with the default now() in the transaction that applied 0171). A row
--       counts when its created_at or its updated_at is at or after T: a legacy grant written or changed after the copy has
--       no ask_dev copy. Every writer of the table sets both columns (entitlements Grant, the admin feature-flag and
--       service-model routes), and 0171 itself writes no legacy row.
--   (b) c1_total: organizations whose agent_context_runtime decision is allowed (by an override row or the license JSON)
--       and whose ask_dev decision is not. The classification is the census text (census/legacy_ask_dev_grant_census.sql,
--       stmt3), byte for byte: TestRetiredGrantS3GateClassificationEqualsTheCensus holds the two equal.
-- Also a STOP: c7_expired_ask_row above 0, nul_guarded_orgs above 0 (those organizations are left out of the classification),
-- dup_license_rows above 0, or a want_ column that is not true. c1_override, c1_license, c2_explicit_deny and
-- c10_legacy_off_orgs are INFO (c2 is part of c1).
--
-- Output is one text line per statement, counts and booleans only: no organization id, no time stamp. ORG-1 exception (as for
-- the census): this reads every organization, so there is no org-prefix filter; the control is the ledger and flag-row check.
--
-- Every statement starts with its own cost gate over exactly the tables it reads: pg_total_relation_size (metadata, reads no
-- row) of each table must be at most 32 MiB (33554432), else the cast of a STOP text that holds the measured size (a value read
-- at run time, so the planner cannot fold it) aborts the transaction. The data is read inside a LATERAL under the gate row.
-- Work math: stmt0 reads feature_flags and dho_chain_applied once each; stmt1 feature_flags, org_feature_overrides and
-- dho_chain_applied once each; stmt2 feature_flags, org_feature_overrides and org_licenses once each (every multi-use CTE is
-- MATERIALIZED). At 4096 pages per table the dearest statement reads at most 12288 pages (96 MiB).
--
-- The license JSON is read as type json, never cast to jsonb: json_typeof guards every -> and a stored NUL escape is counted,
-- not parsed.
--
-- WANT (no STOP):
--   G0|cost_gate_ok=0
--   A|legacy_rows=<any>|a_after_t=0|a_created_after_t=0|a_updated_after_t=0
--   C1|cand_orgs=<any>|c1_total=0|c1_override=0|c1_license=0|c2_explicit_deny=0|c7_expired_ask_row=0|c10_legacy_off_orgs=<info>|nul_guarded_orgs=0|dup_license_rows=0|want_org_once=true|want_split_sums=true
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
-- stmt0 G0: the cost gate, the 0171 ledger row and both flag rows. WANT G0|cost_gate_ok=0.
WITH gate AS MATERIALIZED (
  SELECT CASE WHEN greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass), pg_total_relation_size('public.org_licenses'::regclass), pg_total_relation_size('public.dho_chain_applied'::regclass)) <= 33554432
         THEN 0 ELSE concat('STOP-COST-GATE stmt0 bytes=', greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass), pg_total_relation_size('public.org_licenses'::regclass), pg_total_relation_size('public.dho_chain_applied'::regclass)))::int END AS ok),
m AS MATERIALIZED (
  SELECT count(*) AS n FROM gate CROSS JOIN LATERAL (SELECT 1 FROM public.dho_chain_applied d WHERE gate.ok = 0 AND d.revision = '0171') x),
f AS MATERIALIZED (
  SELECT count(*) AS n FROM gate CROSS JOIN LATERAL (SELECT 1 FROM public.feature_flags f
    WHERE gate.ok = 0 AND f.key IN ('agent_context_runtime', 'ask_dev')) x),
gm AS MATERIALIZED (
  SELECT CASE WHEN m.n = 1 AND f.n = 2 THEN 0 ELSE concat('STOP-G stmt0 m0171=', m.n, ' flags=', f.n)::int END AS ok
  FROM m CROSS JOIN f)
SELECT 'G0|cost_gate_ok=' || gm.ok AS line FROM gm;
-- stmt1 A: legacy override rows made at or after T. WANT a_after_t=0.
WITH gate AS MATERIALIZED (
  SELECT CASE WHEN greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass), pg_total_relation_size('public.dho_chain_applied'::regclass)) <= 33554432
         THEN 0 ELSE concat('STOP-COST-GATE stmt1 bytes=', greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass), pg_total_relation_size('public.dho_chain_applied'::regclass)))::int END AS ok),
t AS MATERIALIZED (
  SELECT d.applied_at FROM gate CROSS JOIN LATERAL (SELECT d.applied_at FROM public.dho_chain_applied d
    WHERE gate.ok = 0 AND d.revision = '0171') d),
f AS MATERIALIZED (
  SELECT f.id FROM gate CROSS JOIN LATERAL (SELECT f.id FROM public.feature_flags f
    WHERE gate.ok = 0 AND f.key = 'agent_context_runtime') f),
gm AS MATERIALIZED (
  SELECT CASE WHEN (SELECT count(*) FROM t) = 1 AND (SELECT count(*) FROM f) = 1 THEN 0
         ELSE concat('STOP-G stmt1 t_rows=', (SELECT count(*) FROM t), ' legacy_flags=', (SELECT count(*) FROM f))::int END AS ok),
o AS MATERIALIZED (
  SELECT o.created_at, o.updated_at
  FROM gm CROSS JOIN LATERAL (SELECT o.created_at, o.updated_at FROM public.org_feature_overrides o
    WHERE gm.ok = 0 AND o.feature_id = (SELECT f.id FROM f)) o),
aft AS MATERIALIZED (
  SELECT o.created_at >= t.applied_at AS created_after FROM o CROSS JOIN t
  WHERE o.created_at >= t.applied_at OR o.updated_at >= t.applied_at)
SELECT 'A|legacy_rows=' || (SELECT count(*) FROM o)
  || '|a_after_t=' || (SELECT count(*) FROM aft)
  || '|a_created_after_t=' || (SELECT count(*) FROM aft WHERE created_after)
  || '|a_updated_after_t=' || (SELECT count(*) FROM aft WHERE NOT created_after) AS line
FROM gm WHERE gm.ok = 0;
-- stmt2 C1: the census classification, one row per organization, so an organization counts once. WANT c1_total=0.
WITH gate AS MATERIALIZED (
  SELECT CASE WHEN greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass), pg_total_relation_size('public.org_licenses'::regclass)) <= 33554432
         THEN 0 ELSE concat('STOP-COST-GATE stmt2 bytes=', greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass), pg_total_relation_size('public.org_licenses'::regclass)))::int END AS ok),
flags AS MATERIALIZED (
  SELECT f.key, f.id, (f.is_enabled AND f.min_tier IN ('community', 'team', 'enterprise')) AS usable
  FROM gate CROSS JOIN LATERAL (SELECT * FROM public.feature_flags f WHERE gate.ok = 0 AND f.key IN ('agent_context_runtime', 'ask_dev')) f),
lic0 AS MATERIALIZED (
  SELECT l.org_id, l.managed_by, l.features_override AS fo,
    CASE WHEN strpos(l.features_override::text, '\u0000') > 0 THEN 'nul'
         WHEN json_typeof(l.features_override) = 'object' THEN 'object' ELSE 'other' END AS kind
  FROM gate CROSS JOIN LATERAL (SELECT * FROM public.org_licenses l WHERE gate.ok = 0) l),
lic AS MATERIALIZED (
  SELECT org_id, managed_by, kind,
    CASE WHEN kind = 'object' THEN fo -> 'agent_context_runtime' END AS v_leg,
    CASE WHEN kind = 'object' THEN fo -> 'ask_dev' END AS v_ask
  FROM lic0),
ov AS MATERIALIZED (
  SELECT o.org_id, f.key, o.is_enabled, o.expires_at
  FROM gate CROSS JOIN LATERAL (SELECT o.* FROM public.org_feature_overrides o WHERE gate.ok = 0) o JOIN flags f ON f.id = o.feature_id),
cand AS (
  SELECT org_id FROM ov
  UNION SELECT org_id FROM lic WHERE v_leg IS NOT NULL OR v_ask IS NOT NULL),
per AS (
  SELECT c.org_id, lic.managed_by, lic.v_leg, lic.v_ask,
    ol.org_id IS NOT NULL AS l_has, ol.is_enabled AS l_en, ol.expires_at AS l_exp,
    oa.org_id IS NOT NULL AS a_has, oa.is_enabled AS a_en, oa.expires_at AS a_exp,
    coalesce((SELECT usable FROM flags WHERE key = 'agent_context_runtime'), false) AS l_usable,
    coalesce((SELECT usable FROM flags WHERE key = 'ask_dev'), false) AS a_usable,
    EXISTS (SELECT 1 FROM flags WHERE key = 'ask_dev') AS a_present
  FROM cand c LEFT JOIN lic ON lic.org_id = c.org_id
  LEFT JOIN ov ol ON ol.org_id = c.org_id AND ol.key = 'agent_context_runtime'
  LEFT JOIN ov oa ON oa.org_id = c.org_id AND oa.key = 'ask_dev'),
tr AS (
  SELECT p.*,
    (p.l_has AND (p.l_exp IS NULL OR p.l_exp > now())) AS l_active,
    (p.a_has AND (p.a_exp IS NULL OR p.a_exp > now())) AS a_active,
    CASE WHEN p.v_leg IS NULL THEN NULL ELSE NOT (json_typeof(p.v_leg) = 'null' OR p.v_leg::text IN ('false', '""')
      OR (json_typeof(p.v_leg) = 'number' AND NOT z.leg_nonzero)
      OR (json_typeof(p.v_leg) = 'array' AND p.v_leg::text ~ '^\[\s*\]$')
      OR (json_typeof(p.v_leg) = 'object' AND p.v_leg::text ~ '^\{\s*\}$')) END AS t_leg,
    CASE WHEN p.v_ask IS NULL THEN NULL ELSE NOT (json_typeof(p.v_ask) = 'null' OR p.v_ask::text IN ('false', '""')
      OR (json_typeof(p.v_ask) = 'number' AND NOT z.ask_nonzero)
      OR (json_typeof(p.v_ask) = 'array' AND p.v_ask::text ~ '^\[\s*\]$')
      OR (json_typeof(p.v_ask) = 'object' AND p.v_ask::text ~ '^\{\s*\}$')) END AS t_ask
  FROM per p CROSS JOIN LATERAL (
    SELECT coalesce(bool_or(n.nonzero) FILTER (WHERE v.k = 'leg'), false) AS leg_nonzero,
        coalesce(bool_or(n.nonzero) FILTER (WHERE v.k = 'ask'), false) AS ask_nonzero
    FROM (VALUES ('leg', p.v_leg), ('ask', p.v_ask)) AS v(k, j)
    CROSS JOIN LATERAL (SELECT coalesce(r.m[1], '') AS ip, coalesce(r.m[2], '') AS fp, coalesce(r.m[3], '0') AS ex
        FROM (SELECT regexp_match(btrim(v.j::text), '^-?([0-9]+)(?:\.([0-9]+))?(?:[eE]([+-]?[0-9]+))?$') AS m) r) d
    CROSS JOIN LATERAL (SELECT ltrim(d.ip || d.fp, '0') AS sig,
        d.ex::numeric + length(d.ip) - 1 - (length(d.ip || d.fp) - length(ltrim(d.ip || d.fp, '0'))) AS e10) s
    CROSS JOIN LATERAL (SELECT CASE WHEN s.sig = '' THEN false WHEN s.e10 <> -324 THEN s.e10 > -324
        ELSE (left(s.sig, 1) || '.' || substr(s.sig, 2) || '0')::numeric > 2.4703282292062327208828439643411068618252990130716238221279284125033775363510437593264991818081799618989828234772285886546332835517796989819938739800539093906315035659515570226392290858392449105184435931802849936536152500319370457678249219365623669863658480757001585769269903706311928279558551332927834338409351978015531246597263579574622766465272827220056374006485499977096599470454020828166226237857393450736339007967761930577506740176324673600968951340535537458516661134223766678604162159680461914467291840300530057530849048765391711386591646239524912623653881879636239373280423891018672348497668235089863388587925628302755995657524455507255189313690836254779186948667994968324049705821028513185451396213837722826145437693412532098591327667236328125 END AS nonzero) n) z),
cls AS (
  SELECT t.*,
    t.l_usable AND CASE WHEN t.l_active THEN t.l_en WHEN t.t_leg IS NOT NULL THEN t.t_leg ELSE false END AS leg_ok,
    t.a_usable AND CASE WHEN t.a_active THEN t.a_en WHEN t.t_ask IS NOT NULL THEN t.t_ask ELSE false END AS ask_ok,
    t.a_usable AND CASE WHEN t.a_active THEN NOT t.a_en WHEN t.t_ask IS NOT NULL THEN NOT t.t_ask ELSE false END AS ask_deny
  FROM tr t)
SELECT 'C1|cand_orgs=' || count(*)
  || '|c1_total=' || count(*) FILTER (WHERE leg_ok AND NOT ask_ok)
  || '|c1_override=' || count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND l_active)
  || '|c1_license=' || count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND NOT l_active)
  || '|c2_explicit_deny=' || count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND ask_deny)
  || '|c7_expired_ask_row=' || count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND NOT ask_deny AND l_active AND a_has AND NOT a_active)
  || '|c10_legacy_off_orgs=' || count(*) FILTER (WHERE NOT l_usable AND (l_has OR v_leg IS NOT NULL))
  || '|nul_guarded_orgs=' || (SELECT count(*) FROM lic0 WHERE kind = 'nul')
  || '|dup_license_rows=' || (SELECT count(*) - count(DISTINCT org_id) FROM lic0)
  || '|want_org_once=' || (count(*) = count(DISTINCT org_id))
  || '|want_split_sums=' || (count(*) FILTER (WHERE leg_ok AND NOT ask_ok) = count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND l_active) + count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND NOT l_active)) AS line
FROM cls;
ROLLBACK;
