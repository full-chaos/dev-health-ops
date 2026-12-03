-- Legacy ask_dev grant census (CHAOS-14804, parent CHAOS-12292): the S0 read of the prod steps. READ ONLY, ends ROLLBACK, no SET.
--
-- Output is counts and booleans only: no organization id, no per-organization row. ORG-1 exception (acp ruling): this is an
-- all-organization census, so the per-statement org-prefix filter and its ORG-1 WANT 1 of PM-RULES section 5 are dropped; stmt1
-- (orgs_total > 0) is the control instead. A count above 0 for c2 (explicit ask_dev deny) or c7 (expired ask_dev row) is reported
-- as a count only; naming those organizations is a separate scoped read on the owner's word.
--
-- Every statement starts with its own cost gate over exactly the tables it reads: pg_total_relation_size (metadata, reads no
-- row) of each table must be at most 32 MiB (33554432), else a named cast error aborts the transaction (the error text is built with
-- current_setting, a stable function, so the planner cannot fold the cast of a constant and raise it when the gate passes). The data is read inside
-- a LATERAL under the gate row, so the gate is evaluated first. Work math: stmt1 reads organizations once, stmt2 feature_flags
-- once, stmt3 feature_flags + org_feature_overrides + org_licenses once each (every CTE is MATERIALIZED), stmt4 feature_flags
-- + feature_bundles once each; at 4096 pages per table the dearest statement reads at most 12288 pages (96 MiB).
--
-- Card note: nul_guarded_orgs or nul_bundles above 0 is a STOP (the copy refuses a NUL escape); c10_legacy_off_orgs or
-- c10_legacy_off_bundles above 0 is a STOP (the copy refuses while the agent_context_runtime flag is missing or disabled and a
-- license JSON, an override row or a bundle still holds the legacy key); c2_explicit_deny, c7_expired_ask_row or
-- c9_deny_expired_ask_row above 0 is a STOP to the owner. c8_deny_mirror is INFO: the number of legacy deny overrides the copy
-- mirrors into an ask_dev deny (0 when the ask_dev flag row is missing: the copy writes no mirror then).
--
-- The classification is licensing.Decide for agent_context_runtime and ask_dev (both explicit-purchase), the same text as the
-- migration that copies the grant. The license JSON is read as type json, never cast to jsonb: json_typeof guards every -> and a
-- stored NUL escape is counted, not parsed.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
-- stmt0 catalog gate (metadata only). WANT cost_gate_ok = 0.
SELECT CASE WHEN greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass),
  pg_total_relation_size('public.org_licenses'::regclass), pg_total_relation_size('public.feature_bundles'::regclass),
  pg_total_relation_size('public.organizations'::regclass)) > 33554432 THEN ('STOP-G0 block ' || current_setting('block_size'))::int ELSE 0 END AS cost_gate_ok;
-- stmt1 control: organizations exist. WANT orgs_total > 0.
WITH gate AS MATERIALIZED (SELECT CASE WHEN greatest(pg_total_relation_size('public.organizations'::regclass)) > 33554432
  THEN ('STOP-COST-GATE stmt1 block ' || current_setting('block_size'))::int ELSE 0 END AS ok)
SELECT count(*) AS orgs_total FROM gate CROSS JOIN LATERAL (SELECT 1 FROM public.organizations o WHERE gate.ok = 0) x;
-- stmt2 C3: the two flag rows. WANT rows_two = true; ask_dev_usable = 1 (else STOP when c1_total > 0).
WITH gate AS MATERIALIZED (SELECT CASE WHEN greatest(pg_total_relation_size('public.feature_flags'::regclass)) > 33554432
  THEN ('STOP-COST-GATE stmt2 block ' || current_setting('block_size'))::int ELSE 0 END AS ok)
SELECT count(*) AS flag_rows, (count(*) = 2) AS rows_two,
  count(*) FILTER (WHERE f.key = 'ask_dev' AND f.is_enabled) AS ask_dev_usable,
  count(*) FILTER (WHERE f.key = 'agent_context_runtime' AND f.is_enabled) AS legacy_usable
FROM gate CROSS JOIN LATERAL (SELECT f.key, f.is_enabled FROM public.feature_flags f
  WHERE gate.ok = 0 AND f.key IN ('agent_context_runtime', 'ask_dev')) f;
-- stmt3 C1 C2 C5 C6 C7 and the guards. One row per organization, so an organization counts once.
WITH gate AS MATERIALIZED (SELECT CASE WHEN greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass), pg_total_relation_size('public.org_licenses'::regclass)) > 33554432
  THEN ('STOP-COST-GATE stmt3 block ' || current_setting('block_size'))::int ELSE 0 END AS ok),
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
SELECT count(*) AS cand_orgs,
  count(*) FILTER (WHERE leg_ok AND NOT ask_ok) AS c1_total,
  count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND l_active) AS c1_override,
  count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND NOT l_active) AS c1_license,
  count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND managed_by = 'stripe') AS c1_stripe,
  count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND managed_by IS DISTINCT FROM 'stripe') AS c1_other,
  count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND ask_deny) AS c2_explicit_deny,
  count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND NOT ask_deny AND l_active AND a_has AND NOT a_active) AS c7_expired_ask_row,
  count(*) FILTER (WHERE ask_ok AND NOT leg_ok) AS c5_ask_only,
  count(*) FILTER (WHERE l_active AND NOT l_en AND NOT a_has AND NOT ask_ok AND a_present) AS c8_deny_mirror,
  count(*) FILTER (WHERE l_active AND NOT l_en AND a_has AND NOT a_active AND NOT ask_ok) AS c9_deny_expired_ask_row,
  count(*) FILTER (WHERE l_active AND l_en) AS c6_active_enabled,
  count(*) FILTER (WHERE l_active AND NOT l_en) AS c6_active_disabled,
  count(*) FILTER (WHERE l_has AND NOT l_active) AS c6_expired,
  count(*) FILTER (WHERE NOT l_usable AND (l_has OR v_leg IS NOT NULL)) AS c10_legacy_off_orgs,
  (SELECT count(*) FROM lic0 WHERE kind = 'nul') AS nul_guarded_orgs,
  (SELECT count(*) - count(DISTINCT org_id) FROM lic0) AS dup_license_rows,
  (count(*) = count(DISTINCT org_id)) AS want_org_once,
  (count(*) FILTER (WHERE leg_ok AND NOT ask_ok) = count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND l_active) + count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND NOT l_active)) AS want_split_sums
FROM cls;
-- stmt4 C4: bundles holding the legacy key and not ask_dev. WANT want_partition = true: every bundle is in exactly one of the three
-- classes. nul_bundles: the bundles the copy refuses on (NUL escape), read before any JSON function touches them.
-- c10_legacy_off_bundles: the bundles that hold the legacy key while the agent_context_runtime flag is missing or disabled.
WITH gate AS MATERIALIZED (SELECT CASE WHEN greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.feature_bundles'::regclass)) > 33554432
  THEN ('STOP-COST-GATE stmt4 block ' || current_setting('block_size'))::int ELSE 0 END AS ok),
lf AS MATERIALIZED (
  SELECT coalesce(bool_or(f.is_enabled AND f.min_tier IN ('community', 'team', 'enterprise')), false) AS l_usable
  FROM gate CROSS JOIN LATERAL (SELECT * FROM public.feature_flags f WHERE gate.ok = 0 AND f.key = 'agent_context_runtime') f),
b0 AS MATERIALIZED (
  SELECT b.id, b.features, strpos(b.features::text, '\u0000') > 0 AS nul
  FROM gate CROSS JOIN LATERAL (SELECT * FROM public.feature_bundles b WHERE gate.ok = 0) b),
b AS MATERIALIZED (
  SELECT b0.id, b0.nul,
    CASE WHEN b0.nul THEN false ELSE CASE json_typeof(b0.features)
      WHEN 'object' THEN (b0.features -> 'agent_context_runtime') IS NOT NULL
      WHEN 'array' THEN EXISTS (SELECT 1 FROM json_array_elements(b0.features) e WHERE e::text = '"agent_context_runtime"') ELSE false END END AS has_leg,
    CASE WHEN b0.nul THEN false ELSE CASE json_typeof(b0.features)
      WHEN 'object' THEN (b0.features -> 'ask_dev') IS NOT NULL
      WHEN 'array' THEN EXISTS (SELECT 1 FROM json_array_elements(b0.features) e WHERE e::text = '"ask_dev"') ELSE false END END AS has_ask
  FROM b0)
SELECT count(*) AS bundles_total, count(*) FILTER (WHERE has_leg AND NOT has_ask) AS c4_bundles,
  count(*) FILTER (WHERE nul) AS nul_bundles,
  count(*) FILTER (WHERE has_leg AND NOT (SELECT l_usable FROM lf)) AS c10_legacy_off_bundles,
  (count(*) = count(*) FILTER (WHERE has_leg AND has_ask) + count(*) FILTER (WHERE has_leg AND NOT has_ask) + count(*) FILTER (WHERE NOT has_leg)) AS want_partition
FROM b;
ROLLBACK;
