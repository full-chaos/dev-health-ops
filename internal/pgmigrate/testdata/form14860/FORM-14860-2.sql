-- FORM-14860-2 (acp-14860form, 2026-12-03; = -1 01917bcce535 + stmt4). CHAOS-14860: is the web ask_dev gate (web #2128, live since STEP 363) safe for every org?
-- Web refuses ACR unless features.ask_dev is true (web 0d4eb6b9 src/lib/acr/ops.ts:189-193). Ops fills features.ask_dev from
-- licensing.Decide(ask_dev) (ops 47a9664c internal/api/orgs/entitlements_data.go:255; route orgs.go:34). L = orgs whose legacy
-- decision allows ACR and whose ask_dev decision does not: they got 403 not_entitled in web since STEP 363.
-- The L classification is the census text verbatim (internal/pgmigrate/census/legacy_ask_dev_grant_census.sql:44-100 at 47a9664c).
-- All-organization read: no org-prefix filter and no ORG-1 (same exception as the census, acp ruling). Output = counts, booleans,
-- the revision number, and 8-hex org cuts of L only (s3). READ ONLY, ends ROLLBACK, no SET. s4 is last: it reads the migrator
-- ledger dho_chain_applied (0163), and its gate STOPs (priv=f) when the session role cannot read it, after s0-s3 printed.
-- Cost gate in EVERY statement: the tables it reads must all exist (n) and each be at most 32 MiB by pg_total_relation_size
-- (file size of heap + TOAST + indexes; reads no row), else a cast of a text that reads the sz columns aborts the transaction.
-- Data is read only inside a LATERAL under the gate row. Work: every table is read once per statement (MATERIALIZED CTEs);
-- worst statement s1 reads 4 tables, at most 4 x 4096 pages.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
-- stmt0 revision. WANT version_rows = 2, cutover_rows = 1, app_head >= 171, rev_ok = t.
WITH sz AS MATERIALIZED (
  SELECT count(*) AS n, coalesce(max(pg_total_relation_size(c.oid)), 0) AS big
  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace s ON s.oid = c.relnamespace
  WHERE s.nspname = 'public' AND c.relkind = 'r' AND c.relname IN ('alembic_version')),
gate AS MATERIALIZED (
  SELECT CASE WHEN sz.n = 1 AND sz.big <= 33554432 THEN 0
    ELSE ('STOP-COST-GATE s0 n=' || sz.n || ' bytes=' || sz.big)::int END AS ok FROM sz),
v AS MATERIALIZED (
  SELECT a.version_num FROM gate CROSS JOIN LATERAL (SELECT x.version_num FROM public.alembic_version x WHERE gate.ok = 0) a)
SELECT count(*) AS version_rows,
  count(*) FILTER (WHERE version_num = '0066') AS cutover_rows,
  max(CASE WHEN version_num ~ '^[0-9]{1,9}$' AND version_num <> '0066' THEN version_num::int END) AS app_head,
  coalesce(max(CASE WHEN version_num ~ '^[0-9]{1,9}$' AND version_num <> '0066' THEN version_num::int END) >= 171, false) AS rev_ok
FROM v;
-- stmt1 L. WANT orgs_total > 0 (control), want_org_once = t, want_split_sums = t, nul_guarded_orgs = 0, dup_license_rows = 0.
-- OK = l_total = 0. Else l_total = the number of orgs refused by web today (l_override via an override row, l_license via the license JSON).
WITH sz AS MATERIALIZED (
  SELECT count(*) AS n, coalesce(max(pg_total_relation_size(c.oid)), 0) AS big
  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace s ON s.oid = c.relnamespace
  WHERE s.nspname = 'public' AND c.relkind = 'r' AND c.relname IN ('feature_flags', 'org_feature_overrides', 'org_licenses', 'organizations')),
gate AS MATERIALIZED (
  SELECT CASE WHEN sz.n = 4 AND sz.big <= 33554432 THEN 0
    ELSE ('STOP-COST-GATE s1 n=' || sz.n || ' bytes=' || sz.big)::int END AS ok FROM sz),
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
SELECT (SELECT count(*) FROM gate CROSS JOIN LATERAL (SELECT 1 FROM public.organizations o WHERE gate.ok = 0) x) AS orgs_total,
  count(*) AS cand_orgs,
  count(*) FILTER (WHERE leg_ok AND NOT ask_ok) AS l_total,
  count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND l_active) AS l_override,
  count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND NOT l_active) AS l_license,
  count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND ask_deny) AS l_ask_deny,
  count(*) FILTER (WHERE ask_ok) AS ask_ok_orgs,
  count(*) FILTER (WHERE leg_ok) AS leg_ok_orgs,
  (SELECT count(*) FROM lic0 WHERE kind = 'nul') AS nul_guarded_orgs,
  (SELECT count(*) - count(DISTINCT org_id) FROM lic0) AS dup_license_rows,
  (count(*) = count(DISTINCT org_id)) AS want_org_once,
  (count(*) FILTER (WHERE leg_ok AND NOT ask_ok) = count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND l_active)
    + count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND NOT l_active)) AS want_split_sums
FROM cls;
-- stmt2 ask_dev flag, global and per org (counts). WANT ask_flag_rows = 1 (control), ask_flag_on = 1, ask_flag_tier_ok = 1.
-- Per org: override rows by state and license JSON keys. lic_leg_no_ask WANT 0 (0171 copies every legacy key).
WITH sz AS MATERIALIZED (
  SELECT count(*) AS n, coalesce(max(pg_total_relation_size(c.oid)), 0) AS big
  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace s ON s.oid = c.relnamespace
  WHERE s.nspname = 'public' AND c.relkind = 'r' AND c.relname IN ('feature_flags', 'org_feature_overrides', 'org_licenses')),
gate AS MATERIALIZED (
  SELECT CASE WHEN sz.n = 3 AND sz.big <= 33554432 THEN 0
    ELSE ('STOP-COST-GATE s2 n=' || sz.n || ' bytes=' || sz.big)::int END AS ok FROM sz),
fl AS MATERIALIZED (
  SELECT f.id, f.key, f.is_enabled, f.min_tier IN ('community', 'team', 'enterprise') AS tier_ok
  FROM gate CROSS JOIN LATERAL (SELECT * FROM public.feature_flags f WHERE gate.ok = 0 AND f.key IN ('agent_context_runtime', 'ask_dev')) f),
ov AS MATERIALIZED (
  SELECT fl.key, o.is_enabled, (o.expires_at IS NULL OR o.expires_at > now()) AS active
  FROM gate CROSS JOIN LATERAL (SELECT o.* FROM public.org_feature_overrides o WHERE gate.ok = 0) o JOIN fl ON fl.id = o.feature_id),
lic AS MATERIALIZED (
  SELECT CASE WHEN strpos(l.features_override::text, '\u0000') > 0 THEN 'nul'
              WHEN json_typeof(l.features_override) = 'object' THEN 'object' ELSE 'other' END AS kind, l.features_override AS fo
  FROM gate CROSS JOIN LATERAL (SELECT * FROM public.org_licenses l WHERE gate.ok = 0) l),
lk AS (
  SELECT kind, CASE WHEN kind = 'object' THEN (fo -> 'ask_dev') IS NOT NULL ELSE false END AS has_ask,
    CASE WHEN kind = 'object' THEN (fo -> 'agent_context_runtime') IS NOT NULL ELSE false END AS has_leg
  FROM lic)
SELECT (SELECT count(*) FROM fl WHERE key = 'ask_dev') AS ask_flag_rows,
  (SELECT count(*) FROM fl WHERE key = 'ask_dev' AND is_enabled) AS ask_flag_on,
  (SELECT count(*) FROM fl WHERE key = 'ask_dev' AND tier_ok) AS ask_flag_tier_ok,
  (SELECT count(*) FROM fl WHERE key = 'agent_context_runtime') AS leg_flag_rows,
  (SELECT count(*) FROM fl WHERE key = 'agent_context_runtime' AND is_enabled) AS leg_flag_on,
  (SELECT count(*) FROM ov WHERE key = 'ask_dev' AND active AND is_enabled) AS ov_ask_on,
  (SELECT count(*) FROM ov WHERE key = 'ask_dev' AND active AND NOT is_enabled) AS ov_ask_off,
  (SELECT count(*) FROM ov WHERE key = 'ask_dev' AND NOT active) AS ov_ask_expired,
  (SELECT count(*) FROM ov WHERE key = 'agent_context_runtime' AND active AND is_enabled) AS ov_leg_on,
  (SELECT count(*) FROM ov WHERE key = 'agent_context_runtime' AND active AND NOT is_enabled) AS ov_leg_off,
  (SELECT count(*) FROM ov WHERE key = 'agent_context_runtime' AND NOT active) AS ov_leg_expired,
  (SELECT count(*) FROM lk) AS lic_rows,
  (SELECT count(*) FROM lk WHERE has_ask) AS lic_ask_key,
  (SELECT count(*) FROM lk WHERE has_leg) AS lic_leg_key,
  (SELECT count(*) FROM lk WHERE has_leg AND NOT has_ask) AS lic_leg_no_ask,
  (SELECT count(*) FROM lk WHERE kind = 'nul') AS lic_nul;
-- stmt3 8-hex org cuts of L only (never a full id). WANT the TOTAL row first and TOTAL n = stmt1 l_total; 0 other rows when L = 0.
WITH sz AS MATERIALIZED (
  SELECT count(*) AS n, coalesce(max(pg_total_relation_size(c.oid)), 0) AS big
  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace s ON s.oid = c.relnamespace
  WHERE s.nspname = 'public' AND c.relkind = 'r' AND c.relname IN ('feature_flags', 'org_feature_overrides', 'org_licenses')),
gate AS MATERIALIZED (
  SELECT CASE WHEN sz.n = 3 AND sz.big <= 33554432 THEN 0
    ELSE ('STOP-COST-GATE s3 n=' || sz.n || ' bytes=' || sz.big)::int END AS ok FROM sz),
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
  FROM tr t),
l AS (SELECT left(org_id::text, 8) AS org8 FROM cls WHERE leg_ok AND NOT ask_ok)
SELECT org8, n FROM (
  SELECT 'TOTAL' AS org8, count(*) AS n FROM l
  UNION ALL SELECT org8, count(*) FROM l GROUP BY org8) r
ORDER BY (org8 = 'TOTAL') DESC, org8 LIMIT 51;
-- stmt4 legacy-key override rows created after the 0171 apply time (CHAOS-14861). WANT apply_rows = 1 (control).
-- n / n_orgs = legacy-key override rows / orgs created after 0171 was applied (0 = no data fix). n_before, n_before_updated_after: INFO.
WITH sz AS MATERIALIZED (
  SELECT count(*) AS n, coalesce(max(pg_total_relation_size(c.oid)), 0) AS big,
    coalesce(bool_and(has_table_privilege(c.oid, 'SELECT')), false) AS priv
  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace s ON s.oid = c.relnamespace
  WHERE s.nspname = 'public' AND c.relkind = 'r' AND c.relname IN ('dho_chain_applied', 'feature_flags', 'org_feature_overrides')),
gate AS MATERIALIZED (
  SELECT CASE WHEN sz.n = 3 AND sz.big <= 33554432 AND sz.priv THEN 0
    ELSE ('STOP-COST-GATE s4 n=' || sz.n || ' bytes=' || sz.big || ' priv=' || sz.priv)::int END AS ok FROM sz),
ap AS MATERIALIZED (
  SELECT a.applied_at FROM gate CROSS JOIN LATERAL (SELECT x.applied_at FROM public.dho_chain_applied x WHERE gate.ok = 0 AND x.revision = '0171') a),
lf AS MATERIALIZED (
  SELECT f.id FROM gate CROSS JOIN LATERAL (SELECT f.id FROM public.feature_flags f WHERE gate.ok = 0 AND f.key = 'agent_context_runtime') f),
ov AS MATERIALIZED (
  SELECT o.org_id, o.created_at, o.updated_at
  FROM gate CROSS JOIN LATERAL (SELECT o.* FROM public.org_feature_overrides o WHERE gate.ok = 0) o JOIN lf ON lf.id = o.feature_id)
SELECT (SELECT count(*) FROM ap) AS apply_rows,
  count(*) FILTER (WHERE ov.created_at > t.t) AS n,
  count(DISTINCT ov.org_id) FILTER (WHERE ov.created_at > t.t) AS n_orgs,
  count(*) FILTER (WHERE ov.created_at <= t.t) AS n_before,
  count(*) FILTER (WHERE ov.created_at <= t.t AND ov.updated_at > t.t) AS n_before_updated_after
FROM (SELECT max(applied_at) AS t FROM ap) t LEFT JOIN ov ON true;
ROLLBACK;
