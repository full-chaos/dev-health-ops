-- MCP right held only as ask_dev (CHAOS-14922): the read before the web and go-api rolls that make agent_context_runtime the only
-- key of hosted MCP / ACR. READ ONLY, one REPEATABLE READ transaction, ends ROLLBACK, no SET, writes and removes nothing.
--
-- Class D = an organization whose ask_dev decision is allowed and whose agent_context_runtime decision is not. Today ops opens
-- ACR for ask_dev OR agent_context_runtime, so a D organization has MCP; after the rolls it has chat only. Since revision 0171
-- every grant written for agent_context_runtime is stored as ask_dev (the Stripe sync of bundle keys, bundle create, bundle
-- assign-org, the CLI grant, the admin override create), so an MCP buyer written after 0171 is class D.
-- The classification is the census text (census/legacy_ask_dev_grant_census.sql, stmt3: from "flags AS MATERIALIZED (" to
-- "  FROM tr t)"), byte for byte: TestMCPRightOnlyAsAskDevClassificationEqualsTheCensus holds the two equal.
-- T is the applied_at of the 0171 ledger row in public.dho_chain_applied (written with the default now() in the transaction that
-- applied 0171; no time literal). The mapped writers can only run after it: the go-api build that maps starts after the migrate
-- hook that applies 0171.
-- Source of the D grant (the one that decides ask_dev):
--   d_override_after_t: an active ask_dev override row created or updated at or after T (CLI grant, bundle assign-org, admin
--     override create: all write through entitlements.Grant or the admin route; their reason is caller text, so they are one class);
--   d_override_before_t: an active ask_dev override row from before T (a grant from before the copy, or a 0171 copy whose
--     agent_context_runtime row went later: 0171 copies created_at and updated_at from the legacy row);
--   d_license_stripe_after_t: no active override, the license JSON decides, managed_by stripe, license updated_at at or after T
--     (the Stripe sync rebuilds features_override from the plan's bundles with every write);
--   d_license_other: no active override, the license JSON decides, any other license.
-- stmt2 counts the bundles that hold ask_dev and not agent_context_runtime (a bundle create since 0171 stores the legacy key as
-- ask_dev), split by updated_at at or after T. Bundles reach an organization through the Stripe sync or assign-org (counted in stmt1).
--
-- Output: one text column "line" per row, "KIND|key=value|...", counts and booleans only: no organization id, no time stamp.
-- ORG-1 exception (as the census): this reads every organization, so there is no org-prefix filter; the control is the ledger and
-- flag-row check of stmt0.
--
-- Every statement starts with its own cost gate over exactly the tables it reads: pg_total_relation_size (metadata, reads no row)
-- of each table at most 32 MiB (33554432), else the cast of a STOP text that holds the measured size s.sz (a value read at run
-- time, so the planner cannot fold it) aborts the transaction. The data is read in a LATERAL under the gate row.
-- Work math (8 KiB pages, at most 4096 pages per table; every multi-use CTE is MATERIALIZED): stmt0 reads feature_flags,
-- org_feature_overrides, org_licenses, feature_bundles and dho_chain_applied once each = 20480; stmt1 feature_flags x2,
-- org_feature_overrides x2 (classification + the ask_dev row times), org_licenses x2 (classification + updated_at),
-- dho_chain_applied x1 = 28672 pages (224 MiB); stmt2 feature_bundles + dho_chain_applied = 8192.
--
-- NUL guard: the license JSON and the bundle features are type json and are never cast to jsonb. A stored NUL escape (strpos on
-- the text, the census guard) is counted, not parsed.
--
-- Venue and role: as the 0171 read-back: the PRIMARY Postgres (not a replica), database devhealth, the role that read
-- dho_chain_applied there. Another role gets "permission denied" on dho_chain_applied = STOP. The run line is on the run card.
-- Run flags: psql -X -q -A -F"|" -v ON_ERROR_STOP=1 -f - (one call, one snapshot). Print shape per statement: the header line
-- "line", the data lines, then "(1 row)" or "(N rows)". The WANT lines are on the run card.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
-- stmt0 G0: the cost gate, the 0171 ledger row and both flag rows. WANT G0|cost_gate_ok=0.
WITH gate AS MATERIALIZED (
  SELECT s.sz, CASE WHEN s.sz > 33554432 THEN ('STOP-COST-GATE stmt0 bytes=' || s.sz::text)::int ELSE 0 END AS ok
  FROM (SELECT greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass), pg_total_relation_size('public.org_licenses'::regclass), pg_total_relation_size('public.feature_bundles'::regclass), pg_total_relation_size('public.dho_chain_applied'::regclass)) AS sz) s),
m AS MATERIALIZED (
  SELECT count(*) AS n FROM gate CROSS JOIN LATERAL (SELECT 1 FROM public.dho_chain_applied d WHERE gate.ok = 0 AND d.revision = '0171') x),
f AS MATERIALIZED (
  SELECT count(*) AS n FROM gate CROSS JOIN LATERAL (SELECT 1 FROM public.feature_flags f
    WHERE gate.ok = 0 AND f.key IN ('agent_context_runtime', 'ask_dev')) x),
gm AS MATERIALIZED (
  SELECT CASE WHEN m.n = 1 AND f.n = 2 THEN 0 ELSE ('STOP-G stmt0 m0171=' || m.n || ' flags=' || f.n)::int END AS ok FROM m CROSS JOIN f)
SELECT 'G0|cost_gate_ok=' || gm.ok AS line FROM gm;
-- stmt1 M + I: class D by the source of its ask_dev grant (WANT every M count 0), then the INFO class counts.
WITH gate AS MATERIALIZED (
  SELECT s.sz, CASE WHEN s.sz > 33554432 THEN ('STOP-COST-GATE stmt1 bytes=' || s.sz::text)::int ELSE 0 END AS ok
  FROM (SELECT greatest(pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass), pg_total_relation_size('public.org_licenses'::regclass), pg_total_relation_size('public.dho_chain_applied'::regclass)) AS sz) s),
t AS MATERIALIZED (
  SELECT d.applied_at FROM gate CROSS JOIN LATERAL (SELECT d.applied_at FROM public.dho_chain_applied d WHERE gate.ok = 0 AND d.revision = '0171') d),
gt AS MATERIALIZED (
  SELECT CASE WHEN c.n = 1 THEN 0 ELSE ('STOP-G stmt1 t_rows=' || c.n)::int END AS ok FROM (SELECT count(*) AS n FROM t) c),
ovt AS MATERIALIZED (
  SELECT o.org_id, o.created_at, o.updated_at
  FROM gt CROSS JOIN LATERAL (SELECT o.org_id, o.created_at, o.updated_at FROM public.org_feature_overrides o
    JOIN public.feature_flags fa ON fa.id = o.feature_id WHERE gt.ok = 0 AND fa.key = 'ask_dev') o),
lict AS MATERIALIZED (
  SELECT l.org_id, l.updated_at FROM gt CROSS JOIN LATERAL (SELECT l.org_id, l.updated_at FROM public.org_licenses l WHERE gt.ok = 0) l),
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
SELECT x.line FROM gt CROSS JOIN (
  WITH dorg AS MATERIALIZED (
    SELECT c.org_id, c.a_active, coalesce(c.managed_by, '') = 'stripe' AS stripe,
      EXISTS (SELECT 1 FROM ovt WHERE ovt.org_id = c.org_id AND (ovt.created_at >= t.applied_at OR ovt.updated_at >= t.applied_at)) AS ov_after_t,
      EXISTS (SELECT 1 FROM lict WHERE lict.org_id = c.org_id AND lict.updated_at >= t.applied_at) AS lic_after_t
    FROM cls c CROSS JOIN t WHERE c.ask_ok AND NOT c.leg_ok)
  SELECT 1 AS k, 'M|d_total=' || (SELECT count(*) FROM dorg)
    || '|d_override_after_t=' || (SELECT count(*) FROM dorg WHERE a_active AND ov_after_t)
    || '|d_override_before_t=' || (SELECT count(*) FROM dorg WHERE a_active AND NOT ov_after_t)
    || '|d_license_stripe_after_t=' || (SELECT count(*) FROM dorg WHERE NOT a_active AND stripe AND lic_after_t)
    || '|d_license_other=' || (SELECT count(*) FROM dorg WHERE NOT a_active AND NOT (stripe AND lic_after_t))
    || '|nul_guarded_orgs=' || (SELECT count(*) FROM lic0 WHERE kind = 'nul')
    || '|dup_license_rows=' || (SELECT count(*) - count(DISTINCT org_id) FROM lic0)
    || '|want_org_once=' || (SELECT count(*) = count(DISTINCT org_id) FROM cls) AS line
  UNION ALL
  SELECT 2, 'I|cand_orgs=' || count(*)
    || '|class_a_mcp_only=' || count(*) FILTER (WHERE leg_ok AND NOT ask_ok)
    || '|class_b_both=' || count(*) FILTER (WHERE leg_ok AND ask_ok)
    || '|class_d_chat_only=' || count(*) FILTER (WHERE ask_ok AND NOT leg_ok) FROM cls) x
WHERE gt.ok = 0
ORDER BY x.k;
-- stmt2 B: bundles that hold ask_dev and not agent_context_runtime. WANT B|bundles_ask_only=0|bundles_ask_only_after_t=0|nul_bundles=0.
WITH gate AS MATERIALIZED (
  SELECT s.sz, CASE WHEN s.sz > 33554432 THEN ('STOP-COST-GATE stmt2 bytes=' || s.sz::text)::int ELSE 0 END AS ok
  FROM (SELECT greatest(pg_total_relation_size('public.feature_bundles'::regclass), pg_total_relation_size('public.dho_chain_applied'::regclass)) AS sz) s),
t AS MATERIALIZED (
  SELECT d.applied_at FROM gate CROSS JOIN LATERAL (SELECT d.applied_at FROM public.dho_chain_applied d WHERE gate.ok = 0 AND d.revision = '0171') d),
gt AS MATERIALIZED (
  SELECT CASE WHEN c.n = 1 THEN 0 ELSE ('STOP-G stmt2 t_rows=' || c.n)::int END AS ok FROM (SELECT count(*) AS n FROM t) c),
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
SELECT 'B|bundles_ask_only=' || (SELECT count(*) FROM b WHERE has_ask AND NOT has_leg)
  || '|bundles_ask_only_after_t=' || (SELECT count(*) FROM b CROSS JOIN t WHERE has_ask AND NOT has_leg AND b.updated_at >= t.applied_at)
  || '|nul_bundles=' || (SELECT count(*) FROM b0 WHERE kind = 'nul') AS line
FROM gt WHERE gt.ok = 0;
ROLLBACK;
