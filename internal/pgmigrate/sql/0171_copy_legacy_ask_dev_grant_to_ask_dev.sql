-- Revision 0171 (down_revision 0170), written by hand. CHAOS-14804 (parent CHAOS-12292).
-- Copies the legacy agent_context_runtime grant to ask_dev, in the three places a grant lives: org_feature_overrides rows,
-- the org_licenses.features_override JSON, and the feature_bundles that the Stripe subscription sync rebuilds that JSON from.
-- It deletes nothing and keeps the legacy rows, JSON keys and flag row (inert). Every ops ACR decision is ask_dev OR the
-- legacy grant today, so the copy changes no ACR answer; it makes ask_dev alone enough, so the legacy side can go later.
--
-- The set L is every organization whose legacy decision is allowed and whose ask_dev decision is not. The classification
-- is a port of licensing.Decide for these two keys (both are explicit-purchase features, so there is no tier path): the
-- feature must be registered and enabled; an active org override wins (enabled = allow, disabled = deny); an expired
-- override falls through; then the license JSON key decides (present and truthy = allow, present and falsy = deny). A JSON
-- number is truthy as in Go's jsonTruth: when it rounds to a nonzero float64, so its magnitude is above 2^-1075 (1e-400 is
-- falsy). TestGrantCopyMigrationKeepsEveryDecisionForTheCopyableStates and TestLegacyGrantCensusProofs hold it to the Go engine.
--
-- In the license JSON it copies the legacy VALUE (not a literal true) to ask_dev, for every license that holds the legacy key
-- and no ask_dev key, also a falsy value and also under an active override: Go then decides ask_dev from the license as it
-- decides the legacy key, also after an override expires.
--
-- It also MIRRORS a legacy deny: an organization with an ACTIVE DISABLED legacy override, no ask_dev override row and no
-- ask_dev allow gets an ask_dev override row copied from it with is_enabled false. Without it the Stripe sync, which stores a
-- plan bundle's legacy key as ask_dev, would give that organization ask_dev and open ACR where an admin had denied it.
--
-- The walk REFUSES, writes nothing, and says counts only (never an organization id) when:
--   (a) an organization in L holds an explicit ask_dev deny (an active disabled override, or a falsy license key): an admin's
--       deny is never flipped, so the case is reported to the owner first;
--   (b) an organization in L holds the legacy grant on an override and an EXPIRED ask_dev override row: the expired row
--       falls through in Decide, so the copy could not be written (unique key) and a lapsed past decision is the owner's;
--   (e) an organization holds an ACTIVE DISABLED legacy override and an EXPIRED ask_dev override row and no ask_dev allow: the
--       deny cannot be mirrored (unique key) and the Stripe sync would then give it ask_dev; a lapsed past decision is the owner's;
--   (f) the agent_context_runtime feature flag is missing or disabled while a bundle, a license JSON or an override row still
--       holds the legacy key: the legacy decision is closed, and the copy (or the sync that stores the legacy key as ask_dev)
--       would open ask_dev past the closed switch;
--   (c) the ask_dev feature flag is missing or disabled while L is not empty: the copy would not grant;
--   (d) a features_override or a bundle holds the JSON escape for NUL: a jsonb cast would fail and print row data.
-- After the writes the same query must find L empty, else the walk fails and rolls back. The walk is one transaction, so
-- a refusal changes nothing. The four tables are locked first (SHARE ROW EXCLUSIVE): a Stripe sync waits and then reads
-- the copied bundles. A second run finds L empty and every bundle and license mapped: it writes no row.

DO $$
DECLARE
    classes text;
    nul_licenses bigint;
    nul_bundles bigint;
    to_copy bigint;
    denied bigint;
    expired_row bigint;
    deny_expired bigint;
    ask_flag uuid;
    ask_usable boolean;
    legacy_usable boolean;
    legacy_off_orgs bigint := 0;
    legacy_off_bundles bigint := 0;
    bundles_changed bigint := 0;
    licenses_changed bigint := 0;
    overrides_written bigint := 0;
    deny_mirrors bigint := 0;
    left_over bigint;
BEGIN
    LOCK TABLE public.feature_flags, public.org_feature_overrides, public.org_licenses, public.feature_bundles
        IN SHARE ROW EXCLUSIVE MODE;

    SELECT count(*) INTO nul_licenses FROM public.org_licenses WHERE strpos(features_override::text, '\u0000') > 0;
    SELECT count(*) INTO nul_bundles FROM public.feature_bundles WHERE strpos(features::text, '\u0000') > 0;
    IF nul_licenses + nul_bundles > 0 THEN
        RAISE EXCEPTION 'cannot copy the legacy ask_dev grant: % org_licenses row(s) and % feature_bundles row(s) hold a NUL escape in their JSON',
            nul_licenses, nul_bundles USING ERRCODE = 'check_violation';
    END IF;

    SELECT (f.is_enabled AND f.min_tier IN ('community', 'team', 'enterprise')) INTO legacy_usable
        FROM public.feature_flags f WHERE f.key = 'agent_context_runtime';
    IF NOT coalesce(legacy_usable, false) THEN
        SELECT count(*) INTO legacy_off_orgs FROM (
            SELECT l.org_id FROM public.org_licenses l
                WHERE json_typeof(l.features_override) = 'object' AND (l.features_override -> 'agent_context_runtime') IS NOT NULL
            UNION SELECT o.org_id FROM public.org_feature_overrides o JOIN public.feature_flags f ON f.id = o.feature_id
                WHERE f.key = 'agent_context_runtime') holders;
        SELECT count(*) INTO legacy_off_bundles FROM public.feature_bundles b
            WHERE CASE json_typeof(b.features)
                WHEN 'object' THEN (b.features -> 'agent_context_runtime') IS NOT NULL
                WHEN 'array' THEN EXISTS (SELECT 1 FROM json_array_elements(b.features) e WHERE e::text = '"agent_context_runtime"')
                ELSE false END;
        IF legacy_off_orgs + legacy_off_bundles > 0 THEN
            RAISE EXCEPTION 'cannot copy the legacy ask_dev grant: % organization(s) and % feature_bundles row(s) hold the legacy key while the agent_context_runtime feature flag is missing or disabled; the copy would open ask_dev past the closed switch',
                legacy_off_orgs, legacy_off_bundles USING ERRCODE = 'check_violation';
        END IF;
    END IF;

    classes := $cls$
WITH flags AS (
    SELECT f.key, f.id, (f.is_enabled AND f.min_tier IN ('community', 'team', 'enterprise')) AS usable
    FROM public.feature_flags f WHERE f.key IN ('agent_context_runtime', 'ask_dev')),
lic AS (
    SELECT l.org_id,
        CASE WHEN json_typeof(l.features_override) = 'object' THEN l.features_override -> 'agent_context_runtime' END AS v_leg,
        CASE WHEN json_typeof(l.features_override) = 'object' THEN l.features_override -> 'ask_dev' END AS v_ask
    FROM public.org_licenses l),
ov AS (
    SELECT o.org_id, f.key, o.is_enabled, o.expires_at
    FROM public.org_feature_overrides o JOIN flags f ON f.id = o.feature_id),
cand AS (
    SELECT org_id FROM ov
    UNION SELECT org_id FROM lic WHERE v_leg IS NOT NULL OR v_ask IS NOT NULL),
per AS (
    SELECT c.org_id, lic.v_leg, lic.v_ask,
        ol.org_id IS NOT NULL AS l_has, ol.is_enabled AS l_en, ol.expires_at AS l_exp,
        oa.org_id IS NOT NULL AS a_has, oa.is_enabled AS a_en, oa.expires_at AS a_exp,
        coalesce((SELECT usable FROM flags WHERE key = 'agent_context_runtime'), false) AS l_usable,
        coalesce((SELECT usable FROM flags WHERE key = 'ask_dev'), false) AS a_usable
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
$cls$;

    EXECUTE classes || $q$
SELECT count(*) FILTER (WHERE leg_ok AND NOT ask_ok),
       count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND ask_deny),
       count(*) FILTER (WHERE leg_ok AND NOT ask_ok AND NOT ask_deny AND l_active AND a_has AND NOT a_active),
       count(*) FILTER (WHERE l_active AND NOT l_en AND a_has AND NOT a_active AND NOT ask_ok)
FROM cls$q$ INTO to_copy, denied, expired_row, deny_expired;

    IF denied > 0 THEN
        RAISE EXCEPTION 'cannot copy the legacy ask_dev grant: % organization(s) hold the legacy grant and an explicit ask_dev deny; an explicit deny is never flipped, report them first', denied
            USING ERRCODE = 'check_violation';
    END IF;
    IF expired_row > 0 THEN
        RAISE EXCEPTION 'cannot copy the legacy ask_dev grant: % organization(s) hold the legacy grant on an override and an expired ask_dev override row; a lapsed past decision is reported first', expired_row
            USING ERRCODE = 'check_violation';
    END IF;
    IF deny_expired > 0 THEN
        RAISE EXCEPTION 'cannot copy the legacy ask_dev grant: % organization(s) hold a legacy deny override and an expired ask_dev override row; a lapsed past decision is reported first', deny_expired
            USING ERRCODE = 'check_violation';
    END IF;
    SELECT f.id, (f.is_enabled AND f.min_tier IN ('community', 'team', 'enterprise')) INTO ask_flag, ask_usable
        FROM public.feature_flags f WHERE f.key = 'ask_dev';
    IF to_copy > 0 AND (ask_flag IS NULL OR NOT ask_usable) THEN
        RAISE EXCEPTION 'cannot copy the legacy ask_dev grant: % organization(s) need it and the ask_dev feature flag is missing or disabled', to_copy
            USING ERRCODE = 'check_violation';
    END IF;

    UPDATE public.feature_bundles b
        SET features = CASE json_typeof(b.features)
                WHEN 'object' THEN (b.features::jsonb || jsonb_build_object('ask_dev', b.features::jsonb -> 'agent_context_runtime'))::json
                ELSE (b.features::jsonb || to_jsonb('ask_dev'::text))::json END,
            updated_at = now()
        WHERE CASE json_typeof(b.features)
            WHEN 'object' THEN (b.features -> 'agent_context_runtime') IS NOT NULL AND (b.features -> 'ask_dev') IS NULL
            WHEN 'array' THEN EXISTS (SELECT 1 FROM json_array_elements(b.features) e WHERE e::text = '"agent_context_runtime"')
                AND NOT EXISTS (SELECT 1 FROM json_array_elements(b.features) e WHERE e::text = '"ask_dev"')
            ELSE false END;
    GET DIAGNOSTICS bundles_changed = ROW_COUNT;

    EXECUTE classes || $q$
INSERT INTO public.org_feature_overrides (id, org_id, feature_id, is_enabled, expires_at, config, reason, created_by, updated_by, created_at, updated_at)
SELECT gen_random_uuid(), o.org_id, (SELECT id FROM flags WHERE key = 'ask_dev'), o.is_enabled, o.expires_at, o.config, o.reason,
       o.created_by, o.updated_by, o.created_at, o.updated_at
FROM cls JOIN public.org_feature_overrides o
  ON o.org_id = cls.org_id AND o.feature_id = (SELECT id FROM flags WHERE key = 'agent_context_runtime')
WHERE cls.leg_ok AND NOT cls.ask_ok AND cls.l_active
ON CONFLICT (org_id, feature_id) DO NOTHING$q$;
    GET DIAGNOSTICS overrides_written = ROW_COUNT;

    IF ask_flag IS NOT NULL THEN
        EXECUTE classes || $q$
INSERT INTO public.org_feature_overrides (id, org_id, feature_id, is_enabled, expires_at, config, reason, created_by, updated_by, created_at, updated_at)
SELECT gen_random_uuid(), o.org_id, (SELECT id FROM flags WHERE key = 'ask_dev'), false, o.expires_at, o.config, o.reason,
       o.created_by, o.updated_by, o.created_at, o.updated_at
FROM cls JOIN public.org_feature_overrides o
  ON o.org_id = cls.org_id AND o.feature_id = (SELECT id FROM flags WHERE key = 'agent_context_runtime')
WHERE cls.l_active AND NOT cls.l_en AND NOT cls.a_has AND NOT cls.ask_ok
ON CONFLICT (org_id, feature_id) DO NOTHING$q$;
        GET DIAGNOSTICS deny_mirrors = ROW_COUNT;
    END IF;

    -- After the override writes: the classification reads the license JSON, and a copied license value would hide the
    -- override cases (an organization's ask_dev would already decide from the license) from the two inserts above.
    UPDATE public.org_licenses l
        SET features_override = (l.features_override::jsonb
                || jsonb_build_object('ask_dev', l.features_override::jsonb -> 'agent_context_runtime'))::json,
            updated_at = now()
        WHERE json_typeof(l.features_override) = 'object' AND (l.features_override -> 'agent_context_runtime') IS NOT NULL
            AND (l.features_override -> 'ask_dev') IS NULL;
    GET DIAGNOSTICS licenses_changed = ROW_COUNT;

    EXECUTE classes || $q$SELECT count(*) FROM cls WHERE leg_ok AND NOT ask_ok$q$ INTO left_over;
    IF left_over > 0 THEN
        RAISE EXCEPTION 'the legacy ask_dev grant copy did not complete: % organization(s) still hold the legacy grant without ask_dev', left_over
            USING ERRCODE = 'check_violation';
    END IF;

    RAISE NOTICE 'legacy ask_dev grant copy: % override row(s), % license JSON row(s), % bundle(s) written; % deny mirror(s) written', overrides_written, licenses_changed, bundles_changed, deny_mirrors;
END
$$;
