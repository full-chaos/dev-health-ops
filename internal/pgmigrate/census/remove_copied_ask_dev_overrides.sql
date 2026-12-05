-- Removal of the 2 ask_dev override rows that revision 0171 copied (CHAOS-14922; owner word "remove", 12-05). A PROD WRITE:
-- a pm fork runs it from the 0600 run card, AFTER the 14922 acr / web / go-api rolls; never a lane.
-- One psql call, three transactions:
--   PRE  (REPEATABLE READ READ ONLY, ROLLBACK): stmt0 + stmt1. Every WANT is a STOP cast, so a mismatch aborts the script before
--        the write: orgs_by_prefix=2 (each target prefix names one organization), copy_rows=2 (the target rows by the 0171 marker),
--        legacy_active_enabled=2 (each target org keeps its active, enabled agent_context_runtime override).
--   WRITE (one transaction): stmt2 is a DO block. It selects the target rows by the 0171 marker and captures their primary keys;
--        exactly 2, else RAISE (STOP-REMOVAL-SELECT). It deletes WHERE id = ANY(those keys) RETURNING id; the returned keys must
--        equal the selected keys, else RAISE (STOP-REMOVAL-DELETE). stmt3 checks in the same transaction: target ask_dev rows
--        left = 0 and the 2 legacy rows still active and enabled, else a STOP cast. COMMIT runs only when all of that held:
--        with ON_ERROR_STOP an error stops the script before COMMIT and the open transaction is rolled back.
--   POST (REPEATABLE READ READ ONLY, ROLLBACK): stmt4. copy_rows=0 (the marker over every org), target_ask_rows=0,
--        target_legacy_active_enabled=2, else a STOP cast. The N lines print ofo_rows and ask_rows_total before and after: the card
--        checks that each differs by exactly 2.
-- The 0171 marker (the FORM-14922-0171-2 override discriminator): an ask_dev row of the same org equal to the org's
-- agent_context_runtime row on is_enabled, expires_at, config (md5 of its text), reason, created_by, updated_by, created_at and
-- updated_at (0171 copies exactly those), kind copy_allow (is_enabled true), with the legacy row active and enabled.
-- The target text: "target(org8, stamp) AS MATERIALIZED (VALUES ...)," holds the 2 org id prefixes (8 hex) and the created_at of
-- their copy rows (UTC, to the second). In this repo file both are SYNTHETIC. The run card's 0600 copy replaces that text, in each
-- of its 4 places, with the prod values; nothing else differs (the card cmp-checks it against this file). No SET, no psql variable.
-- No org id in full is read back; output is counts only.
-- Every statement has its own pg_total_relation_size gate over the tables it reads (cap 33554432); each STOP cast reads a value
-- (s.sz, a count). Work math: at most 3 tables x 4096 pages + one extra org_feature_overrides count = 16384 pages per statement.
-- Venue and role: the PRIMARY Postgres (not a replica), database devhealth, the role of the 0171 read-back (it reads
-- dho_chain_applied and writes org_feature_overrides). Run flags: psql -X -q -A -F"|" -v ON_ERROR_STOP=1 -f -.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
-- stmt0 G0 (PRE): the cost gate, the 0171 ledger row and both flag rows. WANT G0|cost_gate_ok=0.
WITH gate AS MATERIALIZED (
  SELECT s.sz, CASE WHEN s.sz > 33554432 THEN ('STOP-COST-GATE stmt0 bytes=' || s.sz::text)::int ELSE 0 END AS ok
  FROM (SELECT greatest(pg_total_relation_size('public.organizations'::regclass), pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass), pg_total_relation_size('public.dho_chain_applied'::regclass)) AS sz) s),
m AS MATERIALIZED (
  SELECT count(*) AS n FROM gate CROSS JOIN LATERAL (SELECT 1 FROM public.dho_chain_applied d WHERE gate.ok = 0 AND d.revision = '0171') x),
f AS MATERIALIZED (
  SELECT count(*) AS n FROM gate CROSS JOIN LATERAL (SELECT 1 FROM public.feature_flags f
    WHERE gate.ok = 0 AND f.key IN ('agent_context_runtime', 'ask_dev')) x),
gm AS MATERIALIZED (
  SELECT CASE WHEN m.n = 1 AND f.n = 2 THEN 0 ELSE ('STOP-G stmt0 m0171=' || m.n || ' flags=' || f.n)::int END AS ok FROM m CROSS JOIN f)
SELECT 'G0|cost_gate_ok=' || gm.ok AS line FROM gm;
-- stmt1 P + N (PRE): the target rows. WANT P|orgs_by_prefix=2|copy_rows=2|legacy_active_enabled=2, else STOP-PRE.
WITH gate AS MATERIALIZED (
  SELECT s.sz, CASE WHEN s.sz > 33554432 THEN ('STOP-COST-GATE stmt1 bytes=' || s.sz::text)::int ELSE 0 END AS ok
  FROM (SELECT greatest(pg_total_relation_size('public.organizations'::regclass), pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass)) AS sz) s),
target(org8, stamp) AS MATERIALIZED (VALUES ('0000000a', '2000-01-01T00:00:00Z'), ('0000000b', '2000-01-02T00:00:00Z')),
flags AS MATERIALIZED (
  SELECT f.key, f.id FROM gate CROSS JOIN LATERAL (SELECT f.key, f.id FROM public.feature_flags f
    WHERE gate.ok = 0 AND f.key IN ('agent_context_runtime', 'ask_dev')) f),
ov AS MATERIALIZED (
  SELECT o.id, o.org_id, fl.key, o.is_enabled, o.expires_at, md5(coalesce(o.config::text, '')) AS cfg, o.reason, o.created_by,
    o.updated_by, o.created_at, o.updated_at
  FROM gate CROSS JOIN LATERAL (SELECT o.* FROM public.org_feature_overrides o WHERE gate.ok = 0) o JOIN flags fl ON fl.id = o.feature_id),
sel AS MATERIALIZED (
  SELECT a.id, a.org_id FROM ov a
  JOIN ov l ON l.org_id = a.org_id AND l.key = 'agent_context_runtime'
  JOIN target tg ON left(a.org_id::text, 8) = tg.org8
    AND to_char(a.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') = tg.stamp
  WHERE a.key = 'ask_dev' AND a.is_enabled AND a.is_enabled = l.is_enabled AND a.created_at = l.created_at
    AND a.updated_at = l.updated_at AND a.created_by IS NOT DISTINCT FROM l.created_by
    AND a.updated_by IS NOT DISTINCT FROM l.updated_by AND a.reason IS NOT DISTINCT FROM l.reason
    AND a.expires_at IS NOT DISTINCT FROM l.expires_at AND a.cfg = l.cfg
    AND (l.expires_at IS NULL OR l.expires_at > now())),
leg AS MATERIALIZED (
  SELECT l.org_id FROM ov l JOIN target tg ON left(l.org_id::text, 8) = tg.org8
  WHERE l.key = 'agent_context_runtime' AND l.is_enabled AND (l.expires_at IS NULL OR l.expires_at > now())),
task AS MATERIALIZED (
  SELECT a.id FROM ov a JOIN target tg ON left(a.org_id::text, 8) = tg.org8 WHERE a.key = 'ask_dev'),
orgs AS MATERIALIZED (
  SELECT o.id FROM gate CROSS JOIN LATERAL (SELECT o.id FROM public.organizations o WHERE gate.ok = 0) o
  JOIN target tg ON left(o.id::text, 8) = tg.org8),
ck AS MATERIALIZED (
  SELECT (SELECT count(*) FROM orgs) AS o, (SELECT count(*) FROM sel) AS s, (SELECT count(DISTINCT org_id) FROM leg) AS l),
gk AS MATERIALIZED (
  SELECT CASE WHEN ck.o = 2 AND ck.s = 2 AND ck.l = 2 THEN 0
    ELSE ('STOP-PRE orgs_by_prefix=' || ck.o || ' copy_rows=' || ck.s || ' legacy_active_enabled=' || ck.l)::int END AS ok FROM ck)
SELECT x.line FROM gk CROSS JOIN (
  SELECT 1 AS k, 'P|orgs_by_prefix=' || ck.o || '|copy_rows=' || ck.s || '|legacy_active_enabled=' || ck.l AS line FROM ck
  UNION ALL
  SELECT 2, 'N|ofo_rows=' || (SELECT count(*) FROM gate CROSS JOIN LATERAL (SELECT 1 FROM public.org_feature_overrides o WHERE gate.ok = 0) r)
    || '|ask_rows_total=' || (SELECT count(*) FROM ov WHERE key = 'ask_dev')) x
WHERE gk.ok = 0
ORDER BY x.k;
ROLLBACK;
BEGIN;
-- stmt2 WRITE: select the target rows by the 0171 marker, capture their keys, exactly 2; delete by those keys, exactly those 2.
DO $remove$
DECLARE
  sz bigint;
  ids uuid[];
  gone uuid[];
BEGIN
  SELECT greatest(pg_total_relation_size('public.organizations'::regclass), pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass)) INTO sz;
  IF sz > 33554432 THEN
    RAISE EXCEPTION 'STOP-COST-GATE stmt2 bytes=%', sz;
  END IF;
  WITH gate AS MATERIALIZED (
    SELECT s.sz, CASE WHEN s.sz > 33554432 THEN ('STOP-COST-GATE stmt2 bytes=' || s.sz::text)::int ELSE 0 END AS ok
    FROM (SELECT greatest(pg_total_relation_size('public.organizations'::regclass), pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass)) AS sz) s),
  target(org8, stamp) AS MATERIALIZED (VALUES ('0000000a', '2000-01-01T00:00:00Z'), ('0000000b', '2000-01-02T00:00:00Z')),
  flags AS MATERIALIZED (
    SELECT f.key, f.id FROM gate CROSS JOIN LATERAL (SELECT f.key, f.id FROM public.feature_flags f
      WHERE gate.ok = 0 AND f.key IN ('agent_context_runtime', 'ask_dev')) f),
  ov AS MATERIALIZED (
    SELECT o.id, o.org_id, fl.key, o.is_enabled, o.expires_at, md5(coalesce(o.config::text, '')) AS cfg, o.reason, o.created_by,
      o.updated_by, o.created_at, o.updated_at
    FROM gate CROSS JOIN LATERAL (SELECT o.* FROM public.org_feature_overrides o WHERE gate.ok = 0) o JOIN flags fl ON fl.id = o.feature_id),
  sel AS MATERIALIZED (
    SELECT a.id, a.org_id FROM ov a
    JOIN ov l ON l.org_id = a.org_id AND l.key = 'agent_context_runtime'
    JOIN target tg ON left(a.org_id::text, 8) = tg.org8
      AND to_char(a.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') = tg.stamp
    WHERE a.key = 'ask_dev' AND a.is_enabled AND a.is_enabled = l.is_enabled AND a.created_at = l.created_at
      AND a.updated_at = l.updated_at AND a.created_by IS NOT DISTINCT FROM l.created_by
      AND a.updated_by IS NOT DISTINCT FROM l.updated_by AND a.reason IS NOT DISTINCT FROM l.reason
      AND a.expires_at IS NOT DISTINCT FROM l.expires_at AND a.cfg = l.cfg
      AND (l.expires_at IS NULL OR l.expires_at > now())),
  leg AS MATERIALIZED (
    SELECT l.org_id FROM ov l JOIN target tg ON left(l.org_id::text, 8) = tg.org8
    WHERE l.key = 'agent_context_runtime' AND l.is_enabled AND (l.expires_at IS NULL OR l.expires_at > now())),
  task AS MATERIALIZED (
    SELECT a.id FROM ov a JOIN target tg ON left(a.org_id::text, 8) = tg.org8 WHERE a.key = 'ask_dev')
  SELECT array_agg(sel.id ORDER BY sel.id) INTO ids FROM sel;
  IF coalesce(array_length(ids, 1), 0) <> 2 THEN
    RAISE EXCEPTION 'STOP-REMOVAL-SELECT rows=%', coalesce(array_length(ids, 1), 0);
  END IF;
  WITH d AS (DELETE FROM public.org_feature_overrides o WHERE o.id = ANY(ids) RETURNING o.id)
  SELECT array_agg(d.id ORDER BY d.id) INTO gone FROM d;
  IF gone IS DISTINCT FROM ids THEN
    RAISE EXCEPTION 'STOP-REMOVAL-DELETE rows=%', coalesce(array_length(gone, 1), 0);
  END IF;
END
$remove$;
-- stmt3 WRITE check (same transaction): WANT W|target_ask_rows_left=0|target_legacy_active_enabled=2, else STOP-WRITE.
WITH gate AS MATERIALIZED (
  SELECT s.sz, CASE WHEN s.sz > 33554432 THEN ('STOP-COST-GATE stmt3 bytes=' || s.sz::text)::int ELSE 0 END AS ok
  FROM (SELECT greatest(pg_total_relation_size('public.organizations'::regclass), pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass)) AS sz) s),
target(org8, stamp) AS MATERIALIZED (VALUES ('0000000a', '2000-01-01T00:00:00Z'), ('0000000b', '2000-01-02T00:00:00Z')),
flags AS MATERIALIZED (
  SELECT f.key, f.id FROM gate CROSS JOIN LATERAL (SELECT f.key, f.id FROM public.feature_flags f
    WHERE gate.ok = 0 AND f.key IN ('agent_context_runtime', 'ask_dev')) f),
ov AS MATERIALIZED (
  SELECT o.id, o.org_id, fl.key, o.is_enabled, o.expires_at, md5(coalesce(o.config::text, '')) AS cfg, o.reason, o.created_by,
    o.updated_by, o.created_at, o.updated_at
  FROM gate CROSS JOIN LATERAL (SELECT o.* FROM public.org_feature_overrides o WHERE gate.ok = 0) o JOIN flags fl ON fl.id = o.feature_id),
sel AS MATERIALIZED (
  SELECT a.id, a.org_id FROM ov a
  JOIN ov l ON l.org_id = a.org_id AND l.key = 'agent_context_runtime'
  JOIN target tg ON left(a.org_id::text, 8) = tg.org8
    AND to_char(a.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') = tg.stamp
  WHERE a.key = 'ask_dev' AND a.is_enabled AND a.is_enabled = l.is_enabled AND a.created_at = l.created_at
    AND a.updated_at = l.updated_at AND a.created_by IS NOT DISTINCT FROM l.created_by
    AND a.updated_by IS NOT DISTINCT FROM l.updated_by AND a.reason IS NOT DISTINCT FROM l.reason
    AND a.expires_at IS NOT DISTINCT FROM l.expires_at AND a.cfg = l.cfg
    AND (l.expires_at IS NULL OR l.expires_at > now())),
leg AS MATERIALIZED (
  SELECT l.org_id FROM ov l JOIN target tg ON left(l.org_id::text, 8) = tg.org8
  WHERE l.key = 'agent_context_runtime' AND l.is_enabled AND (l.expires_at IS NULL OR l.expires_at > now())),
task AS MATERIALIZED (
  SELECT a.id FROM ov a JOIN target tg ON left(a.org_id::text, 8) = tg.org8 WHERE a.key = 'ask_dev'),
ck AS MATERIALIZED (SELECT (SELECT count(*) FROM task) AS a, (SELECT count(DISTINCT org_id) FROM leg) AS l),
gk AS MATERIALIZED (
  SELECT CASE WHEN ck.a = 0 AND ck.l = 2 THEN 0
    ELSE ('STOP-WRITE target_ask_rows_left=' || ck.a || ' target_legacy_active_enabled=' || ck.l)::int END AS ok FROM ck)
SELECT 'W|target_ask_rows_left=' || ck.a || '|target_legacy_active_enabled=' || ck.l AS line FROM gk CROSS JOIN ck WHERE gk.ok = 0;
COMMIT;
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
-- stmt4 Q + N (POST): WANT Q|copy_rows=0|target_ask_rows=0|target_legacy_active_enabled=2, else STOP-POST.
WITH gate AS MATERIALIZED (
  SELECT s.sz, CASE WHEN s.sz > 33554432 THEN ('STOP-COST-GATE stmt4 bytes=' || s.sz::text)::int ELSE 0 END AS ok
  FROM (SELECT greatest(pg_total_relation_size('public.organizations'::regclass), pg_total_relation_size('public.feature_flags'::regclass), pg_total_relation_size('public.org_feature_overrides'::regclass)) AS sz) s),
target(org8, stamp) AS MATERIALIZED (VALUES ('0000000a', '2000-01-01T00:00:00Z'), ('0000000b', '2000-01-02T00:00:00Z')),
flags AS MATERIALIZED (
  SELECT f.key, f.id FROM gate CROSS JOIN LATERAL (SELECT f.key, f.id FROM public.feature_flags f
    WHERE gate.ok = 0 AND f.key IN ('agent_context_runtime', 'ask_dev')) f),
ov AS MATERIALIZED (
  SELECT o.id, o.org_id, fl.key, o.is_enabled, o.expires_at, md5(coalesce(o.config::text, '')) AS cfg, o.reason, o.created_by,
    o.updated_by, o.created_at, o.updated_at
  FROM gate CROSS JOIN LATERAL (SELECT o.* FROM public.org_feature_overrides o WHERE gate.ok = 0) o JOIN flags fl ON fl.id = o.feature_id),
sel AS MATERIALIZED (
  SELECT a.id, a.org_id FROM ov a
  JOIN ov l ON l.org_id = a.org_id AND l.key = 'agent_context_runtime'
  JOIN target tg ON left(a.org_id::text, 8) = tg.org8
    AND to_char(a.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') = tg.stamp
  WHERE a.key = 'ask_dev' AND a.is_enabled AND a.is_enabled = l.is_enabled AND a.created_at = l.created_at
    AND a.updated_at = l.updated_at AND a.created_by IS NOT DISTINCT FROM l.created_by
    AND a.updated_by IS NOT DISTINCT FROM l.updated_by AND a.reason IS NOT DISTINCT FROM l.reason
    AND a.expires_at IS NOT DISTINCT FROM l.expires_at AND a.cfg = l.cfg
    AND (l.expires_at IS NULL OR l.expires_at > now())),
leg AS MATERIALIZED (
  SELECT l.org_id FROM ov l JOIN target tg ON left(l.org_id::text, 8) = tg.org8
  WHERE l.key = 'agent_context_runtime' AND l.is_enabled AND (l.expires_at IS NULL OR l.expires_at > now())),
task AS MATERIALIZED (
  SELECT a.id FROM ov a JOIN target tg ON left(a.org_id::text, 8) = tg.org8 WHERE a.key = 'ask_dev'),
allcopy AS MATERIALIZED (
  SELECT a.id FROM ov a JOIN ov l ON l.org_id = a.org_id AND l.key = 'agent_context_runtime'
  WHERE a.key = 'ask_dev' AND a.is_enabled = l.is_enabled AND a.created_at = l.created_at AND a.updated_at = l.updated_at
    AND a.created_by IS NOT DISTINCT FROM l.created_by AND a.updated_by IS NOT DISTINCT FROM l.updated_by
    AND a.reason IS NOT DISTINCT FROM l.reason AND a.expires_at IS NOT DISTINCT FROM l.expires_at AND a.cfg = l.cfg),
ck AS MATERIALIZED (
  SELECT (SELECT count(*) FROM allcopy) AS c, (SELECT count(*) FROM task) AS a, (SELECT count(DISTINCT org_id) FROM leg) AS l),
gk AS MATERIALIZED (
  SELECT CASE WHEN ck.c = 0 AND ck.a = 0 AND ck.l = 2 THEN 0
    ELSE ('STOP-POST copy_rows=' || ck.c || ' target_ask_rows=' || ck.a || ' target_legacy_active_enabled=' || ck.l)::int END AS ok FROM ck)
SELECT x.line FROM gk CROSS JOIN (
  SELECT 1 AS k, 'Q|copy_rows=' || ck.c || '|target_ask_rows=' || ck.a || '|target_legacy_active_enabled=' || ck.l AS line FROM ck
  UNION ALL
  SELECT 2, 'N|ofo_rows=' || (SELECT count(*) FROM gate CROSS JOIN LATERAL (SELECT 1 FROM public.org_feature_overrides o WHERE gate.ok = 0) r)
    || '|ask_rows_total=' || (SELECT count(*) FROM ov WHERE key = 'ask_dev')) x
WHERE gk.ok = 0
ORDER BY x.k;
ROLLBACK;
