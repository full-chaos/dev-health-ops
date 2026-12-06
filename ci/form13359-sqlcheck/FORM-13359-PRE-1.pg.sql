-- FORM-13359-PRE-1 (acp-plan13359, 2026-12-05; NEEDS ACP READ before any run): the PRE-roll reader read of the PR-S
--   (CHAOS-13359) platform roles pins. A pin holds only if, before the roll, both canonical session readers
--   (devhealth_api, devhealth_query_api) exist and hold the six platform role column reads the switch gives
--   (PlatformRoleReaderColumns: auth.platform_role_assignments principal_id, role_key, expires_at; auth.principals id,
--   kind, disabled_at), as DIRECT grants (the guard's snapshot reads the ACL: snapshotDirectGrants). A miss = no roll.
-- READ ONLY; catalog only (pg_roles, pg_class, pg_namespace, pg_attribute ACLs). One transaction REPEATABLE READ READ ONLY,
--   ends ROLLBACK. No SET. No write. PostgreSQL main DB, auth schema "auth".
-- Cost gate: EVERY statement starts with gate g: pg_class, pg_attribute and pg_namespace each <= 256 MiB total relation
--   size, else the ::int cast of the non-constant STOP text (it reads the size columns) aborts (ON_ERROR_STOP).
--   Row gate gm: both roles exist, else STOP-G.
-- Row bound: stmt0 1 row; stmt1 2 rows.
-- WANT:
--   "G0|0"
--   "READER|devhealth_api|platform_reads=6/6"
--   "READER|devhealth_query_api|platform_reads=6/6"
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;

-- stmt0 G0. WANT exactly "G0|0".
WITH g AS MATERIALIZED (
  SELECT CASE WHEN pg_total_relation_size('pg_catalog.pg_class') <= 268435456
              AND pg_total_relation_size('pg_catalog.pg_attribute') <= 268435456
              AND pg_total_relation_size('pg_catalog.pg_namespace') <= 268435456
         THEN 0 ELSE concat('STOP-COST-GATE stmt0 class=', pg_total_relation_size('pg_catalog.pg_class'),
                            ' attribute=', pg_total_relation_size('pg_catalog.pg_attribute'),
                            ' namespace=', pg_total_relation_size('pg_catalog.pg_namespace'))::int END AS ok),
gm AS MATERIALIZED (
  SELECT CASE WHEN (SELECT count(*) FROM g CROSS JOIN pg_catalog.pg_roles r
                    WHERE g.ok = 0 AND r.rolname IN ('devhealth_api', 'devhealth_query_api')) = 2
         THEN 0 ELSE concat('STOP-G stmt0 roles=', (SELECT count(*) FROM pg_catalog.pg_roles r
                    WHERE r.rolname IN ('devhealth_api', 'devhealth_query_api')))::int END AS ok)
SELECT 'G0|' || gm.ok AS line FROM gm;

-- stmt1 READER: per reader, how many of the six platform role columns it holds SELECT on as a direct column ACL entry.
WITH g AS MATERIALIZED (
  SELECT CASE WHEN pg_total_relation_size('pg_catalog.pg_class') <= 268435456
              AND pg_total_relation_size('pg_catalog.pg_attribute') <= 268435456
              AND pg_total_relation_size('pg_catalog.pg_namespace') <= 268435456
         THEN 0 ELSE concat('STOP-COST-GATE stmt1 class=', pg_total_relation_size('pg_catalog.pg_class'),
                            ' attribute=', pg_total_relation_size('pg_catalog.pg_attribute'),
                            ' namespace=', pg_total_relation_size('pg_catalog.pg_namespace'))::int END AS ok),
r AS MATERIALIZED (
  SELECT r.oid, r.rolname::text AS role FROM g CROSS JOIN pg_catalog.pg_roles r
  WHERE g.ok = 0 AND r.rolname IN ('devhealth_api', 'devhealth_query_api')),
gm AS MATERIALIZED (
  SELECT CASE WHEN (SELECT count(*) FROM r) = 2 THEN 0
         ELSE concat('STOP-G stmt1 roles=', (SELECT count(*) FROM r))::int END AS ok),
want(tbl, col) AS (VALUES ('platform_role_assignments', 'principal_id'), ('platform_role_assignments', 'role_key'),
  ('platform_role_assignments', 'expires_at'), ('principals', 'id'), ('principals', 'kind'), ('principals', 'disabled_at')),
held AS (
  SELECT DISTINCT r.role, w.tbl, w.col
  FROM gm CROSS JOIN r CROSS JOIN want w
  JOIN pg_catalog.pg_namespace n ON n.nspname = 'auth'
  JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = w.tbl
  JOIN pg_catalog.pg_attribute att ON att.attrelid = c.oid AND att.attname = w.col AND NOT att.attisdropped
  CROSS JOIN LATERAL aclexplode(att.attacl) a
  WHERE gm.ok = 0 AND a.grantee = r.oid AND a.privilege_type = 'SELECT')
SELECT ('READER|' || r.role || '|platform_reads=' || count(h.col) || '/6') COLLATE "C" AS line
FROM gm CROSS JOIN r LEFT JOIN held h ON h.role = r.role
WHERE gm.ok = 0
GROUP BY r.role
ORDER BY line;

ROLLBACK;
