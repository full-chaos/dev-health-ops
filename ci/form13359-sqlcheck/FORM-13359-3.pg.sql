-- FORM-13359-1 (acp-plan13359, 2026-12-05; NEEDS ACP READ before any run): the whole direct grant set of the auth
--   runtime role (devhealth_auth), the go-api role (devhealth_api) and the auth migrator (devhealth_auth_migrator) in the
--   schemas auth and public, PRE and POST the CHAOS-13359 roll (auth-migrate + auth-service, one build).
-- RT = the runtime role's set as the auth-migrate narrowing ratchet encodes it (authschema snapshotDirectGrants, public
--   objects named "public.<object>", narrowedGrants(S, nil) dedup + sort, narrowingDigest = first 16 hex of the sha256 of
--   the JSON of []GrantRecord): the value TestTheFixedOwnedGrantSetDigest pins. The role name is not in the encoding.
--   The encoding equals Go's only for plain identifiers: the name gate STOPs on any object or column outside
--   ^[a-z0-9_]+$ and any privilege outside ^[A-Z]+$. Proven only by the CI cell ci/form13359-sqlcheck (Go got= == RT).
-- API / MIG = row count + sha12 (md5) of the same encoding over that role's rows, for PRE == POST only.
-- GRP = one line per (role, kind, schema, object, privilege, grantable) with the column count, names only, for the diff.
-- READ ONLY; catalog only (pg_class, pg_attribute, pg_namespace, pg_roles); no table row, no id, no data.
-- One transaction REPEATABLE READ READ ONLY, ends ROLLBACK. No SET. No write. PostgreSQL main DB (devhealth).
-- Cost gate: EVERY statement starts with gate g (metadata only): pg_class, pg_attribute and pg_namespace each <= 256 MiB
--   total relation size, else the ::int cast of the non-constant STOP text (it reads the size columns) aborts the
--   transaction (ON_ERROR_STOP). Row gate gm: all three roles exist and every name is plain, else STOP-G.
-- Row bound: stmt0 1 row; stmt1 3 rows; stmt2 one row per GRP key (catalog-bounded; about 300 on the CI shape).
-- WANT:
--   "G0|0"
--   "API|rows=<n>|sha12=<12 hex>"           PRE == POST
--   "MIG|rows=<n>|sha12=<12 hex>"           PRE == POST
--   "RT|rows=<fixedOwnedGrantSetRows>|digest=<fixedOwnedGrantSetDigest>"   PRE and POST; PRE != pin = STOP, no roll
--   GRP lines: PRE == POST (diff 0 lines)
--   A role with no rows prints rows=0 and sha12=none / digest=none.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;

-- stmt0 G0. WANT exactly "G0|0".
WITH g AS MATERIALIZED (
  SELECT CASE WHEN pg_total_relation_size('pg_catalog.pg_class') <= 268435456
              AND pg_total_relation_size('pg_catalog.pg_attribute') <= 268435456
              AND pg_total_relation_size('pg_catalog.pg_namespace') <= 268435456
         THEN 0 ELSE concat('STOP-COST-GATE stmt0 class=', pg_total_relation_size('pg_catalog.pg_class'),
                            ' attribute=', pg_total_relation_size('pg_catalog.pg_attribute'),
                            ' namespace=', pg_total_relation_size('pg_catalog.pg_namespace'))::int END AS ok),
r AS MATERIALIZED (
  SELECT r.oid, r.rolname::text AS role FROM g CROSS JOIN pg_catalog.pg_roles r
  WHERE g.ok = 0 AND r.rolname IN ('devhealth_auth', 'devhealth_api', 'devhealth_auth_migrator')),
s AS MATERIALIZED (
  SELECT DISTINCT r.role, x.kind, CASE WHEN x.sch = 'public' THEN 'public.' || x.obj ELSE x.obj END AS object,
         x.sch, x.obj, x.col, x.priv, x.gr
  FROM g CROSS JOIN r CROSS JOIN LATERAL (
    SELECT 'relation'::text AS kind, n.nspname::text AS sch, c.relname::text AS obj, ''::text AS col,
           a.privilege_type::text AS priv, a.is_grantable AS gr
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    CROSS JOIN LATERAL aclexplode(c.relacl) a
    WHERE g.ok = 0 AND n.nspname IN ('auth', 'public') AND a.grantee = r.oid AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')
    UNION ALL
    SELECT 'column', n.nspname::text, c.relname::text, att.attname::text, a.privilege_type::text, a.is_grantable
    FROM pg_catalog.pg_attribute att
    JOIN pg_catalog.pg_class c ON c.oid = att.attrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    CROSS JOIN LATERAL aclexplode(att.attacl) a
    WHERE g.ok = 0 AND n.nspname IN ('auth', 'public') AND NOT att.attisdropped AND a.grantee = r.oid
    UNION ALL
    SELECT 'schema', n.nspname::text, n.nspname::text, '', a.privilege_type::text, a.is_grantable
    FROM pg_catalog.pg_namespace n
    CROSS JOIN LATERAL aclexplode(n.nspacl) a
    WHERE g.ok = 0 AND n.nspname IN ('auth', 'public') AND a.grantee = r.oid) x),
gm AS MATERIALIZED (
  SELECT CASE WHEN (SELECT count(*) FROM r) = 3
              AND (SELECT count(*) FROM s WHERE NOT (s.obj ~ '^[a-z0-9_]+$' AND s.col ~ '^[a-z0-9_]*$' AND s.priv ~ '^[A-Z]+$')) = 0
         THEN 0 ELSE concat('STOP-G stmt0 roles=', (SELECT count(*) FROM r),
                            ' badnames=', (SELECT count(*) FROM s WHERE NOT (s.obj ~ '^[a-z0-9_]+$' AND s.col ~ '^[a-z0-9_]*$' AND s.priv ~ '^[A-Z]+$')))::int END AS ok)
SELECT 'G0|' || gm.ok AS line FROM gm;

-- stmt1 RT / API / MIG, ordered by the line text.
WITH g AS MATERIALIZED (
  SELECT CASE WHEN pg_total_relation_size('pg_catalog.pg_class') <= 268435456
              AND pg_total_relation_size('pg_catalog.pg_attribute') <= 268435456
              AND pg_total_relation_size('pg_catalog.pg_namespace') <= 268435456
         THEN 0 ELSE concat('STOP-COST-GATE stmt1 class=', pg_total_relation_size('pg_catalog.pg_class'),
                            ' attribute=', pg_total_relation_size('pg_catalog.pg_attribute'),
                            ' namespace=', pg_total_relation_size('pg_catalog.pg_namespace'))::int END AS ok),
r AS MATERIALIZED (
  SELECT r.oid, r.rolname::text AS role FROM g CROSS JOIN pg_catalog.pg_roles r
  WHERE g.ok = 0 AND r.rolname IN ('devhealth_auth', 'devhealth_api', 'devhealth_auth_migrator')),
s AS MATERIALIZED (
  SELECT DISTINCT r.role, x.kind, CASE WHEN x.sch = 'public' THEN 'public.' || x.obj ELSE x.obj END AS object,
         x.sch, x.obj, x.col, x.priv, x.gr
  FROM g CROSS JOIN r CROSS JOIN LATERAL (
    SELECT 'relation'::text AS kind, n.nspname::text AS sch, c.relname::text AS obj, ''::text AS col,
           a.privilege_type::text AS priv, a.is_grantable AS gr
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    CROSS JOIN LATERAL aclexplode(c.relacl) a
    WHERE g.ok = 0 AND n.nspname IN ('auth', 'public') AND a.grantee = r.oid AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')
    UNION ALL
    SELECT 'column', n.nspname::text, c.relname::text, att.attname::text, a.privilege_type::text, a.is_grantable
    FROM pg_catalog.pg_attribute att
    JOIN pg_catalog.pg_class c ON c.oid = att.attrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    CROSS JOIN LATERAL aclexplode(att.attacl) a
    WHERE g.ok = 0 AND n.nspname IN ('auth', 'public') AND NOT att.attisdropped AND a.grantee = r.oid
    UNION ALL
    SELECT 'schema', n.nspname::text, n.nspname::text, '', a.privilege_type::text, a.is_grantable
    FROM pg_catalog.pg_namespace n
    CROSS JOIN LATERAL aclexplode(n.nspacl) a
    WHERE g.ok = 0 AND n.nspname IN ('auth', 'public') AND a.grantee = r.oid) x),
gm AS MATERIALIZED (
  SELECT CASE WHEN (SELECT count(*) FROM r) = 3
              AND (SELECT count(*) FROM s WHERE NOT (s.obj ~ '^[a-z0-9_]+$' AND s.col ~ '^[a-z0-9_]*$' AND s.priv ~ '^[A-Z]+$')) = 0
         THEN 0 ELSE concat('STOP-G stmt1 roles=', (SELECT count(*) FROM r),
                            ' badnames=', (SELECT count(*) FROM s WHERE NOT (s.obj ~ '^[a-z0-9_]+$' AND s.col ~ '^[a-z0-9_]*$' AND s.priv ~ '^[A-Z]+$')))::int END AS ok),
agg AS (
  SELECT role, count(*) AS n,
         '[' || string_agg('{"Kind":"' || s.kind || '","Object":"' || s.object || '","Column":"' || s.col || '","Privilege":"' || s.priv ||
         '","Grantable":' || CASE WHEN s.gr THEN 'true' ELSE 'false' END || '}', ',' ORDER BY s.kind COLLATE "C", s.object COLLATE "C", s.col COLLATE "C", s.priv COLLATE "C", s.gr) || ']' AS enc
  FROM s CROSS JOIN gm WHERE gm.ok = 0 GROUP BY role),
want AS (SELECT * FROM (VALUES ('devhealth_auth', 'RT'), ('devhealth_api', 'API'), ('devhealth_auth_migrator', 'MIG')) v(role, tag))
SELECT CASE WHEN want.tag = 'RT'
            THEN 'RT|rows=' || coalesce(agg.n, 0) || '|digest=' ||
                 coalesce(left(encode(sha256(convert_to(agg.enc, 'UTF8')), 'hex'), 16), 'none')
            ELSE want.tag || '|rows=' || coalesce(agg.n, 0) || '|sha12=' || coalesce(left(md5(agg.enc), 12), 'none') END AS line
FROM gm CROSS JOIN want LEFT JOIN agg ON agg.role = want.role
WHERE gm.ok = 0
ORDER BY 1;

-- stmt2 GRP: one line per role, kind, schema, object, privilege, grantable, with the column count (relation and schema
-- rows count 0 columns). Names only. PRE == POST.
WITH g AS MATERIALIZED (
  SELECT CASE WHEN pg_total_relation_size('pg_catalog.pg_class') <= 268435456
              AND pg_total_relation_size('pg_catalog.pg_attribute') <= 268435456
              AND pg_total_relation_size('pg_catalog.pg_namespace') <= 268435456
         THEN 0 ELSE concat('STOP-COST-GATE stmt2 class=', pg_total_relation_size('pg_catalog.pg_class'),
                            ' attribute=', pg_total_relation_size('pg_catalog.pg_attribute'),
                            ' namespace=', pg_total_relation_size('pg_catalog.pg_namespace'))::int END AS ok),
r AS MATERIALIZED (
  SELECT r.oid, r.rolname::text AS role FROM g CROSS JOIN pg_catalog.pg_roles r
  WHERE g.ok = 0 AND r.rolname IN ('devhealth_auth', 'devhealth_api', 'devhealth_auth_migrator')),
s AS MATERIALIZED (
  SELECT DISTINCT r.role, x.kind, CASE WHEN x.sch = 'public' THEN 'public.' || x.obj ELSE x.obj END AS object,
         x.sch, x.obj, x.col, x.priv, x.gr
  FROM g CROSS JOIN r CROSS JOIN LATERAL (
    SELECT 'relation'::text AS kind, n.nspname::text AS sch, c.relname::text AS obj, ''::text AS col,
           a.privilege_type::text AS priv, a.is_grantable AS gr
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    CROSS JOIN LATERAL aclexplode(c.relacl) a
    WHERE g.ok = 0 AND n.nspname IN ('auth', 'public') AND a.grantee = r.oid AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')
    UNION ALL
    SELECT 'column', n.nspname::text, c.relname::text, att.attname::text, a.privilege_type::text, a.is_grantable
    FROM pg_catalog.pg_attribute att
    JOIN pg_catalog.pg_class c ON c.oid = att.attrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    CROSS JOIN LATERAL aclexplode(att.attacl) a
    WHERE g.ok = 0 AND n.nspname IN ('auth', 'public') AND NOT att.attisdropped AND a.grantee = r.oid
    UNION ALL
    SELECT 'schema', n.nspname::text, n.nspname::text, '', a.privilege_type::text, a.is_grantable
    FROM pg_catalog.pg_namespace n
    CROSS JOIN LATERAL aclexplode(n.nspacl) a
    WHERE g.ok = 0 AND n.nspname IN ('auth', 'public') AND a.grantee = r.oid) x),
gm AS MATERIALIZED (
  SELECT CASE WHEN (SELECT count(*) FROM r) = 3
              AND (SELECT count(*) FROM s WHERE NOT (s.obj ~ '^[a-z0-9_]+$' AND s.col ~ '^[a-z0-9_]*$' AND s.priv ~ '^[A-Z]+$')) = 0
         THEN 0 ELSE concat('STOP-G stmt2 roles=', (SELECT count(*) FROM r),
                            ' badnames=', (SELECT count(*) FROM s WHERE NOT (s.obj ~ '^[a-z0-9_]+$' AND s.col ~ '^[a-z0-9_]*$' AND s.priv ~ '^[A-Z]+$')))::int END AS ok)
SELECT ('GRP|' || s.role || '|' || s.kind || '|' || s.sch || '|' || s.obj || '|' || s.priv || '|grantable=' || s.gr ||
       '|columns=' || count(*) FILTER (WHERE s.col <> '')) COLLATE "C" AS line
FROM s CROSS JOIN gm WHERE gm.ok = 0
GROUP BY s.role, s.kind, s.sch, s.obj, s.priv, s.gr
ORDER BY line;

ROLLBACK;
