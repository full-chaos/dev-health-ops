-- FORM-SHDEP-59-1 (acp-train43, 2026-12-02, PRE; NEEDS ACP READ before any run) = PRECOND -3 P0i: no River-leg role holds an
-- -2 = -1 4bc611a95c0c + the WANT comments in the real printed form (true/false).
-- ACL entry in a database OTHER than the app DB. READ ONLY; catalog only (pg_shdepend, pg_roles, pg_database; no table row).
-- PostgreSQL main DB (the app DB the River hooks migrate). One transaction REPEATABLE READ READ ONLY, ends ROLLBACK. No SET.
-- No write. No org id. Output = role names + booleans + counts only (no database name, no object name).
-- Why (code at ops c8aab7c66b31): roleacl.Enumerate's self-check (internal/storage/roleacl/roleacl.go:327-352) reports every
--   pg_shdepend 'a' row of the role that no enumerated grant explains; revokeStatements then refuses (roleacl.go:451-454).
--   A row with dbid NOT IN (0, current db) is NEVER explained (the explain arm and the extension arm both need dbid = 0 or
--   the current db), so ONE such row fails the caller. dbid 0 rows (shared objects: database, tablespace, parameter ACLs)
--   ARE explained by the enumeration (roleacl.go:262-283, 318: the role's grants on every database are enumerable) and are
--   not counted here.
-- Callers in the River legs (internal/rivermigrate + internal/storage/river) and their roles (prod render values):
--   river-migrate hook: internal/storage/river/migrate.go:1007 RevokeStatementsOutside(QueryAPIRole) -> roleacl.go:418-419
--     Enumerate = devhealth_query_api (QUERY_API_DATABASE_ROLE); fails as migrate.go:1009 -> :456-457 -> rivermigrate.go:318-320.
--   provision-roles hook (`dho migrate roles`, internal/rivermigrate/roles.go): internal/storage/roleprovision/roleprovision.go:497
--     Enumerate per configured login = devhealth_domain, devhealth_queue, devhealth_coordinator, devhealth_keda_readonly,
--     devhealth_migrator; an unexplained row is judged a problem there.
--   (Not a hook: query-api readiness internal/storage/postgres/query_api_authorization.go:273 Enumerate = devhealth_query_api.)
-- Cost gate: EVERY statement CROSS JOINs gate g. g reads pg_catalog only: the app DB markers exist (auth.sessions,
--   river.river_job, public.sync_run_cancel_requests), devhealth_query_api exists, and the 6 roles hold <= 1,000,000 'a' rows
--   (pg_shdepend is read by its (refclassid, refobjid) index); else the ::int cast of the non-constant STOP text aborts the
--   transaction (run with ON_ERROR_STOP). Row bound: stmt0 1, stmt1 6, stmt2 1.
-- WANT (prod): "G0|0"; 6 rows "SHDEP|<role>|true|0"; "SHDEP-OTHERDB-TOTAL|0". Any count > 0 = STOP before START.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;

-- stmt0 G0. WANT exactly "G0|0".
WITH g AS (
  SELECT CASE WHEN to_regclass('auth.sessions') IS NOT NULL AND to_regclass('river.river_job') IS NOT NULL
              AND to_regclass('public.sync_run_cancel_requests') IS NOT NULL
              AND (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = 'devhealth_query_api') = 1
              AND (SELECT count(*) FROM pg_catalog.pg_shdepend d
                    WHERE d.refclassid = 'pg_catalog.pg_authid'::regclass AND d.deptype = 'a'
                      AND d.refobjid IN (SELECT oid FROM pg_catalog.pg_roles WHERE rolname IN ('devhealth_query_api', 'devhealth_domain', 'devhealth_queue', 'devhealth_coordinator', 'devhealth_keda_readonly', 'devhealth_migrator'))) <= 1000000
         THEN 0
         ELSE concat('STOP-G stmt0 app_db_markers=',
                     (to_regclass('auth.sessions') IS NOT NULL)::int + (to_regclass('river.river_job') IS NOT NULL)::int
                       + (to_regclass('public.sync_run_cancel_requests') IS NOT NULL)::int,
                     ' query_api_role=', (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = 'devhealth_query_api'),
                     ' acl_rows=', (SELECT count(*) FROM pg_catalog.pg_shdepend d
                                    WHERE d.refclassid = 'pg_catalog.pg_authid'::regclass AND d.deptype = 'a'
                                      AND d.refobjid IN (SELECT oid FROM pg_catalog.pg_roles WHERE rolname IN ('devhealth_query_api', 'devhealth_domain', 'devhealth_queue', 'devhealth_coordinator', 'devhealth_keda_readonly', 'devhealth_migrator'))))::int
         END AS g_ok)
SELECT 'G0|' || g.g_ok AS line FROM g;

-- stmt1 one row per River-leg role: exists, ACL rows in OTHER databases. WANT 6 rows "SHDEP|<role>|true|0".
WITH g AS (
  SELECT CASE WHEN to_regclass('auth.sessions') IS NOT NULL AND to_regclass('river.river_job') IS NOT NULL
              AND to_regclass('public.sync_run_cancel_requests') IS NOT NULL
              AND (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = 'devhealth_query_api') = 1
              AND (SELECT count(*) FROM pg_catalog.pg_shdepend d
                    WHERE d.refclassid = 'pg_catalog.pg_authid'::regclass AND d.deptype = 'a'
                      AND d.refobjid IN (SELECT oid FROM pg_catalog.pg_roles WHERE rolname IN ('devhealth_query_api', 'devhealth_domain', 'devhealth_queue', 'devhealth_coordinator', 'devhealth_keda_readonly', 'devhealth_migrator'))) <= 1000000
         THEN 0
         ELSE concat('STOP-G stmt1 app_db_markers=',
                     (to_regclass('auth.sessions') IS NOT NULL)::int + (to_regclass('river.river_job') IS NOT NULL)::int
                       + (to_regclass('public.sync_run_cancel_requests') IS NOT NULL)::int,
                     ' query_api_role=', (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = 'devhealth_query_api'),
                     ' acl_rows=', (SELECT count(*) FROM pg_catalog.pg_shdepend d
                                    WHERE d.refclassid = 'pg_catalog.pg_authid'::regclass AND d.deptype = 'a'
                                      AND d.refobjid IN (SELECT oid FROM pg_catalog.pg_roles WHERE rolname IN ('devhealth_query_api', 'devhealth_domain', 'devhealth_queue', 'devhealth_coordinator', 'devhealth_keda_readonly', 'devhealth_migrator'))))::int
         END AS g_ok),
want(role) AS (VALUES ('devhealth_query_api'), ('devhealth_domain'), ('devhealth_queue'), ('devhealth_coordinator'), ('devhealth_keda_readonly'), ('devhealth_migrator'))
SELECT 'SHDEP|' || w.role || '|' || EXISTS (SELECT 1 FROM pg_catalog.pg_roles r WHERE r.rolname = w.role)::text || '|' ||
       (SELECT count(*) FROM pg_catalog.pg_shdepend d
         WHERE d.refclassid = 'pg_catalog.pg_authid'::regclass AND d.deptype = 'a'
                      AND d.dbid <> 0 AND d.dbid <> (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())
           AND d.refobjid = (SELECT r.oid FROM pg_catalog.pg_roles r WHERE r.rolname = w.role)) AS line
FROM want AS w CROSS JOIN g
WHERE g.g_ok = 0
ORDER BY w.role;

-- stmt2 the total over the 6 roles. WANT exactly "SHDEP-OTHERDB-TOTAL|0".
WITH g AS (
  SELECT CASE WHEN to_regclass('auth.sessions') IS NOT NULL AND to_regclass('river.river_job') IS NOT NULL
              AND to_regclass('public.sync_run_cancel_requests') IS NOT NULL
              AND (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = 'devhealth_query_api') = 1
              AND (SELECT count(*) FROM pg_catalog.pg_shdepend d
                    WHERE d.refclassid = 'pg_catalog.pg_authid'::regclass AND d.deptype = 'a'
                      AND d.refobjid IN (SELECT oid FROM pg_catalog.pg_roles WHERE rolname IN ('devhealth_query_api', 'devhealth_domain', 'devhealth_queue', 'devhealth_coordinator', 'devhealth_keda_readonly', 'devhealth_migrator'))) <= 1000000
         THEN 0
         ELSE concat('STOP-G stmt2 app_db_markers=',
                     (to_regclass('auth.sessions') IS NOT NULL)::int + (to_regclass('river.river_job') IS NOT NULL)::int
                       + (to_regclass('public.sync_run_cancel_requests') IS NOT NULL)::int,
                     ' query_api_role=', (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = 'devhealth_query_api'),
                     ' acl_rows=', (SELECT count(*) FROM pg_catalog.pg_shdepend d
                                    WHERE d.refclassid = 'pg_catalog.pg_authid'::regclass AND d.deptype = 'a'
                                      AND d.refobjid IN (SELECT oid FROM pg_catalog.pg_roles WHERE rolname IN ('devhealth_query_api', 'devhealth_domain', 'devhealth_queue', 'devhealth_coordinator', 'devhealth_keda_readonly', 'devhealth_migrator'))))::int
         END AS g_ok)
SELECT 'SHDEP-OTHERDB-TOTAL|' || (SELECT count(*) FROM pg_catalog.pg_shdepend d
         WHERE d.refclassid = 'pg_catalog.pg_authid'::regclass AND d.deptype = 'a'
                      AND d.dbid <> 0 AND d.dbid <> (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())
           AND d.refobjid IN (SELECT r.oid FROM pg_catalog.pg_roles r WHERE r.rolname IN ('devhealth_query_api', 'devhealth_domain', 'devhealth_queue', 'devhealth_coordinator', 'devhealth_keda_readonly', 'devhealth_migrator'))) AS line
FROM g
WHERE g.g_ok = 0;

ROLLBACK;
