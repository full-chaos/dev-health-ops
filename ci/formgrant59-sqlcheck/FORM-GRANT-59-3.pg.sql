-- FORM-GRANT-59-1 (acp-train43, 2026-12-02, PRE; NEEDS ACP READ before any run) = the STEP 359 READBACK W3 grant read (acp RULING -2 item 3 W3).
-- -3 = -2 f80ffd4258d7 + the WANT comments in the real printed form (true/false).
-- -2 = -1 9a38c5e7e25b + acp LOW-1 (stmt0 ELSE text names the auth-column count; stmt3 ELSE count uses the relkind filter of its WHEN).
-- Base = w59/research/R-AUTH-59-1.sql ed41fc5193f4, moved into the FORM rules. READ ONLY; catalog + privilege functions only (no table row is read).
-- PostgreSQL main DB (the db of the api / query-api roles). One transaction REPEATABLE READ READ ONLY, ends ROLLBACK. No SET. No write. No org id.
-- Output = role / schema / table / column NAMES + booleans + counts only.
-- Roles (prod values: authService.migrate.sessionReaders goApi + queryApi -> AUTH_SESSION_READER_ROLES on the auth-migrate Job; the api role
--   = go-api APIDatabaseRole): devhealth_api, devhealth_query_api. Schema 'auth' = the AUTH_DATABASE_SCHEMA default (values.prod.yaml sets
--   none; the gate STOPs when the 5 auth tables are not in schema 'auth').
-- Lists at ops c8aab7c66b31 (research R-AUTH-59-1.md): SessionReaderReads (platformRolesOwned=true): sessions(id, principal_id, revoked_at,
--   legacy_token_version, created_at, web_session_id), users(principal_id, password_updated_at), platform_role_assignments(principal_id,
--   role_key, expires_at), principals(id, kind, disabled_at) -> BOTH roles; WorkloadReaderReads workloads(principal_id, name,
--   organization_id, audiences, disabled_at) -> devhealth_api only. The api role manifest row at c8aab7c6
--   internal/storage/postgres/api_authorization.go:253 = {"sync_run_cancel_requests", insert true, update false, delete false} (SELECT implicit).
-- Cost gate: EVERY statement CROSS JOINs gate g. g reads pg_catalog only: the 2 roles exist, the 5 auth tables + public.sync_run_cancel_requests
--   exist, and the auth schema holds <= 400 user columns (the EXTRA sweep walks every auth column x 2 roles); else the ::int cast of the
--   non-constant STOP text aborts the transaction (run with ON_ERROR_STOP). Row bound: stmt1 33 rows, stmt2 2, stmt3 <= 800 (LIMIT 50), stmt4 1.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;

-- stmt0 G0. WANT exactly "G0|0".
WITH g AS (
  SELECT CASE WHEN (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname IN ('devhealth_api', 'devhealth_query_api')) = 2
              AND (SELECT count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'auth' AND c.relkind IN ('r', 'p')
                      AND c.relname IN ('sessions', 'users', 'platform_role_assignments', 'principals', 'workloads')) = 5
              AND (SELECT count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND c.relname = 'sync_run_cancel_requests') = 1
              AND (SELECT count(*) FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
                    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'auth' AND c.relkind IN ('r', 'p', 'v', 'm', 'f') AND a.attnum > 0 AND NOT a.attisdropped) <= 400
         THEN 0
         ELSE concat('STOP-G roles=', (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname IN ('devhealth_api', 'devhealth_query_api')),
                     ' auth_tables=', (SELECT count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                                        WHERE n.nspname = 'auth' AND c.relkind IN ('r', 'p')
                                          AND c.relname IN ('sessions', 'users', 'platform_role_assignments', 'principals', 'workloads')),
                     ' cancel_table=', (SELECT count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                                         WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND c.relname = 'sync_run_cancel_requests'),
                     ' auth_columns=', (SELECT count(*) FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
                                         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                                         WHERE n.nspname = 'auth' AND c.relkind IN ('r', 'p', 'v', 'm', 'f') AND a.attnum > 0 AND NOT a.attisdropped))::int
         END AS g_ok)
SELECT 'G0|' || g.g_ok AS line FROM g;

-- stmt1 COL: one row per role x listed column. WANT 33 rows, every one ending "|true".
WITH g AS (
  SELECT CASE WHEN (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname IN ('devhealth_api', 'devhealth_query_api')) = 2
              AND (SELECT count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'auth' AND c.relkind IN ('r', 'p')
                      AND c.relname IN ('sessions', 'users', 'platform_role_assignments', 'principals', 'workloads')) = 5
         THEN 0 ELSE concat('STOP-G stmt1 roles/tables=', (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname IN ('devhealth_api', 'devhealth_query_api')))::int END AS g_ok),
want(role, tbl, col) AS (VALUES
  ('devhealth_api','sessions','id'),('devhealth_api','sessions','principal_id'),('devhealth_api','sessions','revoked_at'),
  ('devhealth_api','sessions','legacy_token_version'),('devhealth_api','sessions','created_at'),('devhealth_api','sessions','web_session_id'),
  ('devhealth_api','users','principal_id'),('devhealth_api','users','password_updated_at'),
  ('devhealth_api','platform_role_assignments','principal_id'),('devhealth_api','platform_role_assignments','role_key'),('devhealth_api','platform_role_assignments','expires_at'),
  ('devhealth_api','principals','id'),('devhealth_api','principals','kind'),('devhealth_api','principals','disabled_at'),
  ('devhealth_api','workloads','principal_id'),('devhealth_api','workloads','name'),('devhealth_api','workloads','organization_id'),
  ('devhealth_api','workloads','audiences'),('devhealth_api','workloads','disabled_at'),
  ('devhealth_query_api','sessions','id'),('devhealth_query_api','sessions','principal_id'),('devhealth_query_api','sessions','revoked_at'),
  ('devhealth_query_api','sessions','legacy_token_version'),('devhealth_query_api','sessions','created_at'),('devhealth_query_api','sessions','web_session_id'),
  ('devhealth_query_api','users','principal_id'),('devhealth_query_api','users','password_updated_at'),
  ('devhealth_query_api','platform_role_assignments','principal_id'),('devhealth_query_api','platform_role_assignments','role_key'),('devhealth_query_api','platform_role_assignments','expires_at'),
  ('devhealth_query_api','principals','id'),('devhealth_query_api','principals','kind'),('devhealth_query_api','principals','disabled_at'))
SELECT 'COL|' || w.role || '|' || w.tbl || '|' || w.col || '|' ||
       has_column_privilege(w.role, format('%I.%I', 'auth', w.tbl), w.col, 'SELECT')::text AS line
FROM want AS w CROSS JOIN g
WHERE g.g_ok = 0
ORDER BY w.role, w.tbl, w.col;

-- stmt2 USAGE on schema auth per role. WANT exactly 2 rows "USAGE|<role>|auth|true".
WITH g AS (
  SELECT CASE WHEN (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname IN ('devhealth_api', 'devhealth_query_api')) = 2
              AND (SELECT count(*) FROM pg_catalog.pg_namespace WHERE nspname = 'auth') = 1
         THEN 0 ELSE concat('STOP-G stmt2 roles=', (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname IN ('devhealth_api', 'devhealth_query_api')))::int END AS g_ok)
SELECT 'USAGE|' || r.role || '|auth|' || has_schema_privilege(r.role, 'auth', 'USAGE')::text AS line
FROM (VALUES ('devhealth_api'), ('devhealth_query_api')) AS r(role) CROSS JOIN g
WHERE g.g_ok = 0
ORDER BY r.role;

-- stmt3 EXTRA: any auth column a role can SELECT that is NOT listed (both granters REVOKE first; readiness is set-equality). WANT 0 rows.
-- INFO, not a STOP by itself: a row names role|table|column only; acp rules.
WITH g AS (
  SELECT CASE WHEN (SELECT count(*) FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
                     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = 'auth' AND c.relkind IN ('r', 'p', 'v', 'm', 'f') AND a.attnum > 0 AND NOT a.attisdropped) <= 400
              AND (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname IN ('devhealth_api', 'devhealth_query_api')) = 2
         THEN 0 ELSE concat('STOP-G stmt3 auth_columns=', (SELECT count(*) FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
                     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = 'auth' AND c.relkind IN ('r', 'p', 'v', 'm', 'f') AND a.attnum > 0 AND NOT a.attisdropped))::int END AS g_ok),
want(role, tbl, col) AS (VALUES
  ('devhealth_api','sessions','id'),('devhealth_api','sessions','principal_id'),('devhealth_api','sessions','revoked_at'),('devhealth_api','sessions','legacy_token_version'),('devhealth_api','sessions','created_at'),('devhealth_api','sessions','web_session_id'),
  ('devhealth_api','users','principal_id'),('devhealth_api','users','password_updated_at'),
  ('devhealth_api','platform_role_assignments','principal_id'),('devhealth_api','platform_role_assignments','role_key'),('devhealth_api','platform_role_assignments','expires_at'),
  ('devhealth_api','principals','id'),('devhealth_api','principals','kind'),('devhealth_api','principals','disabled_at'),
  ('devhealth_api','workloads','principal_id'),('devhealth_api','workloads','name'),('devhealth_api','workloads','organization_id'),('devhealth_api','workloads','audiences'),('devhealth_api','workloads','disabled_at'),
  ('devhealth_query_api','sessions','id'),('devhealth_query_api','sessions','principal_id'),('devhealth_query_api','sessions','revoked_at'),('devhealth_query_api','sessions','legacy_token_version'),('devhealth_query_api','sessions','created_at'),('devhealth_query_api','sessions','web_session_id'),
  ('devhealth_query_api','users','principal_id'),('devhealth_query_api','users','password_updated_at'),
  ('devhealth_query_api','platform_role_assignments','principal_id'),('devhealth_query_api','platform_role_assignments','role_key'),('devhealth_query_api','platform_role_assignments','expires_at'),
  ('devhealth_query_api','principals','id'),('devhealth_query_api','principals','kind'),('devhealth_query_api','principals','disabled_at'))
SELECT 'EXTRA|' || r.role || '|' || c.relname || '|' || a.attname AS line
FROM (VALUES ('devhealth_api'), ('devhealth_query_api')) AS r(role)
CROSS JOIN g
CROSS JOIN pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace AND n.nspname = 'auth'
JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
WHERE g.g_ok = 0
  AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
  AND has_column_privilege(r.role, c.oid, a.attnum, 'SELECT')
  AND NOT EXISTS (SELECT 1 FROM want AS w WHERE w.role = r.role AND w.tbl = c.relname AND w.col = a.attname)
ORDER BY 1
LIMIT 50;

-- stmt4 CANCEL: the api role on public.sync_run_cancel_requests per the c8aab7c6 manifest (api_authorization.go:253).
-- WANT exactly "CANCEL|devhealth_api|select=true|insert=true|update=false|delete=false|truncate=false|references=false|trigger=false".
WITH g AS (
  SELECT CASE WHEN (SELECT count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND c.relname = 'sync_run_cancel_requests') = 1
              AND (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = 'devhealth_api') = 1
         THEN 0 ELSE concat('STOP-G stmt4 cancel_table=', (SELECT count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = 'public' AND c.relname = 'sync_run_cancel_requests'))::int END AS g_ok)
SELECT 'CANCEL|devhealth_api|select=' || has_table_privilege('devhealth_api', 'public.sync_run_cancel_requests', 'SELECT')::text
       || '|insert=' || has_table_privilege('devhealth_api', 'public.sync_run_cancel_requests', 'INSERT')::text
       || '|update=' || has_table_privilege('devhealth_api', 'public.sync_run_cancel_requests', 'UPDATE')::text
       || '|delete=' || has_table_privilege('devhealth_api', 'public.sync_run_cancel_requests', 'DELETE')::text
       || '|truncate=' || has_table_privilege('devhealth_api', 'public.sync_run_cancel_requests', 'TRUNCATE')::text
       || '|references=' || has_table_privilege('devhealth_api', 'public.sync_run_cancel_requests', 'REFERENCES')::text
       || '|trigger=' || has_table_privilege('devhealth_api', 'public.sync_run_cancel_requests', 'TRIGGER')::text AS line
FROM g
WHERE g.g_ok = 0;

ROLLBACK;
