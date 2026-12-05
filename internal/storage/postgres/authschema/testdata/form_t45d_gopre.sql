-- FORM-T45D-GOPRE-2 (acp-train43, 2026-12-04; train45 step D = kit STEP 369 pre-read). READ ONLY: one transaction, ends ROLLBACK.
-- The question: does the auth migration login devhealth_auth_migrator hold WITH GRANT OPTION on the 7 user-erase privileges
-- that the step D grant-option want file adds? Source at ops 9cb6a08d: internal/storage/postgres/authschema/usererase_grant.go
-- :28-38 (UserEraseNullColumns, userEraseTable) and :47-58 (userEraseColumns: UPDATE on each column, SELECT except on
-- impersonation_sessions), ownermove.go :64-68 (publicPrivilegeSetFor, users owned). grantoption.go :60-123 refuses the grants
-- pass when the migration login lacks one of them.
-- MACHINE: the prod ops PostgreSQL (the card names the pod and the database), the t45 PG FORM run line
--   (psql -X -q -A -F"|" -v ON_ERROR_STOP=1 -f -, statement_timeout 30000 by PGOPTIONS). No SET statement.
-- Prints table, privilege and column names and booleans only.
-- WORK MATH: catalog reads only (pg_roles, pg_class, pg_namespace, pg_attribute, has_table_privilege, has_column_privilege): no data table row is read.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;

-- G0 (catalog gate). WANT 1 row, cost_gate_ok = 0. STOP = the cast error 'STOP-G0 role=<n> tables=<n> cols=<n>'
-- (WANT role=1 tables=4 cols=4: the migrator role, the 4 tables, the 4 columns; a lower count = a role, table or column is missing).
WITH g AS (SELECT (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = 'devhealth_auth_migrator')::int AS role,
                  (SELECT count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p')
                      AND c.relname::text IN ('users', 'billing_audit_log', 'impersonation_sessions', 'refunds'))::int AS tables,
                  (SELECT count(*) FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
                    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped
                      AND (c.relname::text, a.attname::text) IN (('billing_audit_log', 'actor_id'), ('impersonation_sessions', 'admin_user_id'),
                                                                 ('impersonation_sessions', 'target_user_id'), ('refunds', 'initiated_by')))::int AS cols)
SELECT CASE WHEN g.role = 1 AND g.tables = 4 AND g.cols = 4 THEN 0
            ELSE ('STOP-G0 role=' || g.role::text || ' tables=' || g.tables::text || ' cols=' || g.cols::text)::int END AS cost_gate_ok
FROM g;

-- S1 (the grant options). WANT 7 rows in this order, each grant_option t:
-- users|DELETE|-, billing_audit_log|UPDATE|actor_id, billing_audit_log|SELECT|actor_id, impersonation_sessions|UPDATE|admin_user_id,
-- impersonation_sessions|UPDATE|target_user_id, refunds|UPDATE|initiated_by, refunds|SELECT|initiated_by.
-- Any f = STOP (a grant item: only the owner decides). The G0 gate again inside the statement.
WITH g AS (SELECT (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = 'devhealth_auth_migrator')::int AS role,
                  (SELECT count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p')
                      AND c.relname::text IN ('users', 'billing_audit_log', 'impersonation_sessions', 'refunds'))::int AS tables,
                  (SELECT count(*) FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
                    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped
                      AND (c.relname::text, a.attname::text) IN (('billing_audit_log', 'actor_id'), ('impersonation_sessions', 'admin_user_id'),
                                                                 ('impersonation_sessions', 'target_user_id'), ('refunds', 'initiated_by')))::int AS cols),
     r(ord, table_name, privilege, column_name) AS (VALUES (1, 'users', 'DELETE', NULL),
                                                           (2, 'billing_audit_log', 'UPDATE', 'actor_id'),
                                                           (3, 'billing_audit_log', 'SELECT', 'actor_id'),
                                                           (4, 'impersonation_sessions', 'UPDATE', 'admin_user_id'),
                                                           (5, 'impersonation_sessions', 'UPDATE', 'target_user_id'),
                                                           (6, 'refunds', 'UPDATE', 'initiated_by'),
                                                           (7, 'refunds', 'SELECT', 'initiated_by'))
SELECT r.table_name AS table_name, r.privilege AS privilege, coalesce(r.column_name, '-') AS column_name,
       CASE WHEN r.column_name IS NULL
            THEN has_table_privilege('devhealth_auth_migrator', 'public.' || r.table_name, r.privilege || ' WITH GRANT OPTION')
            ELSE has_column_privilege('devhealth_auth_migrator', 'public.' || r.table_name, r.column_name, r.privilege || ' WITH GRANT OPTION') END AS grant_option
FROM r, g
WHERE (CASE WHEN g.role = 1 AND g.tables = 4 AND g.cols = 4 THEN 0
            ELSE ('STOP-G0 role=' || g.role::text || ' tables=' || g.tables::text || ' cols=' || g.cols::text)::int END) = 0
ORDER BY r.ord;

ROLLBACK;
