-- FORM-T45A-GRANT-1 (acp-train43, 2026-12-04; STEP 365 post read-back, acp ruling R4). READ ONLY: one transaction, ends ROLLBACK.
-- The 0173 EXECUTE grant (chris "Yes, grant 0173", CHAOS-14863 comment 0c0c0c0c): go-river-migrate grants EXECUTE on
-- public.mint_sync_manual_trigger(...) to the api and coordinator roles (internal/pgmigrate/sql/0173_add_mint_sync_manual_trigger_function.sql
-- :13 / :16-31 / :111-114 at ops 9cb6a08d: REVOKE ALL ... FROM PUBLIC; internal/storage/postgres/mint_trigger_posture.go :5).
-- Role names: api = devhealth_api (internal/rivermigrate/rivermigrate.go :42 defaultAPIRole; render B sets no API_DATABASE_ROLE),
-- coordinator = devhealth_coordinator (render B RIVER_COORDINATOR_DATABASE_ROLE).
-- MACHINE: prod PostgreSQL (cell-postgresql-0, database cell_db), the t45 PG FORM run line (psql -X -q -A -F"|" -v ON_ERROR_STOP=1 -f -,
--   statement_timeout 30000 by PGOPTIONS). Prints role names + booleans only.
-- WORK MATH: catalog reads only (pg_proc via to_regprocedure, pg_roles, has_function_privilege): no data table.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;

-- G0 (catalog gate). WANT 1 row, cost_gate_ok = 0. STOP = the cast error 'STOP-G0 fn=<0|1> roles=<n>' (the function or a role is missing).
WITH g AS (SELECT (to_regprocedure('public.mint_sync_manual_trigger(text, uuid, uuid, text, text, timestamp with time zone, text, timestamp with time zone, timestamp with time zone, text[], text[], text, text)') IS NOT NULL)::int AS fn,
                  (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname IN ('devhealth_api', 'devhealth_coordinator'))::int AS roles)
SELECT CASE WHEN g.fn = 1 AND g.roles = 2 THEN 0 ELSE ('STOP-G0 fn=' || g.fn::text || ' roles=' || g.roles::text)::int END AS cost_gate_ok FROM g;

-- S1 (the grant). WANT 3 rows in this order: devhealth_api|t, devhealth_coordinator|t, public|f. The G0 gate again inside the statement.
WITH g AS (SELECT (to_regprocedure('public.mint_sync_manual_trigger(text, uuid, uuid, text, text, timestamp with time zone, text, timestamp with time zone, timestamp with time zone, text[], text[], text, text)') IS NOT NULL)::int AS fn,
                  (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname IN ('devhealth_api', 'devhealth_coordinator'))::int AS roles),
     r(ord, role_name) AS (VALUES (1, 'devhealth_api'), (2, 'devhealth_coordinator'), (3, 'public'))
SELECT r.role_name AS role_name,
       has_function_privilege(r.role_name, 'public.mint_sync_manual_trigger(text, uuid, uuid, text, text, timestamp with time zone, text, timestamp with time zone, timestamp with time zone, text[], text[], text, text)', 'EXECUTE') AS can_execute
FROM r, g
WHERE (CASE WHEN g.fn = 1 AND g.roles = 2 THEN 0 ELSE ('STOP-G0 fn=' || g.fn::text || ' roles=' || g.roles::text)::int END) = 0
ORDER BY r.ord;

ROLLBACK;
