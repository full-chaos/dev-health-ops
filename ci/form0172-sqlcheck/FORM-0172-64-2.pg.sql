-- FORM-0172-64-1 (acp-train43, 2026-12-03, PRE; NEEDS ACP READ before any run) = the train44 post-roll read-back of pgmigrate 0172
-- -2 = -1 736852481307 + the ROWS line is INFO, not a WANT (acp); comments only, the SQL is unchanged.
--   (ops #7308 head fb34288d8b0b, CHAOS-9966: internal/pgmigrate/sql/0172_add_scheduled_sync_occurrence_reconcile_error_detail.sql:9-12
--   ALTER TABLE public.scheduled_sync_occurrences ADD COLUMN reconcile_error_detail varchar(256) NULL, ADD CONSTRAINT
--   ck_scheduled_sync_occurrence_reconcile_error_detail CHECK (reconcile_error_detail IS NULL OR reconcile_error_code IS NOT NULL);
--   the 0166 pattern, no grant change). Re-check the file bytes at the merge commit before use.
-- POST-ROLL ONLY: every statement's gate needs the 0172 row of the migration ledger public.dho_chain_applied (0163; one row per chain
--   revision, written in the revision's own transaction) AND the column in pg_attribute (stmt3 names the column, so a missing column
--   must STOP before stmt3 is parsed). On the pre-roll shape (no 0172 row, no column) the read STOPs at stmt0.
-- READ ONLY; catalog (pg_attribute / pg_constraint through information_schema and pg_catalog) + the ledger row + one count over
--   public.scheduled_sync_occurrences. Output = names, catalog text and counts only (no id, no row data). PostgreSQL main DB (devhealth).
-- One transaction REPEATABLE READ READ ONLY, ends ROLLBACK. No SET. No write.
-- Cost gate: EVERY statement starts with gate g (metadata only, reads no row): the ledger <= 32 MiB total and the
--   scheduled_sync_occurrences heap <= 512 MiB (pg_relation_size: 65536 pages x at most 291 tuples per 8 KiB page = 19.07 M rows
--   <= the 20 M rows pass-path budget; stmt3 is the only statement that reads the table, once, a seq scan), else the ::int cast of the
--   non-constant STOP text aborts the transaction (run with ON_ERROR_STOP). Row bound: 1 row per statement.
-- WANT (post-roll, at KP):
--   "G0|0"
--   "COL|scheduled_sync_occurrences|reconcile_error_detail|present=1|data_type=character varying|character_maximum_length=256|is_nullable=YES|column_default=none"
--   "CHK|ck_scheduled_sync_occurrence_reconcile_error_detail|present=1|type=c|validated=true|def=CHECK (((reconcile_error_detail IS NULL) OR (reconcile_error_code IS NOT NULL)))"
--   "ROWS|scheduled_sync_occurrences|detail_not_null=<n>" = INFO, not a WANT: after the hook the new scheduler may already quarantine an
--   occurrence with a detail before the read. The CHK line (validated=true) proves no detail stands without a code.
--   (def = pg_get_constraintdef, PostgreSQL's own deparse of the migration's CHECK text; checked against the real printed out in CI.)
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;

-- stmt0 G0. WANT exactly "G0|0".
WITH g AS MATERIALIZED (
  SELECT CASE WHEN pg_total_relation_size('public.dho_chain_applied'::regclass) <= 33554432
              AND pg_relation_size('public.scheduled_sync_occurrences'::regclass) <= 536870912
         THEN 0 ELSE concat('STOP-COST-GATE stmt0 ledger_bytes=', pg_total_relation_size('public.dho_chain_applied'::regclass),
                            ' occ_heap_bytes=', pg_relation_size('public.scheduled_sync_occurrences'::regclass))::int END AS ok),
m AS MATERIALIZED (
  SELECT count(*) AS n0172 FROM g CROSS JOIN LATERAL (SELECT 1 FROM public.dho_chain_applied d WHERE g.ok = 0 AND d.revision = '0172') x),
col AS MATERIALIZED (
  SELECT count(*) AS ncol FROM g CROSS JOIN LATERAL (SELECT 1 FROM pg_catalog.pg_attribute a
    WHERE g.ok = 0 AND a.attrelid = 'public.scheduled_sync_occurrences'::regclass AND a.attname = 'reconcile_error_detail'
      AND a.attnum > 0 AND NOT a.attisdropped) x),
gm AS MATERIALIZED (
  SELECT CASE WHEN (SELECT n0172 FROM m) = 1 AND (SELECT ncol FROM col) = 1 THEN 0
         ELSE concat('STOP-G stmt0 m0172=', (SELECT n0172 FROM m), ' column=', (SELECT ncol FROM col))::int END AS ok)
SELECT 'G0|' || gm.ok AS line FROM gm;

-- stmt1 COL: the new column, catalog only. WANT exactly the COL line of the header.
WITH g AS MATERIALIZED (
  SELECT CASE WHEN pg_total_relation_size('public.dho_chain_applied'::regclass) <= 33554432
              AND pg_relation_size('public.scheduled_sync_occurrences'::regclass) <= 536870912
         THEN 0 ELSE concat('STOP-COST-GATE stmt1 ledger_bytes=', pg_total_relation_size('public.dho_chain_applied'::regclass),
                            ' occ_heap_bytes=', pg_relation_size('public.scheduled_sync_occurrences'::regclass))::int END AS ok),
m AS MATERIALIZED (
  SELECT count(*) AS n0172 FROM g CROSS JOIN LATERAL (SELECT 1 FROM public.dho_chain_applied d WHERE g.ok = 0 AND d.revision = '0172') x),
col AS MATERIALIZED (
  SELECT count(*) AS ncol FROM g CROSS JOIN LATERAL (SELECT 1 FROM pg_catalog.pg_attribute a
    WHERE g.ok = 0 AND a.attrelid = 'public.scheduled_sync_occurrences'::regclass AND a.attname = 'reconcile_error_detail'
      AND a.attnum > 0 AND NOT a.attisdropped) x),
gm AS MATERIALIZED (
  SELECT CASE WHEN (SELECT n0172 FROM m) = 1 AND (SELECT ncol FROM col) = 1 THEN 0
         ELSE concat('STOP-G stmt1 m0172=', (SELECT n0172 FROM m), ' column=', (SELECT ncol FROM col))::int END AS ok)
SELECT 'COL|scheduled_sync_occurrences|reconcile_error_detail|present=' || count(*)
       || '|data_type=' || coalesce(max(c.data_type), 'none')
       || '|character_maximum_length=' || coalesce(max(c.character_maximum_length)::text, 'none')
       || '|is_nullable=' || coalesce(max(c.is_nullable), 'none')
       || '|column_default=' || coalesce(max(c.column_default), 'none') AS line
FROM gm CROSS JOIN LATERAL (SELECT c.data_type, c.character_maximum_length, c.is_nullable, c.column_default
  FROM information_schema.columns c
  WHERE gm.ok = 0 AND c.table_schema = 'public' AND c.table_name = 'scheduled_sync_occurrences'
    AND c.column_name = 'reconcile_error_detail') c
WHERE gm.ok = 0;

-- stmt2 CHK: the new CHECK constraint, catalog only. WANT exactly the CHK line of the header.
WITH g AS MATERIALIZED (
  SELECT CASE WHEN pg_total_relation_size('public.dho_chain_applied'::regclass) <= 33554432
              AND pg_relation_size('public.scheduled_sync_occurrences'::regclass) <= 536870912
         THEN 0 ELSE concat('STOP-COST-GATE stmt2 ledger_bytes=', pg_total_relation_size('public.dho_chain_applied'::regclass),
                            ' occ_heap_bytes=', pg_relation_size('public.scheduled_sync_occurrences'::regclass))::int END AS ok),
m AS MATERIALIZED (
  SELECT count(*) AS n0172 FROM g CROSS JOIN LATERAL (SELECT 1 FROM public.dho_chain_applied d WHERE g.ok = 0 AND d.revision = '0172') x),
col AS MATERIALIZED (
  SELECT count(*) AS ncol FROM g CROSS JOIN LATERAL (SELECT 1 FROM pg_catalog.pg_attribute a
    WHERE g.ok = 0 AND a.attrelid = 'public.scheduled_sync_occurrences'::regclass AND a.attname = 'reconcile_error_detail'
      AND a.attnum > 0 AND NOT a.attisdropped) x),
gm AS MATERIALIZED (
  SELECT CASE WHEN (SELECT n0172 FROM m) = 1 AND (SELECT ncol FROM col) = 1 THEN 0
         ELSE concat('STOP-G stmt2 m0172=', (SELECT n0172 FROM m), ' column=', (SELECT ncol FROM col))::int END AS ok)
SELECT 'CHK|ck_scheduled_sync_occurrence_reconcile_error_detail|present=' || count(*)
       || '|type=' || coalesce(max(k.contype::text), 'none')
       || '|validated=' || coalesce(bool_and(k.convalidated)::text, 'none')
       || '|def=' || coalesce(max(pg_get_constraintdef(k.oid)), 'none') AS line
FROM gm CROSS JOIN LATERAL (SELECT k.oid, k.contype, k.convalidated FROM pg_catalog.pg_constraint k
  WHERE gm.ok = 0 AND k.conrelid = 'public.scheduled_sync_occurrences'::regclass
    AND k.conname = 'ck_scheduled_sync_occurrence_reconcile_error_detail') k
WHERE gm.ok = 0;

-- stmt3 ROWS: rows with a stored detail. INFO (prints the count; no exact WANT: the new scheduler may write a detail before the read).
--   Reads the table once (seq scan; bound by the gate).
WITH g AS MATERIALIZED (
  SELECT CASE WHEN pg_total_relation_size('public.dho_chain_applied'::regclass) <= 33554432
              AND pg_relation_size('public.scheduled_sync_occurrences'::regclass) <= 536870912
         THEN 0 ELSE concat('STOP-COST-GATE stmt3 ledger_bytes=', pg_total_relation_size('public.dho_chain_applied'::regclass),
                            ' occ_heap_bytes=', pg_relation_size('public.scheduled_sync_occurrences'::regclass))::int END AS ok),
m AS MATERIALIZED (
  SELECT count(*) AS n0172 FROM g CROSS JOIN LATERAL (SELECT 1 FROM public.dho_chain_applied d WHERE g.ok = 0 AND d.revision = '0172') x),
col AS MATERIALIZED (
  SELECT count(*) AS ncol FROM g CROSS JOIN LATERAL (SELECT 1 FROM pg_catalog.pg_attribute a
    WHERE g.ok = 0 AND a.attrelid = 'public.scheduled_sync_occurrences'::regclass AND a.attname = 'reconcile_error_detail'
      AND a.attnum > 0 AND NOT a.attisdropped) x),
gm AS MATERIALIZED (
  SELECT CASE WHEN (SELECT n0172 FROM m) = 1 AND (SELECT ncol FROM col) = 1 THEN 0
         ELSE concat('STOP-G stmt3 m0172=', (SELECT n0172 FROM m), ' column=', (SELECT ncol FROM col))::int END AS ok)
SELECT 'ROWS|scheduled_sync_occurrences|detail_not_null=' || (SELECT count(*) FROM gm CROSS JOIN LATERAL (
         SELECT 1 FROM public.scheduled_sync_occurrences o WHERE gm.ok = 0 AND o.reconcile_error_detail IS NOT NULL) x) AS line
FROM gm
WHERE gm.ok = 0;

ROLLBACK;
