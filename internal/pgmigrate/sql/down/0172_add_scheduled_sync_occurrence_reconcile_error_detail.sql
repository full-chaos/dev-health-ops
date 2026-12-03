-- Revision 0172 downgrade (0172 -> 0171), the reverse of ../0172_add_scheduled_sync_occurrence_reconcile_error_detail.sql.
-- The migrator runs this file and the alembic_version update in one transaction. Dropping the column drops the stored
-- reason text; the error code stays.
ALTER TABLE public.scheduled_sync_occurrences
    DROP CONSTRAINT IF EXISTS ck_scheduled_sync_occurrence_reconcile_error_detail,
    DROP COLUMN IF EXISTS reconcile_error_detail;
