-- Revision 0172 (down_revision 0171), written by hand.
-- A quarantined scheduled sync occurrence keeps its error code; reconcile_error_detail adds the reason text the planner
-- gave (counts and caps, no ids), or a fixed class text for the retryable codes. Same pattern as
-- 0166_add_sync_run_post_dispatches_outcome.sql (live in prod): nullable, no default: catalog-only, CHECK scan of an
-- all-NULL column. Every row written before this revision reads NULL (no reason on record). The CHECK ties the detail
-- to the code: a detail never stands without a code. The coordinator role already holds table-level UPDATE on the
-- table, so no grant changes.

ALTER TABLE public.scheduled_sync_occurrences
    ADD COLUMN reconcile_error_detail varchar(256) NULL,
    ADD CONSTRAINT ck_scheduled_sync_occurrence_reconcile_error_detail
        CHECK (reconcile_error_detail IS NULL OR reconcile_error_code IS NOT NULL);
