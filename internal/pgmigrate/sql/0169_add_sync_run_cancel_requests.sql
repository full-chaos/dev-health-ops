-- Revision 0169 (down_revision 0168), written by hand.
-- sync_run_cancel_requests is the hand-off of the admin cancel routes (CHAOS-10014). The api role inserts one pending
-- row per accepted cancel, in the same transaction as its audit_logs row, and reads it back; it holds no other write.
-- A worker on the domain role claims a pending row (claimed_at, attempts), runs the operator cancel of the run and
-- closes the row (status 'done', outcome, error_code, completed_at); it inserts and deletes nothing. At most one row per
-- run is pending (the partial unique index), so a repeated cancel joins the pending row instead of queueing another.
-- The row goes with its organization by foreign key, as org_activity does, so the org purge needs no grant on it.
-- Expand-only: a new table, no change to an existing one.

CREATE TABLE public.sync_run_cancel_requests (
    id uuid PRIMARY KEY,
    org_id uuid NOT NULL REFERENCES public.organizations (id) ON DELETE CASCADE,
    sync_run_id uuid NOT NULL,
    backfill_job_id uuid,
    requested_by uuid,
    requested_at timestamp with time zone NOT NULL,
    status text NOT NULL DEFAULT 'pending',
    claimed_at timestamp with time zone,
    attempts integer NOT NULL DEFAULT 0,
    outcome text,
    error_code text,
    completed_at timestamp with time zone,
    CONSTRAINT ck_sync_run_cancel_requests_status CHECK (status IN ('pending', 'done')),
    CONSTRAINT ck_sync_run_cancel_requests_outcome
        CHECK (outcome IS NULL OR outcome IN ('cancelled', 'already_terminal', 'failed')),
    CONSTRAINT ck_sync_run_cancel_requests_done
        CHECK ((status = 'done') = (outcome IS NOT NULL AND completed_at IS NOT NULL))
);

CREATE UNIQUE INDEX uq_sync_run_cancel_requests_pending_run
    ON public.sync_run_cancel_requests (sync_run_id) WHERE status = 'pending';
