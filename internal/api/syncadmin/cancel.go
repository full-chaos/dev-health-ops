package syncadmin

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/api/audit"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/pythonparity"
)

// The admin cancel routes (CHAOS-10014):
//
//	POST /api/v1/admin/sync-runs/{run_id}/cancel
//	POST /api/v1/admin/backfill-jobs/{job_id}/cancel
//
// A cancelled run ends failed with the error category "cancelled". The api role writes no run table: the route writes
// one pending sync_run_cancel_requests row and its audit_logs row in one transaction, and a worker on the domain role
// runs the operator cancel (dho workers sync-runs cancel --allow-running): every open unit fails, a running unit's
// worker stops at its next lease check, and the run fails with "(reason admin_api)" in its error text. Rows the run
// already wrote stay; spent provider budget is not refunded.
//
// The route waits a bounded time for the worker and answers 202 with the request's outcome (cancelled,
// already_terminal, failed) or pending. An unknown run, or another organization's, is 404 and a run that has already
// finished is 409, both with nothing written. While one request of a run is pending, a second cancel joins it.
const (
	cancelRequestPoll = 250 * time.Millisecond

	cancelAuditAction   audit.Action       = "sync_run_cancel_requested"
	cancelAuditResource audit.ResourceType = "sync_run"
)

var cancelAuditDescription = "Sync run cancel requested by an org admin"

// cancelRoutes are the two admin cancel routes, each behind wrap (policy.AdminOrg in Routes). Routes does not mount them
// yet: a new go-api route lands unmounted first and is mounted with its endpoint-profile row by a second change (D6617).
func (h *handlers) cancelRoutes(wrap func(http.HandlerFunc) http.Handler) []httpapi.Route {
	return []httpapi.Route{
		{Method: http.MethodPost, Pattern: prefix + "/sync-runs/{run_id}/cancel", Handler: wrap(h.cancelSyncRun)},
		{Method: http.MethodPost, Pattern: prefix + "/backfill-jobs/{job_id}/cancel", Handler: wrap(h.cancelBackfillJob)},
	}
}

func writeSyncRunNotFound(w http.ResponseWriter) {
	policy.WriteDetail(w, http.StatusNotFound, "Sync run not found", nil)
}

func writeBackfillJobNotFound(w http.ResponseWriter) {
	policy.WriteDetail(w, http.StatusNotFound, "Backfill job not found", nil)
}

// cancelSyncRun is POST /sync-runs/{run_id}/cancel.
func (h *handlers) cancelSyncRun(w http.ResponseWriter, r *http.Request) {
	runID, err := pythonparity.ParseUUID(r.PathValue("run_id"))
	if err != nil {
		writeSyncRunNotFound(w)
		return
	}
	status, found, err := h.syncRunStatus(r.Context(), orgID(r), runID)
	if err != nil {
		h.fail(w, r, "read_sync_run", err)
		return
	}
	if !found {
		writeSyncRunNotFound(w)
		return
	}
	h.cancelRun(w, r, runID, status, nil)
}

// cancelBackfillJob is POST /backfill-jobs/{job_id}/cancel: the job's run, resolved as the job detail read resolves it
// (its "sync_run:" marker, else the run the scheduler planned for its occurrence). A job with no run yet is 409.
func (h *handlers) cancelBackfillJob(w http.ResponseWriter, r *http.Request) {
	jobID, err := pythonparity.ParseUUID(r.PathValue("job_id"))
	if err != nil {
		writeBackfillJobNotFound(w)
		return
	}
	ctx, org := r.Context(), orgID(r)
	reads := store{pool: h.pool}
	job, err := reads.backfillJobByID(ctx, org, jobID)
	if err != nil {
		h.fail(w, r, "get_backfill_job", err)
		return
	}
	if job == nil {
		writeBackfillJobNotFound(w)
		return
	}
	runText := backfillSyncRunID(job)
	if occurrence := backfillOccurrenceID(job); runText == "" && occurrence != "" {
		planned, err := reads.occurrencePlanOf(ctx, org, occurrence)
		if err != nil {
			h.fail(w, r, "occurrence_plan", err)
			return
		}
		if planned.RunID != nil {
			runText = planned.RunID.String()
		}
	}
	var status string
	found := false
	if runID, parseErr := pythonparity.ParseUUID(runText); parseErr == nil {
		if status, found, err = h.syncRunStatus(ctx, org, runID); err != nil {
			h.fail(w, r, "read_sync_run", err)
			return
		}
		if found {
			h.cancelRun(w, r, runID, status, &job.ID)
			return
		}
	}
	policy.WriteDetail(w, http.StatusConflict, "Backfill job has no sync run to cancel yet", nil)
}

// syncRunStatus reads the org's run status; another organization's run is not found.
func (h *handlers) syncRunStatus(ctx context.Context, org string, runID uuid.UUID) (string, bool, error) {
	var status string
	err := h.pool.QueryRow(ctx, `SELECT status FROM sync_runs WHERE id = $1 AND org_id = $2`, runID, org).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return status, true, nil
}

func terminalRunStatus(status string) bool {
	return status == "success" || status == "partial_failed" || status == "failed"
}

// cancelRun hands the cancel of one org run to the worker, waits for it and answers.
func (h *handlers) cancelRun(w http.ResponseWriter, r *http.Request, runID uuid.UUID, status string, jobID *uuid.UUID) {
	if terminalRunStatus(status) {
		policy.WriteDetail(w, http.StatusConflict, "Sync run has already finished", nil)
		return
	}
	ctx := r.Context()
	org, err := uuid.Parse(orgID(r))
	if err != nil {
		h.fail(w, r, "org_id", err)
		return
	}
	requestID, err := h.handOffCancel(ctx, r, org, runID, jobID)
	if errors.Is(err, errCancelRunFinished) {
		policy.WriteDetail(w, http.StatusConflict, "Sync run has already finished", nil)
		return
	}
	if errors.Is(err, errCancelRunGone) {
		writeSyncRunNotFound(w)
		return
	}
	if err != nil {
		h.fail(w, r, "hand_off_cancel", err)
		return
	}
	outcome, code, err := h.waitForCancel(ctx, requestID)
	if err != nil {
		h.fail(w, r, "wait_for_cancel", err)
		return
	}
	body := pyjson.NewObject()
	body.Set("status", outcome)
	body.Set("sync_run_id", runID.String())
	body.Set("request_id", requestID.String())
	if jobID != nil {
		body.Set("backfill_job_id", jobID.String())
	}
	if code != "" {
		body.Set("error_code", code)
	}
	policy.WriteModel(w, http.StatusAccepted, body, nil)
}

// handOffCancel writes the request row (or joins the run's pending one) and its audit row in one transaction.
func (h *handlers) handOffCancel(ctx context.Context, r *http.Request, org, runID uuid.UUID, jobID *uuid.UUID) (uuid.UUID, error) {
	metadata, err := audit.RequestMetadata(r)
	if err != nil {
		return uuid.UUID{}, err
	}
	user := policy.UserFrom(ctx)
	var requestedBy *uuid.UUID
	if user != nil && user.ID != uuid.Nil {
		id := user.ID
		requestedBy = &id
	}
	var requestID uuid.UUID
	err = pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		var joined bool
		var err error
		if cancelHandOffSeam != nil {
			cancelHandOffSeam()
		}
		requestID, joined, err = insertCancelRequest(ctx, tx, org, runID, jobID, requestedBy, h.now().UTC())
		if err != nil {
			return err
		}
		if err := runStillOpen(ctx, tx, runID); err != nil {
			return err
		}
		changes := pyjson.NewObject()
		changes.Set("request_id", requestID.String())
		changes.Set("joined_pending_request", joined)
		if jobID != nil {
			changes.Set("backfill_job_id", jobID.String())
		}
		if chain, ok := user.ActorChain(); ok {
			changes.Set("impersonated_by", chain.Actor)
		}
		encoded, err := pyjson.Marshal(changes)
		if err != nil {
			return err
		}
		_, err = audit.PGWriter{Now: h.now}.Write(ctx, tx, audit.Entry{
			OrgID: org, UserID: requestedBy, Action: cancelAuditAction, ResourceType: cancelAuditResource,
			ResourceID: runID.String(), Description: &cancelAuditDescription, Changes: encoded, RequestMetadata: metadata,
		})
		return err
	})
	return requestID, err
}

// errCancelRunFinished and errCancelRunGone are a run that finished, or went away, between the route's read and the
// hand-off: the route answers as it does for such a run on its first read, and writes nothing.
var (
	errCancelRunFinished = errors.New("sync run finished while the cancel was handed off")
	errCancelRunGone     = errors.New("sync run went away while the cancel was handed off")
)

// runStillOpen reads the run again inside the hand-off, after its insert or join: the route's first read may be stale.
// The worker closes a request in the same transaction that ends its run, and an insert that meets that close on the
// pending index waits for it, so a cancel's end committed before this read is seen here. A finished run answers 409 and
// a gone run 404, with the transaction rolled back.
func runStillOpen(ctx context.Context, tx pgx.Tx, runID uuid.UUID) error {
	var status string
	err := tx.QueryRow(ctx, `SELECT status FROM sync_runs WHERE id = $1`, runID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return errCancelRunGone
	}
	if err != nil {
		return err
	}
	if terminalRunStatus(status) {
		return errCancelRunFinished
	}
	return nil
}

// cancelHandOffSeam, when set, runs between the route's read of the run and the hand-off's insert. It is nil in
// production; the cells use it to end the run in between.
var cancelHandOffSeam func()

// cancelConflictSeam, when set, runs between an insert that conflicted with a pending request and the read of that
// request. It is nil in production; the cells use it to close the pending request in between.
var cancelConflictSeam func()

// insertCancelRequest inserts the run's pending request, or returns the pending one it conflicts with (joined). A
// pending row closed between the conflict and the read is retried once with a fresh insert.
func insertCancelRequest(ctx context.Context, tx pgx.Tx, org, runID uuid.UUID, jobID, requestedBy *uuid.UUID, now time.Time) (uuid.UUID, bool, error) {
	for attempt := 0; attempt < 2; attempt++ {
		id := uuid.New()
		var inserted uuid.UUID
		err := tx.QueryRow(ctx, `
INSERT INTO sync_run_cancel_requests (id, org_id, sync_run_id, backfill_job_id, requested_by, requested_at, status)
VALUES ($1, $2, $3, $4, $5, $6, 'pending')
ON CONFLICT (sync_run_id) WHERE status = 'pending' DO NOTHING
RETURNING id`, id, org, runID, jobID, requestedBy, now).Scan(&inserted)
		if err == nil {
			return inserted, false, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return uuid.UUID{}, false, err
		}
		if cancelConflictSeam != nil {
			cancelConflictSeam()
		}
		var pending uuid.UUID
		err = tx.QueryRow(ctx, `SELECT id FROM sync_run_cancel_requests WHERE sync_run_id = $1 AND status = 'pending'`, runID).Scan(&pending)
		if err == nil {
			return pending, true, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return uuid.UUID{}, false, err
		}
	}
	return uuid.UUID{}, false, fmt.Errorf("the pending cancel request of run %s changed twice during the insert", runID)
}

// waitForCancel polls the request until the worker closes it or the trigger routes' wait runs out: the outcome and its
// error code, or "pending".
func (h *handlers) waitForCancel(ctx context.Context, requestID uuid.UUID) (string, string, error) {
	deadline := time.Now().Add(h.manualTriggerAwait())
	for {
		var status string
		var outcome, code *string
		if err := h.pool.QueryRow(ctx, `SELECT status, outcome, error_code FROM sync_run_cancel_requests WHERE id = $1`, requestID).
			Scan(&status, &outcome, &code); err != nil {
			return "", "", err
		}
		if status == "done" && outcome != nil {
			if code != nil {
				return *outcome, *code, nil
			}
			return *outcome, "", nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return "pending", "", nil
		}
		select {
		case <-ctx.Done():
			return "", "", ctx.Err()
		case <-time.After(min(cancelRequestPoll, remaining)):
		}
	}
}
