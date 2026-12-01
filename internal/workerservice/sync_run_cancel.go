package workerservice

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/syncdispatchruntime"
)

// cancelRequestReasonCode is the reason code the admin cancel routes' requests carry into the run's error text:
// "cancelled: sync run cancelled by the operator (reason admin_api)".
const cancelRequestReasonCode = "admin_api"

// The closed vocabulary of a done request's outcome (the table's CHECK holds the same three).
const (
	cancelRequestOutcomeCancelled       = syncdispatchruntime.CancelOutcomeCancelled
	cancelRequestOutcomeAlreadyTerminal = syncdispatchruntime.CancelOutcomeAlreadyTerminal
	cancelRequestOutcomeFailed          = "failed"
)

// errInvalidCancelRequestDrain refuses a drain built without its collaborators or with bounds out of range.
var errInvalidCancelRequestDrain = errors.New("sync run cancel request drain is invalid")

// cancelRequestDrainConfig bounds the drain's loop.
type cancelRequestDrainConfig struct {
	// PollInterval is the idle cadence. The admin route waits a few seconds for the outcome, so it is short.
	PollInterval time.Duration
	// ClaimLease is how long a claim holds before another worker may take the request again (its worker died).
	ClaimLease time.Duration
	// BatchSize caps the requests one step claims.
	BatchSize int
	// MaxAttempts is how many claims a request gets before a cancel that keeps failing transiently is closed failed.
	MaxAttempts int
}

// defaultCancelRequestDrainConfig is the drain's production bounds.
func defaultCancelRequestDrainConfig() cancelRequestDrainConfig {
	return cancelRequestDrainConfig{PollInterval: time.Second, ClaimLease: time.Minute, BatchSize: 20, MaxAttempts: 5}
}

func (config cancelRequestDrainConfig) validate() error {
	if config.PollInterval < 10*time.Millisecond || config.PollInterval > time.Minute ||
		config.ClaimLease < time.Second || config.ClaimLease > time.Hour ||
		config.BatchSize < 1 || config.BatchSize > 100 || config.MaxAttempts < 1 || config.MaxAttempts > 20 {
		return errInvalidCancelRequestDrain
	}
	return nil
}

// cancelRequestDrain is the worker half of the admin cancel hand-off (CHAOS-10014). The api role inserts one pending
// public.sync_run_cancel_requests row; the drain claims it on the DOMAIN pool, runs syncdispatchruntime.CancelSyncRun (allow running: a
// running unit is failed and its worker stops at its next lease check) and closes the row with the outcome. Rows the
// run already wrote stay; spent provider budget is not refunded.
type cancelRequestDrain struct {
	pool   *pgxpool.Pool
	config cancelRequestDrainConfig
	logger *slog.Logger
	now    func() time.Time
	// cancelRun is syncdispatchruntime.CancelSyncRun; the cells replace it to stop a worker after its cancel.
	cancelRun func(context.Context, *pgxpool.Pool, syncdispatchruntime.CancelSyncRunRequest) (syncdispatchruntime.CancelSyncRunOutcome, error)

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
}

// newCancelRequestDrain builds the drain over the domain pool.
func newCancelRequestDrain(pool *pgxpool.Pool, config cancelRequestDrainConfig, logger *slog.Logger) (*cancelRequestDrain, error) {
	if pool == nil || logger == nil || config.validate() != nil {
		return nil, errInvalidCancelRequestDrain
	}
	return &cancelRequestDrain{
		pool: pool, config: config, logger: logger, now: func() time.Time { return time.Now().UTC() },
		cancelRun: syncdispatchruntime.CancelSyncRun,
	}, nil
}

// newSyncRunCancelDrain builds the drain over the worker's domain pool. It returns (nil, nil) only when the process has no
// domain pool, the case readiness already reports through its own database checks.
func newSyncRunCancelDrain(database workerDatabase, logger *slog.Logger) (*cancelRequestDrain, error) {
	postgresDatabase, ok := database.(*postgresWorkerDatabase)
	if !ok || postgresDatabase == nil || postgresDatabase.pools == nil || postgresDatabase.pools.Domain == nil || logger == nil {
		return nil, nil
	}
	return newCancelRequestDrain(postgresDatabase.pools.Domain, defaultCancelRequestDrainConfig(), logger)
}

func (*cancelRequestDrain) Name() string { return "sync-run-cancel-request-drain" }

func (drain *cancelRequestDrain) Start(parent context.Context) error {
	if drain == nil || parent == nil || parent.Err() != nil {
		return errInvalidCancelRequestDrain
	}
	drain.mu.Lock()
	defer drain.mu.Unlock()
	if drain.done != nil {
		return errInvalidCancelRequestDrain
	}
	ctx, cancel := context.WithCancel(parent)
	drain.cancel = cancel
	drain.done = make(chan struct{})
	go drain.run(ctx, drain.done)
	return nil
}

func (drain *cancelRequestDrain) Shutdown(ctx context.Context) error {
	if drain == nil || ctx == nil {
		return errInvalidCancelRequestDrain
	}
	drain.mu.Lock()
	cancel, done := drain.cancel, drain.done
	drain.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (drain *cancelRequestDrain) run(ctx context.Context, done chan struct{}) {
	defer close(done)
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			claimed, err := drain.Step(ctx)
			if err != nil && ctx.Err() == nil {
				drain.logger.ErrorContext(ctx, "sync run cancel request step failed", "error", err.Error())
			}
			delay := drain.config.PollInterval
			if claimed >= drain.config.BatchSize {
				delay = time.Millisecond
			}
			timer.Reset(delay)
		}
	}
}

type cancelRequestClaim struct {
	id, orgID, runID string
	attempts         int
	claimedAt        time.Time
}

// Step claims and works pending requests one at a time, up to BatchSize, returning how many it claimed. Each claim is
// taken just before its own cancel, so its lease spans that cancel only: a request is never held in a batch while
// earlier ones run. A request another worker holds (row lock, or a claim inside its lease) is skipped, and a request
// this step already worked is not claimed again in it.
func (drain *cancelRequestDrain) Step(ctx context.Context) (int, error) {
	var failures []error
	worked := []string{}
	for len(worked) < drain.config.BatchSize {
		if ctx.Err() != nil {
			return len(worked), ctx.Err()
		}
		claim, found, err := drain.claimOne(ctx, worked)
		if err != nil {
			return len(worked), errors.Join(append(failures, err)...)
		}
		if !found {
			break
		}
		worked = append(worked, claim.id)
		if err := drain.work(ctx, claim); err != nil {
			failures = append(failures, err)
		}
	}
	return len(worked), errors.Join(failures...)
}

// claimOne claims the oldest pending request no other worker holds, other than those in skip.
func (drain *cancelRequestDrain) claimOne(ctx context.Context, skip []string) (cancelRequestClaim, bool, error) {
	now := drain.now().UTC().Truncate(time.Microsecond)
	claim := cancelRequestClaim{claimedAt: now}
	err := drain.pool.QueryRow(ctx, `
UPDATE public.sync_run_cancel_requests AS requests
SET claimed_at = $1, attempts = requests.attempts + 1
FROM (
    SELECT id FROM public.sync_run_cancel_requests
    WHERE status = 'pending' AND (claimed_at IS NULL OR claimed_at < $2) AND NOT (id = ANY($3::uuid[]))
    ORDER BY requested_at, id
    FOR UPDATE SKIP LOCKED
    LIMIT 1
) AS due
WHERE requests.id = due.id
RETURNING requests.id::text, requests.org_id::text, requests.sync_run_id::text, requests.attempts`,
		now, now.Add(-drain.config.ClaimLease), skip).Scan(&claim.id, &claim.orgID, &claim.runID, &claim.attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return cancelRequestClaim{}, false, nil
	}
	if err != nil {
		return cancelRequestClaim{}, false, fmt.Errorf("claim a sync run cancel request: %w", err)
	}
	return claim, true, nil
}

// work runs one claimed request. A cancel that cannot run now (lock timeout, a unit reclaimed in between) releases the
// claim for the next step, until the request has had MaxAttempts claims; it is then closed failed.
func (drain *cancelRequestDrain) work(ctx context.Context, claim cancelRequestClaim) error {
	closedWithCancel := false
	// The request's close commits with the cancel itself: a worker that stops after its cancel commits leaves no pending
	// request for another worker to read as already finished.
	closeWithCancel := func(ctx context.Context, tx pgx.Tx, outcome syncdispatchruntime.CancelSyncRunOutcome) error {
		tag, err := tx.Exec(ctx, closeRequestSQL, claim.id, claim.claimedAt, outcome.Outcome, nil, drain.now().UTC())
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errCancelRequestClaimLost
		}
		closedWithCancel = true
		return nil
	}
	outcome, err := drain.cancelRun(ctx, drain.pool, syncdispatchruntime.CancelSyncRunRequest{
		OrgID: claim.orgID, SyncRunID: claim.runID, ReasonCode: cancelRequestReasonCode, AllowRunning: true, Now: drain.now(),
		BeforeCommit: closeWithCancel,
	})
	switch {
	case err == nil && closedWithCancel:
		drain.logClosed(ctx, claim, outcome.Outcome, "", outcome.UnitsFailed, true)
		return nil
	case err == nil:
		return drain.close(ctx, claim, outcome.Outcome, "", outcome.UnitsFailed)
	case errors.Is(err, errCancelRequestClaimLost):
		drain.logger.WarnContext(ctx, "sync run cancel request claim lost before the cancel committed; the cancel rolled back",
			"request_id", claim.id, "org_id", claim.orgID, "sync_run_id", claim.runID)
		return nil
	case errors.Is(err, syncdispatchruntime.ErrSyncRunNotFound):
		return drain.close(ctx, claim, cancelRequestOutcomeFailed, "sync_run_not_found", 0)
	case errors.Is(err, syncdispatchruntime.ErrCancelSyncRunInvalid):
		return drain.close(ctx, claim, cancelRequestOutcomeFailed, "invalid_request", 0)
	}
	code := "sync_run_cancel_unavailable"
	if errors.Is(err, syncdispatchruntime.ErrSyncRunNotTerminal) {
		code = "sync_run_not_terminal"
	}
	if claim.attempts >= drain.config.MaxAttempts {
		return drain.close(ctx, claim, cancelRequestOutcomeFailed, code, 0)
	}
	drain.logger.WarnContext(ctx, "sync run cancel request will retry",
		"request_id", claim.id, "org_id", claim.orgID, "sync_run_id", claim.runID, "attempts", claim.attempts, "error_code", code)
	if _, releaseErr := drain.pool.Exec(ctx, `
UPDATE public.sync_run_cancel_requests SET claimed_at = NULL
WHERE id = $1::uuid AND status = 'pending' AND claimed_at = $2`, claim.id, claim.claimedAt); releaseErr != nil {
		return fmt.Errorf("release sync run cancel request %s: %w", claim.id, releaseErr)
	}
	return nil
}

// closeRequestSQL closes a request under its own claim: a request another worker reclaimed after this claim's lease ran
// out is left to that worker.
const closeRequestSQL = `
UPDATE public.sync_run_cancel_requests
SET status = 'done', outcome = $3, error_code = $4, completed_at = $5
WHERE id = $1::uuid AND status = 'pending' AND claimed_at = $2`

// errCancelRequestClaimLost is a cancel whose request was no longer this worker's claim at its commit.
var errCancelRequestClaimLost = errors.New("sync run cancel request is no longer this worker's claim")

// close writes the request's outcome under its own claim.
func (drain *cancelRequestDrain) close(ctx context.Context, claim cancelRequestClaim, outcome, code string, unitsFailed int) error {
	var errorCode *string
	if code != "" {
		errorCode = &code
	}
	tag, err := drain.pool.Exec(ctx, closeRequestSQL, claim.id, claim.claimedAt, outcome, errorCode, drain.now().UTC())
	if err != nil {
		return fmt.Errorf("close sync run cancel request %s: %w", claim.id, err)
	}
	drain.logClosed(ctx, claim, outcome, code, unitsFailed, tag.RowsAffected() == 1)
	return nil
}

func (drain *cancelRequestDrain) logClosed(ctx context.Context, claim cancelRequestClaim, outcome, code string, unitsFailed int, closed bool) {
	drain.logger.InfoContext(ctx, "sync run cancel request closed",
		"request_id", claim.id, "org_id", claim.orgID, "sync_run_id", claim.runID, "outcome", outcome,
		"error_code", code, "units_failed", unitsFailed, "closed", closed)
}
