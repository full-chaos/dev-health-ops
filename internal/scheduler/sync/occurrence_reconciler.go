package sync

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Reconcile lifecycle values. They mirror the checked database constraints on
// public.scheduled_sync_occurrences; a value not listed here is rejected by the
// table, not merely unexpected here.
const (
	OccurrenceReconcilePending     = "pending"
	OccurrenceReconcileRetry       = "retry"
	OccurrenceReconcileCompleted   = "completed"
	OccurrenceReconcileQuarantined = "quarantined"
)

// Terminal and retryable error codes recorded on an occurrence.
const (
	// OccurrenceErrorIdentityConflict means the persisted occurrence does not
	// match the identity recomputed from its own configuration and marker.
	// This is never retried: replaying it would materialize a run under an
	// identity that no longer describes it.
	OccurrenceErrorIdentityConflict = "identity_conflict"
	// OccurrenceErrorIneligible means organization, entitlement, or schedule
	// policy currently forbids materialization. It is retryable because an
	// entitlement can be restored.
	OccurrenceErrorIneligible = "ineligible"
	// OccurrenceErrorPlannerError means materialization failed for any other
	// reason.
	OccurrenceErrorPlannerError = "planner_error"
	// OccurrenceErrorInvalidPlan means Materialize returned ErrInvalidPlan: a
	// deterministic failure of the occurrence's own data (an unsupported
	// mode, a unit-cap overflow, a malformed manual selector). It is never
	// retried for the same reason OccurrenceErrorIdentityConflict is not --
	// every future attempt reproduces the identical error.
	OccurrenceErrorInvalidPlan = "invalid_plan"
	// OccurrenceErrorRetryExhausted is written when the attempt budget runs out.
	OccurrenceErrorRetryExhausted = "retry_exhausted"
)

const (
	// occurrenceReconcileMaxAttempts matches the Python consumer's budget. The
	// fifth failure is terminal.
	occurrenceReconcileMaxAttempts = 5
	// occurrenceReconcileBackoffCap bounds one deferral.
	occurrenceReconcileBackoffCap = 15 * time.Minute
	// occurrenceReconcileBackoffBase is the first deferral.
	occurrenceReconcileBackoffBase = 60 * time.Second
	// occurrenceReconcileDefaultLimit bounds one reconcile batch.
	occurrenceReconcileDefaultLimit = 100
	occurrenceReconcileMaxLimit     = 500
)

var (
	// ErrOccurrenceIneligible is returned by a Materializer when organization,
	// entitlement, or schedule policy forbids materialization right now.
	ErrOccurrenceIneligible = errors.New("scheduled sync occurrence is ineligible")
	// ErrMaterializerUnavailable identifies a missing or unusable materializer.
	ErrMaterializerUnavailable = errors.New("scheduled sync materializer is unavailable")
	// ErrOccurrenceReconcilerUnavailable identifies an unusable reconciler.
	// ErrReconcileBudgetEnded marks a Reconcile that stopped because the caller's
	// own context ended, never a failed failure-record write.
	ErrReconcileBudgetEnded            = errors.New("scheduled sync occurrence reconcile budget ended")
	ErrOccurrenceReconcilerUnavailable = errors.New("scheduled sync occurrence reconciler is unavailable")
)

// PendingOccurrence is one claimed occurrence awaiting materialization.
type PendingOccurrence struct {
	ID              string
	IdentityVersion string
	OrgID           string
	ConfigID        string
	JobID           string
	ScheduledFor    time.Time
	AttemptCount    int
	// ConfigScheduleCron and ConfigTimezone come from the locked configuration
	// and are used only for identity validation, never to re-decide due-ness:
	// the due time is already fixed by the persisted occurrence.
	ConfigActive bool
	// ConfigPlannerManaged mirrors sync_configurations.planner_managed, locked
	// at materialization time exactly like ConfigActive (CHAOS-4174). Phase A
	// (evaluateContext) refuses a false value before minting, but that refusal
	// cannot protect an occurrence that was already minted before this gate
	// existed, or minted by a process still running the old binary during a
	// rolling deploy -- this is what closes that window: a pending occurrence
	// for a fixture/legacy config must not be allowed to materialize into a
	// real sync run even if it is already sitting in the table.
	ConfigPlannerManaged bool
	// ConfigSourceID mirrors sync_configurations.source_id, locked at
	// materialization time exactly like ConfigPlannerManaged (CHAOS-4604):
	// a non-nil value identifies a non-planner-managed CHILD config pinned
	// to one explicit IntegrationSource -- the ONLY other shape Materialize's
	// eligibility gate admits besides a planner-managed parent. A
	// non-planner-managed config with this nil (a legacy, unscoped standalone
	// config) is still refused -- this field WIDENS eligibility, it never
	// makes the gate permissive by default.
	ConfigSourceID *string
	// ConfigIntegrationID is read only for the quarantine log line.
	ConfigIntegrationID string
	JobStatus           int
	JobType             string
}

// PlanResult is the authoritative graph one materialization produced.
type PlanResult struct {
	JobRunID  string
	SyncRunID string
	// PlannedUnits is the unit count Materialize computed, carried out so the
	// CALLER can record plan-stamped telemetry (materializedRecorder below)
	// only once ITS OWN transaction -- the one Materialize was handed, not
	// durable until the caller commits it -- actually commits (CHAOS-4603).
	PlannedUnits int
}

// Materializer creates the authoritative run graph for one occurrence. The
// supplied transaction is the coordinator transaction: loaders retain their
// policy locks there, and coordinator-owned ledgers plus the final occurrence
// link commit there. A native materializer separately owns and commits its
// domain transaction for sync_runs and sync_run_units.
//
// It must be idempotent for a repeated occurrence. A crash after the domain
// commit but before the coordinator commit leaves an unlinked graph, so replay
// must derive the same identities and verify/reuse those rows.
//
// Returning ErrOccurrenceIneligible records a retryable policy denial.
// Returning any other error records a retryable planner failure. Both are
// bounded by the attempt budget and end in quarantine.
type Materializer interface {
	Materialize(ctx context.Context, tx pgx.Tx, occurrence PendingOccurrence) (PlanResult, error)
}

// unavailableMaterializer is the explicit fail-closed seam for tests or a
// partial composition that cannot construct the native planner.
//
// It is not a stub that quietly succeeds. Every invocation reports that the
// planner is missing, which leaves the occurrence untouched and closes
// scheduler readiness the moment real pending work appears. A scheduler with no
// pending occurrences stays healthy, so this does not make a correctly idle
// deployment look broken; it makes work that cannot be completed impossible to
// ignore.
type unavailableMaterializer struct{}

// NewUnavailableMaterializer constructs the explicit missing-planner seam. It
// must never be used as a successful placeholder.
func NewUnavailableMaterializer() Materializer { return unavailableMaterializer{} }

func (unavailableMaterializer) Materialize(
	context.Context,
	pgx.Tx,
	PendingOccurrence,
) (PlanResult, error) {
	return PlanResult{}, fmt.Errorf(
		"%w: the native scheduled-sync planner is not available in this composition",
		ErrMaterializerUnavailable,
	)
}

// OccurrenceReconcileResult is the bounded outcome of one batch.
type OccurrenceReconcileResult struct {
	Scanned         int
	Completed       int
	Retried         int
	Quarantined     int
	AlreadyResolved int
}

// OccurrenceReconciler folds the optional Python occurrence consumer into Go.
//
// The Python consumer existed because the Go scheduler could only write a
// pending occurrence row and something else had to turn it into a run. Go now
// owns both halves, so the consumer's retry backoff, identity validation, and
// quarantine behavior have to live here or a pending occurrence could sit
// forever with nothing to alert on it.
type OccurrenceReconciler struct {
	pool         *pgxpool.Pool
	materializer Materializer
	limit        int
	// webhookRequests mints webhook scoped-sync requests at the start of each
	// window (CHAOS-6695); nil until WithWebhookRequests.
	webhookRequests *webhookRequestMinter
	// initialBackfill mints the one backfill of a configuration's first
	// successful sync (CHAOS-2275); nil until WithInitialBackfill.
	initialBackfill *initialBackfillEnqueuer
	// beginTx overrides pool.Begin; tests only.
	beginTx func(context.Context) (pgx.Tx, error)
}

func (reconciler *OccurrenceReconciler) begin(ctx context.Context) (pgx.Tx, error) {
	if reconciler.beginTx != nil {
		return reconciler.beginTx(ctx)
	}
	return reconciler.pool.Begin(ctx)
}

// failureWriteTimeout bounds a recorded failure that must outlive the step
// context that just ended.
const failureWriteTimeout = 5 * time.Second

// errFailureRecordWrite marks an error from the detached deferral or
// quarantine write, so its own timeout is never read as the step budget ending.
var errFailureRecordWrite = errors.New("record occurrence failure")

// budgetEnd marks err as the step budget ending when ctx itself ended and err
// is that ctx error, not a failed failure-record write.
func budgetEnd(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, ctxErr) && !errors.Is(err, errFailureRecordWrite) {
		return fmt.Errorf("%w: %w", ErrReconcileBudgetEnded, err)
	}
	return err
}

// WithInitialBackfill makes each Reconcile window also enqueue the initial
// backfill of configurations whose first sync just succeeded, so the
// occurrence is consumed in the same window. It is on only when
// INITIAL_BACKFILL_NOT_BEFORE names the roll instant, and it needs INSERT on
// backfill_jobs for the coordinator role.
func (reconciler *OccurrenceReconciler) WithInitialBackfill() *OccurrenceReconciler {
	if reconciler != nil {
		if notBefore, ok := initialBackfillNotBefore(); ok {
			reconciler.initialBackfill = newInitialBackfillEnqueuer(reconciler.pool, notBefore)
			slog.Info("sync.initial_backfill.enabled", slog.Time("not_before", notBefore))
		} else {
			slog.Info("sync.initial_backfill.disabled", slog.String("reason", initialBackfillNotBeforeEnv+" is unset"))
		}
	}
	return reconciler
}

// WithWebhookRequests makes each Reconcile window first mint the pending
// webhook_sync_requests (on this reconciler's coordinator pool) so their
// occurrences are consumed in the same window. The production scheduler
// composition turns it on; a reconciler built for a schema without the
// table leaves it off.
func (reconciler *OccurrenceReconciler) WithWebhookRequests() *OccurrenceReconciler {
	if reconciler != nil {
		reconciler.webhookRequests = &webhookRequestMinter{pool: reconciler.pool, maxAge: webhookRequestMaxAge}
	}
	return reconciler
}

// NewOccurrenceReconciler constructs the reconciler. A nil materializer is
// rejected: a reconciler that could claim occurrences but never materialize
// them would burn the attempt budget and quarantine healthy work.
func NewOccurrenceReconciler(pool *pgxpool.Pool, materializer Materializer) (*OccurrenceReconciler, error) {
	if pool == nil {
		return nil, ErrOccurrenceReconcilerUnavailable
	}
	if materializer == nil {
		return nil, ErrMaterializerUnavailable
	}
	return &OccurrenceReconciler{
		pool:         pool,
		materializer: materializer,
		limit:        occurrenceReconcileDefaultLimit,
	}, nil
}

// prometheusWriter is the health.MetricsSource shape, restated locally so
// this package does not need to import internal/platform/health just to
// structurally satisfy it -- Go interface satisfaction is implicit.
type prometheusWriter interface {
	WritePrometheus(io.Writer) error
}

// WritePrometheus lets *OccurrenceReconciler (the concrete type behind the
// OccurrenceStepper this package hands the scheduler loop) satisfy
// health.MetricsSource by delegating to its materializer, if that
// materializer exposes its own metrics (NativeMaterializer does, for the
// CHAOS-4060 executed-proof gate). A materializer that does not -- any test
// double, or a future alternate implementation -- makes this a harmless
// no-op rather than a compile-time requirement on the narrow Materializer
// interface.
func (reconciler *OccurrenceReconciler) WritePrometheus(output io.Writer) error {
	if reconciler == nil {
		return nil
	}
	if reconciler.webhookRequests != nil {
		if err := reconciler.webhookRequests.writePrometheus(output); err != nil {
			return err
		}
	}
	if reconciler.initialBackfill != nil {
		if err := reconciler.initialBackfill.writePrometheus(output); err != nil {
			return err
		}
	}
	source, ok := reconciler.materializer.(prometheusWriter)
	if !ok {
		return nil
	}
	return source.WritePrometheus(output)
}

// executedProofLoadReporter is the CHAOS-4124 readiness shape, restated
// locally for the same reason prometheusWriter is.
type executedProofLoadReporter interface {
	HasLoadedExecutedProof() bool
}

// HasLoadedExecutedProof delegates the "has evidence EVER loaded in this
// process" question to the materializer so internal/schedulerservice can
// register it as a required readiness check without reaching through the
// narrow Materializer interface.
//
// A materializer that does not report it (any test double) answers true, not
// false: the check exists to catch the specific production condition where a
// real evidence load never succeeded, and a double that never had evidence
// to load has not reproduced that condition. Answering false there would
// fail readiness for every composition that does not opt into the gate --
// which is precisely the "a safety check took the pass down" failure mode
// CHAOS-4073 forbids.
func (reconciler *OccurrenceReconciler) HasLoadedExecutedProof() bool {
	if reconciler == nil {
		return false
	}
	reporter, ok := reconciler.materializer.(executedProofLoadReporter)
	if !ok {
		return true
	}
	return reporter.HasLoadedExecutedProof()
}

// Reconcile processes one bounded batch of due occurrences.
//
// Each occurrence gets its own transaction rather than a savepoint inside a
// shared one. The Python implementation used SAVEPOINTs so a single bad
// occurrence could not roll back earlier completions in the batch; separate
// transactions give the same isolation and additionally keep one slow planner
// from holding locks on every other occurrence's configuration row.
func (reconciler *OccurrenceReconciler) Reconcile(
	ctx context.Context,
	now time.Time,
	limit int,
) (OccurrenceReconcileResult, error) {
	if reconciler == nil || reconciler.pool == nil || reconciler.materializer == nil {
		return OccurrenceReconcileResult{}, ErrOccurrenceReconcilerUnavailable
	}
	if ctx == nil || now.IsZero() {
		return OccurrenceReconcileResult{}, ErrInvalidTransactionRequest
	}
	if limit <= 0 {
		limit = reconciler.limit
	}
	if limit > occurrenceReconcileMaxLimit {
		limit = occurrenceReconcileMaxLimit
	}
	now = now.UTC()

	// A request that cannot be claimed at all (the table unreachable) must not
	// stop the window from consuming the occurrences already pending: it is
	// logged loudly and retried next window.
	if reconciler.webhookRequests != nil {
		if err := reconciler.webhookRequests.mintPending(ctx, now, limit); err != nil {
			slog.ErrorContext(ctx, "sync.webhook_request.claim_failed", slog.String("error", err.Error()))
		}
	}

	// The same rule: a failed enqueue is logged and retried next window while
	// the first success is inside the age bound; it never stops consumption.
	if reconciler.initialBackfill != nil {
		if err := reconciler.initialBackfill.enqueuePending(ctx, now, limit); err != nil {
			summary := safeErrorSummary(err)
			slog.ErrorContext(ctx, "sync.initial_backfill.scan_failed", slog.String("error", summary))
		}
	}

	keys, err := reconciler.dueOccurrenceKeys(ctx, now, limit)
	if err != nil {
		return OccurrenceReconcileResult{}, budgetEnd(ctx, err)
	}
	result := OccurrenceReconcileResult{Scanned: len(keys)}
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return result, budgetEnd(ctx, err)
		}
		outcome, err := reconciler.reconcileOne(ctx, now, key)
		if err != nil {
			return result, budgetEnd(ctx, err)
		}
		switch outcome {
		case OccurrenceReconcileCompleted:
			result.Completed++
		case OccurrenceReconcileRetry:
			result.Retried++
		case OccurrenceReconcileQuarantined:
			result.Quarantined++
		default:
			result.AlreadyResolved++
		}
	}
	return result, nil
}

// dueOccurrenceKeys reads a bounded candidate list without holding locks. The
// per-occurrence transaction re-checks due-ness under the canonical lock
// order, so a stale key here is harmless.
func (reconciler *OccurrenceReconciler) dueOccurrenceKeys(
	ctx context.Context,
	now time.Time,
	limit int,
) ([]string, error) {
	rows, err := reconciler.pool.Query(ctx, dueOccurrenceKeysSQL, now, limit)
	if err != nil {
		return nil, fmt.Errorf("scan due scheduled sync occurrences: %w", err)
	}
	defer rows.Close()
	keys := make([]string, 0, limit)
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, fmt.Errorf("scan due scheduled sync occurrence: %w", err)
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("scan due scheduled sync occurrences: %w", err)
	}
	return keys, nil
}

// reconcileOne owns one occurrence end to end. It acquires the canonical lock
// order (configuration, then marker, then occurrence) that the Python
// scheduler and consumer both use; taking them in any other order against a
// live Python scheduler would deadlock during the coexistence window.
func (reconciler *OccurrenceReconciler) reconcileOne(
	ctx context.Context,
	now time.Time,
	key string,
) (string, error) {
	tx, err := reconciler.begin(ctx)
	if err != nil {
		return "", fmt.Errorf("begin occurrence reconcile transaction: %w", err)
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(rollbackCtx)
	}()

	occurrence, ok, err := lockPendingOccurrence(ctx, tx, key, now)
	if err != nil {
		return "", err
	}
	if !ok {
		// Another replica holds the locks or the occurrence resolved between
		// the scan and the claim. Both are ordinary, not failures.
		return "", nil
	}

	if !occurrenceIdentityIsValid(occurrence) {
		applied, err := quarantineOccurrence(ctx, tx, occurrence, now, OccurrenceErrorIdentityConflict, "")
		if err != nil {
			return "", err
		}
		if err := tx.Commit(ctx); err != nil {
			return "", fmt.Errorf("commit occurrence quarantine: %w", err)
		}
		committed = true
		if !applied {
			return "", nil
		}
		return OccurrenceReconcileQuarantined, nil
	}

	plan, materializeErr := reconciler.materializer.Materialize(ctx, tx, occurrence)
	if errors.Is(materializeErr, ErrMaterializerUnavailable) {
		// The planner itself is absent, not failing. Consuming an attempt here
		// would march healthy occurrences toward quarantine for a reason that
		// has nothing to do with them, so the occurrence is left exactly as it
		// was and the failure is surfaced to the caller, which closes
		// readiness until a planner exists.
		return "", materializeErr
	}
	if materializeErr != nil {
		// The planner may have left partial state in this transaction, so the
		// failure has to be recorded in a clean one. Rolling back first is
		// what keeps a failed plan from being half-committed alongside its own
		// error record.
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		_ = tx.Rollback(rollbackCtx)
		cancel()
		committed = true
		return reconciler.recordMaterializeFailure(ctx, now, occurrence, materializeErr)
	}
	if plan.JobRunID == "" || plan.SyncRunID == "" {
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		_ = tx.Rollback(rollbackCtx)
		cancel()
		committed = true
		// A materializer that reports success without both identities has not
		// produced an authoritative graph. Treating that as completion would
		// mark the occurrence done with nothing behind it.
		return reconciler.deferOccurrence(ctx, now, occurrence, OccurrenceErrorPlannerError)
	}

	if err := completeOccurrence(ctx, tx, occurrence, plan); err != nil {
		return "", err
	}
	if err := tx.Commit(ctx); err != nil {
		return "", fmt.Errorf("commit occurrence materialization: %w", err)
	}
	committed = true
	// CHAOS-4603: record plan-stamped telemetry only now that tx -- the exact
	// transaction Materialize wrote its coordinator graph into -- has itself
	// committed. Any error return above this line rolls tx back via the
	// deferred rollback, and this call is never reached, so no counter or log
	// exists for a plan that never became durable.
	if recorder, ok := reconciler.materializer.(materializedRecorder); ok {
		recorder.RecordMaterialized(plan.PlannedUnits)
	}
	return OccurrenceReconcileCompleted, nil
}

// materializedRecorder is the optional CHAOS-4603 telemetry seam a
// Materializer may implement (NativeMaterializer does). Structurally
// optional, matching prometheusWriter above: a test double that does not
// implement it simply never gets an increment call, rather than being
// forced to grow one to satisfy the Materializer interface.
type materializedRecorder interface {
	RecordMaterialized(plannedUnits int)
}

// recordMaterializeFailure records a failed plan in a fresh transaction after
// the caller rolled back the planner's own. A context error is the step
// budget ending, not a planner fault: it consumes no attempt, so a midnight
// burst cannot walk healthy occurrences toward quarantine.
func (reconciler *OccurrenceReconciler) recordMaterializeFailure(
	ctx context.Context,
	now time.Time,
	occurrence PendingOccurrence,
	materializeErr error,
) (string, error) {
	if errors.Is(materializeErr, context.DeadlineExceeded) || errors.Is(materializeErr, context.Canceled) {
		return "", fmt.Errorf("materialize occurrence: %w", materializeErr)
	}
	// Codex review (gate round 6, P2): ErrInvalidPlan describes a
	// deterministic failure of THIS occurrence's own data, so every future
	// attempt fails identically; retry-with-backoff only delays the terminal
	// state. Quarantine immediately.
	if errors.Is(materializeErr, ErrInvalidPlan) {
		return reconciler.quarantineInvalidPlan(ctx, now, occurrence, invalidPlanReason(materializeErr))
	}
	code := OccurrenceErrorPlannerError
	if errors.Is(materializeErr, ErrOccurrenceIneligible) {
		code = OccurrenceErrorIneligible
	}
	return reconciler.deferOccurrence(ctx, now, occurrence, code)
}

func markRecordWrite(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %w", errFailureRecordWrite, err)
}

// deferOccurrence records a bounded retry or the terminal quarantine in its own
// transaction.
func (reconciler *OccurrenceReconciler) deferOccurrence(
	ctx context.Context,
	now time.Time,
	occurrence PendingOccurrence,
	code string,
) (_ string, writeErr error) {
	defer func() { writeErr = markRecordWrite(writeErr) }()
	ctx, cancelWrite := context.WithTimeout(context.WithoutCancel(ctx), failureWriteTimeout)
	defer cancelWrite()
	attempt := occurrence.AttemptCount + 1
	exhausted := attempt >= occurrenceReconcileMaxAttempts
	status, recordedCode := OccurrenceReconcileRetry, code
	recordedDetail := occurrenceClassText(code)
	var nextAttempt *time.Time
	if exhausted {
		status, recordedCode = OccurrenceReconcileQuarantined, OccurrenceErrorRetryExhausted
		recordedDetail = occurrenceClassText(OccurrenceErrorRetryExhausted)
	} else {
		next := now.Add(occurrenceBackoff(attempt))
		nextAttempt = &next
	}

	tx, err := reconciler.begin(ctx)
	if err != nil {
		return "", fmt.Errorf("begin occurrence deferral transaction: %w", err)
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(rollbackCtx)
	}()

	command, err := tx.Exec(
		ctx,
		deferOccurrenceSQL,
		attempt,
		nextAttempt,
		recordedCode,
		now,
		status,
		occurrence.ID,
		occurrence.AttemptCount,
		recordedDetail,
	)
	if err != nil {
		return "", fmt.Errorf("defer scheduled sync occurrence: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return "", fmt.Errorf("commit occurrence deferral: %w", err)
	}
	committed = true
	if command.RowsAffected() == 0 {
		// The compare-and-swap on attempt count lost to a concurrent writer.
		// That writer owns the outcome; double-counting it here would
		// overstate retries.
		return "", nil
	}
	if exhausted {
		slog.WarnContext(ctx, "sync.occurrence.quarantined",
			slog.String("org_id", occurrence.OrgID),
			slog.String("integration_id", occurrence.ConfigIntegrationID),
			slog.String("occurrence_id", occurrence.ID),
			slog.String("failure_class", code),
			slog.Int("attempt_count", attempt))
		return OccurrenceReconcileQuarantined, nil
	}
	return OccurrenceReconcileRetry, nil
}

// quarantineInvalidPlan immediately quarantines an occurrence whose
// Materialize call returned ErrInvalidPlan, skipping deferOccurrence's
// retry-with-backoff entirely -- the same tx.Rollback-then-fresh-transaction
// shape deferOccurrence itself uses, since Materialize's own tx was already
// rolled back by the caller. Mirrors the identity-conflict quarantine path's
// reasoning: a deterministic failure of this occurrence's own data
// reproduces identically on every future attempt, so there is nothing a
// retry could accomplish.
func (reconciler *OccurrenceReconciler) quarantineInvalidPlan(
	ctx context.Context, now time.Time, occurrence PendingOccurrence, reason string,
) (_ string, writeErr error) {
	defer func() { writeErr = markRecordWrite(writeErr) }()
	ctx, cancelWrite := context.WithTimeout(context.WithoutCancel(ctx), failureWriteTimeout)
	defer cancelWrite()
	tx, err := reconciler.begin(ctx)
	if err != nil {
		return "", fmt.Errorf("begin invalid-plan quarantine transaction: %w", err)
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(rollbackCtx)
	}()
	applied, err := quarantineOccurrence(ctx, tx, occurrence, now, OccurrenceErrorInvalidPlan, reason)
	if err != nil {
		return "", err
	}
	if err := tx.Commit(ctx); err != nil {
		return "", fmt.Errorf("commit invalid-plan quarantine: %w", err)
	}
	committed = true
	if !applied {
		// The compare-and-swap on attempt count lost to a concurrent writer,
		// same reasoning as deferOccurrence's own check.
		return "", nil
	}
	slog.WarnContext(ctx, "sync.occurrence.quarantined",
		slog.String("org_id", occurrence.OrgID),
		slog.String("integration_id", occurrence.ConfigIntegrationID),
		slog.String("occurrence_id", occurrence.ID),
		slog.String("failure_class", OccurrenceErrorInvalidPlan),
		slog.String("reason", reason))
	return OccurrenceReconcileQuarantined, nil
}

// occurrenceBackoff reproduces the checked Python ladder exactly: 60s, 120s,
// 240s, 480s, capped at 15 minutes. Attempt five is terminal, so the cap is
// unreachable in practice and exists only so a future budget increase stays
// bounded.
func occurrenceBackoff(attempt int) time.Duration {
	exponent := attempt - 1
	if exponent < 0 {
		exponent = 0
	}
	if exponent > 4 {
		exponent = 4
	}
	delay := occurrenceReconcileBackoffBase * (1 << exponent)
	if delay > occurrenceReconcileBackoffCap {
		return occurrenceReconcileBackoffCap
	}
	return delay
}

// occurrenceIdentityIsValid recomputes the deterministic identity from the
// locked configuration and marker and compares it with the persisted row.
//
// This is the guard against a configuration being repointed underneath a
// pending occurrence. Without it, an occurrence written for one configuration
// could materialize a run for another tenant's schedule.
func occurrenceIdentityIsValid(occurrence PendingOccurrence) bool {
	if occurrence.IdentityVersion != OccurrenceIdentityVersion ||
		occurrence.JobType != "sync" || occurrence.OrgID == "" ||
		occurrence.ConfigID == "" || occurrence.JobID == "" {
		return false
	}
	expected := newOccurrence(
		occurrence.ConfigID,
		occurrence.OrgID,
		occurrence.JobID,
		occurrence.ScheduledFor,
		occurrence.ScheduledFor,
		occurrence.ScheduledFor,
	)
	return expected.ID == occurrence.ID
}

func lockPendingOccurrence(
	ctx context.Context,
	tx pgx.Tx,
	key string,
	now time.Time,
) (PendingOccurrence, bool, error) {
	var occurrence PendingOccurrence
	err := tx.QueryRow(ctx, lockPendingOccurrenceSQL, key, now).Scan(
		&occurrence.ID,
		&occurrence.IdentityVersion,
		&occurrence.OrgID,
		&occurrence.ConfigID,
		&occurrence.JobID,
		&occurrence.ScheduledFor,
		&occurrence.AttemptCount,
		&occurrence.ConfigActive,
		&occurrence.ConfigPlannerManaged,
		&occurrence.ConfigSourceID,
		&occurrence.ConfigIntegrationID,
		&occurrence.JobStatus,
		&occurrence.JobType,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return PendingOccurrence{}, false, nil
	}
	if err != nil {
		return PendingOccurrence{}, false, fmt.Errorf("lock scheduled sync occurrence: %w", err)
	}
	occurrence.ScheduledFor = occurrence.ScheduledFor.UTC()
	return occurrence, true, nil
}

func completeOccurrence(
	ctx context.Context,
	tx pgx.Tx,
	occurrence PendingOccurrence,
	plan PlanResult,
) error {
	command, err := tx.Exec(
		ctx,
		completeOccurrenceSQL,
		plan.JobRunID,
		plan.SyncRunID,
		occurrence.ID,
	)
	if err != nil {
		return fmt.Errorf("link scheduled sync occurrence: %w", err)
	}
	if command.RowsAffected() != 1 {
		return fmt.Errorf("%w: occurrence %s was resolved concurrently", ErrOccurrenceConflict, occurrence.ID)
	}
	return nil
}

func quarantineOccurrence(
	ctx context.Context,
	tx pgx.Tx,
	occurrence PendingOccurrence,
	now time.Time,
	code string,
	detail string,
) (bool, error) {
	var storedDetail *string
	if detail != "" {
		storedDetail = &detail
	}
	command, err := tx.Exec(ctx, quarantineOccurrenceSQL, code, now, occurrence.ID, occurrence.AttemptCount, storedDetail)
	if err != nil {
		return false, fmt.Errorf("quarantine scheduled sync occurrence: %w", err)
	}
	return command.RowsAffected() == 1, nil
}

// dueOccurrenceKeysSQL uses the partial reconcile-due index. Ordering by
// scheduled_for keeps the oldest missed occurrence first so a backlog drains
// in schedule order rather than by insertion accident.
const dueOccurrenceKeysSQL = `
SELECT occurrence_id
FROM public.scheduled_sync_occurrences
WHERE job_run_id IS NULL
  AND sync_run_id IS NULL
  AND reconcile_status IN ('pending', 'retry')
  AND (reconcile_next_attempt_at IS NULL OR reconcile_next_attempt_at <= $1)
ORDER BY scheduled_for, occurrence_id
LIMIT $2
`

// lockPendingOccurrenceSQL takes the canonical lock order in one statement:
// the join locks sync_configurations and scheduled_jobs before the occurrence
// row, matching the Python scheduler and consumer exactly. SKIP LOCKED lets
// active/active replicas claim disjoint occurrences instead of serializing.
const lockPendingOccurrenceSQL = `
SELECT
    occurrence.occurrence_id,
    occurrence.identity_version,
    occurrence.org_id,
    occurrence.sync_config_id::text,
    occurrence.scheduled_job_id::text,
    occurrence.scheduled_for,
    occurrence.reconcile_attempt_count,
    config.is_active,
    config.planner_managed,
    config.source_id::text,
    COALESCE(config.integration_id::text, ''),
    job.status,
    job.job_type
FROM public.scheduled_sync_occurrences AS occurrence
JOIN public.sync_configurations AS config
    ON config.id = occurrence.sync_config_id
    AND config.org_id = occurrence.org_id
JOIN public.scheduled_jobs AS job
    ON job.id = occurrence.scheduled_job_id
    AND job.org_id = occurrence.org_id
    AND job.sync_config_id = occurrence.sync_config_id
WHERE occurrence.occurrence_id = $1
  AND occurrence.job_run_id IS NULL
  AND occurrence.sync_run_id IS NULL
  AND occurrence.reconcile_status IN ('pending', 'retry')
  AND (occurrence.reconcile_next_attempt_at IS NULL OR occurrence.reconcile_next_attempt_at <= $2)
FOR UPDATE OF config, job, occurrence SKIP LOCKED
`

// completeOccurrenceSQL links the authoritative graph. The predicate keeps a
// late writer from overwriting a committed completion.
const completeOccurrenceSQL = `
UPDATE public.scheduled_sync_occurrences
SET job_run_id = $1::uuid,
    sync_run_id = $2::uuid,
    reconcile_attempt_count = 0,
    reconcile_next_attempt_at = NULL,
    reconcile_error_code = NULL,
    reconcile_error_detail = NULL,
    reconcile_error_at = NULL,
    reconcile_status = 'completed'
WHERE occurrence_id = $3
  AND job_run_id IS NULL
  AND sync_run_id IS NULL
  AND reconcile_status IN ('pending', 'retry')
`

// deferOccurrenceSQL is a compare-and-swap on the attempt count so two
// replicas that both observed the same failure record exactly one deferral.
const deferOccurrenceSQL = `
UPDATE public.scheduled_sync_occurrences
SET reconcile_attempt_count = $1,
    reconcile_next_attempt_at = $2,
    reconcile_error_code = $3,
    reconcile_error_at = $4,
    reconcile_status = $5,
    reconcile_error_detail = $8
WHERE occurrence_id = $6
  AND reconcile_attempt_count = $7
  AND reconcile_status IN ('pending', 'retry')
  AND job_run_id IS NULL
  AND sync_run_id IS NULL
`

// quarantineOccurrenceSQL is the immediate terminal path. It deliberately does
// not bump the attempt count: an identity conflict is not a failed attempt at
// the same work, it is a statement that the work no longer exists.
const quarantineOccurrenceSQL = `
UPDATE public.scheduled_sync_occurrences
SET reconcile_next_attempt_at = NULL,
    reconcile_error_code = $1,
    reconcile_error_at = $2,
    reconcile_error_detail = $5,
    reconcile_status = 'quarantined'
WHERE occurrence_id = $3
  AND reconcile_attempt_count = $4
  AND reconcile_status IN ('pending', 'retry')
  AND job_run_id IS NULL
  AND sync_run_id IS NULL
`
