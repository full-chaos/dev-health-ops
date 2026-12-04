package joboutbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/platform/credshape"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
)

const (
	minReconcilerPollInterval = 10 * time.Millisecond
	maxReconcilerPollInterval = 15 * time.Minute
	minReconcilerLimit        = 1
	maxReconcilerLimit        = 100
)

var (
	// ErrReconcilerLoopAlreadyStarted prevents a second owner from claiming the
	// same outbox reconciler instance.
	ErrReconcilerLoopAlreadyStarted = errors.New("worker outbox reconciler loop already started")
	errReconcilerLoopNotReady       = errors.New("worker outbox reconciler loop has not completed a successful step")
)

// RelayStepper is the bounded, transactional unit of reconciliation. Relay
// implements this interface; keeping the loop on this small seam makes its
// lifecycle independently testable.
type RelayStepper interface {
	Step(context.Context, time.Time, int) (StepResult, error)
}

// ReconcilerLoopConfig bounds the polling work owned by ReconcilerLoop. The
// registry is required so the loop can fail readiness closed until its first
// successful step and export a stable operator metric fragment.
type ReconcilerLoopConfig struct {
	PollInterval time.Duration
	Limit        int
	Registry     *health.Registry
	// Logger names why a step failed. It is optional so tests and embedders
	// need not supply one; a nil Logger discards. Without it this loop could
	// flip readiness closed forever and emit nothing at all (CHAOS-3907).
	Logger *slog.Logger
	// StartupRetryBudget bounds how long the first step retries while the
	// database is transiently unreachable (refused, reset, dropped dial). Zero
	// disables the retry; any other failure still ends Start at once.
	StartupRetryBudget time.Duration
	// The four funcs below are the startup retry, handed in by the caller so
	// this package does not import the database layer. All four are required
	// whenever StartupRetryBudget is above zero; a nil one is
	// ErrInvalidConfiguration, never a silent no-retry.
	StartupRetry    StartupRetryFunc
	IsTransientDial func(error) bool
	MaskUnreachable func(error) error
	StartupJitter   func(time.Duration) time.Duration

	// RiverJobArgsIndexCheck, when set, runs once in Start after the first step
	// succeeds. The strand surveys reach the outbox through River's GIN index on
	// river_job.args; a missing or invalid index turns them into scans. The
	// check never fails Start: a missing index is a WARN line and a gauge at 0,
	// a failed check is a WARN line and no series (unknown is not zero).
	RiverJobArgsIndexCheck func(context.Context) (RiverJobArgsIndexPosture, error)
}

// RiverJobArgsIndexPosture is the answer of RiverJobArgsIndexCheck.
type RiverJobArgsIndexPosture struct {
	Present bool
	Valid   bool
}

// The river_job_args_index posture log lines.
const (
	RiverJobArgsIndexUnhealthyLogMessage        = "river job args index missing or invalid: strand surveys will scan"
	RiverJobArgsIndexCheckUnavailableLogMessage = "river job args index check unavailable"

	riverJobArgsIndexCheckTimeout = 10 * time.Second
)

// StartupRetrySeams carries the clock, wait, jitter and log hook that a
// StartupRetryFunc must use.
type StartupRetrySeams struct {
	Now     func() time.Time
	Sleep   func(context.Context, time.Duration)
	Jitter  func(time.Duration) time.Duration
	OnRetry func(attempt int, elapsed, wait time.Duration)
}

// StartupRetryFunc runs step, retrying a transient dial failure inside budget,
// and returns the last error unchanged.
type StartupRetryFunc func(ctx context.Context, budget time.Duration, seams StartupRetrySeams, step func(context.Context) error) error

func DefaultReconcilerLoopConfig(registry *health.Registry) ReconcilerLoopConfig {
	return ReconcilerLoopConfig{
		PollInterval: time.Second,
		Limit:        100,
		Registry:     registry,
	}
}

func (config ReconcilerLoopConfig) validate() error {
	if config.Registry == nil ||
		config.PollInterval < minReconcilerPollInterval || config.PollInterval > maxReconcilerPollInterval ||
		config.Limit < minReconcilerLimit || config.Limit > maxReconcilerLimit {
		return ErrInvalidConfiguration
	}
	if config.StartupRetryBudget > 0 &&
		(config.StartupRetry == nil || config.IsTransientDial == nil ||
			config.MaskUnreachable == nil || config.StartupJitter == nil) {
		return ErrInvalidConfiguration
	}
	return nil
}

type reconcilerClock interface {
	Now() time.Time
	NewTicker(time.Duration) reconcilerTicker
}

type reconcilerTicker interface {
	Chan() <-chan time.Time
	Stop()
}

type systemReconcilerClock struct{}

func (systemReconcilerClock) Now() time.Time { return time.Now() }

func (systemReconcilerClock) NewTicker(interval time.Duration) reconcilerTicker {
	return systemReconcilerTicker{Ticker: time.NewTicker(interval)}
}

type systemReconcilerTicker struct{ *time.Ticker }

func (ticker systemReconcilerTicker) Chan() <-chan time.Time { return ticker.C }

// consecutiveStepFailureDegradeThreshold mirrors chris's CHAOS-4239 readiness
// ruling (internal/syncreconciler/pipeline.go's
// consecutiveFailureDegradeThreshold) for this loop's own Relay.Step: a
// single transient failure -- a lock wait, a ctx deadline exceeded under
// load, any of the bounded ErrUnavailable/ErrLeaseLost conditions Relay/
// Repository already classify -- must not flap readiness (the false-alarm
// failure mode), but a step failing on every tick must still be visible on
// readyz. Three consecutive failures is the line; one success clears it
// immediately.
const consecutiveStepFailureDegradeThreshold = 3

// ReconcilerLoop owns one polling goroutine around bounded Relay steps. A
// successful empty step is a valid database/connectivity proof and opens its
// required readiness dependency.
//
// CHAOS-4429: a periodic step failure is NO LONGER unconditionally fatal to
// the process. Before this fix, ANY single Relay.Step error -- a transient
// Postgres blip indistinguishable in kind from the ones
// syncreconciler.MutationPipeline's stages already absorb -- was reported
// through Errors() and, via lifecycle.Runtime, treated as fatal to the WHOLE
// reconciler binary: it took down the materializer, kernel, and lease-repair
// stages along with the relay, even though CHAOS-4239 had already fixed
// exactly this defect shape one component over.
//
// Retry-safe sentinels (ErrUnavailable, ErrLeaseLost, ErrInvalidConfiguration
// -- a database blip, a benign claim race, and an effectively-unreachable
// wiring guard respectively) are absorbed the same way the mutation pipeline
// absorbs its own stage errors: log + count + reflect on readyz after
// consecutiveStepFailureDegradeThreshold consecutive misses, keep ticking,
// self-heal the instant one step succeeds.
//
// ErrNotAuthorized is the ONE deliberate exception (codex review finding,
// round 3): a missing grant fails identically forever, so run keeps it on
// the original fatal path -- see run's own comment for why absorbing it here
// would be strictly worse than the crash-loop it replaces, not better. The
// process staying up with the relay degraded is strictly better than the
// outbox-reconciler-loop crash-looping the entire container ONLY for the
// blips that actually clear on their own.
type ReconcilerLoop struct {
	stepper RelayStepper
	config  ReconcilerLoopConfig
	clock   reconcilerClock
	// sleep and jitter are replaced by tests; nil uses the real wait.
	sleep  func(context.Context, time.Duration)
	jitter func(time.Duration) time.Duration

	ready atomic.Bool

	mu       sync.Mutex
	started  bool
	stopping bool
	cancel   context.CancelFunc
	done     chan struct{}
	ticker   reconcilerTicker

	recovered                    uint64
	postRepairContractRejections uint64
	strandsRearmed               uint64
	strandJobsSkippedLive        uint64
	strandClaimsLive             uint64
	strandClaimsSettled          uint64
	strandRaceLost               uint64
	strandJobIdentity            uint64
	providerUnitStrandsRearmed   uint64
	undeliveredOutboxDead        uint64
	undeliveredRequestsCanceled  uint64
	undeliveredRaceLost          uint64
	undeliveredBlocked           uint64
	strandPassesSkippedIdle      uint64
	staleFinalizeRedriven        uint64
	staleFinalizeErrors          uint64
	staleFinalizeDeferred        uint64
	// staleFinalizeLevels is the last level read by a stale-finalize pass; it
	// stands until a later pass reads it again.
	staleFinalizeLevels StaleFinalizeLevels
	claimed             uint64
	delivered           uint64
	retried             uint64
	dead                uint64
	leaseLost           uint64
	pausedKindsSkipped  uint64
	lastOK              time.Time
	up                  bool

	// riverArgsIndexChecked is set once the start-time check answered; the
	// gauge is not exported before that.
	riverArgsIndexChecked bool
	riverArgsIndexOK      bool

	// consecutiveFailures and stepFailures are the CHAOS-4429 telemetry pair:
	// consecutiveFailures drives the readiness threshold above (reset to zero
	// the instant a step succeeds), stepFailures is the lifetime counter an
	// operator alerts on regardless of whether any single streak ever crossed
	// the degrade threshold.
	consecutiveFailures int
	stepFailures        uint64

	errors chan error

	// stepObserved is a test-only synchronization hook (codex review
	// finding): production never sets it, and run's nil check is a no-op in
	// that case. It fires once run has finished ALL bookkeeping for a tick
	// (recordStepFailure or the success path, whichever ran) so a test can
	// wait on it instead of racing run's own goroutine off a signal sent
	// from inside the stepper -- the stepper returning is not the same
	// instant as readiness/metrics reflecting that return.
	stepObserved func()
}

// NewReconcilerLoop constructs a fail-closed lifecycle component. The
// readiness and metrics registrations happen at composition time, before the
// shell opens its global readiness gate.
func NewReconcilerLoop(stepper RelayStepper, config ReconcilerLoopConfig) (*ReconcilerLoop, error) {
	return newReconcilerLoop(stepper, config, systemReconcilerClock{})
}

func newReconcilerLoop(
	stepper RelayStepper,
	config ReconcilerLoopConfig,
	clock reconcilerClock,
) (*ReconcilerLoop, error) {
	if stepper == nil || clock == nil || config.validate() != nil {
		return nil, ErrInvalidConfiguration
	}
	loop := &ReconcilerLoop{
		stepper: stepper,
		config:  config,
		clock:   clock,
		errors:  make(chan error, 1),
		jitter:  config.StartupJitter,
	}
	if err := config.Registry.RegisterRequired("reconciler_loop", loop.readiness); err != nil {
		return nil, fmt.Errorf("register reconciler readiness: %w", err)
	}
	if err := config.Registry.RegisterMetrics("outbox_reconciler", loop); err != nil {
		return nil, fmt.Errorf("register reconciler metrics: %w", err)
	}
	return loop, nil
}

func (*ReconcilerLoop) Name() string { return "outbox-reconciler-loop" }

// Start performs one immediate bounded step before beginning periodic polling.
// This means the lifecycle runtime never advertises a healthy reconciler based
// only on goroutine creation.
func (loop *ReconcilerLoop) Start(ctx context.Context) error {
	if loop == nil || ctx == nil {
		return ErrInvalidConfiguration
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	loop.mu.Lock()
	if loop.started {
		loop.mu.Unlock()
		return ErrReconcilerLoopAlreadyStarted
	}
	loop.started = true
	loop.mu.Unlock()

	if err := loop.startupStep(ctx); err != nil {
		if loop.config.MaskUnreachable != nil {
			err = loop.config.MaskUnreachable(err)
		}
		loop.setFailed()
		loop.logger().ErrorContext(ctx, "outbox reconciler initial step failed", "error", err.Error())
		return fmt.Errorf("initial outbox reconciliation: %w", err)
	}

	loop.checkRiverJobArgsIndex(ctx)

	loopCtx, cancel := context.WithCancel(ctx)
	ticker := loop.clock.NewTicker(loop.config.PollInterval)
	done := make(chan struct{})
	loop.mu.Lock()
	if loop.stopping {
		loop.mu.Unlock()
		ticker.Stop()
		cancel()
		loop.setFailed()
		loop.logger().ErrorContext(ctx, "outbox reconciler stopped before its polling loop started")
		return context.Canceled
	}
	loop.cancel = cancel
	loop.ticker = ticker
	loop.done = done
	loop.mu.Unlock()
	go loop.run(loopCtx, ticker, done)
	return nil
}

func (loop *ReconcilerLoop) checkRiverJobArgsIndex(ctx context.Context) {
	if loop.config.RiverJobArgsIndexCheck == nil {
		return
	}
	checkCtx, cancel := context.WithTimeout(ctx, riverJobArgsIndexCheckTimeout)
	defer cancel()
	posture, err := loop.config.RiverJobArgsIndexCheck(checkCtx)
	if err != nil {
		loop.logger().WarnContext(ctx, RiverJobArgsIndexCheckUnavailableLogMessage)
		return
	}
	healthy := posture.Present && posture.Valid
	loop.mu.Lock()
	loop.riverArgsIndexChecked = true
	loop.riverArgsIndexOK = healthy
	loop.mu.Unlock()
	if !healthy {
		loop.logger().WarnContext(
			ctx, RiverJobArgsIndexUnhealthyLogMessage,
			"index", "river_job_args_index",
			"present", posture.Present,
			"valid", posture.Valid,
		)
	}
}

// startupStep runs the first step, retrying a transient dial failure inside
// the startup budget when one is configured.
func (loop *ReconcilerLoop) startupStep(ctx context.Context) error {
	step := func(stepCtx context.Context) error {
		err := loop.step(stepCtx, loop.clock.Now())
		if err == nil || loop.config.IsTransientDial == nil {
			return err
		}
		cause := err
		var withCause unavailableWithCause
		if errors.As(err, &withCause) {
			cause = withCause.cause
		}
		if loop.config.IsTransientDial(cause) {
			return transientStartupError{err: err, cause: cause}
		}
		return err
	}
	if loop.config.StartupRetry == nil || loop.config.StartupRetryBudget <= 0 {
		return step(ctx)
	}
	return loop.config.StartupRetry(ctx, loop.config.StartupRetryBudget, StartupRetrySeams{
		Now:    loop.clock.Now,
		Sleep:  loop.sleep,
		Jitter: loop.jitter,
		OnRetry: func(attempt int, elapsed, wait time.Duration) {
			loop.setFailed()
			loop.logger().WarnContext(ctx, "outbox reconciler initial step unreachable, retrying",
				"cause", health.CauseUnreachable,
				"attempt", attempt,
				"elapsed", elapsed,
				"retry_in", wait,
			)
		},
	}, step)
}

// transientStartupError marks a first-step failure whose cause is a transient
// dial error. Its text is the step error's; Unwrap exposes the cause to the
// caller's retry.
type transientStartupError struct{ err, cause error }

func (e transientStartupError) Error() string   { return e.err.Error() }
func (e transientStartupError) Unwrap() []error { return []error{e.err, e.cause} }

func (loop *ReconcilerLoop) run(ctx context.Context, ticker reconcilerTicker, done chan struct{}) {
	defer close(done)
	for {
		select {
		case <-ctx.Done():
			return
		case now, open := <-ticker.Chan():
			if !open {
				return
			}
			if err := loop.step(ctx, now); err != nil {
				// A step in flight when Shutdown fires observes its own
				// cancellation as a Relay.Step error -- that is the process
				// stopping on purpose, not an operational failure, and must
				// never count against step_failures_total or the degrade
				// streak (codex review finding, round 2).
				//
				// Deliberately NOT gated on the error's own type (e.g.
				// errors.Is(err, context.Canceled)): Repository's methods
				// (claimDueExcept, Dispatch, recordFailure, ...) collapse
				// EVERY pg failure -- a cancellation-induced one included --
				// into the package's own ErrUnavailable sentinel before it
				// ever reaches here (internal/joboutbox/repository.go), so a
				// type check on err would never match the very case it
				// exists to catch (codex round-1 fix looked right in
				// isolation and was wrong for exactly this reason). ctx here
				// is loopCtx, cancelled ONLY by Shutdown (never a per-step
				// timeout -- Relay.Step is called with it directly, no
				// derived deadline), so checking the context alone is both
				// necessary and sufficient.
				if ctx.Err() != nil || loop.isStopping() {
					return
				}
				// ErrNotAuthorized is NOT a retryable blip (codex review
				// finding, round 3): it means a runtime role is missing a
				// grant a migration was supposed to apply
				// (strand_repair.go's own doc comment), and no number of
				// retries changes that -- the query fails identically
				// forever. Absorbing it here the way a transient
				// ErrUnavailable is absorbed would trade a loud, actionable
				// crash-loop (RestartCount climbing, paged) for a silent
				// permanent-misconfiguration loop that only shows up as one
				// readyz gauge nobody watches. Preserve the original fatal
				// path for exactly this one sentinel -- everything else
				// Relay.Step can return (ErrUnavailable, ErrLeaseLost,
				// ErrInvalidConfiguration) genuinely is a bounded, retry-safe
				// condition and keeps the CHAOS-4429 fix below.
				if errors.Is(err, ErrNotAuthorized) {
					loop.setFailed()
					loop.logger().ErrorContext(ctx, "outbox reconciler step failed: not authorized", "error", err.Error())
					select {
					case loop.errors <- fmt.Errorf("outbox reconciliation step: %w", err):
					case <-ctx.Done():
					}
					return
				}
				loop.recordStepFailure(ctx, err)
				if loop.stepObserved != nil {
					loop.stepObserved()
				}
				continue
			}
			if loop.stepObserved != nil {
				loop.stepObserved()
			}
		}
	}
}

func (loop *ReconcilerLoop) isStopping() bool {
	loop.mu.Lock()
	defer loop.mu.Unlock()
	return loop.stopping
}

func (loop *ReconcilerLoop) step(ctx context.Context, now time.Time) error {
	result, err := loop.stepper.Step(ctx, now, loop.config.Limit)
	// CHAOS-4429 (codex review finding): accumulate the committed result
	// BEFORE branching on err. Relay.Step returns a non-zero StepResult
	// alongside a non-nil error on most of its own mid-pass failure paths
	// (a claim already delivered before a later claim's dispatch faults,
	// say) -- those actions already committed to Postgres. Discarding the
	// result here undercounts Prometheus and, now that a failing tick is
	// retried forever instead of crashing the process on the first miss,
	// would silently lose that evidence on every retry rather than just once
	// before a crash-loop restart reset it anyway.
	loop.mu.Lock()
	loop.recovered += nonNegativeUint(result.Recovered)
	loop.postRepairContractRejections += nonNegativeUint(result.PostRepairContractRejectionsRecovered)
	loop.strandsRearmed += nonNegativeUint(result.StrandsRearmed)
	loop.strandJobsSkippedLive += nonNegativeUint(result.StrandJobsSkippedLive)
	loop.strandClaimsLive += nonNegativeUint(result.StrandClaimsLive)
	loop.strandClaimsSettled += nonNegativeUint(result.StrandClaimsSettled)
	loop.strandRaceLost += nonNegativeUint(result.StrandRaceLost)
	loop.strandJobIdentity += nonNegativeUint(len(result.StrandJobIdentityMismatches))
	loop.providerUnitStrandsRearmed += nonNegativeUint(len(result.ProviderUnitRearms))
	for _, resolution := range result.UndeliveredResolutions {
		if resolution.OutboxDead {
			loop.undeliveredOutboxDead++
		}
		if resolution.RequestCanceled {
			loop.undeliveredRequestsCanceled++
		}
	}
	loop.undeliveredRaceLost += nonNegativeUint(result.UndeliveredRaceLost)
	if result.StrandPassSkippedIdle {
		loop.strandPassesSkippedIdle++
	}
	loop.staleFinalizeRedriven += nonNegativeUint(len(result.StaleFinalizeRedriven))
	loop.staleFinalizeErrors += nonNegativeUint(len(result.StaleFinalizeFailures))
	loop.staleFinalizeDeferred += nonNegativeUint(result.StaleFinalizeDeferred)
	var levelChanges []staleFinalizeLevelChange
	if result.StaleFinalizeLevels != nil {
		levelChanges = staleFinalizeWarnedLevelChanges(loop.staleFinalizeLevels, *result.StaleFinalizeLevels)
		loop.staleFinalizeLevels = *result.StaleFinalizeLevels
	}
	loop.claimed += nonNegativeUint(result.Claimed)
	loop.delivered += nonNegativeUint(result.Delivered)
	loop.retried += nonNegativeUint(result.Retried)
	loop.dead += nonNegativeUint(result.Dead)
	loop.leaseLost += nonNegativeUint(result.LeaseLost)
	loop.pausedKindsSkipped += nonNegativeUint(result.PausedKinds)
	// Health state is applied only while the loop is not stopping. A step that
	// was in flight when Shutdown began and then succeeds finishes AFTER
	// Shutdown cleared readiness and the up gauge; without this it would set
	// them again and report a stopped loop healthy. The counters above stay
	// unconditional: they record work that already committed.
	if err == nil && !loop.stopping {
		// A level, not a counter: set only from a pass that finished, so a
		// failed pass cannot report a partial backlog as the whole one.
		loop.undeliveredBlocked = nonNegativeUint(result.UndeliveredBlocked)
		loop.lastOK = now
		loop.up = true
		// CHAOS-4429: one success clears the streak immediately, matching
		// stageTelemetry.recordSuccess -- a relay that recovers is never held
		// degraded on readyz by a stale streak.
		loop.consecutiveFailures = 0
	}
	loop.mu.Unlock()
	// r1 finding F1 (P2, codex, CHAOS-4438): a worker_job_outbox row naming a
	// retired kind (no Go handler exists for it at all any more) would
	// otherwise be silently invisible to every recovery path this loop
	// drives -- log it explicitly rather than let it sit unnoticed. Logged
	// outside the lock: this can run arbitrarily many times per tick and
	// must never hold loop.mu across it.
	for _, observation := range result.RetiredKindObservations {
		organizationID := observation.OrganizationID
		refused := credshape.AnyCredentialShaped(observation.OrganizationID)
		if refused {
			organizationID = ""
		}
		loop.logger().WarnContext(
			ctx, "outbox row references a retired job kind with no handler",
			"outbox_id", observation.OutboxID,
			"job_kind", observation.JobKind,
			"organization_id", organizationID,
			"arguments_refused", refused,
		)
	}
	// r2 finding F3 (P2, codex, CHAOS-4438): the observation query has no
	// cursor between ticks, so it would silently return the SAME first page
	// forever if the true count ever exceeded its cap -- surfacing that
	// possibility explicitly, separate from the per-row lines above, is the
	// only way an operator learns there may be MORE than what got logged.
	if result.RetiredKindObservationsTruncated {
		loop.logger().ErrorContext(
			ctx, "retired job kind observation query hit its cap -- more rows may exist than were logged this tick",
		)
	}
	// One line PER REARM, not a per-tick total. A provider-unit strand is the
	// restore-window class where River's durable error row is the fixed
	// "dev-health job failed [retryable]" string and carries no cause at all,
	// so this line is frequently the only record that ties a specific unit to
	// the incident window that broke it. Logged outside the lock, same as the
	// retired-kind lines above, and at INFO rather than WARN: a rearm is this
	// loop doing its job, and the condition to alert on is the sweep's
	// candidate gauge, not a successful recovery.
	for _, rearm := range result.ProviderUnitRearms {
		dedupeKey := rearm.DedupeKey
		refused := credshape.AnyCredentialShaped(rearm.DedupeKey)
		if refused {
			dedupeKey = ""
		}
		loop.logger().InfoContext(
			ctx, "provider unit strand rearmed after a terminal river delivery",
			"outbox_id", rearm.OutboxID,
			"dedupe_key", dedupeKey,
			"river_job_id", rearm.RiverJobID,
			"arguments_refused", refused,
		)
	}
	// One line per row: the outbox id and River job id are the only handles an
	// operator has for a delivery the shape surveys cannot see. Nothing is read
	// from the row's args.
	for _, mismatch := range result.StrandJobIdentityMismatches {
		loop.logger().WarnContext(
			ctx, "delivered outbox row points at a river job that does not name its domain row",
			"outbox_id", mismatch.OutboxID,
			"river_job_id", mismatch.RiverJobID,
			"job_kind", mismatch.JobKind,
		)
	}
	// One line per drop. A delivery that never reached River used to leave no
	// trace at all -- neither an attempt nor an error code -- so these lines
	// and the counters beside them are the only way the class is seen.
	for _, resolution := range result.UndeliveredResolutions {
		loop.logger().WarnContext(
			ctx, "outbox undelivered row terminalized",
			"outbox_id", resolution.OutboxID,
			"job_kind", resolution.JobKind,
			"request_id", resolution.RequestID,
			"reason", resolution.Reason,
			"request_canceled", resolution.RequestCanceled,
			"outbox_dead", resolution.OutboxDead,
		)
	}
	// The stale-finalize stage is fail-open: its failures never fail the step,
	// so these lines and errors_total are where they are seen.
	for _, failure := range result.StaleFinalizeFailures {
		loop.logger().WarnContext(
			ctx, StaleFinalizeFailureLogMessage,
			"step", failure.Step,
			"class", failure.Class,
		)
	}
	for _, change := range levelChanges {
		loop.logger().WarnContext(
			ctx, StaleFinalizeLevelChangedLogMessage,
			"class", change.class,
			"from", change.from,
			"to", change.to,
		)
	}
	for _, runID := range result.StaleFinalizeRedriven {
		loop.logger().InfoContext(ctx, StaleFinalizeRedrivenLogMessage, "run_id", runID)
	}
	for _, dead := range result.DeadDeliveries {
		loop.logger().WarnContext(
			ctx, "outbox delivery dead",
			"outbox_id", dead.OutboxID,
			"job_kind", dead.JobKind,
			"reason", dead.Reason,
			"attempts", dead.Attempts,
		)
	}
	if err == nil {
		// Under loop.mu with the stopping check: Shutdown sets stopping and
		// clears readiness in one critical section, so either this runs first
		// (Shutdown's clear then wins) or it sees stopping and leaves the state
		// Shutdown left.
		loop.mu.Lock()
		if !loop.stopping {
			loop.ready.Store(true)
		}
		loop.mu.Unlock()
	}
	return err
}

func nonNegativeUint(value int) uint64 {
	if value < 0 {
		return 0
	}
	return uint64(value)
}

func (loop *ReconcilerLoop) setFailed() {
	loop.ready.Store(false)
	loop.mu.Lock()
	loop.up = false
	loop.mu.Unlock()
}

// recordStepFailure is CHAOS-4429's replacement for treating every periodic
// Relay.Step error as fatal. It logs and counts the failure unconditionally,
// and closes readiness ONLY once consecutiveFailures has crossed
// consecutiveStepFailureDegradeThreshold -- exactly stageTelemetry's
// recordFailure/isDegraded shape one component over, and for the same
// reason: a lone blip must not flap readyz, but a relay stuck failing every
// tick must be visible by name rather than only in a Prometheus counter.
// It deliberately never sends on loop.errors / returns from run -- the
// process itself is no longer at risk from a Relay.Step failure of any kind
// (see the ReconcilerLoop doc comment for why every error Step can return is
// safe to absorb here).
func (loop *ReconcilerLoop) recordStepFailure(ctx context.Context, err error) {
	loop.mu.Lock()
	loop.stepFailures++
	loop.consecutiveFailures++
	consecutive := loop.consecutiveFailures
	degraded := consecutive >= consecutiveStepFailureDegradeThreshold
	// CHAOS-4429 (codex review finding, round 4): worker_outbox_reconciler_up
	// clears on EVERY failed step, not only once degraded -- matching its own
	// HELP text ("currently healthy") and the pre-CHAOS-4429 behavior this
	// gauge already had. readyz is the deliberately thresholded signal
	// (chris's 3-consecutive-failure ruling exists so a lone blip does not
	// flap the READINESS GATE); up is a plain, unthresholded "did the last
	// step succeed" gauge, and the two must not share one flag.
	loop.up = false
	loop.mu.Unlock()
	if degraded {
		loop.ready.Store(false)
	}
	loop.logger().ErrorContext(
		ctx, "outbox reconciler step failed",
		"error", err.Error(),
		"consecutive_failures", consecutive,
		"degraded", degraded,
	)
}

// logger is nil-safe: an unset Config.Logger discards rather than panicking,
// and never falls back to slog.Default(), so an embedder cannot be surprised
// by reconciler output appearing on a logger it did not choose.
func (loop *ReconcilerLoop) logger() *slog.Logger {
	if loop == nil || loop.config.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return loop.config.Logger
}

func (loop *ReconcilerLoop) readiness(context.Context) error {
	if loop != nil && loop.ready.Load() {
		return nil
	}
	return errReconcilerLoopNotReady
}

// Errors satisfies lifecycle.ErrorSource. CHAOS-4429: run's per-tick
// failures no longer send on this channel -- see recordStepFailure and the
// ReconcilerLoop doc comment -- so in normal operation nothing is ever sent
// here. The channel is kept (rather than returning nil) as the seam a future
// genuinely-fatal condition would use; it is intentionally buffered so the
// loop can stop before the runtime's error watcher is scheduled.
func (loop *ReconcilerLoop) Errors() <-chan error {
	if loop == nil {
		return nil
	}
	return loop.errors
}

// Shutdown closes readiness before cancelling its polling goroutine, then
// waits only as long as the lifecycle shutdown context permits.
func (loop *ReconcilerLoop) Shutdown(ctx context.Context) error {
	if loop == nil || ctx == nil {
		return ErrInvalidConfiguration
	}
	// Readiness and the up gauge are cleared in the same critical section that
	// sets stopping, so no step can observe stopping == false after the clear.
	loop.mu.Lock()
	loop.stopping = true
	loop.ready.Store(false)
	loop.up = false
	cancel := loop.cancel
	ticker := loop.ticker
	done := loop.done
	loop.mu.Unlock()
	if ticker != nil {
		ticker.Stop()
	}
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

// WritePrometheus exports only process-wide, low-cardinality counters and
// gauges. It deliberately contains no job kind, organization, payload, or
// dynamic error text labels.
func (loop *ReconcilerLoop) WritePrometheus(output io.Writer) error {
	if loop == nil || output == nil {
		return errors.New("Prometheus output is required")
	}
	loop.mu.Lock()
	recovered := loop.recovered
	postRepairContractRejections := loop.postRepairContractRejections
	strandsRearmed := loop.strandsRearmed
	strandJobsSkippedLive := loop.strandJobsSkippedLive
	strandClaimsLive := loop.strandClaimsLive
	strandClaimsSettled := loop.strandClaimsSettled
	strandRaceLost := loop.strandRaceLost
	strandJobIdentity := loop.strandJobIdentity
	providerUnitStrandsRearmed := loop.providerUnitStrandsRearmed
	undeliveredOutboxDead := loop.undeliveredOutboxDead
	undeliveredRequestsCanceled := loop.undeliveredRequestsCanceled
	undeliveredRaceLost := loop.undeliveredRaceLost
	undeliveredBlocked := loop.undeliveredBlocked
	strandPassesSkippedIdle := loop.strandPassesSkippedIdle
	staleFinalizeRedriven := loop.staleFinalizeRedriven
	staleFinalizeErrors := loop.staleFinalizeErrors
	staleFinalizeDeferred := loop.staleFinalizeDeferred
	staleFinalizeLevels := loop.staleFinalizeLevels
	riverArgsIndexChecked := loop.riverArgsIndexChecked
	riverArgsIndexOK := loop.riverArgsIndexOK
	claimed := loop.claimed
	delivered := loop.delivered
	retried := loop.retried
	dead := loop.dead
	leaseLost := loop.leaseLost
	pausedKindsSkipped := loop.pausedKindsSkipped
	lastOK := loop.lastOK
	up := loop.up
	stepFailures := loop.stepFailures
	degraded := loop.consecutiveFailures >= consecutiveStepFailureDegradeThreshold
	now := loop.clock.Now()
	loop.mu.Unlock()

	lastSuccessAge := 0.0
	if up && !lastOK.IsZero() && !now.Before(lastOK) {
		lastSuccessAge = now.Sub(lastOK).Seconds()
	}
	var text strings.Builder
	writeReconcilerCounter(&text, "worker_outbox_reconciler_terminal_deliveries_recovered_total", "Terminal River deliveries rearmed by the reconciler.", recovered)
	writeReconcilerCounter(&text, "worker_outbox_reconciler_post_repair_contract_rejections_recovered_total", "Post-repair provider contract rejections recovered by the reconciler.", postRepairContractRejections)
	writeReconcilerCounter(&text, "worker_outbox_reconciler_strands_rearmed_total", "Stranded daily-metrics and work-graph deliveries rearmed by the reconciler.", strandsRearmed)
	// Exported even though it is a refusal rather than an action: a skip count
	// that climbs while nothing is ever rearmed is the signature of a River
	// rescuer that has stopped running, which would otherwise be
	// indistinguishable from "no strands exist".
	writeReconcilerCounter(&text, "worker_outbox_reconciler_strand_jobs_skipped_live_total", "Strand candidates left alone because their River delivery was not terminal.", strandJobsSkippedLive)
	writeReconcilerCounter(&text, "worker_outbox_reconciler_strand_claims_live_total", "Strand candidates left alone because their idempotency claim was still live.", strandClaimsLive)
	// Settled claims are a DIFFERENT problem from live ones: the work will
	// never be re-driven by rearming, because a fresh delivery is ACKed as a
	// duplicate. A non-zero value here means rows need a remedy this sweep
	// does not provide, which is worth seeing rather than folding into the
	// live-claim count.
	writeReconcilerCounter(&text, "worker_outbox_reconciler_strand_claims_settled_total", "Strand candidates left alone because their idempotency claim had already settled.", strandClaimsSettled)
	// A race loss is a refusal like any other. Without it the loser of a
	// two-replica contest reports a successful zero pass and the contention
	// is invisible.
	writeReconcilerCounter(&text, "worker_outbox_reconciler_strand_race_lost_total", "Strand candidates that no longer matched under the phase-3 lock.", strandRaceLost)
	writeReconcilerCounter(&text, "worker_outbox_reconciler_strand_job_identity_total", "Delivered outbox rows whose River job args do not name the row's domain row.", strandJobIdentity)
	// Broken out of strands_rearmed_total on purpose. The other three shapes
	// recover a daily-metrics/work-graph strand; this one recovers a provider
	// unit whose River delivery died in transport, and it is the series an
	// operator reads against sync_dispatch_unreclaimable_candidates to tell
	// "recovery is handling the strand" from "the sweep is about to destroy
	// it". Buried inside the aggregate those two are indistinguishable.
	writeReconcilerCounter(&text, "worker_outbox_reconciler_provider_unit_strands_rearmed_total", "Provider-unit deliveries rearmed after their River job went terminal while the unit was still dispatching.", providerUnitStrandsRearmed)
	writeReconcilerCounter(&text, "worker_outbox_reconciler_undelivered_outbox_dead_total", "Outbox rows that could never reach River, moved to dead with a reason by the undelivered sweep.", undeliveredOutboxDead)
	writeReconcilerCounter(&text, "worker_outbox_reconciler_undelivered_requests_canceled_total", "Work-graph requests canceled because their delivery could never reach River.", undeliveredRequestsCanceled)
	writeReconcilerCounter(&text, "worker_outbox_reconciler_undelivered_race_lost_total", "Undelivered candidates whose writes refused under their re-proved predicate.", undeliveredRaceLost)
	fmt.Fprintf(&text, "# HELP worker_outbox_reconciler_undelivered_blocked Fenced outbox rows still waiting on a prerequisite inside the undelivered ceiling, as of the last successful pass.\n# TYPE worker_outbox_reconciler_undelivered_blocked gauge\nworker_outbox_reconciler_undelivered_blocked %d\n", undeliveredBlocked)
	// A pass that did not run must not read as a pass that ran and found
	// nothing (CHAOS-8421). Every strand counter above stands still during a
	// held-back pass; this is the series that says why, and its rate against
	// the tick rate is how much of the cadence the idle backoff is taking.
	writeReconcilerCounter(&text, "worker_outbox_reconciler_strand_passes_skipped_idle_total", "Strand-repair passes held back by the idle backoff because the passes before them found nothing.", strandPassesSkippedIdle)
	writeReconcilerCounter(&text, "worker_outbox_reconciler_stale_finalize_redriven_total", "Daily-metrics runs whose lost finalize the stale-finalize stage redrove.", staleFinalizeRedriven)
	writeReconcilerCounter(&text, "worker_outbox_reconciler_stale_finalize_errors_total", "Failures of the fail-open stale-finalize stage (survey, levels or one run's redrive).", staleFinalizeErrors)
	writeReconcilerCounter(&text, "worker_outbox_reconciler_stale_finalize_deferred_total", "Stale-finalize candidates left for a later pass because the pass budget ended.", staleFinalizeDeferred)
	fmt.Fprintf(&text, "# HELP worker_outbox_reconciler_stale_finalize_standing_live Stale-finalize runs refused because a finalize job or undelivered row is still live, as of the last level read.\n# TYPE worker_outbox_reconciler_stale_finalize_standing_live gauge\nworker_outbox_reconciler_stale_finalize_standing_live %d\n", staleFinalizeLevels.Live)
	fmt.Fprintf(&text, "# HELP worker_outbox_reconciler_stale_finalize_standing_strand_shape Stale-finalize runs left to the finalize strand shape (a delivered row whose River job still exists), as of the last level read.\n# TYPE worker_outbox_reconciler_stale_finalize_standing_strand_shape gauge\nworker_outbox_reconciler_stale_finalize_standing_strand_shape %d\n", staleFinalizeLevels.StrandShape)
	fmt.Fprintf(&text, "# HELP worker_outbox_reconciler_stale_finalize_standing_recent Stale-finalize runs with a finalize row or job younger than the horizon, as of the last level read.\n# TYPE worker_outbox_reconciler_stale_finalize_standing_recent gauge\nworker_outbox_reconciler_stale_finalize_standing_recent %d\n", staleFinalizeLevels.Recent)
	fmt.Fprintf(&text, "# HELP worker_outbox_reconciler_stale_finalize_standing_no_partitions Stale-finalize runs with no partition, never redriven by the stage, as of the last level read.\n# TYPE worker_outbox_reconciler_stale_finalize_standing_no_partitions gauge\nworker_outbox_reconciler_stale_finalize_standing_no_partitions %d\n", staleFinalizeLevels.NoPartitions)
	truncated := 0
	if staleFinalizeLevels.Truncated {
		truncated = 1
	}
	fmt.Fprintf(&text, "# HELP worker_outbox_reconciler_stale_finalize_standing_truncated Whether the last stale-finalize level read hit its cap, so the standing counts are a floor.\n# TYPE worker_outbox_reconciler_stale_finalize_standing_truncated gauge\nworker_outbox_reconciler_stale_finalize_standing_truncated %d\n", truncated)
	if riverArgsIndexChecked {
		indexOK := 0
		if riverArgsIndexOK {
			indexOK = 1
		}
		fmt.Fprintf(&text, "# HELP worker_outbox_reconciler_river_job_args_index_ok 1 when River's river_job_args_index existed and was valid at reconciler start, 0 when it was missing or invalid; absent when the check could not run.\n# TYPE worker_outbox_reconciler_river_job_args_index_ok gauge\nworker_outbox_reconciler_river_job_args_index_ok %d\n", indexOK)
	}
	writeReconcilerCounter(&text, "worker_outbox_reconciler_claimed_total", "Outbox rows claimed by the reconciler.", claimed)
	writeReconcilerCounter(&text, "worker_outbox_reconciler_delivered_total", "Outbox rows delivered to River by the reconciler.", delivered)
	writeReconcilerCounter(&text, "worker_outbox_reconciler_retried_total", "Outbox rows scheduled for relay retry by the reconciler.", retried)
	writeReconcilerCounter(&text, "worker_outbox_reconciler_dead_total", "Outbox rows terminalized by the reconciler.", dead)
	writeReconcilerCounter(&text, "worker_outbox_reconciler_lease_lost_total", "Outbox claims lost before reconciliation completed.", leaseLost)
	writeReconcilerCounter(&text, "worker_outbox_reconciler_paused_kinds_skipped_total", "Route kinds a relay step left unclaimed because their route is paused, once per kind per step.", pausedKindsSkipped)
	// CHAOS-4429: the lifetime failure count survives even a streak that
	// never crossed the degrade threshold below -- an operator alerting on
	// this sees every absorbed blip, not only the ones that flipped readyz.
	writeReconcilerCounter(&text, "worker_outbox_reconciler_step_failures_total", "Relay.Step failures absorbed by the reconciler loop, including ones that never crossed the readiness degrade threshold.", stepFailures)
	fmt.Fprint(&text, "# HELP worker_outbox_reconciler_degraded Whether the reconciler loop has failed its last consecutive Relay.Step calls past the readiness threshold. One success clears it.\n# TYPE worker_outbox_reconciler_degraded gauge\nworker_outbox_reconciler_degraded ")
	if degraded {
		text.WriteString("1\n")
	} else {
		text.WriteString("0\n")
	}
	fmt.Fprint(&text, "# HELP worker_outbox_reconciler_up Whether the reconciler loop is currently healthy.\n# TYPE worker_outbox_reconciler_up gauge\nworker_outbox_reconciler_up ")
	if up {
		text.WriteString("1\n")
	} else {
		text.WriteString("0\n")
	}
	fmt.Fprintf(&text, "# HELP worker_outbox_reconciler_last_success_age_seconds Age of the last successful reconciler step.\n# TYPE worker_outbox_reconciler_last_success_age_seconds gauge\nworker_outbox_reconciler_last_success_age_seconds %s\n", strconv.FormatFloat(lastSuccessAge, 'g', -1, 64))
	_, err := io.WriteString(output, text.String())
	return err
}

func writeReconcilerCounter(output *strings.Builder, name, help string, value uint64) {
	fmt.Fprintf(output, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, value)
}

// The stale-finalize log lines.
const (
	StaleFinalizeFailureLogMessage      = "stale finalize stage failure"
	StaleFinalizeLevelChangedLogMessage = "stale finalize standing refusals changed"
	StaleFinalizeRedrivenLogMessage     = "stale finalize redriven"
)

type staleFinalizeLevelChange struct {
	class    string
	from, to int
}

// staleFinalizeWarnedLevelChanges is the WARN-on-change rule: only the two
// classes nobody else acts on, no_partitions and strand_shape, and only when
// their level moved. The first read of a process is a change from 0. live,
// recent and truncated are gauges only: recent moves after every healthy
// redrive.
func staleFinalizeWarnedLevelChanges(previous, next StaleFinalizeLevels) []staleFinalizeLevelChange {
	var changes []staleFinalizeLevelChange
	if previous.NoPartitions != next.NoPartitions {
		changes = append(changes, staleFinalizeLevelChange{class: "no_partitions", from: previous.NoPartitions, to: next.NoPartitions})
	}
	if previous.StrandShape != next.StrandShape {
		changes = append(changes, staleFinalizeLevelChange{class: "strand_shape", from: previous.StrandShape, to: next.StrandShape})
	}
	return changes
}
