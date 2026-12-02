package joboutbox

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/platform/health"
)

type loopStepFunc func(context.Context, time.Time, int) (StepResult, error)

func (fn loopStepFunc) Step(ctx context.Context, now time.Time, limit int) (StepResult, error) {
	return fn(ctx, now, limit)
}

type testReconcilerClock struct {
	mu     sync.Mutex
	now    time.Time
	ticker *testReconcilerTicker
}

func (clock *testReconcilerClock) Now() time.Time {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	return clock.now
}

func (clock *testReconcilerClock) NewTicker(time.Duration) reconcilerTicker {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	clock.ticker = &testReconcilerTicker{ticks: make(chan time.Time, 4)}
	return clock.ticker
}

type testReconcilerTicker struct {
	ticks   chan time.Time
	stopped chan struct{}
	once    sync.Once
}

func (ticker *testReconcilerTicker) Chan() <-chan time.Time { return ticker.ticks }

func (ticker *testReconcilerTicker) Stop() {
	ticker.once.Do(func() {
		if ticker.stopped == nil {
			ticker.stopped = make(chan struct{})
		}
		close(ticker.stopped)
	})
}

func newTestReconcilerLoop(
	t *testing.T,
	stepper RelayStepper,
	clock *testReconcilerClock,
) (*ReconcilerLoop, *health.Registry) {
	t.Helper()
	registry := health.NewRegistry(time.Second)
	loop, err := newReconcilerLoop(stepper, ReconcilerLoopConfig{
		PollInterval: minReconcilerPollInterval,
		Limit:        7,
		Registry:     registry,
	}, clock)
	if err != nil {
		t.Fatal(err)
	}
	return loop, registry
}

func openReconcilerReadiness(t *testing.T, registry *health.Registry) {
	t.Helper()
	if err := (health.Gate{Registry: registry}).Start(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestReconcilerLoopImmediateNoopStepOpensReadiness(t *testing.T) {
	clock := &testReconcilerClock{now: time.Date(2026, time.July, 22, 12, 0, 0, 0, time.UTC)}
	calls := make(chan struct{}, 1)
	loop, registry := newTestReconcilerLoop(t, loopStepFunc(func(context.Context, time.Time, int) (StepResult, error) {
		calls <- struct{}{}
		return StepResult{}, nil
	}), clock)
	openReconcilerReadiness(t, registry)
	if status := registry.Readiness(context.Background()); status.Ready || !strings.Contains(strings.Join(status.Failed, ","), "reconciler_loop") {
		t.Fatalf("pre-start readiness = %#v", status)
	}
	if err := loop.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-calls:
	default:
		t.Fatal("immediate reconciliation step did not run")
	}
	if status := registry.Readiness(context.Background()); !status.Ready {
		t.Fatalf("post-start readiness = %#v", status)
	}
	if err := loop.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// TestReconcilerLoopShutdownStateIsNotRestoredByTheStepInFlight pins the
// ordering a timing-dependent test would only hit occasionally. Shutdown clears
// readiness before it cancels the loop context, so a tick-driven step that parks
// until that context is cancelled and then succeeds returns strictly AFTER the
// clear; it must not set readiness, the up gauge or the last-success time again.
func TestReconcilerLoopShutdownStateIsNotRestoredByTheStepInFlight(t *testing.T) {
	start := time.Date(2026, time.July, 22, 12, 0, 0, 0, time.UTC)
	clock := &testReconcilerClock{now: start}
	entered := make(chan struct{})
	var calls atomic.Int32
	loop, registry := newTestReconcilerLoop(t, loopStepFunc(func(ctx context.Context, _ time.Time, _ int) (StepResult, error) {
		switch calls.Add(1) {
		case 1:
			// The synchronous initial step inside Start.
			return StepResult{}, nil
		case 2:
			// One failed tick, so the failure streak is non-zero and a reset of
			// it by the in-flight step is observable.
			return StepResult{}, ErrUnavailable
		}
		close(entered)
		<-ctx.Done()
		// A non-zero blocked level, so a post-Shutdown update of that gauge is
		// observable too.
		return StepResult{UndeliveredBlocked: 5}, nil
	}), clock)
	if err := loop.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	observed := make(chan struct{}, 2)
	loop.stepObserved = func() { observed <- struct{}{} }
	openReconcilerReadiness(t, registry)
	clock.ticker.ticks <- start.Add(30 * time.Second)
	<-observed // the failed tick's bookkeeping is complete: streak == 1
	// A different time from the initial step, so a last-success update by the
	// in-flight step is observable.
	clock.ticker.ticks <- start.Add(time.Minute)
	<-entered
	if err := loop.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if status := registry.Readiness(context.Background()); status.Ready {
		t.Fatalf("readiness after Shutdown = %#v, want not ready", status)
	}
	loop.mu.Lock()
	up, lastOK, blocked, streak := loop.up, loop.lastOK, loop.undeliveredBlocked, loop.consecutiveFailures
	loop.mu.Unlock()
	if up {
		t.Fatal("up gauge is set after Shutdown; the in-flight step restored it")
	}
	if blocked != 0 {
		t.Fatalf("undelivered-blocked gauge = %d after Shutdown, want the initial step's 0; the in-flight step set it", blocked)
	}
	if streak != 1 {
		t.Fatalf("failure streak = %d after Shutdown, want the one failed tick's 1; the in-flight step reset it", streak)
	}
	if !lastOK.Equal(start) {
		t.Fatalf("last-success time = %v after Shutdown, want the initial step's %v; the in-flight step moved it", lastOK, start)
	}
}

// blockedInMutexLock reports whether some goroutine is parked in sync.Mutex.Lock
// beneath a frame whose name contains within. It observes a state -- the
// goroutine is queued on the mutex -- rather than waiting for time to pass.
func blockedInMutexLock(within string) bool {
	buffer := make([]byte, 1<<20)
	written := runtime.Stack(buffer, true)
	for _, block := range strings.Split(string(buffer[:written]), "\n\n") {
		if strings.Contains(block, within) && strings.Contains(block, "sync.(*Mutex).Lock") {
			return true
		}
	}
	return false
}

func waitUntilObserved(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		runtime.Gosched()
	}
}

// TestReconcilerLoopShutdownClearsReadinessAndSetsStoppingInOneCriticalSection
// pins the Shutdown-side half of the fix, which the park-until-cancel test above
// cannot reach: that test releases the step only after Shutdown's critical
// section has finished. Here the test holds loop.mu, lets a step's success tail
// queue on it FIRST, starts Shutdown so it queues behind, and releases. If
// Shutdown clears readiness before it takes the lock that sets stopping, the
// clear has already happened and the queued tail (stopping still false) sets
// readiness again; if both happen inside one critical section, either order of
// the two is correct. sync.Mutex hands the lock to waiters in queue order but
// does not promise it, so the scenario runs repeatedly and a broken Shutdown
// must lose at least once; a correct one never fails on any attempt.
func TestReconcilerLoopShutdownClearsReadinessAndSetsStoppingInOneCriticalSection(t *testing.T) {
	const attempts = 25
	start := time.Date(2026, time.July, 22, 12, 0, 0, 0, time.UTC)
	for attempt := 1; attempt <= attempts; attempt++ {
		clock := &testReconcilerClock{now: start}
		inStep := make(chan struct{})
		release := make(chan struct{})
		var calls atomic.Int32
		loop, registry := newTestReconcilerLoop(t, loopStepFunc(func(context.Context, time.Time, int) (StepResult, error) {
			if calls.Add(1) == 1 {
				return StepResult{}, nil
			}
			close(inStep)
			<-release
			return StepResult{}, nil
		}), clock)
		if err := loop.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		openReconcilerReadiness(t, registry)
		clock.ticker.ticks <- start.Add(time.Minute)
		<-inStep

		loop.mu.Lock()
		close(release)
		waitUntilObserved(t, "the step's success tail to queue on loop.mu", func() bool {
			return blockedInMutexLock("(*ReconcilerLoop).step")
		})
		done := make(chan error, 1)
		go func() { done <- loop.Shutdown(context.Background()) }()
		waitUntilObserved(t, "Shutdown to queue on loop.mu", func() bool {
			return blockedInMutexLock("(*ReconcilerLoop).Shutdown")
		})
		loop.mu.Unlock()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if status := registry.Readiness(context.Background()); status.Ready {
			t.Fatalf("attempt %d: readiness after Shutdown = %#v, want not ready", attempt, status)
		}
	}
}

func TestReconcilerLoopAccumulatesResultsAndExportsLowCardinalityMetrics(t *testing.T) {
	clock := &testReconcilerClock{now: time.Date(2026, time.July, 22, 12, 0, 0, 0, time.UTC)}
	results := []StepResult{{Recovered: 1, PostRepairContractRejectionsRecovered: 1, Claimed: 2, Delivered: 1, Retried: 1}, {Recovered: 2, Claimed: 3, Dead: 1, LeaseLost: 2, PausedKinds: 1}}
	loop, _ := newTestReconcilerLoop(t, loopStepFunc(func(context.Context, time.Time, int) (StepResult, error) {
		result := results[0]
		results = results[1:]
		return result, nil
	}), clock)
	ctx := context.Background()
	if err := loop.step(ctx, clock.Now()); err != nil {
		t.Fatal(err)
	}
	clock.mu.Lock()
	clock.now = clock.now.Add(3 * time.Second)
	clock.mu.Unlock()
	if err := loop.step(ctx, clock.Now()); err != nil {
		t.Fatal(err)
	}

	var metrics bytes.Buffer
	if err := loop.WritePrometheus(&metrics); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"worker_outbox_reconciler_terminal_deliveries_recovered_total 3",
		"worker_outbox_reconciler_post_repair_contract_rejections_recovered_total 1",
		"worker_outbox_reconciler_claimed_total 5",
		"worker_outbox_reconciler_delivered_total 1",
		"worker_outbox_reconciler_retried_total 1",
		"worker_outbox_reconciler_dead_total 1",
		"worker_outbox_reconciler_lease_lost_total 2",
		"worker_outbox_reconciler_paused_kinds_skipped_total 1",
		"worker_outbox_reconciler_up 1",
		"worker_outbox_reconciler_last_success_age_seconds 0",
	} {
		if !strings.Contains(metrics.String(), want+"\n") {
			t.Fatalf("metrics missing %q:\n%s", want, metrics.String())
		}
	}
	if strings.Contains(metrics.String(), "{") {
		t.Fatalf("reconciler metrics must not expose labels:\n%s", metrics.String())
	}
}

// TestReconcilerLoopAbsorbsTransientStepFailuresWithoutFatalError is the
// CHAOS-4429 regression test. Before this fix, the very first periodic
// Relay.Step failure sent on loop.Errors() AND returned from run(),
// permanently killing the polling goroutine -- which lifecycle.Runtime then
// treated as fatal to the ENTIRE reconciler process, taking the mutation
// pipeline's materializer/kernel/lease-repair stages down with it even
// though CHAOS-4239 had already fixed exactly this defect shape for them.
// This test proves the corrected contract end to end: two consecutive
// failures (below consecutiveStepFailureDegradeThreshold) leave readiness
// open and Errors() silent; a third crosses the threshold and closes
// readiness WITHOUT firing Errors(); a subsequent success both self-heals
// readiness and proves the polling goroutine is still alive -- on the
// pre-fix code this last tick is never consumed because run() already
// returned, so the test hangs instead of completing.
func TestReconcilerLoopAbsorbsTransientStepFailuresWithoutFatalError(t *testing.T) {
	clock := &testReconcilerClock{now: time.Date(2026, time.July, 22, 12, 0, 0, 0, time.UTC)}
	failing := errors.New("database unavailable")
	// index 0 (Start's initial step, run synchronously by Start itself) is
	// consumed and complete by the time Start returns, so it needs no
	// separate synchronization; 1-3 fail, crossing the 3-consecutive-failure
	// threshold on the third; 4 succeeds again.
	results := []error{nil, failing, failing, failing, nil}
	loop, registry := newTestReconcilerLoop(t, loopStepFunc(func(context.Context, time.Time, int) (StepResult, error) {
		err := results[0]
		results = results[1:]
		return StepResult{}, err
	}), clock)
	// stepObserved (codex review finding) fires only once run has finished
	// ALL bookkeeping for a tick -- recordStepFailure or the success path --
	// so assertions right after it can never race that bookkeeping the way
	// a signal sent from inside the stepper closure could.
	observed := make(chan struct{}, 1)
	loop.stepObserved = func() { observed <- struct{}{} }
	openReconcilerReadiness(t, registry)
	if err := loop.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	clock.mu.Lock()
	ticker := clock.ticker
	clock.mu.Unlock()

	// Two consecutive failures: below the degrade threshold. Readiness must
	// stay open (chris's CHAOS-4239 ruling: a lone blip or two must not flap
	// readyz) and nothing may reach Errors().
	for i := 0; i < 2; i++ {
		ticker.ticks <- clock.Now().Add(time.Duration(i+1) * time.Second)
		<-observed
	}
	select {
	case err := <-loop.Errors():
		t.Fatalf("Errors() fired on a transient failure below the degrade threshold: %v", err)
	default:
	}
	if status := registry.Readiness(context.Background()); !status.Ready {
		t.Fatalf("readiness closed after only 2 consecutive failures (below threshold %d): %#v",
			consecutiveStepFailureDegradeThreshold, status)
	}

	// Third consecutive failure crosses the threshold: readiness closes, but
	// the process itself is never torn down.
	ticker.ticks <- clock.Now().Add(3 * time.Second)
	<-observed
	select {
	case err := <-loop.Errors():
		t.Fatalf("Errors() fired on a periodic step failure -- CHAOS-4429: this must never be fatal: %v", err)
	default:
	}
	if status := registry.Readiness(context.Background()); status.Ready || !strings.Contains(strings.Join(status.Failed, ","), "reconciler_loop") {
		t.Fatalf("readiness did not close after %d consecutive failures: %#v", consecutiveStepFailureDegradeThreshold, status)
	}

	// A subsequent success self-heals readiness immediately AND proves the
	// polling goroutine survived every failure above.
	ticker.ticks <- clock.Now().Add(4 * time.Second)
	<-observed
	if status := registry.Readiness(context.Background()); !status.Ready {
		t.Fatalf("readiness did not self-heal after a successful step: %#v", status)
	}

	if err := loop.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// TestReconcilerLoopStepPreservesCommittedResultOnFailure is a codex review
// finding: Relay.Step returns a non-zero StepResult ALONGSIDE a non-nil
// error on most of its own mid-pass failure paths (a claim already
// dispatched before a later claim in the same pass faults, say) -- those
// actions already committed to Postgres. step must count them even though
// the pass as a whole failed; discarding them here would now lose that
// evidence on every retry instead of just once before a pre-CHAOS-4429
// crash-loop restart reset the counters anyway.
func TestReconcilerLoopStepPreservesCommittedResultOnFailure(t *testing.T) {
	clock := &testReconcilerClock{now: time.Date(2026, time.July, 22, 12, 0, 0, 0, time.UTC)}
	failing := errors.New("dispatch failed mid-pass")
	loop, _ := newTestReconcilerLoop(t, loopStepFunc(func(context.Context, time.Time, int) (StepResult, error) {
		return StepResult{Claimed: 3, Delivered: 2, Dead: 1}, failing
	}), clock)
	if err := loop.step(context.Background(), clock.Now()); !errors.Is(err, failing) {
		t.Fatalf("step() error = %v, want %v", err, failing)
	}

	var metrics bytes.Buffer
	if err := loop.WritePrometheus(&metrics); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"worker_outbox_reconciler_claimed_total 3",
		"worker_outbox_reconciler_delivered_total 2",
		"worker_outbox_reconciler_dead_total 1",
	} {
		if !strings.Contains(metrics.String(), want+"\n") {
			t.Fatalf("metrics missing %q -- committed StepResult was discarded on a failed step:\n%s", want, metrics.String())
		}
	}
}

// TestReconcilerLoopShutdownCancellationDuringStepIsNotCountedAsFailure is a
// codex review finding (round 2 tightened round 1's fix): Shutdown sets
// stopping THEN cancels the loop's context, so a step in flight at that
// moment observes its own shutdown as a Relay.Step error. That is the
// process stopping on purpose, not an operational failure, and must never
// increment step_failures_total or the degrade streak.
//
// The stepper here returns ErrUnavailable, NOT ctx.Err() -- matching what
// the REAL Repository does (claimDueExcept/Dispatch/recordFailure all
// collapse a cancellation into ErrUnavailable before Relay.Step ever
// returns, internal/joboutbox/repository.go). Round 1's fix checked
// errors.Is(err, context.Canceled), which this error deliberately does NOT
// satisfy -- a synthetic ctx.Err() stepper here would have let that gap pass
// silently, the same way it did the first time.
func TestReconcilerLoopShutdownCancellationDuringStepIsNotCountedAsFailure(t *testing.T) {
	clock := &testReconcilerClock{now: time.Date(2026, time.July, 22, 12, 0, 0, 0, time.UTC)}
	entered := make(chan struct{}, 1)
	calls := 0
	loop, _ := newTestReconcilerLoop(t, loopStepFunc(func(ctx context.Context, _ time.Time, _ int) (StepResult, error) {
		calls++
		if calls == 1 {
			return StepResult{}, nil
		}
		entered <- struct{}{}
		<-ctx.Done()
		return StepResult{}, ErrUnavailable
	}), clock)
	if err := loop.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.mu.Lock()
	ticker := clock.ticker
	clock.mu.Unlock()
	ticker.ticks <- clock.Now().Add(time.Second)
	<-entered

	if err := loop.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-loop.Errors():
		t.Fatalf("Errors() fired on shutdown cancellation, not an operational failure: %v", err)
	default:
	}
	var metrics bytes.Buffer
	if err := loop.WritePrometheus(&metrics); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(metrics.String(), "worker_outbox_reconciler_step_failures_total 0\n") {
		t.Fatalf("shutdown cancellation was counted as a step failure:\n%s", metrics.String())
	}
}

// TestReconcilerLoopNotAuthorizedStepFailurePreservesFatalPath is a codex
// review finding (round 3, P1): CHAOS-4429's fix must NOT swallow
// ErrNotAuthorized. strand_repair.go returns it for a real production
// scenario -- the queue role missing a grant on the daily-metrics/work-graph
// tables a migration was supposed to apply -- and unlike a transient
// ErrUnavailable it fails identically FOREVER: no retry ever clears it.
// Absorbing it the way a blip is absorbed would trade a loud, actionable
// crash-loop for a silent permanent-misconfiguration retry loop visible only
// as one readyz gauge. It must still reach Errors() (fatal, same as
// pre-CHAOS-4429 behavior) and must NOT be counted in step_failures_total --
// that counter is reserved for the retry-safe class.
func TestReconcilerLoopNotAuthorizedStepFailurePreservesFatalPath(t *testing.T) {
	clock := &testReconcilerClock{now: time.Date(2026, time.July, 22, 12, 0, 0, 0, time.UTC)}
	calls := 0
	loop, registry := newTestReconcilerLoop(t, loopStepFunc(func(context.Context, time.Time, int) (StepResult, error) {
		calls++
		if calls == 1 {
			return StepResult{}, nil
		}
		return StepResult{}, ErrNotAuthorized
	}), clock)
	openReconcilerReadiness(t, registry)
	if err := loop.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.mu.Lock()
	ticker := clock.ticker
	clock.mu.Unlock()
	ticker.ticks <- clock.Now().Add(time.Second)

	if err := <-loop.Errors(); !errors.Is(err, ErrNotAuthorized) {
		t.Fatalf("Errors() = %v, want it to wrap ErrNotAuthorized -- a missing grant must stay fatal, not be absorbed as a retry-safe blip", err)
	}
	if status := registry.Readiness(context.Background()); status.Ready || !strings.Contains(strings.Join(status.Failed, ","), "reconciler_loop") {
		t.Fatalf("readiness after ErrNotAuthorized = %#v, want closed", status)
	}
	var metrics bytes.Buffer
	if err := loop.WritePrometheus(&metrics); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(metrics.String(), "worker_outbox_reconciler_step_failures_total 0\n") {
		t.Fatalf("ErrNotAuthorized was counted in the retry-safe step_failures_total:\n%s", metrics.String())
	}
	if err := loop.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// TestReconcilerLoopUpGaugeClearsOnASingleFailureBelowTheDegradeThreshold is
// a codex review finding (round 4, P2): worker_outbox_reconciler_up was
// cleared only once consecutiveFailures crossed the degrade threshold,
// contradicting its own HELP text ("currently healthy") and the pre-
// CHAOS-4429 behavior, where a single failure cleared it immediately. up is
// deliberately unthresholded -- readyz (chris's 3-consecutive-failure
// ruling) is the ONLY signal allowed to stay quiet through a lone blip.
func TestReconcilerLoopUpGaugeClearsOnASingleFailureBelowTheDegradeThreshold(t *testing.T) {
	clock := &testReconcilerClock{now: time.Date(2026, time.July, 22, 12, 0, 0, 0, time.UTC)}
	loop, _ := newTestReconcilerLoop(t, loopStepFunc(func(context.Context, time.Time, int) (StepResult, error) {
		return StepResult{}, nil
	}), clock)
	ctx := context.Background()
	if err := loop.step(ctx, clock.Now()); err != nil {
		t.Fatal(err)
	}
	loop.recordStepFailure(ctx, errors.New("one blip, nowhere near the degrade threshold"))

	var metrics bytes.Buffer
	if err := loop.WritePrometheus(&metrics); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(metrics.String(), "worker_outbox_reconciler_up 0\n") {
		t.Fatalf("up gauge stayed healthy after a single failed step, below the degrade threshold:\n%s", metrics.String())
	}
	if strings.Contains(metrics.String(), "worker_outbox_reconciler_degraded 1\n") {
		t.Fatalf("readiness/degraded flipped on a single failure -- it must stay below threshold while up clears:\n%s", metrics.String())
	}
}

// TestReconcilerLoopExportsCHAOS4429Telemetry pins the new Prometheus
// fragment: a lifetime failure counter that counts even absorbed blips below
// the degrade threshold, and a degraded gauge that flips only once the
// threshold is crossed.
func TestReconcilerLoopExportsCHAOS4429Telemetry(t *testing.T) {
	clock := &testReconcilerClock{now: time.Date(2026, time.July, 22, 12, 0, 0, 0, time.UTC)}
	failing := errors.New("database unavailable")
	results := []error{nil, failing, failing, failing}
	loop, _ := newTestReconcilerLoop(t, loopStepFunc(func(context.Context, time.Time, int) (StepResult, error) {
		err := results[0]
		results = results[1:]
		return StepResult{}, err
	}), clock)
	ctx := context.Background()
	for range 4 {
		// run() is what actually calls recordStepFailure on a step error;
		// exercise it directly rather than through the ticker so this test
		// stays a fast, synchronous unit test of the telemetry alone.
		if err := loop.step(ctx, clock.Now()); err != nil {
			loop.recordStepFailure(ctx, err)
		}
		clock.mu.Lock()
		clock.now = clock.now.Add(time.Second)
		clock.mu.Unlock()
	}

	var metrics bytes.Buffer
	if err := loop.WritePrometheus(&metrics); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"worker_outbox_reconciler_step_failures_total 3",
		"worker_outbox_reconciler_degraded 1",
	} {
		if !strings.Contains(metrics.String(), want+"\n") {
			t.Fatalf("metrics missing %q:\n%s", want, metrics.String())
		}
	}
}

func TestReconcilerLoopRejectsDoubleStartAndCancelsOnShutdown(t *testing.T) {
	clock := &testReconcilerClock{now: time.Date(2026, time.July, 22, 12, 0, 0, 0, time.UTC)}
	calls := 0
	loop, _ := newTestReconcilerLoop(t, loopStepFunc(func(context.Context, time.Time, int) (StepResult, error) {
		calls++
		return StepResult{}, nil
	}), clock)
	if err := loop.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := loop.Start(context.Background()); !errors.Is(err, ErrReconcilerLoopAlreadyStarted) {
		t.Fatalf("second Start() error = %v", err)
	}
	if calls != 1 {
		t.Fatalf("immediate step calls = %d, want one", calls)
	}
	clock.mu.Lock()
	ticker := clock.ticker
	clock.mu.Unlock()
	if err := loop.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ticker.stopped:
	default:
		t.Fatal("shutdown did not stop ticker")
	}
}

func TestReconcilerLoopShutdownHonorsLifecycleDeadlineDuringStep(t *testing.T) {
	clock := &testReconcilerClock{now: time.Date(2026, time.July, 22, 12, 0, 0, 0, time.UTC)}
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	calls := 0
	loop, _ := newTestReconcilerLoop(t, loopStepFunc(func(context.Context, time.Time, int) (StepResult, error) {
		calls++
		if calls == 1 {
			return StepResult{}, nil
		}
		entered <- struct{}{}
		<-release
		return StepResult{}, nil
	}), clock)
	if err := loop.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.mu.Lock()
	ticker := clock.ticker
	clock.mu.Unlock()
	ticker.ticks <- clock.Now().Add(time.Second)
	<-entered

	shutdownCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := loop.Shutdown(shutdownCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Shutdown() error = %v, want context cancellation", err)
	}
	close(release)
	if err := loop.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestReconcilerLoopRejectsUnboundedConfiguration(t *testing.T) {
	registry := health.NewRegistry(time.Second)
	stepper := loopStepFunc(func(context.Context, time.Time, int) (StepResult, error) { return StepResult{}, nil })
	for _, config := range []ReconcilerLoopConfig{
		{PollInterval: minReconcilerPollInterval, Limit: 1},
		{PollInterval: minReconcilerPollInterval - time.Nanosecond, Limit: 1, Registry: registry},
		{PollInterval: maxReconcilerPollInterval + time.Nanosecond, Limit: 1, Registry: registry},
		{PollInterval: minReconcilerPollInterval, Limit: 0, Registry: registry},
		{PollInterval: minReconcilerPollInterval, Limit: maxReconcilerLimit + 1, Registry: registry},
	} {
		if _, err := NewReconcilerLoop(stepper, config); !errors.Is(err, ErrInvalidConfiguration) {
			t.Fatalf("NewReconcilerLoop(%#v) error = %v", config, err)
		}
	}
}

// TestReconcilerLoopWithoutALoggerDoesNotFallBackToSlogDefault proves the
// mirror image of the logging tests above: a loop given no Logger must not
// panic on a failed step, and it must not fall back to slog.Default() --
// that would send output to a sink other than the process's configured JSON
// logger, so a log-capturing test could pass while production ships nothing
// (CHAOS-3907).
func TestReconcilerLoopWithoutALoggerDoesNotFallBackToSlogDefault(t *testing.T) {
	var buf bytes.Buffer
	original := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	defer slog.SetDefault(original)

	failure := errors.New("initial step probe failure")
	stepper := loopStepFunc(func(context.Context, time.Time, int) (StepResult, error) {
		return StepResult{}, failure
	})
	loop, _ := newTestReconcilerLoop(t, stepper, &testReconcilerClock{})
	if loop.config.Logger != nil {
		t.Fatal("test loop unexpectedly has a logger")
	}
	if err := loop.Start(context.Background()); err == nil {
		t.Fatal("Start() = nil, want the scripted initial step failure")
	}
	if buf.Len() != 0 {
		t.Fatalf("nil logger fell back to slog.Default(): %s", buf.String())
	}
}
