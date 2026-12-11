package workerservice

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/platform/health"
	"github.com/full-chaos/dev-health-ops/internal/platform/selfprobe"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	riverstore "github.com/full-chaos/dev-health-ops/internal/storage/river"
)

func TestPreclaimReadinessRefusesFailedDependenciesBeforeConsumersStart(t *testing.T) {
	t.Parallel()
	registry := health.NewRegistry(time.Second)
	if err := registry.RegisterRequired("database", func(context.Context) error {
		return errors.New("database unavailable")
	}); err != nil {
		t.Fatal(err)
	}
	component := preclaimReadinessComponent{registry: registry}
	if err := component.Start(context.Background()); !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("Start() error = %v, want preclaim dependency refusal", err)
	}
}

// TestPreclaimReadinessMarksClaimRuntimeLiveOnlyOnSuccess proves the one
// wiring point claimLivenessReady's preclaim gate depends on: Start must
// flip claim out of preclaim mode when (and only when) readiness actually
// passes, immediately before River is ever given the chance to start
// claiming. A failed Start must leave the gate exactly as it found it --
// the process is about to exit and retry preclaim again from the top, so a
// premature flip here would let a LATER, genuinely wedged consumer's own
// first check slip through the preclaim skip it no longer qualifies for.
func TestPreclaimReadinessMarksClaimRuntimeLiveOnlyOnSuccess(t *testing.T) {
	t.Parallel()
	t.Run("success flips it", func(t *testing.T) {
		t.Parallel()
		registry := health.NewRegistry(time.Second)
		if err := registry.RegisterRequired("domain_postgres", func(context.Context) error { return nil }); err != nil {
			t.Fatal(err)
		}
		claim := &claimLiveness{preclaim: true}
		component := preclaimReadinessComponent{registry: registry, claim: claim}
		if err := component.Start(context.Background()); err != nil {
			t.Fatalf("Start() error = %v, want nil", err)
		}
		if claim.inPreclaim() {
			t.Fatal("Start() succeeded but left claim in preclaim mode")
		}
	})
	t.Run("failure leaves it alone", func(t *testing.T) {
		t.Parallel()
		registry := health.NewRegistry(time.Second)
		if err := registry.RegisterRequired("domain_postgres", func(context.Context) error {
			return errors.New("database unavailable")
		}); err != nil {
			t.Fatal(err)
		}
		claim := &claimLiveness{preclaim: true}
		component := preclaimReadinessComponent{registry: registry, claim: claim}
		if err := component.Start(context.Background()); err == nil {
			t.Fatal("Start() error = nil, want a refusal")
		}
		if !claim.inPreclaim() {
			t.Fatal("Start() failed but took claim out of preclaim mode")
		}
	})
}

// A preclaim refusal aborts Start, so the process exits before its operator
// HTTP surface can be scraped: the log line is the ONLY place the failing
// check names are ever observable. It must name exactly the checks that
// refused, and must not leak the dependency error strings behind them.
func TestPreclaimReadinessNamesTheChecksThatRefused(t *testing.T) {
	t.Parallel()
	const secret = "postgresql://devhealth_domain:hunter2@postgres:5432/devhealth"
	registry := health.NewRegistry(time.Second)
	if err := registry.RegisterRequired("domain_postgres", func(context.Context) error {
		return errors.New("dial " + secret)
	}); err != nil {
		t.Fatal(err)
	}
	if err := registry.RegisterRequired("river_schema", func(context.Context) error {
		return errors.New("schema missing")
	}); err != nil {
		t.Fatal(err)
	}
	if err := registry.RegisterRequired("job_registry", func(context.Context) error {
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var logs bytes.Buffer
	component := preclaimReadinessComponent{
		registry: registry,
		logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
	}
	if err := component.Start(context.Background()); !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("Start() error = %v, want preclaim dependency refusal", err)
	}

	var record struct {
		Message       string `json:"msg"`
		ErrorCategory string `json:"error_category"`
		FailedChecks  string `json:"failed_checks"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(logs.Bytes()), &record); err != nil {
		t.Fatalf("decode log record: %v (raw %q)", err, logs.String())
	}
	if record.ErrorCategory != "dependency_unavailable" {
		t.Errorf("error_category = %q, want dependency_unavailable", record.ErrorCategory)
	}
	// Registry.CheckRequired sorts, so this is an exact-set assertion, not a
	// containment one: a check that passed must not appear.
	if record.FailedChecks != "domain_postgres,river_schema" {
		t.Errorf("failed_checks = %q, want \"domain_postgres,river_schema\"", record.FailedChecks)
	}
	if strings.Contains(logs.String(), secret) || strings.Contains(logs.String(), "hunter2") {
		t.Errorf("preclaim log leaked dependency error detail: %s", logs.String())
	}
}

// The mirror image: a satisfied preclaim starts silently. Without this, a
// refusal-naming regression that logged unconditionally would still pass the
// test above.
func TestPreclaimReadinessLogsNothingWhenDependenciesPass(t *testing.T) {
	t.Parallel()
	registry := health.NewRegistry(time.Second)
	if err := registry.RegisterRequired("domain_postgres", func(context.Context) error {
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	component := preclaimReadinessComponent{
		registry: registry,
		logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
	}
	if err := component.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v, want nil", err)
	}
	if logs.Len() != 0 {
		t.Errorf("preclaim logged on a ready registry: %s", logs.String())
	}
}

// preclaimTestCheckTimeout is the registry's per-check timeout in the retry
// tests below. It is long enough never to fire: each check's outcome is
// decided by the check itself (errPreclaimCheckDeadline is what a check
// returns when its own deadline fired, which the registry classifies as a
// timeout), never by a race between two short timers on a loaded runner.
// The registry's own timeout classification is covered in the health
// package's tests.
const preclaimTestCheckTimeout = time.Hour

var errPreclaimCheckDeadline = fmt.Errorf("check deadline: %w", context.DeadlineExceeded)

// preclaimFakeClock drives preclaimReadinessComponent's retry loop with no
// real waiting: sleep advances the clock by exactly the requested wait and
// records it, so a test asserts the backoff schedule the loop chose.
type preclaimFakeClock struct {
	mu    sync.Mutex
	at    time.Time
	waits []time.Duration
}

func (c *preclaimFakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *preclaimFakeClock) sleep(_ context.Context, wait time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(wait)
	c.waits = append(c.waits, wait)
	if len(c.waits) > 50 {
		panic("preclaim retry loop did not terminate: more than 50 waits on a fake clock")
	}
}

func (c *preclaimFakeClock) recordedWaits() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Duration(nil), c.waits...)
}

// A posture client that only starts answering after a burst of contention
// clears -- the shape of a fleet-wide roll storm overloading Postgres -- must
// not cost the worker its process: Start retries through the timeouts and
// becomes ready the moment the check finally answers, without ever
// returning an error.
func TestPreclaimReadinessRetriesTimeoutsUntilPostureClientRecovers(t *testing.T) {
	t.Parallel()
	const wantSuccessAttempt = 3

	registry := health.NewRegistry(preclaimTestCheckTimeout)
	var attempts atomic.Int32
	if err := registry.RegisterRequired("posture_manifest_lockstep", func(ctx context.Context) error {
		if attempts.Add(1) < wantSuccessAttempt {
			return errPreclaimCheckDeadline
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	clock := &preclaimFakeClock{}
	var logs bytes.Buffer
	component := preclaimReadinessComponent{
		registry: registry,
		logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
		budget:   time.Minute,
		now:      clock.now,
		sleep:    clock.sleep,
	}
	if err := component.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v, want nil once the posture client recovers", err)
	}
	if got := attempts.Load(); got != wantSuccessAttempt {
		t.Fatalf("posture check ran %d times, want exactly %d", got, wantSuccessAttempt)
	}
	if count := strings.Count(logs.String(), "preclaim readiness timed out, retrying"); count != wantSuccessAttempt-1 {
		t.Fatalf("retry log count = %d, want %d (one per timed-out attempt)", count, wantSuccessAttempt-1)
	}
	if got, want := clock.recordedWaits(), []time.Duration{2 * time.Second, 4 * time.Second}; !slices.Equal(got, want) {
		t.Fatalf("backoff waits = %v, want %v (doubling from the initial backoff)", got, want)
	}
	if strings.Contains(logs.String(), "preclaim readiness refused") {
		t.Fatalf("a recovered posture client must never log a refusal: %s", logs.String())
	}
}

// A genuine posture mismatch runs its check to completion and reports a real
// error well within the per-check timeout -- CheckDomainAuthorization's
// ErrPostureRefused shape. That is never confused for the burst-of-restarts
// timeout case, so Start must exit on the very first attempt.
func TestPreclaimReadinessExitsImmediatelyOnGenuinePostureMismatch(t *testing.T) {
	t.Parallel()
	registry := health.NewRegistry(time.Second)
	var attempts atomic.Int32
	if err := registry.RegisterRequired("domain_postgres", func(context.Context) error {
		attempts.Add(1)
		return errors.New("role posture refused for devhealth_domain")
	}); err != nil {
		t.Fatal(err)
	}

	var logs bytes.Buffer
	component := preclaimReadinessComponent{
		registry: registry,
		logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
		budget:   time.Minute,
		sleep: func(context.Context, time.Duration) {
			t.Fatal("a genuine posture mismatch must not be retried")
		},
	}
	if err := component.Start(context.Background()); !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("Start() error = %v, want preclaim dependency refusal", err)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("posture check ran %d times, want exactly 1 (no retry on a genuine mismatch)", got)
	}
	var record struct {
		Attempts int    `json:"attempts"`
		Reason   string `json:"reason"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(logs.Bytes()), &record); err != nil {
		t.Fatalf("decode log record: %v (raw %q)", err, logs.String())
	}
	if record.Reason != "dependency_check_failed" || record.Attempts != 1 {
		t.Fatalf("log record = %#v, want reason dependency_check_failed at attempt 1", record)
	}
}

// r1 P1 on #3317 (fixed, scoped to this PR's two leaf functions -- NOT a change to the registry's
// own retry classification, which already treats a bare context.Canceled as retryable and is out
// of scope here, D2664): selfprobe.Once and CheckPostureManifestLockstep used to preserve
// context.Canceled the same way they preserve a deadline, so a check built on either of them that
// was canceled for some OTHER reason (not merely waiting out its own deadline on a busy pool) would
// retry to the whole budget instead of failing fast like any other genuine problem. Neither
// function exposes Canceled any more; pinned directly against them at the unit and integration
// level (once_timeout_class_test.go's TestOnceNeverClassifiesCancellationAsARetryableTimeout,
// posture_manifest_timeout_class_integration_test.go's
// TestPostureManifestLockstepNeverClassifiesCancellationAsARetryableTimeout). A preclaim check
// registered directly with a bare context.Canceled (bypassing both functions) is the registry's
// own pre-existing classification and is unaffected by this change.

// A dependency that never recovers within the configured retry budget must
// still end the process -- retrying is a survivability measure for a roll
// storm, not a way to hang forever -- and must log how many attempts it took
// so an operator is not left with a bare crash loop and no explanation.
func TestPreclaimReadinessExitsAfterBudgetExhaustedOnPersistentTimeout(t *testing.T) {
	t.Parallel()
	const budget = 5 * time.Second

	registry := health.NewRegistry(preclaimTestCheckTimeout)
	var attempts atomic.Int32
	if err := registry.RegisterRequired("queue_postgres", func(ctx context.Context) error {
		attempts.Add(1)
		return errPreclaimCheckDeadline
	}); err != nil {
		t.Fatal(err)
	}

	clock := &preclaimFakeClock{}
	var logs bytes.Buffer
	component := preclaimReadinessComponent{
		registry: registry,
		logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
		budget:   budget,
		now:      clock.now,
		sleep:    clock.sleep,
	}
	if err := component.Start(context.Background()); !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("Start() error = %v, want preclaim dependency refusal once the budget is spent", err)
	}
	// With a 5s budget and a 2s initial backoff the loop waits 2s, then the
	// 3s that remain, and gives up there: no attempt starts at the budget.
	finalAttempts := attempts.Load()
	if finalAttempts != 2 {
		t.Fatalf("queue check ran %d times, want exactly 2 (retried once, then gave up at the budget)", finalAttempts)
	}
	if got, want := clock.recordedWaits(), []time.Duration{2 * time.Second, 3 * time.Second}; !slices.Equal(got, want) {
		t.Fatalf("backoff waits = %v, want %v (the second wait is clamped to the remaining budget)", got, want)
	}
	if count := strings.Count(logs.String(), "preclaim readiness timed out, retrying"); count != 2 {
		t.Fatalf("retry log count = %d, want 2 (one per retried attempt)", count)
	}
	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	var record struct {
		Attempts int    `json:"attempts"`
		Reason   string `json:"reason"`
	}
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &record); err != nil {
		t.Fatalf("decode final log record: %v (raw %q)", err, lines[len(lines)-1])
	}
	if record.Reason != "retry_budget_exhausted" {
		t.Fatalf("final log reason = %q, want retry_budget_exhausted", record.Reason)
	}
	if record.Attempts != int(finalAttempts) {
		t.Fatalf("logged attempts = %d, want %d (matching how many times the check actually ran)", record.Attempts, finalAttempts)
	}
}

// A roll storm rarely saturates Postgres for only one dependency at a time:
// go-sync-provider's rev 32 restart hit river_schema AND queue_postgres
// together, each failing on its own context deadline. The aggregate must
// inherit retryability from its members -- every failing check timing out
// makes the whole evaluation retryable, exactly as a single timing-out check
// already does.
func TestPreclaimReadinessRetriesWhenEveryFailingMemberTimedOut(t *testing.T) {
	t.Parallel()
	const wantSuccessAttempt = 2

	registry := health.NewRegistry(preclaimTestCheckTimeout)
	var schemaAttempts, queueAttempts atomic.Int32
	if err := registry.RegisterRequired("river_schema", func(ctx context.Context) error {
		if schemaAttempts.Add(1) < wantSuccessAttempt {
			return errPreclaimCheckDeadline
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := registry.RegisterRequired("queue_postgres", func(ctx context.Context) error {
		if queueAttempts.Add(1) < wantSuccessAttempt {
			return errPreclaimCheckDeadline
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	clock := &preclaimFakeClock{}
	var logs bytes.Buffer
	component := preclaimReadinessComponent{
		registry: registry,
		logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
		budget:   time.Minute,
		now:      clock.now,
		sleep:    clock.sleep,
	}
	if err := component.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v, want nil: two members both timing out must be retryable", err)
	}
	if strings.Contains(logs.String(), "preclaim readiness refused") {
		t.Fatalf("two members timing out together must never refuse: %s", logs.String())
	}
	if count := strings.Count(logs.String(), "preclaim readiness timed out, retrying"); count != 1 {
		t.Fatalf("retry log count = %d, want 1 (one retry: both members recover on the second attempt)", count)
	}
}

// One of the two members answering with a genuine, completed error -- a
// real posture mismatch, not a timeout -- must make the aggregate
// non-retryable even though the OTHER member is still only timing out.
// Waiting out the timing-out member can never fix the one that already ran
// to completion and reported a real problem.
func TestPreclaimReadinessRefusesWhenOneFailingMemberIsNotATimeout(t *testing.T) {
	t.Parallel()

	registry := health.NewRegistry(preclaimTestCheckTimeout)
	var timeoutAttempts, postureAttempts atomic.Int32
	if err := registry.RegisterRequired("river_schema", func(ctx context.Context) error {
		timeoutAttempts.Add(1)
		return errPreclaimCheckDeadline
	}); err != nil {
		t.Fatal(err)
	}
	if err := registry.RegisterRequired("queue_postgres", func(context.Context) error {
		postureAttempts.Add(1)
		return errors.New("role posture refused for devhealth_queue")
	}); err != nil {
		t.Fatal(err)
	}

	var logs bytes.Buffer
	component := preclaimReadinessComponent{
		registry: registry,
		logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
		budget:   time.Minute,
		sleep: func(context.Context, time.Duration) {
			t.Fatal("a genuine member failure alongside a timing-out one must not be retried")
		},
	}
	if err := component.Start(context.Background()); !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("Start() error = %v, want preclaim dependency refusal", err)
	}
	if got := postureAttempts.Load(); got != 1 {
		t.Fatalf("posture check ran %d times, want exactly 1 (no retry)", got)
	}
	var record struct {
		Attempts int    `json:"attempts"`
		Reason   string `json:"reason"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(logs.Bytes()), &record); err != nil {
		t.Fatalf("decode log record: %v (raw %q)", err, logs.String())
	}
	if record.Reason != "dependency_check_failed" || record.Attempts != 1 {
		t.Fatalf("log record = %#v, want reason dependency_check_failed at attempt 1", record)
	}
}

// A member that already passes does not make the aggregate non-retryable: only
// a member that failed without timing out does. One passing member beside one
// that times out and then recovers is the ordinary shape of a roll storm.
func TestPreclaimReadinessRetriesWhenAPassingMemberIsBesideATimedOutOne(t *testing.T) {
	t.Parallel()
	registry := health.NewRegistry(preclaimTestCheckTimeout)
	if err := registry.RegisterRequired("river_schema", func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	var attempts atomic.Int32
	if err := registry.RegisterRequired("queue_postgres", func(context.Context) error {
		if attempts.Add(1) < 2 {
			return errPreclaimCheckDeadline
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	clock := &preclaimFakeClock{}
	var logs bytes.Buffer
	component := preclaimReadinessComponent{
		registry: registry,
		logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
		budget:   time.Minute,
		now:      clock.now,
		sleep:    clock.sleep,
	}
	if err := component.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v, want nil: a passing member must not block the retry", err)
	}
	if got := len(clock.recordedWaits()); got != 1 {
		t.Fatalf("retries = %d, want 1", got)
	}
}

// A registry with no required checks reports not-ready with no per-check
// statuses; there is nothing to wait out, so it is refused on the first
// attempt rather than retried until the budget is spent.
func TestPreclaimReadinessRefusesAnEmptyRegistryWithoutRetrying(t *testing.T) {
	t.Parallel()
	clock := &preclaimFakeClock{}
	var logs bytes.Buffer
	component := preclaimReadinessComponent{
		registry: health.NewRegistry(preclaimTestCheckTimeout),
		logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
		budget:   time.Minute,
		now:      clock.now,
		sleep:    clock.sleep,
	}
	if err := component.Start(context.Background()); !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("Start() error = %v, want preclaim dependency refusal", err)
	}
	if got := clock.recordedWaits(); len(got) != 0 {
		t.Fatalf("waits = %v, want none for an empty registry", got)
	}
}

// A canceled context ends the retry loop even with budget left: the process is
// shutting down, so waiting for a dependency to recover is pointless.
func TestPreclaimReadinessStopsRetryingWhenTheContextIsCanceled(t *testing.T) {
	t.Parallel()
	registry := health.NewRegistry(preclaimTestCheckTimeout)
	ctx, cancel := context.WithCancel(context.Background())
	var attempts atomic.Int32
	if err := registry.RegisterRequired("queue_postgres", func(context.Context) error {
		attempts.Add(1)
		cancel()
		return errPreclaimCheckDeadline
	}); err != nil {
		t.Fatal(err)
	}

	clock := &preclaimFakeClock{}
	var logs bytes.Buffer
	component := preclaimReadinessComponent{
		registry: registry,
		logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
		budget:   time.Minute,
		now:      clock.now,
		sleep:    clock.sleep,
	}
	if err := component.Start(ctx); !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("Start() error = %v, want preclaim dependency refusal", err)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("check ran %d times, want 1 (canceled before the first retry)", got)
	}
	if got := clock.recordedWaits(); len(got) != 0 {
		t.Fatalf("waits = %v, want none after cancellation", got)
	}
}

// TestPreclaimReadinessRetriesRealCheckWrappersWhenBothMembersTimeOut
// reproduces the production incident end to end, through the REAL
// queueReady/riverSchemaReady wrappers (not a hand-rolled CheckFunc), with
// the exact error shape those members really produce against an expiring
// context. Both members time out together; the aggregate must retry rather
// than exit on the first attempt.
func TestPreclaimReadinessRetriesRealCheckWrappersWhenBothMembersTimeOut(t *testing.T) {
	t.Parallel()
	const wantSuccessAttempt = 2

	database := &fakeWorkerDatabase{
		queueErr:  fmt.Errorf("%w: querying queue role posture: %w", postgres.ErrUnavailable, context.DeadlineExceeded),
		schemaErr: fmt.Errorf("%w: error checking if `river_migration` exists: %w", riverstore.ErrSchemaCheckUnavailable, context.DeadlineExceeded),
	}
	dependencies := &workerDependencies{database: database}

	registry := health.NewRegistry(preclaimTestCheckTimeout)
	var queueAttempts, schemaAttempts atomic.Int32
	if err := registry.RegisterRequired("queue_postgres", func(ctx context.Context) error {
		if queueAttempts.Add(1) < wantSuccessAttempt {
			return dependencies.queueReady(ctx)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	schemaCheck := dependencies.riverSchemaReady("river")
	if err := registry.RegisterRequired("river_schema", func(ctx context.Context) error {
		if schemaAttempts.Add(1) < wantSuccessAttempt {
			return schemaCheck(ctx)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	clock := &preclaimFakeClock{}
	var logs bytes.Buffer
	component := preclaimReadinessComponent{
		registry: registry,
		logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
		budget:   time.Minute,
		now:      clock.now,
		sleep:    clock.sleep,
	}
	if err := component.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v, want nil: both real members timing out together must be retryable", err)
	}
	if strings.Contains(logs.String(), "preclaim readiness refused") {
		t.Fatalf("both real check wrappers timing out must never refuse: %s", logs.String())
	}
}

// TestPreclaimReadinessRetriesTheRealQueuedContractVersionsWrapperOnTimeout
// reproduces the production incident for queued_contract_versions
// specifically, through the REAL queuedContractVersionsReady wrapper (not a
// hand-rolled CheckFunc), with the exact error shape that member really
// produces against an expiring context: its own bounded context firing at
// essentially the same instant as the caller's equal-duration wait. The
// aggregate must retry rather than exit on the first attempt.
func TestPreclaimReadinessRetriesTheRealQueuedContractVersionsWrapperOnTimeout(t *testing.T) {
	t.Parallel()
	const wantSuccessAttempt = 2

	telemetry := &fakeQueueTelemetry{
		checkErr: fmt.Errorf("%w: sampling queued contract versions: %w", errors.New("queue_telemetry_unavailable"), context.DeadlineExceeded),
	}
	dependencies := &workerDependencies{
		queueTelemetryRequired: true,
		queueTelemetry:         telemetry,
	}

	registry := health.NewRegistry(preclaimTestCheckTimeout)
	var attempts atomic.Int32
	if err := registry.RegisterRequired("queued_contract_versions", func(ctx context.Context) error {
		if attempts.Add(1) < wantSuccessAttempt {
			return dependencies.queuedContractVersionsReady(ctx)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	clock := &preclaimFakeClock{}
	var logs bytes.Buffer
	component := preclaimReadinessComponent{
		registry: registry,
		logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
		budget:   time.Minute,
		now:      clock.now,
		sleep:    clock.sleep,
	}
	if err := component.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v, want nil: a timing-out queued_contract_versions member must be retryable", err)
	}
	if strings.Contains(logs.String(), "preclaim readiness refused") {
		t.Fatalf("a real check wrapper timing out must never refuse: %s", logs.String())
	}
}

// selfprobeBeginFn adapts a function to selfprobe.TxOpener.
type selfprobeBeginFn func(context.Context) (selfprobe.Tx, error)

func (fn selfprobeBeginFn) Begin(ctx context.Context) (selfprobe.Tx, error) { return fn(ctx) }

// CHAOS-6955, the rev 191 go-sync exit: domain_transaction (selfprobe.Once) ran into its deadline
// waiting for the one-connection readiness pool, and dropped the cause, so the registry called it a
// hard failure and preclaim-readiness exited on attempt 1 ("dependency_check_failed", elapsed 10.0 s)
// with a 5 minute retry budget unspent. With the deadline class kept, the same probe is retried.
func TestPreclaimReadinessRetriesADomainTransactionProbeThatHitItsDeadline(t *testing.T) {
	t.Parallel()
	const wantSuccessAttempt = 3

	var attempts atomic.Int32
	opener := selfprobeBeginFn(func(context.Context) (selfprobe.Tx, error) {
		if attempts.Add(1) < wantSuccessAttempt {
			// what pool.Begin returns when no connection frees up before the caller's deadline
			return nil, fmt.Errorf("acquire connection: %w", context.DeadlineExceeded)
		}
		return preclaimNoopTx{}, nil
	})
	registry := health.NewRegistry(preclaimTestCheckTimeout)
	if err := registry.RegisterRequired("domain_transaction", func(ctx context.Context) error {
		return selfprobe.Once(ctx, opener)
	}); err != nil {
		t.Fatal(err)
	}
	clock := &preclaimFakeClock{}
	var logs bytes.Buffer
	component := preclaimReadinessComponent{
		registry: registry,
		logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
		budget:   time.Minute,
		now:      clock.now,
		sleep:    clock.sleep,
	}
	if err := component.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v, want nil: a probe that only ran into its deadline is retried, not fatal\nlogs: %s", err, logs.String())
	}
	if got := attempts.Load(); got != wantSuccessAttempt {
		t.Fatalf("probe ran %d times, want %d", got, wantSuccessAttempt)
	}
	if !strings.Contains(logs.String(), `"failed_causes":"domain_transaction=timeout"`) {
		t.Fatalf("each retry must name the failed check's class: %s", logs.String())
	}
}

type preclaimNoopTx struct{}

// The refusal that ends a startup (and every retry before it) names the class of EACH failed check,
// so an exit says which of them failed as a hard error instead of only that four checks failed.
func TestPreclaimReadinessLogsTheFailureClassOfEachFailedCheck(t *testing.T) {
	t.Parallel()
	registry := health.NewRegistry(preclaimTestCheckTimeout)
	for name, check := range map[string]health.CheckFunc{
		"domain_postgres":    func(context.Context) error { return errPreclaimCheckDeadline },
		"domain_transaction": func(context.Context) error { return errors.New("refused") },
		"queue_postgres":     func(context.Context) error { return nil },
	} {
		if err := registry.RegisterRequired(name, check); err != nil {
			t.Fatal(err)
		}
	}
	var logs bytes.Buffer
	component := preclaimReadinessComponent{registry: registry, logger: slog.New(slog.NewJSONHandler(&logs, nil))}
	if err := component.Start(context.Background()); err == nil {
		t.Fatal("Start() = nil, want the refusal")
	}
	line := logs.String()
	for _, want := range []string{
		`"failed_checks":"domain_postgres,domain_transaction"`,
		`"failed_causes":"domain_postgres=timeout,domain_transaction=error"`,
		`"reason":"dependency_check_failed"`, `"attempts":1`,
	} {
		if !strings.Contains(line, want) {
			t.Fatalf("refusal log lacks %s: %s", want, line)
		}
	}
	if strings.Contains(line, "queue_postgres=") {
		t.Fatalf("a passing check must not appear among the failed causes: %s", line)
	}
}
