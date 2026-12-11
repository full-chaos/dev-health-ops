package workerservice

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	riverstore "github.com/full-chaos/dev-health-ops/internal/storage/river"
)

func TestPoolReadinessErrorsAreCollapsedToStableFailure(t *testing.T) {
	database := &fakeWorkerDatabase{
		domainErr: errors.New("postgresql://domain:secret@db/app"),
		queueErr:  errors.New("postgresql://queue:secret@db/app"),
		schemaErr: errors.New("raw driver detail"),
	}
	dependencies := &workerDependencies{database: database}
	if err := dependencies.domainReady(context.Background()); !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("domainReady() error = %v", err)
	}
	if err := dependencies.queueReady(context.Background()); !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("queueReady() error = %v", err)
	}
	if err := dependencies.riverSchemaReady("river")(context.Background()); !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("riverSchemaReady() error = %v", err)
	}
}

// TestDependencyCheckFailedPreservesTheUnderlyingCauseForClassification is
// the regression test for the roll-storm incident: go-sync-provider's rev 32
// restart logged river_schema and queue_postgres each failing with their own
// context deadline exceeded, yet the aggregate still refused as a genuine,
// non-retryable failure. queueReady/riverSchemaReady (and the other checks
// sharing this shape) used to replace whatever error the real dependency
// returned with the bare errWorkerDependencyUnavailable sentinel before
// returning -- so health.Registry's classifier (which decides retryability
// by unwrapping the CheckFunc's own returned error, never the logged text)
// could never see that the real cause was a deadline, no matter how the
// underlying driver wrapped it. The errors constructed here are the exact
// shape postgres.CheckQueueAuthorization / riverstore.CheckSchema really
// produce against a context that expires (verified directly against a real
// Postgres connection in the integration suite).
func TestDependencyCheckFailedPreservesTheUnderlyingCauseForClassification(t *testing.T) {
	database := &fakeWorkerDatabase{
		queueErr:  fmt.Errorf("%w: querying queue role posture: %w", postgres.ErrUnavailable, context.DeadlineExceeded),
		schemaErr: fmt.Errorf("%w: error checking if `river_migration` exists: %w", riverstore.ErrSchemaCheckUnavailable, context.DeadlineExceeded),
	}
	dependencies := &workerDependencies{database: database}

	queueErr := dependencies.queueReady(context.Background())
	if !errors.Is(queueErr, errWorkerDependencyUnavailable) {
		t.Fatalf("queueReady() error = %v, want errWorkerDependencyUnavailable", queueErr)
	}
	if !errors.Is(queueErr, context.DeadlineExceeded) {
		t.Fatalf("queueReady() error = %v, want it to still unwrap to context.DeadlineExceeded", queueErr)
	}

	schemaErr := dependencies.riverSchemaReady("river")(context.Background())
	if !errors.Is(schemaErr, errWorkerDependencyUnavailable) {
		t.Fatalf("riverSchemaReady() error = %v, want errWorkerDependencyUnavailable", schemaErr)
	}
	if !errors.Is(schemaErr, context.DeadlineExceeded) {
		t.Fatalf("riverSchemaReady() error = %v, want it to still unwrap to context.DeadlineExceeded", schemaErr)
	}
}

// TestQueuedContractVersionsReadyPreservesADeadlineAndLogsItsOwnCause is the
// queued_contract_versions counterpart of
// TestDependencyCheckFailedPreservesTheUnderlyingCauseForClassification: a
// contract-version read that fails only because its own bounded context
// expired must still classify as retryable (health.Registry decides that by
// unwrapping the CheckFunc's own returned error for
// context.DeadlineExceeded/Canceled, never by reading logs), and this
// member must log its own cause the same way every sibling dependency check
// already does -- so an operator reading a crash loop sees why
// queued_contract_versions specifically refused, not just its bare name.
func TestQueuedContractVersionsReadyPreservesADeadlineAndLogsItsOwnCause(t *testing.T) {
	t.Parallel()
	var logOutput bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logOutput, nil))
	checkErr := fmt.Errorf("%w: sampling queued contract versions: %w", errors.New("queue_telemetry_unavailable"), context.DeadlineExceeded)
	dependencies := &workerDependencies{
		logger:                 logger,
		queueTelemetryRequired: true,
		queueTelemetry:         &fakeQueueTelemetry{checkErr: checkErr},
	}

	err := dependencies.queuedContractVersionsReady(context.Background())
	if !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("queuedContractVersionsReady() error = %v, want errWorkerDependencyUnavailable", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("queuedContractVersionsReady() error = %v, want it to still unwrap to context.DeadlineExceeded", err)
	}
	if !strings.Contains(logOutput.String(), "queued_contract_versions") {
		t.Fatalf("expected a member-level log line naming queued_contract_versions, got %q", logOutput.String())
	}
	if !strings.Contains(logOutput.String(), "sampling queued contract versions") {
		t.Fatalf("expected the member's own error text in the log line, got %q", logOutput.String())
	}
}

// TestQueuedContractVersionsReadyRefusesOnFirstAttemptWhenGenuinelyFailed
// proves a contract-version check failure that does NOT unwrap to a context
// deadline -- a real, non-transient problem -- still refuses immediately: it
// must not be misread as retryable just because this member now wraps its
// cause instead of discarding it.
func TestQueuedContractVersionsReadyRefusesOnFirstAttemptWhenGenuinelyFailed(t *testing.T) {
	t.Parallel()
	genuineErr := errors.New("queue telemetry query rejected: connection refused")
	dependencies := &workerDependencies{
		queueTelemetryRequired: true,
		queueTelemetry:         &fakeQueueTelemetry{checkErr: genuineErr},
	}

	err := dependencies.queuedContractVersionsReady(context.Background())
	if !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("queuedContractVersionsReady() error = %v, want errWorkerDependencyUnavailable", err)
	}
	if !errors.Is(err, genuineErr) {
		t.Fatalf("queuedContractVersionsReady() error = %v, want it to still unwrap to the genuine cause", err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("queuedContractVersionsReady() error unexpectedly classifies as a deadline -- a genuine failure must not be retryable")
	}
}

// TestQueuedContractVersionsReadyGenuineMismatchStaysNonRetryable proves a
// real *riverstore.UnsupportedContractVersionError -- an available job whose
// contract version this worker does not support -- never classifies as a
// timeout no matter how the cause-preserving change above is implemented:
// waiting out a genuine mismatch can never fix it, so it must keep refusing
// on the very first attempt.
func TestQueuedContractVersionsReadyGenuineMismatchStaysNonRetryable(t *testing.T) {
	t.Parallel()
	dependencies := &workerDependencies{
		queueTelemetryRequired: true,
		queueTelemetry: &fakeQueueTelemetry{checkErr: &riverstore.UnsupportedContractVersionError{
			Offenders: []string{"sync/dispatch_sync_run@7"},
		}},
	}

	err := dependencies.queuedContractVersionsReady(context.Background())
	if !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("queuedContractVersionsReady() error = %v, want errWorkerDependencyUnavailable", err)
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		t.Fatal("queuedContractVersionsReady() error unexpectedly classifies as retryable for a genuine contract mismatch")
	}
}

// TestReadinessCheckFailuresLogTheCheckNameAndUnderlyingError is the
// regression test for CHAOS-5435: before this fix, domainReady/queueReady/
// riverSchemaReady/idempotencyBackendReady all discarded the real error and
// returned the same opaque errWorkerDependencyUnavailable, so an operator
// saw only failed_checks=domain_postgres with no reason logged anywhere --
// exactly what turned a stale-binary posture mismatch into a 60+ minute
// crash loop. Each check must now log its own check name plus the
// underlying error's text before returning the sentinel.
func TestReadinessCheckFailuresLogTheCheckNameAndUnderlyingError(t *testing.T) {
	database := &fakeWorkerDatabase{
		domainErr: errors.New("role posture refused for devhealth_domain"),
		queueErr:  errors.New("role posture refused for devhealth_queue"),
		schemaErr: errors.New("river schema not migrated"),
	}
	database.setTxOpenerErr(errors.New("begin failed: connection reset"))

	var logs bytes.Buffer
	dependencies := &workerDependencies{
		database: database,
		logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
	}

	cases := []struct {
		name    string
		run     func() error
		wantErr string
	}{
		{"domain_postgres", func() error { return dependencies.domainReady(context.Background()) }, database.domainErr.Error()},
		{"queue_postgres", func() error { return dependencies.queueReady(context.Background()) }, database.queueErr.Error()},
		{"river_schema", func() error { return dependencies.riverSchemaReady("river")(context.Background()) }, database.schemaErr.Error()},
		{"domain_transaction", func() error { return dependencies.domainTransactionReady(context.Background()) }, "begin failed: connection reset"},
	}
	for _, testCase := range cases {
		logs.Reset()
		if err := testCase.run(); !errors.Is(err, errWorkerDependencyUnavailable) {
			t.Fatalf("%s: error = %v, want errWorkerDependencyUnavailable", testCase.name, err)
		}
		var record map[string]any
		if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
			t.Fatalf("%s: log line is not JSON (%v): %s", testCase.name, err, logs.String())
		}
		if record["check"] != testCase.name {
			t.Errorf("%s: log check = %v, want %q", testCase.name, record["check"], testCase.name)
		}
		if record["error"] != testCase.wantErr {
			t.Errorf("%s: log error = %v, want %q", testCase.name, record["error"], testCase.wantErr)
		}
	}
}

// TestRiverSchemaCauseReachesTheLogNotTheReadyzPayload is CHAOS-5469's
// direct proof of the platform boundary the fix must respect: the /readyz
// HTTP payload (internal/platform/health's Registry.CheckRequired, which
// server.go's handleReady renders as {"failed_checks":[...]}) carries the
// check NAME ONLY -- health.CheckFunc's own contract says "Error text is
// deliberately never returned by the HTTP surface" (registry.go:19), and
// TestPreclaimReadinessNamesTheChecksThatRefused already asserts a
// dependency error's raw text (there, a DSN) must never leak past a check
// name. CheckSchema's two distinct causes (ErrSchemaCheckUnavailable: the
// query itself failed, e.g. pool exhaustion; ErrSchemaNotCurrent: the
// query ran and the version is genuinely wrong) therefore reach the /readyz
// payload identically -- "river_schema" in failed_checks either way, same
// as TestPoolReadinessErrorsAreCollapsedToStableFailure already shows for
// riverSchemaReady's returned error. What differs is the OPERATOR LOG line:
// logDependencyCheckFailure (CHAOS-5435's mechanism, exercised above by
// TestReadinessCheckFailuresLogTheCheckNameAndUnderlyingError) logs the
// real wrapped error text, which is where this fix's distinction is
// actually observable.
func TestRiverSchemaCauseReachesTheLogNotTheReadyzPayload(t *testing.T) {
	cases := []struct {
		name    string
		err     error
		wantLog string
	}{
		{
			name:    "connection_unavailable",
			err:     fmt.Errorf("%w: %w", riverstore.ErrSchemaCheckUnavailable, errors.New("dial tcp 127.0.0.1:1: connect: connection refused")),
			wantLog: "River schema check could not run: dial tcp 127.0.0.1:1: connect: connection refused",
		},
		{
			name:    "version_mismatch",
			err:     riverstore.ErrSchemaNotCurrent,
			wantLog: "River schema is not at the pinned version",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			database := &fakeWorkerDatabase{schemaErr: testCase.err}
			var logs bytes.Buffer
			dependencies := &workerDependencies{
				database: database,
				logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
			}

			// The /readyz payload's half: register exactly as
			// configureWorkerDependenciesWithSources does, and read back
			// the same Readiness struct server.go's handleReady renders to
			// JSON. Both causes must fail the SAME named check.
			registry := health.NewRegistry(time.Second)
			if err := registry.RegisterRequired("river_schema", dependencies.riverSchemaReady("river")); err != nil {
				t.Fatal(err)
			}
			readiness := registry.CheckRequired(context.Background())
			if readiness.Ready || len(readiness.Failed) != 1 || readiness.Failed[0] != "river_schema" {
				t.Fatalf("%s: Failed = %v, want exactly [\"river_schema\"]", testCase.name, readiness.Failed)
			}

			// The log's half: the underlying cause, distinctly.
			logs.Reset()
			if err := dependencies.riverSchemaReady("river")(context.Background()); !errors.Is(err, errWorkerDependencyUnavailable) {
				t.Fatalf("%s: riverSchemaReady() error = %v", testCase.name, err)
			}
			var record map[string]any
			if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
				t.Fatalf("%s: log line is not JSON (%v): %s", testCase.name, err, logs.String())
			}
			if record["check"] != "river_schema" {
				t.Errorf("%s: log check = %v, want \"river_schema\"", testCase.name, record["check"])
			}
			if record["error"] != testCase.wantLog {
				t.Errorf("%s: log error = %v, want %q", testCase.name, record["error"], testCase.wantLog)
			}
		})
	}
}

// TestReadinessCheckWithNoLoggerNeverPanics proves logDependencyCheckFailure
// is a no-op, not a nil-pointer panic, when no logger was ever configured --
// the same shape TestPoolReadinessErrorsAreCollapsedToStableFailure already
// exercises for a *workerDependencies built with zero logger.
func TestReadinessCheckWithNoLoggerNeverPanics(t *testing.T) {
	dependencies := &workerDependencies{database: &fakeWorkerDatabase{domainErr: errors.New("boom")}}
	if err := dependencies.domainReady(context.Background()); !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("domainReady() error = %v", err)
	}
}

// TestUnsupportedContractRefusalNamesTheContractOncePerChange covers both
// halves of the diagnostic added for CHAOS-3938: the refusal must NAME the
// offending queue/kind/version, and it must say so once per change rather than
// once per readiness evaluation. Readiness is re-run on every /readyz probe
// and /metrics scrape and a failing check does not stop a running process, so
// logging per evaluation would turn one incompatible row into probe-rate ERROR
// on every replica.
func TestUnsupportedContractRefusalNamesTheContractOncePerChange(t *testing.T) {
	logs := &bytes.Buffer{}
	telemetry := &fakeQueueTelemetry{
		checkErr: &riverstore.UnsupportedContractVersionError{
			Offenders: []string{"sync/dispatch_sync_run@7"},
		},
	}
	dependencies := &workerDependencies{
		queueTelemetry:         telemetry,
		queueTelemetryRequired: true,
		logger:                 slog.New(slog.NewTextHandler(logs, nil)),
		// CHAOS-6934: the census is a background check the probe is answered from, so a changed answer
		// is seen one background run later; the test shortens the freshness windows, nothing else.
		contractVersionsOptions: postgres.PostureCheckOptions{
			TTL: 5 * time.Millisecond, RefusalTTL: 5 * time.Millisecond, MaxStale: time.Minute,
		},
	}
	// until re-evaluates readiness until the (background) census reflects the latest answer.
	until := func(what string, done func(error) bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for {
			err := dependencies.queuedContractVersionsReady(context.Background())
			if done(err) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: never observed (last error %v)", what, err)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	refused := func(err error) bool { return err != nil }

	for range 3 {
		until("the unsupported contract version to be refused", refused)
	}
	if lines := countLogLines(logs.String()); lines != 1 {
		t.Fatalf("logged %d times for one unchanged offender set, want 1: %s", lines, logs.String())
	}
	if !strings.Contains(logs.String(), "sync/dispatch_sync_run@7") {
		t.Fatalf("refusal did not name the offending contract: %s", logs.String())
	}

	// A different offender set is new information.
	telemetry.setCheckErr(&riverstore.UnsupportedContractVersionError{
		Offenders: []string{"sync/post_sync@9"},
	})
	until("the changed offender set to be logged", func(err error) bool {
		return err != nil && countLogLines(logs.String()) >= 2
	})
	if lines := countLogLines(logs.String()); lines != 2 {
		t.Fatalf("a changed offender set logged %d times in total, want 2: %s", lines, logs.String())
	}

	// So is a recurrence after the queue drained clean.
	telemetry.setCheckErr(nil)
	until("the drained queue to pass", func(err error) bool { return err == nil })
	if lines := countLogLines(logs.String()); lines != 2 {
		t.Fatalf("recovery logged: %s", logs.String())
	}
	telemetry.setCheckErr(&riverstore.UnsupportedContractVersionError{
		Offenders: []string{"sync/post_sync@9"},
	})
	until("the recurrence to be logged", func(err error) bool {
		return err != nil && countLogLines(logs.String()) >= 3
	})
	if lines := countLogLines(logs.String()); lines != 3 {
		t.Fatalf("a recurrence after recovery logged %d times in total, want 3: %s", lines, logs.String())
	}
}

func countLogLines(output string) int {
	lines := 0
	for _, line := range strings.Split(output, "\n") {
		if strings.TrimSpace(line) != "" {
			lines++
		}
	}
	return lines
}

// TestQueuesReadyNamesTheShutdownTimeoutViolationNotQueueCoverage is CHAOS-5034
// evidence. A --shutdown-timeout below the drain-budget floor was reported as
// `queue_coverage_validation_failed`, sending an operator to the worker's queue
// COVERAGE -- a different fault with a different fix -- while the real cause,
// `shutdown_timeout_below_drain_budget`, was discarded twice on its way out:
// once by queuesReady() replacing it with the bare sentinel, once by its caller
// replacing that with the coverage reason. On PR #2212 that cost an hour.
//
// Asserting errors.Is(..., errWorkerDependencyUnavailable) is what let this
// survive: every one of these faults satisfies it. The reason CODE is the only
// thing that distinguishes them, so that is what this asserts.
func TestQueuesReadyNamesTheShutdownTimeoutViolationNotQueueCoverage(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	sources := productionWorkerDependencySources
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return &fakeWorkerDatabase{}, nil
	}
	dependencies := buildWorkerDependencies(context.Background(), config.Config{
		Queues:                  []string{"coverage", "heartbeat", "retention", "webhooks"},
		WorkerQueueConcurrency:  map[string]int{"coverage": 1, "heartbeat": 1, "retention": 1, "webhooks": 4},
		ShutdownTimeout:         30 * time.Second,
		ShutdownTimeoutExplicit: true,
	}, sources)
	defer dependencies.close()

	if dependencies.startupErr == nil {
		t.Fatal("an explicit 30s shutdown timeout must violate the drain-budget contract")
	}

	err := dependencies.queuesReady(context.Background())
	if err == nil {
		t.Fatal("queuesReady() = nil, want the startup contract refusal")
	}
	// Still the same sentinel for every caller matching on it.
	if !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("queuesReady() error = %v, want the dependency sentinel", err)
	}

	var failure dependencyFailure
	if !errors.As(err, &failure) {
		t.Fatalf("queuesReady() error = %v, want a reason-carrying dependencyFailure", err)
	}
	if failure.DependencyReason() != reasonShutdownTimeoutBelowDrainBudget {
		t.Fatalf(
			"reason = %q, want %q (a coverage reason here is the CHAOS-5034 defect)",
			failure.DependencyReason(), reasonShutdownTimeoutBelowDrainBudget,
		)
	}
	if failure.DependencyReason() == "queue_coverage_validation_failed" {
		t.Fatal("queue coverage is a different fault with a different fix")
	}

	// The operands an operator needs are not in the reason code, by design, so
	// they must be recorded for the log site: 7200s longest + 60s buffer.
	if dependencies.longestQueueTimeout <= 0 {
		t.Fatalf("longestQueueTimeout = %s, want the selection's longest timeout", dependencies.longestQueueTimeout)
	}
	wantRequired := dependencies.longestQueueTimeout + workerFinalizationBuffer
	if dependencies.requiredShutdownGrace != wantRequired {
		t.Fatalf(
			"requiredShutdownGrace = %s, want %s (longest %s + buffer %s)",
			dependencies.requiredShutdownGrace, wantRequired,
			dependencies.longestQueueTimeout, workerFinalizationBuffer,
		)
	}
	if dependencies.shutdownGrace >= dependencies.requiredShutdownGrace {
		t.Fatalf(
			"configured grace %s is not below the floor %s -- the fixture no longer violates the contract",
			dependencies.shutdownGrace, dependencies.requiredShutdownGrace,
		)
	}
}

// TestQueuesReadyStillReportsQueueCoverageWhenCoverageIsActuallyWrong is the
// CONTROL for the test above: making the specific reason survive must not make
// every failure report as a shutdown-timeout violation. Genuine coverage drift
// must still say so.
func TestQueuesReadyStillReportsQueueCoverageWhenCoverageIsActuallyWrong(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	sources := productionWorkerDependencySources
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return &fakeWorkerDatabase{}, nil
	}
	dependencies := buildWorkerDependencies(context.Background(), config.Config{
		Queues:                 []string{"coverage", "heartbeat", "retention", "webhooks"},
		WorkerQueueConcurrency: map[string]int{"coverage": 1, "heartbeat": 1, "retention": 1, "webhooks": 4},
	}, sources)
	defer dependencies.close()
	if dependencies.startupErr != nil {
		t.Fatalf("fixture must pass the startup contract, got %v", dependencies.startupErr)
	}

	// Constructed coverage that does not match the selection: queues declared,
	// no handlers -- exactly what ValidateStartup exists to reject.
	dependencies.startup.Queues = []jobruntime.QueueBudget{{Queue: "coverage", MaxWorkers: 1}}
	dependencies.startup.Handlers = nil

	err := dependencies.queuesReady(context.Background())
	if err == nil {
		t.Fatal("queuesReady() = nil, want a coverage refusal")
	}
	var failure dependencyFailure
	if !errors.As(err, &failure) {
		t.Fatalf("queuesReady() error = %v, want a reason-carrying dependencyFailure", err)
	}
	if failure.DependencyReason() != "queue_coverage_validation_failed" {
		t.Fatalf(
			"reason = %q, want queue_coverage_validation_failed; the CHAOS-5034 fix must not "+
				"relabel genuine coverage drift",
			failure.DependencyReason(),
		)
	}
}

// TestQueuesReadyNamesARegistryFailureNotQueueCoverage pins codex round 1's P1:
// jobruntime.Load returns (nil, error), so a broken registry sets registryErr AND
// leaves runtimeRegistry nil. Checking nil FIRST returned the bare sentinel, the
// caller relabelled it as coverage, and a broken contract artifact sent the
// operator to the worker's queue coverage instead.
func TestQueuesReadyNamesARegistryFailureNotQueueCoverage(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	dependencies := &workerDependencies{
		registryErr:     dependencyUnavailable("worker_job_registry_unavailable"),
		runtimeRegistry: nil, // exactly what jobruntime.Load leaves behind
	}
	err := dependencies.queuesReady(context.Background())
	if err == nil {
		t.Fatal("queuesReady() = nil, want a registry refusal")
	}
	var failure dependencyFailure
	if !errors.As(err, &failure) {
		t.Fatalf("queuesReady() error = %v, want a reason-carrying dependencyFailure", err)
	}
	if failure.DependencyReason() == "queue_coverage_validation_failed" {
		t.Fatal("a registry load failure must not report as queue coverage")
	}
	if failure.DependencyReason() != "worker_job_registry_unavailable" {
		t.Fatalf("reason = %q, want worker_job_registry_unavailable", failure.DependencyReason())
	}

	// Nil registry with NO recorded reason must still be bounded, not the bare
	// sentinel that the caller would relabel as coverage.
	bare := &workerDependencies{runtimeRegistry: nil}
	bareErr := bare.queuesReady(context.Background())
	if !errors.As(bareErr, &failure) {
		t.Fatalf("queuesReady() error = %v, want a bounded reason even with no registryErr", bareErr)
	}
	if failure.DependencyReason() != "worker_job_registry_unavailable" {
		t.Fatalf("reason = %q, want worker_job_registry_unavailable", failure.DependencyReason())
	}
}

// CHAOS-6934: once the queued-contract census has answered, a probe never waits on it: with the census
// blocked (the queue-control work pool held by other work) queuedContractVersionsReady still answers at
// once from the cached pass, and refuses once that pass is older than the bound.
func TestQueuedContractVersionsReadyDoesNotWaitOnTheCensusOnceProven(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		telemetry := &fakeQueueTelemetry{}
		dependencies := &workerDependencies{
			queueTelemetry:          telemetry,
			queueTelemetryRequired:  true,
			logger:                  slog.New(slog.NewTextHandler(io.Discard, nil)),
			contractVersionsOptions: postgres.PostureCheckOptions{TTL: 10 * time.Millisecond, MaxStale: 400 * time.Millisecond, RunTimeout: time.Minute},
		}
		dependencies.contractVersionsProbe.Warm("queued_contract_versions", dependencies.contractVersionsRun, dependencies.contractVersionsOptions)
		deadline := time.Now().Add(5 * time.Second)
		for dependencies.queuedContractVersionsReady(context.Background()) != nil {
			if time.Now().After(deadline) {
				t.Fatal("the warmed census never proved the queue")
			}
			time.Sleep(5 * time.Millisecond)
		}

		gate := make(chan struct{})
		telemetry.setCheckGate(gate) // every later census run is now stuck
		defer close(gate)
		time.Sleep(40 * time.Millisecond) // older than TTL: a blocked refresh starts
		begun := time.Now()
		if err := dependencies.queuedContractVersionsReady(context.Background()); err != nil {
			t.Fatalf("a pass inside the bound with a blocked census = %v, want a pass", err)
		}
		if returnedAt := time.Now(); !returnedAt.Equal(begun) {
			t.Fatalf("the probe waited +%v of virtual time on a blocked census", returnedAt.Sub(begun))
		}
		time.Sleep(450 * time.Millisecond) // past the bound with no new answer: readiness refuses
		begun = time.Now()
		if err := dependencies.queuedContractVersionsReady(context.Background()); err == nil {
			t.Fatal("a pass older than the bound with no answer was accepted: a dead queue database must turn readiness red")
		}
		if returnedAt := time.Now(); !returnedAt.Equal(begun) {
			t.Fatalf("the refusal waited +%v of virtual time", returnedAt.Sub(begun))
		}
	})
}
