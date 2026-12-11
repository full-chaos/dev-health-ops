package workerservice

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	riverstore "github.com/full-chaos/dev-health-ops/internal/storage/river"
)

// readinessTestCheckTimeout bounds a HUNG readiness check in these tests. It is
// NOT an assertion: no test here relies on a check timing out, and a check that
// answers does so in microseconds. It used to be 100 ms, which under `-race`
// with a CPU-starved runner failed `provider_route_switches` (two os.Stat calls;
// the goroutine wakes late after each syscall) with TimedOut:true in
// TestLaunchDarklyReadinessRequiresConcreteProviderHandlerRegistration -- 16 of
// 40 runs pinned to 2 cores beside 6 busy loops, and recurring on CI (CHAOS-6725).
const readinessTestCheckTimeout = 10 * time.Second

type fakeWorkerDatabase struct {
	domainErr            error
	queueErr             error
	schemaErr            error
	domainSaturation     float64
	queueSaturation      float64
	telemetry            queueTelemetrySampler
	telemetryErr         error
	telemetryConfig      riverstore.QueueTelemetryConfig
	closed               atomic.Bool
	acquireObserver      postgres.PoolAcquireObserver
	projectsV2Configured bool
	projectsV2Err        error
	projectsV2Queries    int
	// txOpenerErr controls DomainTransactionReady's outcome (CHAOS-6818's
	// domain_transaction check). Nil (the default)
	// means a healthy transaction round trip, matching every other fake
	// dependency in this file defaulting to healthy unless a test sets an
	// error. Guarded by txOpenerMu so a test can flip it WHILE /readyz polls
	// are concurrently running -- see setTxOpenerErr -- reproducing the live
	// incident this ticket closes (the dependency changing state under a
	// running process), not just its value at construction time.
	txOpenerMu  sync.Mutex
	txOpenerErr error
	// postureLockstepResult/postureLockstepErr default to a healthy lockstep
	// outcome, matching every other fake dependency in this file.
	postureLockstepResult postgres.PostureManifestLockstepResult
	postureLockstepErr    error
}

func (database *fakeWorkerDatabase) setTxOpenerErr(err error) {
	database.txOpenerMu.Lock()
	defer database.txOpenerMu.Unlock()
	database.txOpenerErr = err
}

func (database *fakeWorkerDatabase) getTxOpenerErr() error {
	database.txOpenerMu.Lock()
	defer database.txOpenerMu.Unlock()
	return database.txOpenerErr
}

type namedComponent string

func (component namedComponent) Name() string         { return string(component) }
func (namedComponent) Start(context.Context) error    { return nil }
func (namedComponent) Shutdown(context.Context) error { return nil }

type blockingShutdownComponent struct {
	name    string
	entered chan struct{}
	release chan struct{}
}

type recordingWorkerPresence struct {
	started  chan struct{}
	draining chan struct{}
	removed  chan struct{}
}

func (presence *recordingWorkerPresence) Start(context.Context) error {
	close(presence.started)
	return nil
}

func (presence *recordingWorkerPresence) BeginDrain(context.Context) error {
	close(presence.draining)
	return nil
}

func (presence *recordingWorkerPresence) Shutdown(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	close(presence.removed)
	return nil
}

func (*recordingWorkerPresence) Errors() <-chan error { return nil }

type failingStartComponent struct{ err error }

func (failingStartComponent) Name() string                          { return "failing" }
func (component failingStartComponent) Start(context.Context) error { return component.err }
func (failingStartComponent) Shutdown(context.Context) error        { return nil }

type deadlineShutdownComponent struct{ deadline chan time.Time }

func (*deadlineShutdownComponent) Name() string                { return "started" }
func (*deadlineShutdownComponent) Start(context.Context) error { return nil }
func (component *deadlineShutdownComponent) Shutdown(ctx context.Context) error {
	deadline, ok := ctx.Deadline()
	if !ok {
		return errors.New("rollback context has no deadline")
	}
	component.deadline <- deadline
	return nil
}

func (component *blockingShutdownComponent) Name() string      { return component.name }
func (*blockingShutdownComponent) Start(context.Context) error { return nil }
func (component *blockingShutdownComponent) Shutdown(context.Context) error {
	close(component.entered)
	<-component.release
	return nil
}

func (database *fakeWorkerDatabase) DomainReady(context.Context) error {
	return database.domainErr
}

func (database *fakeWorkerDatabase) GitHubProjectsV2Configured(context.Context) (bool, error) {
	database.projectsV2Queries++
	return database.projectsV2Configured, database.projectsV2Err
}

func (database *fakeWorkerDatabase) QueueReady(context.Context) error {
	return database.queueErr
}

func (database *fakeWorkerDatabase) RiverSchemaReady(context.Context, string) error {
	return database.schemaErr
}

func (database *fakeWorkerDatabase) PoolSaturation() (float64, float64) {
	return database.domainSaturation, database.queueSaturation
}

func (database *fakeWorkerDatabase) NewQueueTelemetrySampler(
	config riverstore.QueueTelemetryConfig,
) (queueTelemetrySampler, error) {
	database.telemetryConfig = config
	if database.telemetryErr != nil {
		return nil, database.telemetryErr
	}
	if database.telemetry != nil {
		return database.telemetry, nil
	}
	snapshot := riverstore.QueueTelemetrySnapshot{}
	for _, job := range config.Jobs {
		snapshot.Jobs = append(snapshot.Jobs, riverstore.QueueJobTelemetry{Queue: job.Queue, Kind: job.Kind})
	}
	for _, queue := range config.Queues {
		snapshot.Queues = append(snapshot.Queues, riverstore.QueueAgeTelemetry{Queue: queue.Name})
	}
	return &fakeQueueTelemetry{snapshot: snapshot}, nil
}

func (database *fakeWorkerDatabase) AttachPoolAcquireObserver(observer postgres.PoolAcquireObserver) {
	database.acquireObserver = observer
}

// DomainTransactionReady returns the scripted error (setTxOpenerErr), or nil.
// It reads the CURRENT value on every call, so a test can flip the readiness
// pool's state under a running process.
func (database *fakeWorkerDatabase) DomainTransactionReady(context.Context) error {
	return database.getTxOpenerErr()
}

func (database *fakeWorkerDatabase) PostureManifestLockstep(
	context.Context, string,
) (postgres.PostureManifestLockstepResult, error) {
	if database.postureLockstepErr != nil {
		return postgres.PostureManifestLockstepResult{}, database.postureLockstepErr
	}
	if database.postureLockstepResult == (postgres.PostureManifestLockstepResult{}) {
		// Never set by the test: default to a healthy lockstep outcome, like
		// every other fake dependency in this file.
		return postgres.PostureManifestLockstepResult{Lockstep: true}, nil
	}
	return database.postureLockstepResult, nil
}

func (database *fakeWorkerDatabase) Close() {
	database.closed.Store(true)
}

type fakeQueueTelemetry struct {
	// mu guards snapshot for tests that mutate it while a background
	// component (queueHealthMonitor) may concurrently call Snapshot -- see
	// setSnapshot. Tests that only set the field once at construction and
	// never mutate it afterward do not need it; the zero-value mutex is
	// always safe to use uncontended.
	mu          sync.Mutex
	snapshot    riverstore.QueueTelemetrySnapshot
	snapshotErr error
	checkErr    error
	// checkGate, when set, makes CheckAvailableContractVersions block until it is closed or its
	// context ends (a queue-control work pool held by other work).
	checkGate chan struct{}
}

func (telemetry *fakeQueueTelemetry) Snapshot(context.Context) (riverstore.QueueTelemetrySnapshot, error) {
	telemetry.mu.Lock()
	defer telemetry.mu.Unlock()
	return telemetry.snapshot, telemetry.snapshotErr
}

// setSnapshot updates the snapshot after construction, safe to call while a
// background component is concurrently sampling via Snapshot.
func (telemetry *fakeQueueTelemetry) setSnapshot(snapshot riverstore.QueueTelemetrySnapshot) {
	telemetry.mu.Lock()
	defer telemetry.mu.Unlock()
	telemetry.snapshot = snapshot
}

func (telemetry *fakeQueueTelemetry) CheckAvailableContractVersions(ctx context.Context) error {
	telemetry.mu.Lock()
	gate, err := telemetry.checkGate, telemetry.checkErr
	telemetry.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
		}
	}
	return err
}

// setCheckErr / setCheckGate change the census answer after construction, safe while the background
// census runs (CHAOS-6934: queued_contract_versions is answered from a background check).
func (telemetry *fakeQueueTelemetry) setCheckErr(err error) {
	telemetry.mu.Lock()
	defer telemetry.mu.Unlock()
	telemetry.checkErr = err
}

func (telemetry *fakeQueueTelemetry) setCheckGate(gate chan struct{}) {
	telemetry.mu.Lock()
	defer telemetry.mu.Unlock()
	telemetry.checkGate = gate
}
