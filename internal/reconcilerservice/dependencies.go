package reconcilerservice

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/joboutbox"
	"github.com/full-chaos/dev-health-ops/internal/jobroute"
	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/pgmigrate/schemagate"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/dialclass"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
	"github.com/full-chaos/dev-health-ops/internal/platform/lifecycle"
	"github.com/full-chaos/dev-health-ops/internal/platform/poolstat"
	"github.com/full-chaos/dev-health-ops/internal/platform/postureguard"
	"github.com/full-chaos/dev-health-ops/internal/platform/selfprobe"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/pgconfig"
	riverstore "github.com/full-chaos/dev-health-ops/internal/storage/river"
	"github.com/full-chaos/dev-health-ops/internal/syncdispatchcontract"
	"github.com/full-chaos/dev-health-ops/internal/syncdispatchruntime"
	"github.com/full-chaos/dev-health-ops/internal/syncdispatchruntime/synclog"
	"github.com/full-chaos/dev-health-ops/internal/syncreconciler"
	"github.com/full-chaos/dev-health-ops/internal/syncroute"
	"github.com/full-chaos/dev-health-ops/internal/syncrunrollup"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
	"github.com/riverqueue/rivercontrib/otelriver"
)

const (
	defaultReconcilerContractRoot   = "contracts/jobs/v1"
	defaultSyncDispatchContractRoot = "contracts/sync-dispatch/v1"
	recorderCleanupTimeout          = time.Second
	// stageBudgetOuterEnvelopeMargin pads the mutation loop's outer
	// ObservationTimeout above syncreconciler.DefaultStageBudgets().Sum()
	// (CHAOS-4239). Per-stage budgets are the real bound; this margin exists
	// only to absorb the loop's own scheduling/context overhead so the outer
	// envelope is not tripping at the exact instant the inner budgets would
	// have finished gracefully on their own.
	stageBudgetOuterEnvelopeMargin = 250 * time.Millisecond
)

var errReconcilerDependencyUnavailable = errors.New("reconciler readiness dependency is unavailable")

// dependencyFailure attaches a bounded reason code to the generic dependency
// sentinel, mirroring internal/workerservice/dependencies.go's dependencyFailure
// exactly. Before this, every distinct construction failure in this binary --
// a database that would not open, a missing job registry, a broken sync
// dispatch pipeline -- collapsed into the same bare
// errReconcilerDependencyUnavailable, so an operator could not tell which
// knob was wrong (CHAOS-3873/CHAOS-3907). The reason is always a
// compile-time constant, never interpolated input, so logging it cannot leak
// a DSN or a secret.
type dependencyFailure struct {
	reason string
}

func (failure dependencyFailure) Error() string {
	return errReconcilerDependencyUnavailable.Error() + ": " + failure.reason
}

func (dependencyFailure) Unwrap() error { return errReconcilerDependencyUnavailable }

// DependencyReason satisfies the shell's reason-code interface.
func (failure dependencyFailure) DependencyReason() string { return failure.reason }

// dependencyCheckFailed wraps errReconcilerDependencyUnavailable AROUND the check's own error
// (mirroring internal/workerservice/dependencies.go's helper of the same name) instead of
// discarding it. Before this, every readiness check here logged its real cause via
// logDependencyCheckFailure and then returned the bare sentinel, so health.Registry -- which
// classifies a check by errors.Is(err, context.DeadlineExceeded / Canceled) on whatever the check
// FUNCTION returns -- never saw it: a dependency that was merely slow (its own query ran into a
// busy pool's deadline) was indistinguishable from one that was genuinely broken (a real posture
// mismatch) in the wired refusal log (CHAOS-6883) and in CheckStatus.Cause/TimedOut alike, always
// reading cause=error, timed_out=false either way (CHAOS-6949). err is always this package's own
// postgres.Check*Authorization / postgres.*Ready / selfprobe result, each of which already
// documents that it never exposes catalog or driver connection material (logDependencyCheckFailure's
// own doc comment), so wrapping it here is exactly as safe as logging it already was.
// errors.Is(_, errReconcilerDependencyUnavailable) still holds for every existing caller.
// A dial failure postgres.IsTransientDialError accepts (a refused or reset dial, a pooler with no
// free slot, EOF) is marked transient, so the registry reads cause=unreachable for it, as it does
// for the worker (CHAOS-11644); a context deadline, a cancel and an I/O timeout keep their causes
// because the registry tests them first.
func dependencyCheckFailed(err error) error {
	err = dialclass.MarkTransient(err)
	return fmt.Errorf("%w: %w", errReconcilerDependencyUnavailable, err)
}

func dependencyUnavailable(reason string) error { return dependencyFailure{reason: reason} }

// reconcilerDatabase keeps the command's domain, queue-control, and
// coordinator trust boundaries testable without weakening the production
// RuntimePools contract.
type reconcilerDatabase interface {
	DomainReady(context.Context) error
	// DomainTransactionReady is a bounded BEGIN/rollback on the readiness pool.
	DomainTransactionReady(context.Context) error
	QueueReady(context.Context) error
	CoordinatorReady(context.Context) error
	RiverSchemaReady(context.Context, string) error
	// PostureManifestLockstep proves (CHAOS-5437) that binaryDigest -- this
	// binary's own postgres.PostureManifestDigest() -- is no older than the
	// posture manifest go-worker-migrate most recently applied.
	PostureManifestLockstep(ctx context.Context, binaryDigest string) (postgres.PostureManifestLockstepResult, error)
	DomainPool() *pgxpool.Pool
	QueuePool() *pgxpool.Pool
	CoordinatorPool() *pgxpool.Pool
	Close()
}

type postgresReconcilerDatabase struct {
	pools           *postgres.RuntimePools
	domainRole      string
	queueRole       string
	coordinatorRole string
	riverSchema     string

	// CHAOS-6934: queue, coordinator and River-schema readiness never make a probe wait on their
	// (2-connection) work pools; see postgres.LazyProbeCheck.
	// probeOptions: RunTimeout is the probe deadline (config.HealthCheckTimeout); TTL and MaxStale
	// are the domain check's defaults.
	probeOptions postgres.PostureCheckOptions
	// postureOptions is probeOptions at the role-posture cadence: the queue and coordinator checks
	// are role-posture statements (CHAOS-6937); the River-schema check keeps the generic freshness.
	postureOptions   postgres.PostureCheckOptions
	queueProbe       postgres.LazyProbeCheck
	coordinatorProbe postgres.LazyProbeCheck
	riverSchemaProbe postgres.LazyProbeCheck
	// postures are the cached domain posture checks handed out by DomainPostureCheck; Close seals the
	// list (a later DomainPostureCheck answers ErrUnavailable) and stops them. A second Close waits for
	// the first (closeOnce).
	posturesMu     sync.Mutex
	posturesClosed bool
	postures       []*postgres.CachedPostureCheck
	closeOnce      sync.Once
}

func openReconcilerDatabase(ctx context.Context, cfg config.Config) (reconcilerDatabase, error) {
	// The reconciler is a coordinator binary: deploy/go-workers/deployment.json
	// gives its "control" runtime coordinator_max_connections >= 1, and its
	// always-constructed outbox relay reads worker_job_routes, which is
	// coordinator-exclusive. WithCoordinator makes the coordinator DSN a
	// startup requirement rather than an optional extra.
	runtimeConfig := pgconfig.RuntimeConfig(cfg).WithCoordinator()
	pools, err := postgres.NewRuntimePools(ctx, runtimeConfig)
	if err != nil {
		return nil, err
	}
	database := &postgresReconcilerDatabase{
		pools: pools, domainRole: runtimeConfig.DomainRole, queueRole: runtimeConfig.QueueRole,
		coordinatorRole: runtimeConfig.CoordinatorRole, riverSchema: runtimeConfig.RiverSchema,
		probeOptions:   postgres.PostureCheckOptions{RunTimeout: cfg.HealthCheckTimeout, Logger: slog.Default()},
		postureOptions: postgres.AsRolePosture(postgres.PostureCheckOptions{RunTimeout: cfg.HealthCheckTimeout, Logger: slog.Default()}),
	}
	database.warmReadinessProbes()
	return database, nil
}

// RecordedRevisions is the schema gate's read: the domain role's SELECT on
// alembic_version, on the readiness pool.
func (database *postgresReconcilerDatabase) RecordedRevisions(ctx context.Context) ([]string, error) {
	if database == nil || database.pools == nil {
		return nil, &schemagate.ReadError{Class: "no_pool"}
	}
	return schemagate.PoolRecorded(ctx, database.pools.ReadinessPool())
}

func (database *postgresReconcilerDatabase) DomainReady(ctx context.Context) error {
	if database == nil || database.pools == nil || database.pools.Domain == nil {
		return errReconcilerDependencyUnavailable
	}
	// CHAOS-6771: on the readiness pool, never queued behind the work pool.
	return postgres.CheckDomainAuthorization(ctx, database.pools.ReadinessPool(), database.domainRole, database.riverSchema)
}

// DomainPostureCheck is DomainReady as a bounded, single-flight, cached check
// (postgres.CachedPostureCheck, CHAOS-6765) on the readiness pool.
func (database *postgresReconcilerDatabase) DomainPostureCheck(logger *slog.Logger) health.CheckFunc {
	if database == nil || database.pools == nil || database.pools.Domain == nil {
		return nil
	}
	database.posturesMu.Lock()
	defer database.posturesMu.Unlock()
	if database.posturesClosed {
		return func(context.Context) error {
			return fmt.Errorf("%w: domain posture check closed", postgres.ErrUnavailable)
		}
	}
	check := postgres.NewCachedPostureCheck(
		database.pools.ReadinessPool(), database.domainRole, database.riverSchema, postgres.DomainPosture(),
		postgres.PostureCheckOptions{Logger: logger},
	)
	database.postures = append(database.postures, check)
	return check.Check
}

// ReadinessPool is the one-connection probe pool every domain-role readiness
// check runs on (CHAOS-6771); the work pool is DomainPool.
func (database *postgresReconcilerDatabase) ReadinessPool() *pgxpool.Pool {
	if database == nil || database.pools == nil {
		return nil
	}
	return database.pools.ReadinessPool()
}

// domainPostureCheckProvider is the optional capability a reconcilerDatabase has
// when it can hand out the cached domain posture check (test fakes do not).
type domainPostureCheckProvider interface {
	DomainPostureCheck(logger *slog.Logger) health.CheckFunc
}

// DomainTransactionReady is domain_transaction (CHAOS-6800, replaces
// execution_liveness): a bounded BEGIN/rollback on the dedicated READINESS pool.
// It never looks at the shared work pool: whether that is fully acquired is
// contention, exposed as a metric and a log line (poolstat), not health.
func (database *postgresReconcilerDatabase) DomainTransactionReady(ctx context.Context) error {
	if database == nil || database.pools == nil || database.pools.ReadinessPool() == nil {
		return errReconcilerDependencyUnavailable
	}
	return selfprobe.Once(ctx, selfprobe.NewPool(database.pools.ReadinessPool()))
}

func (database *postgresReconcilerDatabase) QueueReady(ctx context.Context) error {
	if database == nil || database.pools == nil || database.pools.QueueControl == nil {
		return errReconcilerDependencyUnavailable
	}
	return database.queueProbe.CheckWith(ctx, "queue_postgres", database.queueRun, database.postureOptions)
}

func (database *postgresReconcilerDatabase) queueRun(ctx context.Context) error {
	return postgres.CheckQueueAuthorization(ctx, database.pools.QueueControl, database.queueRole, database.riverSchema)
}

// CoordinatorReady proves the coordinator login holds exactly
// coordinatorPosture. It is a separate readiness gate from DomainReady on
// purpose: cross-role attribution is distributed, so only the coordinator's own
// check can catch a privilege wrongly granted to the coordinator role.
func (database *postgresReconcilerDatabase) CoordinatorReady(ctx context.Context) error {
	if database == nil || database.pools == nil || database.pools.Coordinator == nil {
		return errReconcilerDependencyUnavailable
	}
	return database.coordinatorProbe.CheckWith(ctx, "coordinator_postgres", database.coordinatorRun, database.postureOptions)
}

func (database *postgresReconcilerDatabase) coordinatorRun(ctx context.Context) error {
	return postgres.CheckCoordinatorAuthorization(
		ctx, database.pools.Coordinator, database.coordinatorRole, database.riverSchema,
	)
}

func (database *postgresReconcilerDatabase) RiverSchemaReady(ctx context.Context, schema string) error {
	if database == nil || database.pools == nil || database.pools.QueueControl == nil {
		return errReconcilerDependencyUnavailable
	}
	return database.riverSchemaProbe.CheckWith(ctx, "river_schema", func(ctx context.Context) error {
		_, err := riverstore.CheckSchema(ctx, database.pools.QueueControl, schema, nil)
		return err
	}, database.probeOptions)
}

// warmReadinessProbes starts the background queue, coordinator and River-schema checks now, so the
// process proves its roles before its first probe (CHAOS-6934).
func (database *postgresReconcilerDatabase) warmReadinessProbes() {
	database.queueProbe.Warm("queue_postgres", database.queueRun, database.postureOptions)
	database.coordinatorProbe.Warm("coordinator_postgres", database.coordinatorRun, database.postureOptions)
	database.riverSchemaProbe.Warm("river_schema", func(ctx context.Context) error {
		_, err := riverstore.CheckSchema(ctx, database.pools.QueueControl, database.riverSchema, nil)
		return err
	}, database.probeOptions)
}

func (database *postgresReconcilerDatabase) PostureManifestLockstep(
	ctx context.Context, binaryDigest string,
) (postgres.PostureManifestLockstepResult, error) {
	if database == nil || database.pools == nil || database.pools.Domain == nil {
		return postgres.PostureManifestLockstepResult{}, errReconcilerDependencyUnavailable
	}
	return postgres.CheckPostureManifestLockstep(ctx, database.pools.ReadinessPool(), binaryDigest)
}

// RiverJobArgsIndex is the one-shot start check of River's GIN index on river_job.args (CHAOS-8453).
func (database *postgresReconcilerDatabase) RiverJobArgsIndex(ctx context.Context) (joboutbox.RiverJobArgsIndexPosture, error) {
	if database == nil || database.pools == nil || database.pools.QueueControl == nil {
		return joboutbox.RiverJobArgsIndexPosture{}, errReconcilerDependencyUnavailable
	}
	posture, err := riverstore.CheckJobArgsIndex(ctx, database.pools.QueueControl, database.riverSchema)
	return joboutbox.RiverJobArgsIndexPosture{Present: posture.Present, Valid: posture.Valid}, err
}

func (database *postgresReconcilerDatabase) QueuePool() *pgxpool.Pool {
	if database == nil || database.pools == nil {
		return nil
	}
	return database.pools.QueueControl
}

func (database *postgresReconcilerDatabase) DomainPool() *pgxpool.Pool {
	if database == nil || database.pools == nil {
		return nil
	}
	return database.pools.Domain
}

// CoordinatorPool never falls back to the domain pool. A nil return propagates
// as a dependency failure, which is the intended behaviour: silently handing a
// coordinator call site the domain pool is the defect this split removes.
func (database *postgresReconcilerDatabase) CoordinatorPool() *pgxpool.Pool {
	if database == nil || database.pools == nil {
		return nil
	}
	return database.pools.Coordinator
}

// Close stops the readiness checks (each running one ends and logs first), then closes the pools
// they run on.
func (database *postgresReconcilerDatabase) Close() {
	if database == nil {
		return
	}
	database.closeOnce.Do(database.close)
}

func (database *postgresReconcilerDatabase) close() {
	database.posturesMu.Lock()
	database.posturesClosed = true
	postures := database.postures
	database.postures = nil
	database.posturesMu.Unlock()
	database.queueProbe.Close()
	database.coordinatorProbe.Close()
	database.riverSchemaProbe.Close()
	for _, check := range postures {
		check.Close()
	}
	if database.pools != nil {
		database.pools.Close()
	}
}

type reconcilerDependencySources struct {
	openDatabase        func(context.Context, config.Config) (reconcilerDatabase, error)
	loadRuntimeRegistry func(string) (*jobruntime.Registry, error)
	buildRelay          func(*pgxpool.Pool, *pgxpool.Pool, *pgxpool.Pool, string, *jobruntime.Registry) (joboutbox.RelayStepper, error)
	newLoop             func(joboutbox.RelayStepper, joboutbox.ReconcilerLoopConfig) (*joboutbox.ReconcilerLoop, error)
	contractRoot        string

	loadSyncDispatchRegistry func(string) (*syncdispatchcontract.Registry, error)
	buildSyncRouteFence      func(*pgxpool.Pool, *syncdispatchcontract.Registry) (syncroute.Checker, error)
	buildSyncShadow          func(*pgxpool.Pool, *syncdispatchcontract.Registry) (syncreconciler.Stepper, error)
	buildSyncMutation        func(*pgxpool.Pool, *pgxpool.Pool, *pgxpool.Pool, string, *syncdispatchcontract.Registry, config.Config, *health.Registry) (syncreconciler.Stepper, error)
	newSyncRecorder          func(*slog.Logger) (reconcilerObservationRecorder, error)
	newSyncLoop              func(syncreconciler.Stepper, syncreconciler.LoopConfig) (*syncreconciler.Loop, error)
	syncDispatchContractRoot string
}

// reconcilerActivation is a source-reviewed composition seam. It is
// deliberately not configurable through environment or deployment groups:
// changing from observation to mutation must retain concrete River delivery
// capabilities in the same reviewed source change.
type reconcilerActivation struct {
	syncMutation bool
}

// Every checked-in sync-dispatch route is River-owned. The reconciler must run
// the mutation pipeline so durable outbox wakeups are claimed and published;
// leaving this in shadow mode strands planned runs when Python workers are not
// present even though the route table says River.
var checkedInReconcilerActivation = reconcilerActivation{syncMutation: true}

var productionReconcilerDependencySources = reconcilerDependencySources{
	openDatabase:             openReconcilerDatabase,
	loadRuntimeRegistry:      jobruntime.Load,
	buildRelay:               buildReconcilerRelay,
	newLoop:                  joboutbox.NewReconcilerLoop,
	contractRoot:             defaultReconcilerContractRoot,
	loadSyncDispatchRegistry: syncdispatchcontract.Load,
	buildSyncRouteFence: func(pool *pgxpool.Pool, registry *syncdispatchcontract.Registry) (syncroute.Checker, error) {
		return syncroute.New(pool, registry)
	},
	buildSyncShadow: func(pool *pgxpool.Pool, registry *syncdispatchcontract.Registry) (syncreconciler.Stepper, error) {
		return syncreconciler.NewShadow(pool, registry)
	},
	buildSyncMutation: buildSyncMutationPipeline,
	newSyncRecorder: func(logger *slog.Logger) (reconcilerObservationRecorder, error) {
		return syncreconciler.NewSlogObservationRecorder(logger)
	},
	newSyncLoop:              syncreconciler.NewLoop,
	syncDispatchContractRoot: defaultSyncDispatchContractRoot,
}

// The active mutation pipeline is wired so activation does not ship a 42501.
// The list below is the whole composition, and it is exhaustive on purpose:
// CHAOS-4035 was a component added to this pipeline whose pool was never
// entered here, so it read a coordinator-exclusive table on the domain role
// and answered 42501 once a second from its first production deploy. Anything
// added to NewMutationPipeline gets a line here, naming its pool AND the
// exclusive tables that decide it.
//
//   - Materializer: COORDINATOR pool. It reads sync_run_reference_discoveries
//     and sync_run_post_dispatches, both coordinator-exclusive.
//   - TerminalOutboxClose (CHAOS-4583): COORDINATOR pool. Its
//     reference_discovery close JOINs sync_run_reference_discoveries, which
//     the queue role has no grant on at all -- only domain and coordinator
//     can read it. Reuses Materializer's exact pool rather than the domain
//     pool because it is the identical read-then-UPDATE shape over the
//     identical table set (sync_dispatch_outbox, sync_runs,
//     sync_run_reference_discoveries) Materializer already runs there.
//   - UnreclaimableSweep: ALL THREE pools, and it is the only component here
//     that spans three. Its durable route read of worker_job_routes is
//     coordinator-exclusive, so that statement takes the coordinator pool and
//     runs BEFORE the domain transaction opens; candidate selection and the
//     terminalize write touch sync_run_units, which coordinatorPosture
//     declares SELECT-only, so they stay in a domain-pool transaction; and
//     CHAOS-4097's delivery-liveness read of river_job takes the QUEUE pool,
//     because internal/storage/river/migrate.go grants USAGE on the River
//     schema to the queue role alone -- neither of the other two can see the
//     table at all. No role can run the whole sweep. See
//     internal/syncreconciler/unreclaimable_sweep.go for the same-snapshot
//     trade-off this costs and for why the liveness read needs no fence.
//   - OrphanedUnitRepair (CHAOS-5453): DOMAIN pool for the write, QUEUE pool
//     for the evidence, and the split is decided by grant rather than by
//     preference. The queue role holds SELECT/UPDATE/DELETE on
//     worker_job_outbox but no INSERT; the domain role holds SELECT/INSERT but
//     no access to the river schema at all. So the replacement outbox row can
//     ONLY be inserted through the domain pool, and the river_job liveness read
//     that licenses it can ONLY run through the queue pool. Same two-pool shape
//     as TerminalDeliveryRepair below and UnreclaimableSweep above; the
//     alternative -- widening either role -- is what CHAOS-4035 exists to stop.
//   - TerminalDeliveryRepair: QUEUE pool for everything it writes -- it works
//     the River job tables -- plus the COORDINATOR pool for exactly one read.
//     CHAOS-5456's ready-finalizer backstop has to know whether a run whose
//     finalize delivery completed is still non-terminal with all units
//     finished, and that verdict rests on sync_run_reference_discoveries and
//     scheduled_sync_occurrences, which the queue role has no grant on. That
//     read takes the coordinator pool and stays OUTSIDE the queue
//     transaction; the queue transaction keeps the outbox row locked across
//     it, so the readiness cannot be overtaken by a new delivery. Same
//     two-jurisdiction shape as UnreclaimableSweep, and the reason neither
//     role is widened. See internal/syncreconciler/ready_finalize_repair.go.
//   - Kernel: DOMAIN pool for the observe/claim side, QUEUE pool for the River
//     delivery side. The second of the two components here that spans pools.
//   - The River client backing the publisher: QUEUE pool.
//   - LeaseRepair, the Observer, and the sync-dispatch reference read inside
//     the publish closure: DOMAIN pool. Every table they touch is
//     domain-granted, and widening them would defeat the split.
//   - ChunkSidecarReclaim (CHAOS-14243): DOMAIN pool. It reads sync_run_units
//     and deletes from sync_run_unit_effect_chunks and
//     sync_run_unit_chunk_checkpoints, which domainPosture grants DELETE on
//     and no other runtime role holds at all.
//
// pool_composition_test.go enforces this list against the source rather than
// trusting it: a component added on a pool this comment does not name fails
// there, which is the check CHAOS-4035 did not have.
func buildSyncMutationPipeline(
	coordinatorPool *pgxpool.Pool,
	domainPool *pgxpool.Pool,
	queuePool *pgxpool.Pool,
	riverSchema string,
	registry *syncdispatchcontract.Registry,
	cfg config.Config,
	healthRegistry *health.Registry,
) (syncreconciler.Stepper, error) {
	repair, err := syncreconciler.NewLeaseRepair(domainPool)
	if err != nil {
		return nil, err
	}
	sweep, err := buildUnreclaimableSweep(coordinatorPool, domainPool, queuePool, riverSchema, cfg)
	if err != nil {
		return nil, err
	}
	terminalRepair, err := syncreconciler.NewTerminalDeliveryRepair(queuePool, coordinatorPool, riverSchema)
	if err != nil {
		return nil, err
	}
	orphanedUnitRepair, err := syncreconciler.NewOrphanedUnitRepair(domainPool, queuePool, riverSchema)
	if err != nil {
		return nil, err
	}
	chunkReclaim, err := syncreconciler.NewChunkSidecarReclaim(domainPool)
	if err != nil {
		return nil, err
	}
	materializer, err := syncreconciler.NewMaterializer(coordinatorPool)
	if err != nil {
		return nil, err
	}
	// CHAOS-4583: the terminal-closer runs on the same coordinator pool as
	// Materializer -- both read/write public.sync_dispatch_outbox and join
	// public.sync_runs / public.sync_run_reference_discoveries.
	outboxClose, err := syncreconciler.NewTerminalOutboxClose(coordinatorPool)
	if err != nil {
		return nil, err
	}
	riverClient, err := river.NewClient(riverpgxv5.New(queuePool), &river.Config{
		Schema: riverSchema,
		Logger: slog.Default(),
		// This client only inserts sync-dispatch coordinator jobs; otelriver
		// still gives the insert side of that boundary a river.insert_many
		// span, matching the other River client constructions (CHAOS-3993).
		Middleware: []rivertype.Middleware{otelriver.NewMiddleware(nil)},
	})
	if err != nil {
		return nil, err
	}
	publisher, err := syncdispatchruntime.NewPublisher(riverClient, syncdispatchruntime.PublisherOptions{
		Queue: syncdispatchcontract.RiverQueue, MaxAttempts: 5,
	})
	if err != nil {
		return nil, err
	}
	kernel, err := syncreconciler.NewKernel(
		domainPool,
		queuePool,
		registry,
		syncreconciler.KernelModeMutation,
	)
	if err != nil {
		return nil, err
	}
	observer, err := syncreconciler.NewObserver(domainPool, registry)
	if err != nil {
		return nil, err
	}
	publish := func(ctx context.Context, tx pgx.Tx, claim syncreconciler.TransportClaim) (string, error) {
		reference, referenceErr := syncDispatchReference(ctx, domainPool, claim.ID, claim.Kind)
		if referenceErr != nil {
			return "", referenceErr
		}
		return publisher.Publish(ctx, tx, syncDispatchClaimForTransport(claim), reference)
	}
	// The worker registers all four coordinator kinds, including the native
	// post_sync fanout, before advertising River route readiness.
	pipelineConfig := syncreconciler.DefaultMutationPipelineConfig()
	// CHAOS-4239: optional -- nil skips the self-registered per-stage metrics
	// fragment, which is fine for callers (most tests) that don't wire a
	// process-wide health.Registry at all.
	pipelineConfig.Registry = healthRegistry
	return syncreconciler.NewMutationPipeline(
		repair,
		terminalRepair,
		materializer,
		kernel,
		observer,
		publish,
		nil,
		sweep,
		outboxClose,
		orphanedUnitRepair,
		chunkReclaim,
		pipelineConfig,
	)
}

func syncDispatchClaimForTransport(claim syncreconciler.TransportClaim) syncdispatchruntime.Claim {
	return syncdispatchruntime.Claim{
		OutboxID: claim.ID, Kind: claim.Kind, RouteGeneration: claim.RouteGeneration,
		DeliveryAttempt: claim.Attempts,
	}
}

func syncDispatchReference(
	ctx context.Context,
	pool *pgxpool.Pool,
	outboxID string,
	kind string,
) (syncdispatchruntime.DomainReference, error) {
	if pool == nil {
		return syncdispatchruntime.DomainReference{}, syncreconciler.ErrUnavailable
	}
	if _, err := uuid.Parse(outboxID); err != nil {
		return syncdispatchruntime.DomainReference{}, syncreconciler.ErrUnavailable
	}
	var reference syncdispatchruntime.DomainReference
	var traceParent *string
	// The join reads sync_runs.trace_parent (CHAOS-3996): the W3C traceparent
	// the Python planner captured once when this run was planned, so every
	// dispatch across the run's lifecycle -- however many
	// dispatch/finalize/post_sync/reference_discovery cycles it takes --
	// parents its span from the same trace instead of each claim resolving
	// its own. NULL for a run planned before that column existed or with
	// tracing disabled; traceParent stays nil and the caller gets a root span.
	err := pool.QueryRow(ctx, `
SELECT sdo.org_id::text, sdo.sync_run_id::text, sr.trace_parent
FROM public.sync_dispatch_outbox sdo
JOIN public.sync_runs sr ON sr.id = sdo.sync_run_id
WHERE sdo.id = $1::uuid AND sdo.kind = $2`, outboxID, kind).Scan(&reference.OrganizationID, &reference.SyncRunID, &traceParent)
	if err != nil {
		return syncdispatchruntime.DomainReference{}, syncreconciler.ErrUnavailable
	}
	if traceParent != nil {
		reference.TraceParent = *traceParent
	}
	if _, orgErr := uuid.Parse(reference.OrganizationID); orgErr != nil {
		return syncdispatchruntime.DomainReference{}, syncreconciler.ErrUnavailable
	}
	if _, runErr := uuid.Parse(reference.SyncRunID); runErr != nil {
		return syncdispatchruntime.DomainReference{}, syncreconciler.ErrUnavailable
	}
	return reference, nil
}

// reconcilerObservationRecorder is the command-owned recorder seam. The
// sync observer loop only offers observations; this command owns lifecycle
// shutdown so its worker cannot outlive the database pools it observes.
type reconcilerObservationRecorder interface {
	syncreconciler.ObservationRecorder
	Shutdown(context.Context) error
}

// The relay's route resolver runs on the COORDINATOR pool. Every relay step
// calls DeferredKinds -> Resolve -> Inspect, which SELECTs
// public.worker_job_routes; that table is coordinator-exclusive under the
// Option B split, so on the domain pool this is an unconditional 42501 on the
// reconciler's hot path, not a rare operator error. The repository, River
// inserter, and River quiescer stay on the queue pool, which owns the outbox
// drain and the River schema.
func buildReconcilerRelay(
	coordinatorPool *pgxpool.Pool,
	domainPool *pgxpool.Pool,
	queuePool *pgxpool.Pool,
	riverSchema string,
	registry *jobruntime.Registry,
) (joboutbox.RelayStepper, error) {
	repository, err := joboutbox.NewRepository(queuePool)
	if err != nil {
		return nil, err
	}
	inserter, err := joboutbox.NewRiverInserter(queuePool, riverSchema, registry)
	if err != nil {
		return nil, err
	}
	quiescer, err := jobroute.NewPostgresRiverQuiescer(queuePool, riverSchema)
	if err != nil {
		return nil, err
	}
	routes, err := jobroute.NewController(coordinatorPool, registry, quiescer)
	if err != nil {
		return nil, err
	}
	repair, err := joboutbox.NewTerminalDeliveryRepair(queuePool, riverSchema)
	if err != nil {
		return nil, err
	}
	// The strand sweep spans TWO pools by design. Selection and rearm run on
	// the queue pool, which owns the outbox and the River schema and which
	// needs the daily-metrics and work-graph SELECT grants added alongside this
	// (internal/storage/river/migrate.go is the authority;
	// internal/storage/postgres/queue_authorization.go asserts the matching
	// posture). The execution-state read runs on the DOMAIN pool, because the
	// queue-control role must never see worker_job_runs -- the domain role
	// already holds SELECT on it, so the read adds no privilege anywhere. The
	// domain pool is reused from the reconciler's existing dependencies rather
	// than opened again. Without the queue grants every pass returns
	// joboutbox.ErrNotAuthorized rather than a silent zero.
	//
	// The stale-finalize stage (CHAOS-14090) splits the same way: its survey
	// reads river_job and runs on the QUEUE pool through the strand repair;
	// its redrive locks the run and inserts the outbox row on the DOMAIN pool
	// through the daily store below. Neither half may move: the domain role
	// has no River access, and the queue role holds no outbox INSERT and no
	// runs UPDATE (queue readiness asserts both are absent).
	strandRepair, err := joboutbox.NewStrandRepair(queuePool, domainPool, riverSchema)
	if err != nil {
		return nil, err
	}
	staleFinalize, err := newStaleFinalizeRedriver(domainPool, registry)
	if err != nil {
		return nil, err
	}
	if err := strandRepair.SetStaleFinalizeRedriver(staleFinalize); err != nil {
		return nil, err
	}
	// The relay ticks once a second because a handoff must reach River
	// promptly. The strand sweep rides that tick with no such need, so it is
	// spaced out while it finds nothing and returns to every tick the moment
	// it finds anything (CHAOS-8421). The relay's own claim is not behind this
	// wrapper and keeps its cadence.
	idleStrandRepair, err := joboutbox.NewIdleBackoffStrandRepair(
		strandRepair, joboutbox.DefaultStrandRepairIdleCeiling,
	)
	if err != nil {
		return nil, err
	}
	return joboutbox.NewRelayWithRoutesRecoveryAndStrandRepair(
		repository, inserter, routes, repair, idleStrandRepair, joboutbox.DefaultRelayConfig(),
	)
}

type reconcilerDependencies struct {
	database    reconcilerDatabase
	databaseErr error

	// logger and coordinatorRole exist only to make a coordinator_postgres
	// readiness failure explain itself (see coordinatorReady /
	// logCoordinatorPostureGaps). Neither is a DSN, host, or credential --
	// coordinatorRole is a checked-in configuration identifier, and logger is
	// the same structured logger the rest of the process already uses.
	logger          *slog.Logger
	coordinatorRole string
	// domainPosture is the cached domain_postgres check (CHAOS-6771), bound on
	// first use; nil when the database offers none (test fakes).
	domainPosture     health.CheckFunc
	domainPostureOnce sync.Once

	runtimeRegistry *jobruntime.Registry
	registryErr     error
	relayErr        error
	loop            *joboutbox.ReconcilerLoop
	loopErr         error

	syncDispatchRegistry *syncdispatchcontract.Registry
	syncRegistryErr      error
	syncRouteFence       syncroute.Checker
	syncRouteFenceErr    error
	syncObserverErr      error
	syncRecorder         reconcilerObservationRecorder
	syncRecorderErr      error
	syncLoop             *syncreconciler.Loop
	syncLoopErr          error

	// postureGuard is CHAOS-5437's posture_manifest_lockstep check + gauge.
	// nil only when dependencies.database itself is nil.
	postureGuard *postureguard.Guard
}

func configureReconcilerDependenciesWithSourcesAndLogger(
	ctx context.Context,
	cfg config.Config,
	registry *health.Registry,
	logger *slog.Logger,
	sources reconcilerDependencySources,
) ([]lifecycle.Component, error) {
	return configureReconcilerDependenciesWithActivationSourcesAndLogger(
		ctx,
		cfg,
		registry,
		logger,
		checkedInReconcilerActivation,
		sources,
	)
}

func configureReconcilerDependenciesWithActivationSourcesAndLogger(
	ctx context.Context,
	cfg config.Config,
	registry *health.Registry,
	logger *slog.Logger,
	activation reconcilerActivation,
	sources reconcilerDependencySources,
) ([]lifecycle.Component, error) {
	if registry == nil {
		return nil, dependencyUnavailable("reconciler_registry_unavailable")
	}

	dependencies := buildReconcilerDependencies(ctx, cfg, registry, logger, activation, sources)
	checks := []struct {
		name  string
		check health.CheckFunc
	}{
		{name: "domain_postgres", check: dependencies.domainReady},
		{name: "job_registry", check: dependencies.registryReady},
		{name: "queue_postgres", check: dependencies.queueReady},
		// Named separately from domain_postgres so a coordinator-role privilege
		// problem is attributable in readiness output rather than surfacing as a
		// generic domain failure.
		{name: "coordinator_postgres", check: dependencies.coordinatorReady},
		{name: "posture_manifest_lockstep", check: dependencies.postureManifestLockstepReady},
		{name: "river_schema", check: dependencies.riverSchemaReady(cfg.RiverDatabaseSchema)},
		{name: "sync_dispatch_registry", check: dependencies.syncRegistryReady},
		{name: "domain_transaction", check: dependencies.domainTransactionReady},
	}
	// If prerequisite construction failed, the existing domain/registry checks
	// already close readiness. Once fence construction was attempted, register
	// its own named check so runtime route drift remains independently visible.
	if dependencies.syncRouteFence != nil || dependencies.syncRouteFenceErr != nil {
		checks = append(checks, struct {
			name  string
			check health.CheckFunc
		}{name: "sync_dispatch_route_fence", check: dependencies.syncRouteFenceReady})
	}
	for _, check := range checks {
		if err := registry.RegisterRequired(check.name, check.check); err != nil {
			dependencies.close()
			return nil, err
		}
	}
	// CHAOS-5437: nil only when dependencies.database is nil (mirrors every
	// other database-backed metrics source here).
	if dependencies.postureGuard != nil {
		if err := registry.RegisterMetrics("posture_manifest_lockstep", dependencies.postureGuard); err != nil {
			dependencies.close()
			return nil, err
		}
	}
	if dependencies.loop == nil {
		if err := registry.RegisterRequired("reconciler_loop", dependencies.reconcilerReady); err != nil {
			dependencies.close()
			return nil, err
		}
	}
	if dependencies.syncLoop == nil {
		if err := registry.RegisterRequired("sync_dispatch_observer", dependencies.syncObserverReady); err != nil {
			dependencies.close()
			return nil, err
		}
	}
	if dependencies.database == nil || dependencies.loop == nil || dependencies.syncLoop == nil || dependencies.syncRecorder == nil {
		dependencies.close()
		return nil, nil
	}
	components := []lifecycle.Component{
		reconcilerDatabaseLifecycle{database: dependencies.database},
		dependencies.loop,
		reconcilerRecorderLifecycle{recorder: dependencies.syncRecorder},
		dependencies.syncLoop,
	}
	// domain_transaction (above) replaces the ticking execution_liveness
	// self-probe that stood here: the reconciler has no claim or work evidence to
	// prove liveness from, and a probe on the shared work pool could not tell
	// contention from a broken transaction path (CHAOS-6800). Work-pool
	// saturation is a metric plus a loud log line, never a readiness input.
	// The sampler is a component: it logs saturation on its own ticker, so the
	// warning does not depend on a metrics scrape.
	// CHAOS-10013: dispatch wakes after an expired-lease repair (LeaseRepair).
	if err := registry.RegisterMetrics("sync_dispatch_woken", syncrunrollup.DispatchWakeMetricsSource()); err != nil {
		dependencies.close()
		return nil, err
	}
	saturation := poolstat.New("reconciler_database_pool_saturation_ratio", dependencies.database.DomainPool(), logger)
	if err := registry.RegisterMetrics("reconciler_domain_pool", saturation); err != nil {
		dependencies.close()
		return nil, err
	}
	components = append(components, saturation)
	// CHAOS-14304: observe-only backfill wait gauge on the one reconciler replica. A failed setup never stops the reconciler (D6465).
	if domainPool := dependencies.database.DomainPool(); domainPool != nil {
		if waitGauge, gaugeErr := syncdispatchruntime.NewBackfillWaitSource(domainPool, synclog.New(logger)); gaugeErr != nil {
			logger.Warn("backfill wait gauge not built", "error", gaugeErr)
		} else if gaugeErr = registry.RegisterMetrics("sync_dispatch_backfill_wait", waitGauge); gaugeErr != nil {
			logger.Warn("backfill wait gauge not registered", "error", gaugeErr)
		}
	}
	return components, nil
}

func buildReconcilerDependencies(
	ctx context.Context,
	cfg config.Config,
	registry *health.Registry,
	logger *slog.Logger,
	activation reconcilerActivation,
	sources reconcilerDependencySources,
) *reconcilerDependencies {
	dependencies := &reconcilerDependencies{logger: logger, coordinatorRole: cfg.CoordinatorDatabaseRole}
	if sources.openDatabase == nil {
		dependencies.databaseErr = dependencyUnavailable("reconciler_database_source_missing")
	} else {
		dependencies.database, dependencies.databaseErr = sources.openDatabase(ctx, cfg)
		if dependencies.databaseErr != nil {
			dependencies.databaseErr = dependencyUnavailable("reconciler_database_open_failed")
			dependencies.disableDatabase()
		} else if dependencies.database != nil && schemagate.Enforce(ctx, logger, "reconciler", dependencies.database) != nil {
			dependencies.databaseErr = dependencyUnavailable("reconciler_schema_behind")
			dependencies.disableDatabase()
		}
	}
	if dependencies.database != nil {
		// CHAOS-5437: bound now, while dependencies.database is confirmed
		// non-nil -- taking a method value off a nil interface panics.
		dependencies.postureGuard = postureguard.New(
			"dev-health-reconciler", dependencies.database.PostureManifestLockstep, postgres.PostureManifestDigest(),
		)
	}
	if sources.loadRuntimeRegistry == nil || sources.contractRoot == "" {
		dependencies.registryErr = dependencyUnavailable("reconciler_job_registry_source_missing")
	} else {
		dependencies.runtimeRegistry, dependencies.registryErr = sources.loadRuntimeRegistry(sources.contractRoot)
	}
	if sources.loadSyncDispatchRegistry == nil || sources.syncDispatchContractRoot == "" {
		dependencies.syncRegistryErr = dependencyUnavailable("reconciler_sync_dispatch_registry_source_missing")
	} else {
		dependencies.syncDispatchRegistry, dependencies.syncRegistryErr = sources.loadSyncDispatchRegistry(sources.syncDispatchContractRoot)
	}
	if dependencies.databaseErr != nil || dependencies.database == nil ||
		dependencies.registryErr != nil || dependencies.runtimeRegistry == nil ||
		dependencies.syncRegistryErr != nil || dependencies.syncDispatchRegistry == nil ||
		sources.buildRelay == nil || sources.newLoop == nil ||
		sources.buildSyncRouteFence == nil ||
		(!activation.syncMutation && sources.buildSyncShadow == nil) ||
		(activation.syncMutation && sources.buildSyncMutation == nil) ||
		sources.newSyncRecorder == nil ||
		sources.newSyncLoop == nil {
		dependencies.relayErr = dependencyUnavailable("reconciler_build_sources_missing")
		dependencies.disableDatabase()
		return dependencies
	}

	relay, err := sources.buildRelay(
		dependencies.database.CoordinatorPool(),
		dependencies.database.DomainPool(),
		dependencies.database.QueuePool(),
		cfg.RiverDatabaseSchema,
		dependencies.runtimeRegistry,
	)
	if err != nil || relay == nil {
		dependencies.relayErr = dependencyUnavailable("reconciler_relay_construction_failed")
		dependencies.disableDatabase()
		return dependencies
	}
	loopConfig := joboutbox.DefaultReconcilerLoopConfig(registry)
	loopConfig.Logger = logger
	loopConfig.StartupRetryBudget = cfg.PreclaimReadinessTimeout
	loopConfig.StartupRetry = outboxStartupRetry
	loopConfig.IsTransientDial = postgres.IsTransientDialError
	loopConfig.MaskUnreachable = postgres.MaskUnreachable
	loopConfig.StartupJitter = postgres.DialRetryJitter
	if checker, ok := dependencies.database.(interface {
		RiverJobArgsIndex(context.Context) (joboutbox.RiverJobArgsIndexPosture, error)
	}); ok {
		loopConfig.RiverJobArgsIndexCheck = checker.RiverJobArgsIndex
	}
	loop, err := sources.newLoop(relay, loopConfig)
	if err != nil || loop == nil {
		dependencies.loopErr = dependencyUnavailable("reconciler_relay_loop_construction_failed")
		dependencies.disableDatabase()
		return dependencies
	}
	dependencies.loop = loop
	routeFence, err := sources.buildSyncRouteFence(routeFencePool(dependencies.database), dependencies.syncDispatchRegistry)
	if err != nil || routeFence == nil {
		dependencies.syncRouteFenceErr = dependencyUnavailable("reconciler_sync_route_fence_construction_failed")
		dependencies.disableDatabase()
		return dependencies
	}
	dependencies.syncRouteFence = routeFence
	var syncStepper syncreconciler.Stepper
	if activation.syncMutation {
		syncStepper, err = sources.buildSyncMutation(
			dependencies.database.CoordinatorPool(),
			dependencies.database.DomainPool(),
			dependencies.database.QueuePool(),
			cfg.RiverDatabaseSchema,
			dependencies.syncDispatchRegistry,
			cfg,
			registry,
		)
	} else {
		syncStepper, err = sources.buildSyncShadow(
			dependencies.database.DomainPool(),
			dependencies.syncDispatchRegistry,
		)
	}
	if err != nil || syncStepper == nil {
		dependencies.syncObserverErr = dependencyUnavailable("reconciler_sync_stepper_construction_failed")
		dependencies.disableDatabase()
		return dependencies
	}
	if logger == nil {
		dependencies.syncRecorderErr = dependencyUnavailable("reconciler_sync_recorder_logger_missing")
		dependencies.disableDatabase()
		return dependencies
	}
	recorder, err := sources.newSyncRecorder(logger)
	dependencies.syncRecorder = recorder
	if err != nil || recorder == nil {
		dependencies.syncRecorderErr = dependencyUnavailable("reconciler_sync_recorder_construction_failed")
		dependencies.disableDatabase()
		return dependencies
	}
	syncLoopConfig := syncreconciler.DefaultLoopConfig(registry)
	syncLoopConfig.StartupRetryBudget = cfg.PreclaimReadinessTimeout
	// CHAOS-4239: DefaultLoopConfig's flat 2s default suits a Stepper that is
	// genuinely one bounded call (Shadow's single indexed read). The mutation
	// pipeline is an 8-stage, 3-pool composition where each stage now carries
	// its own budget (syncreconciler.DefaultStageBudgets); the loop's outer
	// envelope is derived from that composition -- the stage budgets' sum
	// plus a fixed scheduling-overhead margin -- rather than an independently
	// chosen number, so the two cannot drift the way DefaultLoopConfig's own
	// stale doc comment already had. This deliberately sizes UP from 2s: not
	// a timeout widening in the CHAOS-4239 sense (a bigger flat guess),
	// because the inner per-stage budgets -- not this outer number -- are
	// what actually bounds and fails each stage now; this envelope is a
	// documented backstop, sized to what it wraps.
	if activation.syncMutation {
		syncLoopConfig.ObservationTimeout = syncreconciler.DefaultStageBudgets().Sum() + stageBudgetOuterEnvelopeMargin
	}
	// CHAOS-4092: --sync-observation-timeout / SYNC_OBSERVATION_TIMEOUT
	// overrides the computed default in place of a redeploy, but ONLY when
	// the operator actually set it. Config.Load never returns a zero
	// SyncObservationTimeout for this service -- durationEnv falls back to
	// config.DefaultSyncObservationTimeout (2s) whenever the env/flag is
	// unset -- so a bare "!= 0" check cannot tell "operator explicitly
	// configured this" apart from "nobody configured anything and Load's own
	// fallback fired." A codex review on CHAOS-4239 caught that gap: without
	// this check, EVERY real deployment (which always goes through
	// Config.Load, never a bare config.Config{}) silently clobbered the
	// composed syncreconciler.DefaultStageBudgets().Sum() envelope above back
	// down to the flat 2s this ticket exists to stop using -- the whole fix
	// would have shipped inert.
	//
	// SyncObservationTimeoutExplicit (populated by Config.Load from whether
	// SYNC_OBSERVATION_TIMEOUT/--sync-observation-timeout was actually
	// present -- see config.go) is the fix chris asked for over the first
	// attempt: comparing the value to config.DefaultSyncObservationTimeout
	// would have silently ignored an operator who deliberately chose exactly
	// the package default, and needed hand-updating every time that default
	// number changed. The bool has neither problem, at the cost of every
	// hand-built config.Config{} (every reconciler unit test's shape, never
	// Load's) needing to set it explicitly alongside SyncObservationTimeout
	// to exercise this path.
	if cfg.SyncObservationTimeoutExplicit {
		syncLoopConfig.ObservationTimeout = cfg.SyncObservationTimeout
		// An explicit choice below the composed envelope reproduces
		// CHAOS-4239's shared-deadline race for the stages the sum did not
		// fit; still honored (the operator gets what they asked for), but
		// not silently.
		if activation.syncMutation {
			if composed := syncreconciler.DefaultStageBudgets().Sum(); cfg.SyncObservationTimeout < composed {
				logger.Warn(
					"sync_observation_timeout is below the composed mutation-pipeline stage-budget envelope; "+
						"a stage can still trip the shared outer deadline before its own per-stage budget would "+
						"have failed it gracefully",
					"configured", cfg.SyncObservationTimeout,
					"composed_stage_budget_sum", composed,
				)
			}
		}
	}
	syncLoopConfig.Recorder = recorder
	syncLoopConfig.Logger = logger
	syncLoop, err := sources.newSyncLoop(syncStepper, syncLoopConfig)
	if err != nil || syncLoop == nil {
		dependencies.syncLoopErr = dependencyUnavailable("reconciler_sync_loop_construction_failed")
		dependencies.disableDatabase()
		return dependencies
	}
	dependencies.syncLoop = syncLoop
	return dependencies
}

func (dependencies *reconcilerDependencies) domainReady(ctx context.Context) error {
	if dependencies == nil || dependencies.databaseErr != nil || dependencies.database == nil {
		return errReconcilerDependencyUnavailable
	}
	dependencies.domainPostureOnce.Do(func() {
		if provider, ok := dependencies.database.(domainPostureCheckProvider); ok {
			dependencies.domainPosture = provider.DomainPostureCheck(dependencies.logger)
		}
	})
	domainCheck := dependencies.database.DomainReady
	if dependencies.domainPosture != nil {
		domainCheck = dependencies.domainPosture
	}
	if err := domainCheck(ctx); err != nil {
		dependencies.logDependencyCheckFailure(ctx, "domain_postgres", err)
		return dependencyCheckFailed(err)
	}
	return nil
}

// domainTransactionReady is the domain_transaction check: the database's bounded
// BEGIN/rollback on its readiness pool.
func (dependencies *reconcilerDependencies) domainTransactionReady(ctx context.Context) error {
	if dependencies == nil || dependencies.databaseErr != nil || dependencies.database == nil {
		return errReconcilerDependencyUnavailable
	}
	if err := dependencies.database.DomainTransactionReady(ctx); err != nil {
		dependencies.logDependencyCheckFailure(ctx, "domain_transaction", err)
		return dependencyCheckFailed(err)
	}
	return nil
}

func (dependencies *reconcilerDependencies) queueReady(ctx context.Context) error {
	if dependencies == nil || dependencies.databaseErr != nil || dependencies.database == nil {
		return errReconcilerDependencyUnavailable
	}
	if err := dependencies.database.QueueReady(ctx); err != nil {
		dependencies.logDependencyCheckFailure(ctx, "queue_postgres", err)
		return dependencyCheckFailed(err)
	}
	return nil
}

func (dependencies *reconcilerDependencies) coordinatorReady(ctx context.Context) error {
	if dependencies == nil || dependencies.databaseErr != nil || dependencies.database == nil {
		return errReconcilerDependencyUnavailable
	}
	if err := dependencies.database.CoordinatorReady(ctx); err != nil {
		dependencies.logDependencyCheckFailure(ctx, "coordinator_postgres", err)
		dependencies.logCoordinatorPostureGaps(ctx)
		return dependencyCheckFailed(err)
	}
	return nil
}

// postureManifestLockstepReady is CHAOS-5437's posture_manifest_lockstep
// check -- see internal/workerservice's identical check for the full
// incident this closes.
func (dependencies *reconcilerDependencies) postureManifestLockstepReady(ctx context.Context) error {
	if dependencies == nil || dependencies.databaseErr != nil || dependencies.database == nil || dependencies.postureGuard == nil {
		return errReconcilerDependencyUnavailable
	}
	if err := dependencies.postureGuard.Ready(ctx); err != nil {
		dependencies.logDependencyCheckFailure(ctx, "posture_manifest_lockstep", err)
		return dependencyCheckFailed(err)
	}
	return nil
}

// logDependencyCheckFailure is domainReady/queueReady/coordinatorReady/
// riverSchemaReady's single reporting path (CHAOS-5435), mirroring
// internal/workerservice/dependency_readiness.go's helper of the same name.
// health.Registry never surfaces a CheckFunc's returned error anywhere
// (registry.go: "Error text is deliberately never returned by the HTTP
// surface"), so before this existed a readiness refusal reached an operator
// as a bare check name with no reason. err is always this package's own
// postgres.Check*Authorization / postgres.*Ready result, which already
// documents that it never exposes catalog or driver connection material, so
// its text is safe to log directly here.
func (dependencies *reconcilerDependencies) logDependencyCheckFailure(ctx context.Context, check string, err error) {
	if dependencies == nil || dependencies.logger == nil || err == nil {
		return
	}
	dependencies.logger.Log(ctx, health.DependencyRefusalLevel(ctx), "reconciler readiness dependency check failed",
		"error_category", "dependency_unavailable",
		"check", check,
		"error", err.Error(),
	)
}

// logCoordinatorPostureGaps re-derives, in a separate best-effort diagnostic
// query, which of the coordinator role's declared requirements are currently
// unsatisfied, and logs them at ERROR. Before this existed, a
// coordinator_postgres readiness failure surfaced only as a check name at
// the /readyz HTTP surface with no reason in the process logs either --
// diagnosing CHAOS-3142's actual cause (one required table missing because
// alembic was two migrations behind head) took manually re-deriving and
// re-running postgres.CoordinatorPosture()'s table list by hand against the
// live database. This closes that gap.
//
// It never logs a DSN, host, or credential: postgres.PostureGap is built
// entirely from checked-in table/column identifiers (schema identifiers
// already committed to this repository, not connection material) and
// standard SQL privilege keywords -- see
// internal/storage/postgres/posture_diagnostics_integration_test.go's
// TestDiagnoseRolePostureNamesTheGapAndNeverLeaksConnectionMaterial, which
// renders every gap the same way this function does and asserts the
// rendered line never contains a real connection URI or password.
//
// Best-effort and silent on its own failure: losing the diagnostic must
// never turn an otherwise-handled readiness failure into a harder one, and
// this runs on every failed poll, so it must never itself become a new
// failure mode.
func (dependencies *reconcilerDependencies) logCoordinatorPostureGaps(ctx context.Context) {
	if dependencies == nil || dependencies.logger == nil || dependencies.database == nil {
		return
	}
	pool := dependencies.database.CoordinatorPool()
	if pool == nil {
		return
	}
	gaps, err := postgres.DiagnoseRolePosture(ctx, pool, dependencies.coordinatorRole, postgres.CoordinatorPosture())
	if err != nil || len(gaps) == 0 {
		return
	}
	details := make([]string, len(gaps))
	for i, gap := range gaps {
		details[i] = gap.String()
	}
	dependencies.logger.ErrorContext(ctx, "coordinator readiness posture gap",
		"check", "coordinator_postgres",
		"gaps", details,
	)
}

func (dependencies *reconcilerDependencies) registryReady(context.Context) error {
	if dependencies == nil || dependencies.registryErr != nil || dependencies.runtimeRegistry == nil {
		return errReconcilerDependencyUnavailable
	}
	return nil
}

func (dependencies *reconcilerDependencies) riverSchemaReady(schema string) health.CheckFunc {
	return func(ctx context.Context) error {
		if dependencies == nil || dependencies.databaseErr != nil || dependencies.database == nil {
			return errReconcilerDependencyUnavailable
		}
		if err := dependencies.database.RiverSchemaReady(ctx, schema); err != nil {
			dependencies.logDependencyCheckFailure(ctx, "river_schema", err)
			return dependencyCheckFailed(err)
		}
		return nil
	}
}

func (dependencies *reconcilerDependencies) reconcilerReady(context.Context) error {
	if dependencies == nil || dependencies.relayErr != nil || dependencies.loopErr != nil || dependencies.loop == nil {
		return errReconcilerDependencyUnavailable
	}
	return nil
}

func (dependencies *reconcilerDependencies) syncRegistryReady(context.Context) error {
	if dependencies == nil || dependencies.syncRegistryErr != nil || dependencies.syncDispatchRegistry == nil {
		return errReconcilerDependencyUnavailable
	}
	return nil
}

// routeFencePool is the pool the route fence reads on. The fence is a readiness input only, so it
// runs on the domain readiness pool (CHAOS-6771) and never queues behind the work pool
// (CHAOS-6934); a database that has no readiness pool (test fakes) keeps the work pool.
func routeFencePool(database reconcilerDatabase) *pgxpool.Pool {
	if provider, ok := database.(interface{ ReadinessPool() *pgxpool.Pool }); ok {
		if pool := provider.ReadinessPool(); pool != nil {
			return pool
		}
	}
	return database.DomainPool()
}

func (dependencies *reconcilerDependencies) syncRouteFenceReady(ctx context.Context) error {
	if dependencies == nil || dependencies.syncRouteFenceErr != nil || dependencies.syncRouteFence == nil {
		return errReconcilerDependencyUnavailable
	}
	if err := dependencies.syncRouteFence.Check(ctx); err != nil {
		return errReconcilerDependencyUnavailable
	}
	return nil
}

func (dependencies *reconcilerDependencies) syncObserverReady(context.Context) error {
	if dependencies == nil || dependencies.syncObserverErr != nil || dependencies.syncRecorderErr != nil || dependencies.syncLoopErr != nil || dependencies.syncLoop == nil {
		return errReconcilerDependencyUnavailable
	}
	return nil
}

func (dependencies *reconcilerDependencies) close() {
	if dependencies == nil {
		return
	}
	if dependencies.syncRecorder != nil {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), recorderCleanupTimeout)
		_ = dependencies.syncRecorder.Shutdown(cleanupCtx)
		cleanupCancel()
		dependencies.syncRecorder = nil
	}
	if dependencies.database != nil {
		dependencies.database.Close()
	}
}

func (dependencies *reconcilerDependencies) disableDatabase() {
	if dependencies == nil {
		return
	}
	dependencies.close()
	dependencies.database = nil
	if dependencies.databaseErr == nil {
		dependencies.databaseErr = dependencyUnavailable("reconciler_database_disabled_after_dependency_failure")
	}
}

type reconcilerDatabaseLifecycle struct {
	database reconcilerDatabase
}

type reconcilerRecorderLifecycle struct {
	recorder reconcilerObservationRecorder
}

func (reconcilerRecorderLifecycle) Name() string { return "sync-dispatch-observation-recorder" }

func (component reconcilerRecorderLifecycle) Start(context.Context) error {
	if component.recorder == nil {
		return errReconcilerDependencyUnavailable
	}
	return nil
}

func (component reconcilerRecorderLifecycle) Shutdown(ctx context.Context) error {
	if component.recorder == nil {
		return errReconcilerDependencyUnavailable
	}
	return component.recorder.Shutdown(ctx)
}

func (reconcilerDatabaseLifecycle) Name() string { return "postgres-runtime-pools" }

func (component reconcilerDatabaseLifecycle) Start(context.Context) error {
	if component.database == nil {
		return errReconcilerDependencyUnavailable
	}
	return nil
}

func (component reconcilerDatabaseLifecycle) Shutdown(context.Context) error {
	component.Release()
	return nil
}

// Release closes the database (its readiness checks first); the runtime calls it when it never
// started this component.
func (component reconcilerDatabaseLifecycle) Release() {
	if component.database != nil {
		component.database.Close()
	}
}

// buildUnreclaimableSweep wires the CHAOS-4005 safety net.
//
// Mode is the only knob, and it carries the whole decision:
//
//   - off     -- disabled outright;
//   - shadow  -- DEFAULT. Selects and reports what it would terminalize, and
//     writes nothing, so every deployment gets the observability
//     with no write risk and no activation step;
//   - active  -- permitted to terminalize. Setting it IS the operator's
//     declaration that no Celery consumer serves provider units
//     for this deployment.
//
// An earlier cut read EXPECTED_WORKER_GROUPS as that declaration. That was
// wrong twice over: the variable's own contract explicitly excludes the
// reconciler (deploy/kubernetes/go-workers.yaml (deleted, CHAOS-6950), above its definition), and a
// second variable asserting what the mode already asserts is the env sprawl
// CHAOS-4020 exists to remove.
//
// Rollback safety does not rest on the mode at all: the sweep reads the
// durable worker_job_routes row and declines unless River owns provider units,
// so a CUT-19 rollback is covered by mechanism rather than by an operator
// remembering to flip something back.
//
// That route row is COORDINATOR-exclusive, which is why this takes more than
// the domain pool (CHAOS-4035). An earlier cut took only the domain pool, and
// the sweep spent its entire production life answering 42501 on its first
// statement. CHAOS-4097 adds the third: proving a delivery is dead means
// reading river_job, and the River schema is granted to the QUEUE role only.
func buildUnreclaimableSweep(
	coordinatorPool *pgxpool.Pool,
	domainPool *pgxpool.Pool,
	queuePool *pgxpool.Pool,
	riverSchema string,
	cfg config.Config,
) (syncreconciler.UnreclaimableSweepStepper, error) {
	mode, err := syncreconciler.ParseSweepMode(cfg.UnreclaimableSweepMode)
	if err != nil {
		return nil, err
	}
	// The RESOLVED mode, logged once at startup.
	//
	// Until this line, the only way to learn which mode a deployment was
	// running in was to read the body of a WARN the sweep emits solely when it
	// has candidates -- so a shadow deployment with nothing stranded and an
	// active one were indistinguishable, and a deployment that had silently
	// never been configured looked exactly like one an operator had chosen
	// shadow for. Every production deployment was in that state: `rg
	// SYNC_UNRECLAIMABLE_SWEEP` over the whole repo hit only definition sites,
	// so the safety net had been observation-only since it shipped and nothing
	// said so.
	//
	// `source` distinguishes an explicit choice from the compiled default,
	// because those need different operator responses: the first is a decision
	// to re-examine, the second is a shape nobody has looked at.
	source := "default"
	if strings.TrimSpace(cfg.UnreclaimableSweepMode) != "" {
		source = "configured"
	}
	slog.Info("syncreconciler.unreclaimable_sweep_mode_resolved",
		slog.String("mode", string(mode)),
		slog.String("source", source),
	)
	if mode == syncreconciler.SweepModeOff {
		return nil, nil
	}
	return syncreconciler.NewUnreclaimableSweep(coordinatorPool, domainPool, queuePool, riverSchema, syncreconciler.UnreclaimableSweepConfig{
		Age:  syncreconciler.DefaultUnreclaimableAge,
		Idle: syncreconciler.DefaultUnreclaimableIdle,
		Mode: mode,
	})
}

// outboxStartupRetry runs the outbox loop's first step under the shared
// startup dial retry.
func outboxStartupRetry(
	ctx context.Context,
	budget time.Duration,
	seams joboutbox.StartupRetrySeams,
	step func(context.Context) error,
) error {
	return postgres.DialRetry{
		Budget:  budget,
		Now:     seams.Now,
		Sleep:   seams.Sleep,
		Jitter:  seams.Jitter,
		OnRetry: seams.OnRetry,
	}.Do(ctx, step)
}
