package workerservice

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/full-chaos/dev-health-ops/internal/chmigrate/chgate"
	"github.com/full-chaos/dev-health-ops/internal/egressguard"
	"github.com/full-chaos/dev-health-ops/internal/jobcontract"
	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/aiimpact"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily/benchmarking"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily/cicd"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily/compoundingrisk"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily/repouser"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily/reviewedges"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/finite"
	"github.com/full-chaos/dev-health-ops/internal/pgmigrate/schemagate"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/dialclass"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
	"github.com/full-chaos/dev-health-ops/internal/platform/lifecycle"
	"github.com/full-chaos/dev-health-ops/internal/platform/postureguard"
	"github.com/full-chaos/dev-health-ops/internal/platform/selfprobe"
	"github.com/full-chaos/dev-health-ops/internal/platform/version"
	"github.com/full-chaos/dev-health-ops/internal/platform/workersignals"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/providersync"
	clickhousestore "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/pgconfig"
	riverstore "github.com/full-chaos/dev-health-ops/internal/storage/river"
	"github.com/full-chaos/dev-health-ops/internal/synccoverage"
	"github.com/full-chaos/dev-health-ops/internal/syncdispatchruntime"
	"github.com/full-chaos/dev-health-ops/internal/syncrunrollup"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
)

const (
	defaultContractRoot      = "contracts/jobs/v1"
	workerFinalizationBuffer = 60 * time.Second
	// workerReleaseBuffer is the time a job cancelled at the end of the soft
	// stop has to write its release (a requeue, a failed state; each bounded at
	// 5 s) before Stop gives up on the river component. The soft stop is the
	// drain budget minus this, so River cancels job contexts while Stop is still
	// waiting. It sits INSIDE the drain budget: the 60 s finalization buffer
	// stays for the other components and the process exit (CHAOS-8783).
	workerReleaseBuffer = 30 * time.Second

	// reasonShutdownTimeoutBelowDrainBudget is the bounded reason code for a
	// --shutdown-timeout below the drain-budget floor. Named so the producer,
	// the log site, and the test assert on ONE string rather than three copies
	// of a literal that can drift apart (CHAOS-5034).
	reasonShutdownTimeoutBelowDrainBudget = "shutdown_timeout_below_drain_budget"
)

var errWorkerDependencyUnavailable = errors.New("worker readiness dependency is unavailable")

// dependencyFailure attaches a bounded reason code to the generic dependency
// sentinel. Dozens of distinct construction failures -- rescue collisions,
// drain-budget math, a missing ClickHouse URI, handler drift -- used to return
// the bare sentinel, and the shell logged only "dependency_configuration_failed",
// so an operator could not tell which knob was wrong (CHAOS-3873). The reason is
// always a compile-time constant, never interpolated input, so logging it cannot
// leak a DSN or a secret.
type dependencyFailure struct {
	reason string
}

func (failure dependencyFailure) Error() string {
	return errWorkerDependencyUnavailable.Error() + ": " + failure.reason
}

func (dependencyFailure) Unwrap() error { return errWorkerDependencyUnavailable }

// DependencyReason satisfies the shell's reason-code interface.
func (failure dependencyFailure) DependencyReason() string { return failure.reason }

func dependencyUnavailable(reason string) error { return dependencyFailure{reason: reason} }

// dependencyCheckFailed wraps a required check's own error behind the
// errWorkerDependencyUnavailable sentinel every existing caller already
// tests for with errors.Is, WITHOUT discarding the original error the way
// returning the bare sentinel used to. health.Registry never exposes a
// CheckFunc's returned error anywhere external (registry.go: "Error text is
// deliberately never returned by the HTTP surface") -- it only uses it
// in-process to decide whether the failure is a timeout
// (errors.Is(err, context.DeadlineExceeded) / context.Canceled, in
// requiredCheck.execute) before discarding it too. Returning the bare
// sentinel broke exactly that classification: a check whose own pgx call
// against a context deadline correctly returns an error unwrapping to
// context.DeadlineExceeded (verified against the real driver) was turned,
// the instant it passed through here, into an error indistinguishable from
// a genuine posture mismatch -- so every failing required check always
// looked non-retryable to preclaimReadinessComponent.Start, regardless of
// its real cause. A fleet-wide roll that pushed river_schema and
// queue_postgres past their per-check timeout together hit exactly this:
// both members actually failed with a wrapped context.DeadlineExceeded, but
// the aggregate was reported (and treated) as a genuine, non-retryable
// failure. The operator-facing log line (logDependencyCheckFailure) already
// carries the real error text; this only restores that same detail to the
// in-process return value the classifier reads.
func dependencyCheckFailed(err error) error {
	err = dialclass.MarkTransient(err)
	return fmt.Errorf("%w: %w", errWorkerDependencyUnavailable, err)
}

// preserveDependencyReason keeps an error that ALREADY names its own failing
// construction site, and only attaches fallback to one that does not.
//
// CHAOS-5034: without this, a specific cause was flattened twice on its way out.
// buildWorkerDependencies correctly recorded
// `shutdown_timeout_below_drain_budget`, then queuesReady() replaced it with the
// bare sentinel, and its caller replaced that with
// `queue_coverage_validation_failed` -- so an operator who had merely set
// --shutdown-timeout below the drain-budget floor was told the worker's queue
// COVERAGE was wrong, which is a different fault with a different fix. It cost
// an hour of diagnosis on PR #2212. Same swallowed-cause class CHAOS-4993 fixed
// one level up, and the same preserve-don't-flatten shape cmd/dev-health-
// scheduler/main.go already uses for errSchedulerActivationUnavailable.
func preserveDependencyReason(err error, fallback string) error {
	if err == nil {
		return nil
	}
	var failure dependencyFailure
	if errors.As(err, &failure) && failure.reason != "" {
		return err
	}
	return dependencyUnavailable(fallback)
}

type workerDatabase interface {
	DomainReady(context.Context) error
	QueueReady(context.Context) error
	RiverSchemaReady(context.Context, string) error
	PoolSaturation() (domain float64, queueControl float64)
	NewQueueTelemetrySampler(riverstore.QueueTelemetryConfig) (queueTelemetrySampler, error)
	// AttachPoolAcquireObserver wires worker_database_pool_acquire_seconds
	// into the domain/queue-control pools' Acquire path. It is called once
	// dependencies.metrics exists, which is after the database itself opens
	// (see NewRuntimePools's tracer freeze-at-construction constraint).
	AttachPoolAcquireObserver(postgres.PoolAcquireObserver)
	// DomainTransactionReady is a bounded BEGIN/rollback on the dedicated
	// READINESS pool (CHAOS-6818, replaces idempotency_backend and the DB
	// half of execution_liveness). It never touches the shared work pool.
	DomainTransactionReady(context.Context) error
	// PostureManifestLockstep proves (CHAOS-5437) that binaryDigest -- this
	// binary's own postgres.PostureManifestDigest() -- is no older than the
	// posture manifest go-worker-migrate most recently applied. It runs on
	// the domain pool: the manifest table is domain-role-readable only (see
	// domainPosture's worker_posture_manifest_applied entry).
	PostureManifestLockstep(ctx context.Context, binaryDigest string) (postgres.PostureManifestLockstepResult, error)
	Close()
}

type queueTelemetrySampler interface {
	Snapshot(context.Context) (riverstore.QueueTelemetrySnapshot, error)
	CheckAvailableContractVersions(context.Context) error
}

type postgresWorkerDatabase struct {
	pools       *postgres.RuntimePools
	domainRole  string
	queueRole   string
	riverSchema string

	// CHAOS-6934: queue and River-schema readiness never make a probe wait on the (2-connection)
	// queue-control work pool; see postgres.LazyProbeCheck.
	// probeOptions: RunTimeout is the probe deadline (config.HealthCheckTimeout); TTL and MaxStale
	// are the domain check's defaults.
	probeOptions postgres.PostureCheckOptions
	// postureOptions is probeOptions at the role-posture cadence: the queue and coordinator checks
	// are role-posture statements (CHAOS-6937); the River-schema check keeps the generic freshness.
	postureOptions   postgres.PostureCheckOptions
	queueProbe       postgres.LazyProbeCheck
	riverSchemaProbe postgres.LazyProbeCheck
	// postures are the cached domain posture checks handed out by DomainPostureCheck; Close seals the
	// list (a later DomainPostureCheck answers ErrUnavailable) and stops them. A second Close waits for
	// the first (closeOnce).
	posturesMu     sync.Mutex
	posturesClosed bool
	postures       []*postgres.CachedPostureCheck
	closeOnce      sync.Once
}

func (database *postgresWorkerDatabase) NewWorkerPresence(
	workerGroup string,
	queues []string,
	instanceID string,
) (*jobruntime.WorkerPresence, error) {
	if database == nil || database.pools == nil || database.pools.Domain == nil {
		return nil, errWorkerDependencyUnavailable
	}
	return jobruntime.NewWorkerPresence(database.pools.Domain, workerGroup, queues, instanceID)
}

// githubProjectsV2DurableConfigReader is deliberately narrower than
// workerDatabase: Projects v2 configuration is a startup advisory, not a
// per-claim collector dependency. Production obtains it from the domain pool
// only after CheckDomainAuthorization has proven the 0088 snapshot-table
// posture; tests can provide the same small query seam without widening roles.
type githubProjectsV2DurableConfigReader interface {
	GitHubProjectsV2Configured(context.Context) (bool, error)
}

// databaseConfigurationRejected delegates to postgres.ConfigurationRejected,
// which owns the sentinel list it classifies. It stays as a named local so the
// call site below still reads as a policy decision rather than a type check.
func databaseConfigurationRejected(err error) bool {
	return postgres.ConfigurationRejected(err)
}

func openWorkerDatabase(ctx context.Context, cfg config.Config) (workerDatabase, error) {
	runtimeConfig := pgconfig.RuntimeConfig(cfg)
	pools, err := postgres.NewRuntimePools(ctx, runtimeConfig)
	if err != nil {
		return nil, err
	}
	database := &postgresWorkerDatabase{
		pools: pools, domainRole: runtimeConfig.DomainRole, queueRole: runtimeConfig.QueueRole, riverSchema: runtimeConfig.RiverSchema,
		probeOptions:   postgres.PostureCheckOptions{RunTimeout: cfg.HealthCheckTimeout, Logger: slog.Default()},
		postureOptions: postgres.AsRolePosture(postgres.PostureCheckOptions{RunTimeout: cfg.HealthCheckTimeout, Logger: slog.Default()}),
	}
	database.warmReadinessProbes()
	return database, nil
}

// RecordedRevisions is the schema gate's read: the domain role's SELECT on
// alembic_version, on the readiness pool.
func (database *postgresWorkerDatabase) RecordedRevisions(ctx context.Context) ([]string, error) {
	if database == nil || database.pools == nil {
		return nil, &schemagate.ReadError{Class: "no_pool"}
	}
	return schemagate.PoolRecorded(ctx, database.pools.ReadinessPool())
}

func (database *postgresWorkerDatabase) DomainReady(ctx context.Context) error {
	if database == nil || database.pools == nil || database.pools.Domain == nil {
		return errWorkerDependencyUnavailable
	}
	// CHAOS-6771: on the readiness pool, never queued behind the work pool.
	return postgres.CheckDomainAuthorization(ctx, database.pools.ReadinessPool(), database.domainRole, database.riverSchema)
}

// DomainPostureCheck is DomainReady as a bounded, single-flight, cached check
// (postgres.CachedPostureCheck, CHAOS-6765) on the readiness pool. The worker
// binds it once it has a logger, so each real execution logs its duration.
func (database *postgresWorkerDatabase) DomainPostureCheck(logger *slog.Logger) health.CheckFunc {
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

// GitHubProjectsV2Configured reports whether any enabled GitHub integration
// has the durable D18 target key. Presence is intentional: an explicit empty
// list is durable configuration (and means no Projects v2 targets), while a
// malformed value is handled later as ErrInvalidConfiguration for its claim.
// This is a startup-only census, never a route/collector environment fallback.
func (database *postgresWorkerDatabase) GitHubProjectsV2Configured(ctx context.Context) (bool, error) {
	if database == nil || database.pools == nil || database.pools.Domain == nil || ctx == nil {
		return false, errWorkerDependencyUnavailable
	}
	const query = `
SELECT EXISTS (
	SELECT 1
	FROM public.integrations
	WHERE lower(provider) = 'github'
		AND is_active
		AND config::jsonb ? 'github_projects_v2'
)`
	var configured bool
	// CHAOS-6934: a readiness input, so on the domain readiness pool, never the work pool.
	if err := database.pools.ReadinessPool().QueryRow(ctx, query).Scan(&configured); err != nil {
		return false, err
	}
	return configured, nil
}

func (database *postgresWorkerDatabase) QueueReady(ctx context.Context) error {
	if database == nil || database.pools == nil || database.pools.QueueControl == nil {
		return errWorkerDependencyUnavailable
	}
	return database.queueProbe.CheckWith(ctx, "queue_postgres", database.queueRun, database.postureOptions)
}

func (database *postgresWorkerDatabase) queueRun(ctx context.Context) error {
	return postgres.CheckQueueAuthorization(ctx, database.pools.QueueControl, database.queueRole, database.riverSchema)
}

func (database *postgresWorkerDatabase) RiverSchemaReady(ctx context.Context, schema string) error {
	if database == nil || database.pools == nil || database.pools.QueueControl == nil {
		return errWorkerDependencyUnavailable
	}
	return database.riverSchemaProbe.CheckWith(ctx, "river_schema", func(ctx context.Context) error {
		_, err := riverstore.CheckSchema(ctx, database.pools.QueueControl, schema, nil)
		return err
	}, database.probeOptions)
}

// warmReadinessProbes starts the background queue and River-schema checks now, so the process
// proves its roles before its first probe (CHAOS-6934).
func (database *postgresWorkerDatabase) warmReadinessProbes() {
	database.queueProbe.Warm("queue_postgres", database.queueRun, database.postureOptions)
	database.riverSchemaProbe.Warm("river_schema", func(ctx context.Context) error {
		_, err := riverstore.CheckSchema(ctx, database.pools.QueueControl, database.riverSchema, nil)
		return err
	}, database.probeOptions)
}

func (database *postgresWorkerDatabase) PostureManifestLockstep(
	ctx context.Context, binaryDigest string,
) (postgres.PostureManifestLockstepResult, error) {
	if database == nil || database.pools == nil || database.pools.Domain == nil {
		return postgres.PostureManifestLockstepResult{}, errWorkerDependencyUnavailable
	}
	return postgres.CheckPostureManifestLockstep(ctx, database.pools.ReadinessPool(), binaryDigest)
}

func (database *postgresWorkerDatabase) PoolSaturation() (float64, float64) {
	if database == nil || database.pools == nil {
		return 0, 0
	}
	return poolSaturation(database.pools.Domain), poolSaturation(database.pools.QueueControl)
}

func (database *postgresWorkerDatabase) NewQueueTelemetrySampler(
	config riverstore.QueueTelemetryConfig,
) (queueTelemetrySampler, error) {
	if database == nil || database.pools == nil || database.pools.QueueControl == nil {
		return nil, errWorkerDependencyUnavailable
	}
	return riverstore.NewQueueTelemetrySampler(database.pools.QueueControl, config)
}

func poolSaturation(pool *pgxpool.Pool) float64 {
	if pool == nil {
		return 0
	}
	statistics := pool.Stat()
	if statistics == nil || statistics.MaxConns() <= 0 {
		return 0
	}
	return float64(statistics.AcquiredConns()) / float64(statistics.MaxConns())
}

func (database *postgresWorkerDatabase) AttachPoolAcquireObserver(observer postgres.PoolAcquireObserver) {
	if database == nil || database.pools == nil {
		return
	}
	database.pools.AttachPoolAcquireObserver(observer)
}

// DomainTransactionReady implements workerDatabase.DomainTransactionReady.
//
// CHAOS-6818: readiness is "can this replica run its own checks on its own
// probe pool", never a heuristic over contention on the shared work pool. The
// earlier idempotency_backend / execution_liveness DB probes ran on the WORK
// pool (the one PostgresIdempotency.Begin uses), so a pool fully acquired by
// claimed jobs made them queue, time out and read as a broken database; three
// review rounds found a new hole in every attempt to tell busy from broken.
// The work pool's brokenness is now judged from real work evidence instead:
// claim liveness (claim_liveness.go), where a job that fails at the idempotency
// Begin never reaches its handler and so never refreshes the queue's clock.
func (database *postgresWorkerDatabase) DomainTransactionReady(ctx context.Context) error {
	if database == nil || database.pools == nil || database.pools.ReadinessPool() == nil {
		return errWorkerDependencyUnavailable
	}
	return selfprobe.Once(ctx, selfprobe.NewPool(database.pools.ReadinessPool()))
}

// Close stops the readiness checks (each running one ends and logs first), then closes the pools
// they run on.
func (database *postgresWorkerDatabase) Close() {
	if database == nil {
		return
	}
	database.closeOnce.Do(database.close)
}

func (database *postgresWorkerDatabase) close() {
	database.posturesMu.Lock()
	database.posturesClosed = true
	postures := database.postures
	database.postures = nil
	database.posturesMu.Unlock()
	database.queueProbe.Close()
	database.riverSchemaProbe.Close()
	for _, check := range postures {
		check.Close()
	}
	if database.pools != nil {
		database.pools.Close()
	}
}

// workerFamily is everything one constructed handler family contributes to the
// process: its lifecycle component, the adapters it concretely registered, and
// the River queue budget it actually consumes. Runtime capability is only ever
// what a builder constructed here — never what a compiled list advertises.
type workerFamily struct {
	// softStop is how long the River client lets running jobs finish after the
	// stop signal before it cancels their contexts (river.Config.SoftStopTimeout).
	// It is set by composition, from the drain budget, just before the River
	// process is built; zero means "unset" and newRiverWorkerProcess refuses it,
	// because River reads a zero SoftStopTimeout as "off" -- a stop signal then
	// cancels every in-flight job at once (CHAOS-8783).
	softStop time.Duration
	handlers []jobruntime.HandlerSpec
	// dailyDrainTriggers are the daily handlers that buildDailyWorker
	// registered with the drain of the pending touched days. The wiring test
	// reads them; nothing else does.
	dailyDrainTriggers dailyDrainTriggers
	queues             []jobruntime.QueueBudget
	cleanups           []func() error
	// ownedKinds names kinds this family registers real workers for WITHOUT
	// reporting them as handler specs -- today only the sync coordinator's
	// four bridge-backed kinds (syncdispatchruntime.RegisterWorkers). Rescue
	// coverage must treat them as owned, so they have to survive composition
	// rather than being consumed by a per-family rescue call.
	ownedKinds []string
	// metricsSource holds each additional Prometheus fragment this family
	// owns (e.g. providerfoundation's dev_health_provider_* family, keyed
	// "provider_foundation"), registered with the health.Registry alongside
	// "worker_runtime" once construction finishes. Keyed by name rather than
	// a single value (CHAOS-4586): the sync coordinator family gained its
	// own fragment (dev_health_sync_run_rollup_bumped_total's syncdispatchruntime
	// path labels, keyed "sync_coordinator") alongside provider_sync's, and
	// composeWorkerFamily merges these maps rather than failing closed the
	// moment two families each own one -- see its own doc comment. Most
	// families leave this nil/empty.
	metricsSource map[string]health.MetricsSource
}

type workerFamilyBuilder func(
	config.Config,
	workerDatabase,
	*jobruntime.Registry,
	jobruntime.Observer,
	*slog.Logger,
	*river.Workers,
) (workerFamily, error)

type workerProcessBuilder func(
	config.Config,
	workerDatabase,
	*river.Workers,
	workerFamily,
	*slog.Logger,
) (lifecycle.Component, error)

type workerDependencySources struct {
	openDatabase        func(context.Context, config.Config) (workerDatabase, error)
	loadRuntimeRegistry func(string) (*jobruntime.Registry, error)
	newRiverClientID    func() string
	buildOperational    workerFamilyBuilder
	buildDaily          workerFamilyBuilder
	buildReports        func(context.Context, config.Config, workerDatabase, *jobruntime.Registry, jobruntime.Observer, *slog.Logger, *river.Workers) (workerFamily, error)
	buildProviderSync   func(context.Context, config.Config, workerDatabase, *jobruntime.Registry, jobruntime.Observer, *slog.Logger, *river.Workers) (workerFamily, error)
	// buildSyncCoordinator takes a ctx (CHAOS-4175): reference_discovery's
	// native ClickHouse readback verification made this the third ctx-taking
	// builder alongside buildReports/buildProviderSync -- the sync-dispatch
	// coordinator queue never needed ClickHouse before, so this queue's own
	// builder is now in that group instead of the ctx-less one below.
	buildSyncCoordinator func(context.Context, config.Config, workerDatabase, *jobruntime.Registry, jobruntime.Observer, *slog.Logger, *river.Workers) (workerFamily, error)
	// checkClickHouseSchema is the ClickHouse schema gate (nil = not gated): a non-nil error is a
	// ClickHouse schema behind this build.
	checkClickHouseSchema func(context.Context, config.Config) error
	buildRiverProcess     workerProcessBuilder
	buildWorkgraph        workerFamilyBuilder
	contractRoot          string
	// newClaimLiveness constructs the CHAOS-4029 claim-liveness tracker (see
	// claim_liveness.go), pre-seeded per selected queue. Injectable so a test
	// can capture the returned *claimLiveness and call SetStaleWindow on it
	// to prove staleness detection in real wall-clock time, the same reason
	// every other constructor in this struct is a field rather than a direct
	// call.
	newClaimLiveness func(time.Time, []string) *claimLiveness
}

var productionWorkerDependencySources = workerDependencySources{
	openDatabase:          openWorkerDatabase,
	checkClickHouseSchema: enforceClickHouseSchema,
	loadRuntimeRegistry:   jobruntime.Load,
	newRiverClientID:      defaultRiverClientID,
	buildOperational:      buildOperationalWorker,
	buildSyncCoordinator:  buildSyncCoordinatorWorker,
	buildDaily:            buildDailyWorker,
	buildReports:          buildReportWorker,
	buildProviderSync:     buildProviderSyncWorker,
	buildRiverProcess:     newRiverWorkerProcess,
	buildWorkgraph:        buildWorkgraphWorker,
	contractRoot:          defaultContractRoot,
	newClaimLiveness:      newClaimLiveness,
}

func defaultRiverClientID() string {
	return uuid.NewString()
}

type workerDependencies struct {
	// contractVersionsProbe answers queued_contract_versions from a background census, never making a
	// probe wait on the queue-control work pool (CHAOS-6934); contractVersionsOptions.RunTimeout is the
	// census's own bound (config.QueueTelemetryTimeout).
	contractVersionsProbe   postgres.LazyProbeCheck
	contractVersionsOptions postgres.PostureCheckOptions

	database    workerDatabase
	databaseErr error

	runtimeRegistry        *jobruntime.Registry
	registryErr            error
	startup                jobruntime.StartupSpec
	startupErr             error
	metrics                *jobruntime.MetricsCollector
	metricsErr             error
	queueTelemetry         queueTelemetrySampler
	queueTelemetryErr      error
	queueTelemetryRequired bool
	instanceID             string
	// logger is set by configureWorkerDependenciesWithSources. It exists so a
	// readiness check that HAS bounded detail can emit it: the health registry
	// reports check names only, so a refusal with no other outlet reaches an
	// operator as "failed_checks=queued_contract_versions" and nothing more.
	logger *slog.Logger
	// unsupportedContractsMu guards the last reported offender set. Readiness
	// is re-evaluated on EVERY /readyz probe and /metrics scrape, and a
	// failing check does not stop an already-running process, so logging on
	// each evaluation would turn one persistent incompatible row into
	// probe-rate ERROR on every replica. Report a transition, not a state.
	unsupportedContractsMu       sync.Mutex
	reportedUnsupportedContracts string
	shutdownGrace                time.Duration
	workerDrainBudget            time.Duration
	workerSoftStop               time.Duration
	// longestQueueTimeout and requiredShutdownGrace are the two numbers that
	// decide the drain-budget contract. They are recorded even when the contract
	// PASSES, because buildWorkerDependencies has no logger (it is assigned by
	// its caller on the next line) -- so the failure cannot be reported where it
	// is detected, and the caller needs the operands to say anything useful
	// beyond a reason code. See CHAOS-5034.
	longestQueueTimeout   time.Duration
	requiredShutdownGrace time.Duration
	workerGroup           string
	// postureGuard is CHAOS-5437's posture_manifest_lockstep check + gauge.
	// nil only when dependencies.database itself is nil (no DSN configured);
	// postureManifestLockstepReady reports unavailable in that case, exactly
	// like every other database-backed check here.
	postureGuard *postureguard.Guard
	// domainPosture is the cached domain_postgres check (CHAOS-6771), bound on
	// first use because the logger is assigned after construction. nil when the
	// database offers none (test fakes), in which case domainReady calls the
	// database directly as before.
	domainPosture     health.CheckFunc
	domainPostureOnce sync.Once
}

// domainPostureCheckProvider is the optional capability a workerDatabase has
// when it can hand out the cached domain posture check.
type domainPostureCheckProvider interface {
	DomainPostureCheck(logger *slog.Logger) health.CheckFunc
}

type preclaimReadinessComponent struct {
	registry *health.Registry
	logger   *slog.Logger
	// budget is the total wall-clock time Start spends retrying a readiness
	// check that keeps timing out before it gives up and returns an error.
	// Zero (the value every hand-built test fixture below leaves it at)
	// means no retry at all: the first evaluation is final, exactly like
	// this component behaved before retrying existed. Production
	// construction always supplies cfg.PreclaimReadinessTimeout.
	budget time.Duration
	// now and sleep are overridden by tests so the retry loop can be driven
	// deterministically without real wall-clock waits. Left nil, Start uses
	// time.Now and a context-aware time.Sleep.
	now    func() time.Time
	sleep  func(context.Context, time.Duration)
	jitter func(time.Duration) time.Duration
	// claim is the same execution_liveness claim tracker registered as part
	// of component.registry's checks. Start calls claim.markRuntimeLive on
	// it the instant readiness actually passes, so claimLivenessReady stops
	// treating a backlogged-but-unclaimed queue as merely "preclaim has not
	// finished yet" and starts enforcing its normal staleness contract, the
	// moment River is actually about to start claiming. nil in every
	// hand-built test fixture that does not exercise execution_liveness.
	claim *claimLiveness
}

func (preclaimReadinessComponent) Name() string { return "preclaim-readiness" }

// Start evaluates required checks and, while every failure is one that timed
// out rather than one that ran to completion and reported a real problem,
// keeps retrying with backoff until either the checks pass or the retry
// budget is spent. A roll storm that starts every replica of every worker
// group at once can push Postgres and its pooler past the per-check timeout
// for as long as it takes the burst of new connections to settle -- that is
// not a broken dependency, and treating it as one turns an ordinary rollout
// into a crash loop. A check that runs to completion and reports a genuine
// problem (wrong credentials, a posture mismatch) answers quickly and is
// never confused for a timeout, so that case still exits on the first
// attempt exactly as before.
func (component preclaimReadinessComponent) Start(ctx context.Context) error {
	if component.registry == nil {
		return errWorkerDependencyUnavailable
	}
	var latest health.Readiness
	err := postgres.DialRetry{
		Budget: component.budget, Now: component.now, Sleep: component.sleep, Jitter: component.jitter,
		Retryable: func(error) bool { return preclaimReadinessRetryable(latest) },
		OnRetry: func(attempt int, elapsed, wait time.Duration) {
			component.logRetry(ctx, latest, attempt, elapsed, wait)
		},
		OnGiveUp: func(attempt int, elapsed time.Duration, budgetExhausted bool) {
			reason := "dependency_check_failed"
			if budgetExhausted {
				reason = "retry_budget_exhausted"
			}
			component.logRefusal(ctx, latest, reason, attempt, elapsed)
		},
	}.Do(ctx, func(ctx context.Context) error {
		latest = component.registry.CheckRequired(ctx)
		if latest.Ready {
			return nil
		}
		return errWorkerDependencyUnavailable
	})
	if err != nil {
		return errWorkerDependencyUnavailable
	}
	if component.claim != nil {
		component.claim.markRuntimeLive()
	}
	return nil
}

// preclaimReadinessRetryable reports whether every currently failing check
// is failing only because it timed out. A single check that ran to
// completion and reported a real error is a genuine, non-transient failure
// (wrong credentials, a posture mismatch) that waiting out will not clear, so
// it is not retryable even alongside other checks that are merely slow right
// now.
func preclaimReadinessRetryable(readiness health.Readiness) bool {
	if readiness.Ready || len(readiness.Checks) == 0 {
		return false
	}
	for _, status := range readiness.Checks {
		if status.Failed && !status.TimedOut && !status.Transient {
			return false
		}
	}
	return true
}

// logRefusal reports the terminal (non-retrying) failure of preclaim
// readiness: either a genuine check failure, or a retryable one whose budget
// ran out. A preclaim failure aborts Start, so the shell exits 1 and the
// process is restarted -- and the readiness detail that would explain why is
// only reachable on the operator HTTP surface, which this process never
// lives long enough to serve. Without this line the whole crash loop reports
// nothing but the shell's generic "runtime_failure" category.
//
// Check names are bounded compile-time constants registered by this package,
// and Registry.CheckRequired returns names only -- never a dependency error
// string that could carry a DSN or credential -- so this is the same
// disclosure the /readyz surface already makes, on the one path that cannot
// reach it. Joined the way every other multi-valued worker startup attribute
// is (see the "queues" attribute).
func (component preclaimReadinessComponent) logRefusal(
	ctx context.Context, latest health.Readiness, reason string, attempt int, elapsed time.Duration,
) {
	if component.logger == nil {
		return
	}
	component.logger.ErrorContext(
		ctx,
		"preclaim readiness refused",
		"error_category", "dependency_unavailable",
		"failed_checks", strings.Join(latest.Failed, ","),
		"failed_causes", failedCauses(latest),
		"reason", reason,
		"attempts", attempt,
		"elapsed", elapsed.String(),
	)
}

// logRetry reports one non-terminal attempt: the failing checks all timed
// out and the retry budget is not yet spent, so Start is about to wait and
// try again. Logged at warn, not error, because this is the expected shape
// of a roll storm, not a failure an operator needs to act on unless it keeps
// recurring until the budget is exhausted (see logRefusal above).
func (component preclaimReadinessComponent) logRetry(
	ctx context.Context, latest health.Readiness, attempt int, elapsed, wait time.Duration,
) {
	if component.logger == nil {
		return
	}
	component.logger.WarnContext(
		ctx,
		"preclaim readiness timed out, retrying",
		"error_category", "dependency_unavailable",
		"failed_checks", strings.Join(latest.Failed, ","),
		"failed_causes", failedCauses(latest),
		"attempt", attempt,
		"elapsed", elapsed.String(),
		"retry_in", wait.String(),
	)
}

// failedCauses names each failed check with its bounded failure class ("name=timeout"), sorted by
// check name: the readiness detail an exit needs when the HTTP surface that would show it is never
// served (CHAOS-6955). At rev 191 the refusal named four failed checks and nothing said which of them
// had failed as a hard error rather than a timeout -- the only reason preclaim-readiness exits on
// attempt 1 instead of retrying.
func failedCauses(readiness health.Readiness) string {
	causes := make([]string, 0, len(readiness.Checks))
	for _, check := range readiness.Checks {
		if check.Failed {
			causes = append(causes, check.Name+"="+check.Cause)
		}
	}
	return strings.Join(causes, ",")
}

func (preclaimReadinessComponent) Shutdown(context.Context) error { return nil }

type workerProcessComponent struct {
	components []lifecycle.Component
	budget     time.Duration
	// grace is the shutdown timeout the composition settled on (the configured
	// one, or the one derived from the selected queues when the flag is unset).
	// The lifecycle runtime is built from it (platform/shell.RuntimeShutdownTimeout).
	grace    time.Duration
	presence workerPresenceLifecycle
	// startBudget bounds how long Start retries the presence insert while the
	// domain endpoint is transiently unreachable; zero means no retry.
	startBudget time.Duration
	logger      *slog.Logger
	now         func() time.Time
	sleep       func(context.Context, time.Duration)
	jitter      func(time.Duration) time.Duration
}

type workerPresenceLifecycle interface {
	Start(context.Context) error
	BeginDrain(context.Context) error
	Shutdown(context.Context) error
	Errors() <-chan error
}

func (workerProcessComponent) Name() string                            { return "river-workers" }
func (component workerProcessComponent) ShutdownBudget() time.Duration { return component.budget }

// RequiredShutdownTimeout implements lifecycle.ShutdownTimeoutSource.
func (component workerProcessComponent) RequiredShutdownTimeout() time.Duration {
	return component.grace
}
func (component workerProcessComponent) Errors() <-chan error {
	if component.presence == nil {
		return nil
	}
	return component.presence.Errors()
}

func (component workerProcessComponent) Start(ctx context.Context) error {
	if component.presence != nil {
		if err := retryPresenceStart(ctx, component, component.presence.Start); err != nil {
			return postgres.MaskUnreachable(err)
		}
	}
	started := make([]lifecycle.Component, 0, len(component.components))
	for _, child := range component.components {
		if err := child.Start(ctx); err != nil {
			rollbackCtx := context.WithoutCancel(ctx)
			if component.budget > 0 {
				var rollbackCancel context.CancelFunc
				rollbackCtx, rollbackCancel = context.WithTimeout(rollbackCtx, component.budget)
				defer rollbackCancel()
			}
			var rollback []error
			for index := len(started) - 1; index >= 0; index-- {
				if stopErr := started[index].Shutdown(rollbackCtx); stopErr != nil {
					rollback = append(rollback, postgres.MaskUnreachable(stopErr))
				}
			}
			if component.presence != nil {
				if stopErr := component.presence.Shutdown(rollbackCtx); stopErr != nil {
					rollback = append(rollback, postgres.MaskUnreachable(stopErr))
				}
			}
			return errors.Join(postgres.MaskUnreachable(err), errors.Join(rollback...))
		}
		started = append(started, child)
	}
	return nil
}

func (component workerProcessComponent) Shutdown(ctx context.Context) error {
	var shutdownErrors []error
	if component.presence != nil {
		if err := component.presence.BeginDrain(ctx); err != nil {
			shutdownErrors = append(shutdownErrors, err)
		}
	}
	results := make(chan error, len(component.components))
	for _, child := range component.components {
		go func(child lifecycle.Component) { results <- child.Shutdown(ctx) }(child)
	}
	for range component.components {
		if err := <-results; err != nil {
			shutdownErrors = append(shutdownErrors, err)
		}
	}
	if component.presence != nil {
		if err := component.presence.Shutdown(ctx); err != nil {
			shutdownErrors = append(shutdownErrors, err)
		}
	}
	return errors.Join(shutdownErrors...)
}

func configureWorkerDependencies(
	ctx context.Context,
	cfg config.Config,
	registry *health.Registry,
) ([]lifecycle.Component, error) {
	return configureWorkerDependenciesWithLogger(ctx, cfg, registry, slog.Default())
}

func configureWorkerDependenciesWithLogger(
	ctx context.Context,
	cfg config.Config,
	registry *health.Registry,
	logger *slog.Logger,
) ([]lifecycle.Component, error) {
	egressguard.LoadAllowList()
	return configureWorkerDependenciesWithSources(
		ctx,
		cfg,
		registry,
		productionWorkerDependencySources,
		logger,
	)
}

func configureWorkerDependenciesWithSources(
	ctx context.Context,
	cfg config.Config,
	registry *health.Registry,
	sources workerDependencySources,
	loggers ...*slog.Logger,
) ([]lifecycle.Component, error) {
	logger := slog.Default()
	if len(loggers) > 0 && loggers[0] != nil {
		logger = loggers[0]
	}
	dependencies := buildWorkerDependencies(ctx, cfg, sources)
	dependencies.logger = logger
	cfg.WorkerInstanceID = dependencies.instanceID
	if registry == nil {
		dependencies.close()
		return nil, errWorkerDependencyUnavailable
	}
	if dependencies.metricsErr != nil || dependencies.metrics == nil {
		dependencies.close()
		return nil, dependencyUnavailable("worker_metrics_unavailable")
	}
	if err := registry.RegisterMetrics("worker_runtime", workerMetricsSource{
		collector:              dependencies.metrics,
		database:               dependencies.database,
		queueTelemetry:         dependencies.queueTelemetry,
		queueTelemetryRequired: dependencies.queueTelemetryRequired,
	}); err != nil {
		dependencies.close()
		return nil, err
	}
	// CHAOS-4308: synccoverage.ScopeIntentMetrics is a process-wide singleton
	// (internal/synccoverage/metrics.go) incremented by every worker group
	// that runs the coverage queue (repository.go's observeExcluded, hit by
	// KindSyncCoverageRefresh -- go-worker-ops in production), but its doc
	// comment's own instruction -- "Register it on a binary's health
	// registry with RegisterMetrics to expose it" -- had never been followed
	// by any cmd/ binary. Registered here, once, on every worker group's
	// registry rather than only inside the coverage-queue composition
	// branch, so the family name is always present (reading zero on groups
	// that never touch the coverage queue) instead of only existing on
	// scrapes lucky enough to hit an ops-group replica.
	if err := registry.RegisterMetrics("sync_coverage_scope_intent", synccoverage.ScopeIntentMetricsSource()); err != nil {
		dependencies.close()
		return nil, err
	}
	// CHAOS-4341: process-wide singleton, registered unconditionally like
	// sync_coverage_scope_intent above -- repo_user_commit's native writer
	// increments it on every WriteResult call regardless of which worker
	// group actually runs the metricsQueue, so the series is always present
	// (reading zero on groups that never touch it) instead of only existing
	// on scrapes lucky enough to hit a go-worker-heavy replica.
	if err := registry.RegisterMetrics("repo_user_commit_writer", repouser.RowsWrittenMetricsSource()); err != nil {
		dependencies.close()
		return nil, err
	}
	// CHAOS-4292: same process-wide-singleton-needs-registration shape as
	// repo_user_commit_writer above -- cicd's native writer increments it on
	// every WriteResult call regardless of which worker group runs the
	// metricsQueue.
	if err := registry.RegisterMetrics("cicd_writer", cicd.RowsWrittenMetricsSource()); err != nil {
		dependencies.close()
		return nil, err
	}
	// CHAOS-4287: same process-wide-singleton-needs-registration shape as
	// cicd_writer above. Found by codex r1 on #2230: the metric source existed
	// and the writer incremented it, but nothing registered it -- so
	// dev_health_compounding_risk_rows_written_total was never exposed by the
	// health registry and the counter incremented into nothing. A writer metric
	// that is defined, incremented, and unregistered is indistinguishable at the
	// scrape from a writer that never ran.
	if err := registry.RegisterMetrics("compounding_risk_writer", compoundingrisk.RowsWrittenMetricsSource()); err != nil {
		dependencies.close()
		return nil, err
	}
	// CHAOS-4279: same shape again. NOT found by a codex round -- found by
	// TestEveryWriterMetricsSourceIsRegistered, the class guard added for
	// compounding_risk, the first time it ran on a branch containing this
	// family. That is the argument for writing the guard class-wide rather
	// than asserting the one writer a reviewer happened to name.
	if err := registry.RegisterMetrics("review_edges_writer", reviewedges.RowsWrittenMetricsSource()); err != nil {
		dependencies.close()
		return nil, err
	}
	// CHAOS-4288: the third instance of this class, found by codex r1 on #2235
	// and independently by TestEveryWriterMetricsSourceIsRegistered the moment
	// that guard reached a branch containing this family.
	if err := registry.RegisterMetrics("benchmarking_writer", benchmarking.RowsWrittenMetricsSource()); err != nil {
		dependencies.close()
		return nil, err
	}
	// CHAOS-4280 (codex round chaos-4280-r1, finding 5): same process-wide-
	// singleton-needs-registration shape as cicd_writer above -- ai_impact's
	// native executor increments this whenever a partition's commit linkage
	// is unavailable, regardless of which worker group runs the metricsQueue.
	if err := registry.RegisterMetrics("ai_impact_linkage", aiimpact.LinkageMetricsSource()); err != nil {
		dependencies.close()
		return nil, err
	}
	// CHAOS-4393: same process-wide-singleton-needs-registration shape as
	// CHAOS-4308 above -- register here so the family name is always present.
	if err := registry.RegisterMetrics("sync_coverage_folded_key_resolution", synccoverage.FoldedKeyResolutionMetricsSource()); err != nil {
		dependencies.close()
		return nil, err
	}
	// CHAOS-14298: same registration shape; backfill jobs a coverage build could not read units for.
	if err := registry.RegisterMetrics("sync_coverage_backfill_resolution", synccoverage.BackfillResolutionMetricsSource()); err != nil {
		dependencies.close()
		return nil, err
	}
	// CHAOS-4806 (ruling R73): same process-wide-singleton-needs-registration
	// shape as the writer counters above -- internal/jobs/metrics/finite is
	// the ONE non-finite-value write boundary every metric writer and
	// serializer routes through; register it here so a NaN/+-Inf trip is
	// always observable at the scrape, never only inferable from a swallowed
	// NULL.
	if err := registry.RegisterMetrics("metrics_finite_boundary", finite.MetricsSource()); err != nil {
		dependencies.close()
		return nil, err
	}
	// CHAOS-4586 (codex round 1, P1): dev_health_sync_run_rollup_bumped_total
	// is a process-wide singleton for the SAME reason as the two above --
	// but ALSO because it must not be a per-family field on
	// providerfoundation.Metrics: buildProviderSyncWorker and
	// buildSyncCoordinatorWorker each construct their own Metrics instance,
	// so a worker group running both queues would otherwise register this
	// metric name TWICE, which most Prometheus parsers reject outright as a
	// malformed scrape (duplicate HELP/TYPE for one metric name), not just a
	// duplicate series. Registered here, once, unconditionally.
	if err := registry.RegisterMetrics("sync_run_rollup_bumped", providerfoundation.SyncRunRollupBumpedMetricsSource()); err != nil {
		dependencies.close()
		return nil, err
	}
	// CHAOS-10013: dispatch wakes on a unit's terminal commit (providersync),
	// process-wide for the same one-HELP/TYPE reason, registered once.
	if err := registry.RegisterMetrics("sync_dispatch_woken", syncrunrollup.DispatchWakeMetricsSource()); err != nil {
		dependencies.close()
		return nil, err
	}
	// CHAOS-6920: the worker presence heartbeat, dispatch advisory-lock wait and provider sync
	// lease renewal failure counters, written on every scrape from a closed vocabulary INCLUDING
	// the zeros: a counter that has never incremented is absent, so the rev 189 prod sampler could
	// not tell a clean window from "not exposed". A process-wide singleton for the reason above
	// (one HELP/TYPE per name however many component families this process runs), registered here,
	// once, unconditionally.
	if err := registry.RegisterMetrics("worker_signals", workersignals.MetricsSource()); err != nil {
		dependencies.close()
		return nil, err
	}
	// CHAOS-5437: nil only when no database DSN is configured (mirrors every
	// other database-backed metrics source here); registering a nil *Guard
	// as a health.MetricsSource would pass RegisterMetrics's own nil check
	// (a nil pointer boxed in a non-nil interface) and then panic the first
	// time it is scraped.
	if dependencies.postureGuard != nil {
		if err := registry.RegisterMetrics("posture_manifest_lockstep", dependencies.postureGuard); err != nil {
			dependencies.close()
			return nil, err
		}
	}
	// worker_database_pool_acquire_seconds needs the collector, which is why
	// this happens here rather than at pool construction: NewRuntimePools
	// freezes its pgxpool tracer before dependencies.metrics exists.
	if dependencies.database != nil {
		dependencies.database.AttachPoolAcquireObserver(dependencies.metrics)
	}
	providerRuntimeConstructed := false
	// claim (CHAOS-4029, codex round 1) is the real-claim-path half of
	// execution_liveness -- see claim_liveness.go's package doc. Declared
	// here, before the checks slice, so it is available whether or not
	// database construction later succeeds. sources.newClaimLiveness seeds
	// the clock to now rather than the zero value: claimLivenessReady is
	// evaluated by preclaim-readiness BEFORE the River client ever starts,
	// so a zero seed would fail closed forever on any restart with
	// pre-existing queue backlog -- exactly the deadlock a live rebuild
	// against the shared stack surfaced during this ticket's own
	// development. See newClaimLiveness's doc comment for the full
	// reasoning. Injectable (rather than a direct call) so a test can
	// capture the returned pointer and shrink its staleness window.
	newClaim := sources.newClaimLiveness
	if newClaim == nil {
		newClaim = newClaimLiveness
	}
	claim := newClaim(time.Now(), cfg.Queues)
	checks := []struct {
		name  string
		check health.CheckFunc
	}{
		{name: "domain_postgres", check: dependencies.domainReady},
		{name: "github_projects_v2_startup_config", check: githubProjectsV2StartupReadiness(dependencies.database, logger)},
		{name: "job_registry", check: dependencies.jobRegistryReady},
		{name: "queue_completeness", check: dependencies.queuesReady},
		{name: "provider_route_switches", check: providerRouteSwitchesReady(cfg, &providerRuntimeConstructed)},
		{name: "queued_contract_versions", check: dependencies.queuedContractVersionsReady},
		{name: "queue_control_config", check: dependencies.queueControlConfigReady},
		{name: "queue_postgres", check: dependencies.queueReady},
		{name: "posture_manifest_lockstep", check: dependencies.postureManifestLockstepReady},
		{name: "river_schema", check: dependencies.riverSchemaReady(cfg.RiverDatabaseSchema)},
		// domain_transaction (CHAOS-6818, replaces idempotency_backend): a
		// bounded BEGIN/rollback on the dedicated READINESS pool, checked
		// synchronously on every poll, like domain_postgres and
		// posture_manifest_lockstep. domain_postgres proves the role HOLDS the
		// right grants; this proves a transaction can be opened on the process's
		// own probe pool right now. It never touches the shared WORK pool:
		// whether that pool is fully acquired is contention, exposed as
		// worker_database_pool_saturation_ratio, not health.
		{name: "domain_transaction", check: dependencies.domainTransactionReady},
		// execution_liveness (CHAOS-4029, CHAOS-6818): real WORK evidence only.
		// claimLivenessReady: a real job actually reached its handler recently,
		// OR every selected queue is confirmed empty right now, OR every running
		// slot of a full queue is inside a handler (long work). The ticking DB
		// self-probe on the work pool that used to be the first half is removed:
		// a probe cannot tell "the work pool is busy" from "the work pool is
		// broken". Brokenness is evidence from the work itself: a job that fails
		// or stalls at the idempotency Begin (a stale or recreated pooler, the
		// 2026-08-20 incident) never reaches its handler, so a queue with
		// available jobs and no handler invocation inside the staleness window
		// turns this red, and so does a slot that stays stuck before its handler
		// with no handler activity on the queue even when nothing is waiting
		// behind it -- counted by the only signal that cannot be faked by a
		// probe.
		{name: "execution_liveness", check: dependencies.claimLivenessReady(claim)},
	}
	for _, check := range checks {
		if err := registry.RegisterRequired(check.name, check.check); err != nil {
			dependencies.close()
			return nil, err
		}
	}
	// Report a startup-contract violation HERE, not only from the composition
	// failure path below (codex r1 P1). The no-database branch that follows is a
	// deliberate live-but-unready return, so a worker configured with BOTH an
	// invalid --shutdown-timeout and no database returned success, zero
	// components, and logged nothing at all -- the reason was recorded on the
	// struct and never reached anyone. Readiness surfaces check NAMES only, so
	// without this line that operator has no reason code and no operands.
	// logStartupContractFailure ignores every non-shutdown reason, so this is a
	// no-op on all other paths.
	dependencies.logStartupContractFailure(dependencies.startupErr)
	if dependencies.database == nil {
		if dependencies.databaseErr != nil && !databaseConfigurationRejected(dependencies.databaseErr) {
			// A DSN that was supplied but could not be opened used to return
			// nil, nil: the shell started with no components, readiness failed
			// forever, and nothing terminated the process -- an alive-but-unready
			// zombie instead of an attributable crash-loop (CHAOS-3873).
			dependencies.close()
			var failure dependencyFailure
			if errors.As(dependencies.databaseErr, &failure) {
				return nil, failure
			}
			return nil, dependencyUnavailable("worker_database_open_failed")
		}
		dependencies.logDatabaseConfigurationRefused(dependencies.databaseErr)
		// A rejected or absent DSN configuration stays live and unready on
		// purpose, so an operator can scrape readiness and see exactly which
		// check names failed rather than reading a crash loop.
		return nil, nil
	}
	components := []lifecycle.Component{workerDatabaseLifecycle{
		database: dependencies.database, contractVersions: &dependencies.contractVersionsProbe,
	}}
	// Native replacement for the monitor-queue-depths Beat task. It reads the
	// same River telemetry the readiness and metrics paths use, so queue depth
	// and age come from the authoritative queue-control tables.
	if monitor := newQueueHealthMonitor(dependencies.queueTelemetry, logger); monitor != nil {
		components = append(components, monitor)
	}
	// Native replacement for the deleted Beat task
	// dispatch_external_ingest_recompute_bridge (CHAOS-5296). It reads the
	// external-ingest recompute rows the stream runner writes and republishes
	// them as ordinary daily-metrics and investment handoffs. Hosted here, not
	// in the stream runner, because the enqueue seams it needs (the job
	// registry, the daily store/publisher, the work-graph request writer) exist
	// only in this process.
	drain, drainErr := newExternalRecomputeDrain(
		dependencies.database, dependencies.runtimeRegistry, logger,
	)
	if drainErr != nil {
		dependencies.close()
		return nil, dependencyUnavailable("external_recompute_drain_unavailable")
	}
	if drain != nil {
		components = append(components, drain)
	}
	// The worker half of the admin cancel routes' hand-off (CHAOS-10014): it closes the cancel requests the api role
	// inserts. A drain that cannot be built fails startup, as the recompute drain above does.
	cancelDrain, cancelDrainErr := newSyncRunCancelDrain(dependencies.database, logger)
	if cancelDrainErr != nil {
		dependencies.close()
		return nil, dependencyUnavailable("sync_run_cancel_drain_unavailable")
	}
	if cancelDrain != nil {
		components = append(components, cancelDrain)
	}
	workers := river.NewWorkers()
	// claimLivenessObserver taps HandlerInvoked (and its pair HandlerReturned) so execution_liveness's claim
	// half (claim_liveness.go) sees every REAL job this process's handlers
	// execute, across every constructed family -- the same shared observer
	// every family builder below receives. It embeds the CONCRETE
	// *jobruntime.MetricsCollector (not the Observer interface) specifically
	// so every existing optional type assertion against the observer
	// (daily.go, operational.go, provider_sync.go, sync_dispatch.go,
	// workgraph.go) keeps matching -- see claimLivenessObserver's doc
	// comment for the round-2 codex finding this fixes.
	observer := claimLivenessObserver{MetricsCollector: dependencies.metrics, liveness: claim}
	active, composeErr := composeSelectedWorkerFamilies(
		ctx, cfg, dependencies.database, dependencies.runtimeRegistry,
		observer, logger, workers, sources,
	)
	if composeErr != nil {
		// CHAOS-4993: dependencyUnavailable's reason string is the only thing
		// the caller's structured log sees -- the underlying composeErr (the
		// actual family builder failure: a bad DSN, a schema mismatch, a
		// duplicate queue claim) was silently discarded here, leaving an
		// operator with "worker_family_composition_failed" and nothing else
		// to diagnose from. Logging it is not a fix for the swallow itself
		// (dependencyFailure still carries no cause), just the minimum needed
		// to see the real reason without attaching a debugger.
		logger.Error("worker family composition failed", "error", composeErr)
		dependencies.close()
		// A THIRD masking site (CHAOS-5034, found by the configure-level test
		// codex r1 asked for). buildWorkerDependencies returns EARLY when the
		// startup contract is violated, so `dependencies` is half-built and
		// composition then fails for a downstream reason -- which was reported
		// as `worker_family_composition_failed`, hiding the real cause after
		// queuesReady() and the coverage relabel had already been fixed. When the
		// contract was already violated, this composition error is a SYMPTOM of
		// that, not an independent fault.
		//
		// Reported here rather than by refusing before composition: a missing
		// contract artifact must stay live-but-unready with a nil error
		// (TestMissingContractArtifactsFailRegistryAndQueueChecks), and an early
		// refusal turned that documented behaviour into a hard failure.
		// Only a NAMED startupErr may displace the composition reason (codex r2
		// P1). startupErr is NOT exclusive to the drain-budget contract: it is
		// also set to the BARE sentinel, carrying no reason at all, for faults
		// unrelated to it -- an absent River client-ID source and out-of-range
		// queue concurrency among them, six sites in total. Treating "non-nil"
		// as "contract failure" made preserveDependencyReason attach
		// `worker_startup_contract_failed` to those and hide the real composeErr.
		//
		// That is WORSE than the defect this PR fixes, not a variant of it: the
		// original was vague, this was confidently wrong, and a confident wrong
		// reason sends an operator somewhere specific and false. A bare sentinel
		// names nothing, so composeErr -- which is specific, and is logged just
		// above -- is the better report.
		var namedStartup dependencyFailure
		if errors.As(dependencies.startupErr, &namedStartup) && namedStartup.reason != "" {
			return nil, dependencies.startupErr
		}
		// CHAOS-5384 (codex r1 F1): composeErr can ALREADY name its own specific
		// cause (e.g. a family builder's own dependencyFailure, such as
		// operational_http_dispatcher_misconfigured) -- preserveDependencyReason
		// keeps that instead of flattening every composition failure to the same
		// bare "worker_family_composition_failed" reason, the same
		// preserve-don't-flatten shape CHAOS-5034 already applies just above for
		// startupErr.
		return nil, preserveDependencyReason(composeErr, "worker_family_composition_failed")
	}
	for name, source := range active.metricsSource {
		if err := registry.RegisterMetrics(name, source); err != nil {
			_ = closeWorkerFamily(active)
			dependencies.close()
			return nil, err
		}
	}
	for _, handler := range active.handlers {
		if handler.Kind == jobcontract.KindSyncProviderUnit {
			providerRuntimeConstructed = true
		}
	}
	// Constructed capability is the only capability. Publish it before the
	// readiness gate opens so exact startup validation sees what this binary
	// actually built, then refuse to start when it does not cover the queues.
	dependencies.startup.Handlers = active.handlers
	dependencies.startup.Queues = active.queues
	if len(active.handlers) > 0 || len(active.queues) > 0 {
		if err := dependencies.queuesReady(ctx); err != nil {
			// queuesReady now names its own fault; do not overwrite it with the
			// coverage reason, which is only one of the faults it can report
			// (CHAOS-5034). No logStartupContractFailure call here: every
			// startupErr is already known before the earlier call site above
			// (buildWorkerDependencies runs before the logger is assigned), so a
			// second call would emit the SAME line twice for one failure.
			//
			// CORRECTION (codex r3 P2). An earlier version of this comment claimed
			// this line could only ever see the coverage reason, because reaching
			// it means composition succeeded. That reasoning was WRONG:
			// buildWorkerDependencies records a contract violation and returns
			// early, but the registry and descriptors are already populated by
			// then, so a worker whose families compose cleanly can still arrive
			// here with a NAMED startupErr. This guard is therefore
			// LOAD-BEARING, not decorative -- without it such a worker is told
			// its queue coverage is wrong.
			//
			// It is also UNCOVERED: the coverage profile reports this line `1 0`
			// across the whole suite, and mutating it back to the unconditional
			// relabel leaves every test green. Reaching it requires composition
			// to succeed AND an executable handler to survive AND the contract to
			// be violated at once; that combination resisted construction in a
			// unit fixture. Do not read the passing suite as proof this line
			// works -- it is asserted by source trace only.
			_ = closeWorkerFamily(active)
			dependencies.close()
			return nil, preserveDependencyReason(err, "queue_coverage_validation_failed")
		}
	}
	// CHAOS-4029 (codex round 3, P2): re-seed the claim clock now that
	// worker-family composition (ClickHouse/Valkey connections, provider
	// runtime config) has actually finished, not back when claim was first
	// allocated -- see claimLiveness.reseed's doc comment.
	claim.reseed(time.Now())
	components = append(components, preclaimReadinessComponent{
		registry: registry,
		logger:   logger,
		budget:   cfg.PreclaimReadinessTimeout,
		jitter:   postgres.DialRetryJitter,
		claim:    claim,
	})
	if len(active.queues) == 0 {
		return components, nil
	}
	if sources.buildRiverProcess == nil {
		_ = closeWorkerFamily(active)
		dependencies.close()
		return nil, dependencyUnavailable("river_process_builder_missing")
	}
	// The soft stop is the drain budget minus workerReleaseBuffer, and startup
	// refuses a shutdown timeout that leaves it <= 0. Jobs still running after
	// it are cancelled while Stop (given the drain budget) is still waiting, so
	// their release writes land.
	active.softStop = dependencies.workerSoftStop
	workerProcess, err := sources.buildRiverProcess(
		cfg, dependencies.database, workers, active, logger,
	)
	if err != nil || workerProcess == nil {
		_ = closeWorkerFamily(active)
		dependencies.close()
		return nil, dependencyUnavailable("river_process_construction_failed")
	}
	var presence *jobruntime.WorkerPresence
	if database, ok := dependencies.database.(*postgresWorkerDatabase); ok {
		var presenceErr error
		presence, presenceErr = database.NewWorkerPresence(
			dependencies.workerGroup, cfg.Queues, dependencies.instanceID,
		)
		if presenceErr != nil {
			_ = closeWorkerFamily(active)
			dependencies.close()
			return nil, dependencyUnavailable("worker_presence_unavailable")
		}
	}
	logger.InfoContext(ctx, "worker queues configured",
		"worker_group", dependencies.workerGroup,
		"worker_instance_id", dependencies.instanceID,
		"queues", strings.Join(cfg.Queues, ","),
		"queue_workers", formatQueueBudgets(active.queues),
		// Surfaced so an operator can see the effective drain window, including
		// when it was derived from the selection rather than configured.
		"shutdown_timeout", dependencies.shutdownGrace.String(),
		"drain_budget", dependencies.workerDrainBudget.String(),
		"river_client_count", 1,
		"queue_database_max_connections", dependencies.startup.Connections.QueueControl,
		"domain_database_max_connections", dependencies.startup.Connections.Domain,
	)
	components = append(components, workerProcessComponent{
		components: []lifecycle.Component{workerProcess}, budget: dependencies.workerDrainBudget, grace: dependencies.shutdownGrace, presence: presence,
		startBudget: cfg.PreclaimReadinessTimeout, jitter: postgres.DialRetryJitter, logger: logger,
	})
	return components, nil
}

// composeSelectedWorkerFamilies runs every selected family builder against one
// shared river.Workers and then registers rescue coverage exactly once, over
// the union of all owned kinds.
//
// The single-registration ordering is the whole point (CHAOS-3864): when each
// family registered its own rescue coverage, the first family registered
// rescue-only workers for every kind it did not own, and the next family's real
// worker for one of those kinds hit River's duplicate-kind rejection -- so any
// selection spanning two families, including the shipped "heavy" group, exited
// at startup. Production and the multi-family boot test share this function so
// the test cannot drift from the composition order it is proving.
func composeSelectedWorkerFamilies(
	ctx context.Context,
	cfg config.Config,
	database workerDatabase,
	runtimeRegistry *jobruntime.Registry,
	observer jobruntime.Observer,
	logger *slog.Logger,
	workers *river.Workers,
	sources workerDependencySources,
) (workerFamily, error) {
	var active workerFamily
	// CHAOS-4993: every builder below returns a bare sentinel error (no %w
	// wrapping, no cause), so a composition failure gave an operator only
	// "worker_family_composition_failed" with no way to tell which of the six
	// families it came from. Naming the builder here and logging it at the
	// point of failure is the minimum that makes that diagnosable without a
	// debugger -- it does not change which error propagates.
	build := func(name string, family workerFamily, err error) error {
		if err != nil {
			logger.Error("worker family builder failed", "family", name, "error", err)
			_ = closeWorkerFamily(active)
			return err
		}
		combined, composeErr := composeWorkerFamily(active, family)
		if composeErr != nil {
			logger.Error("worker family composition failed", "family", name, "error", composeErr)
			_ = closeWorkerFamily(family)
			_ = closeWorkerFamily(active)
			return composeErr
		}
		active = combined
		return nil
	}
	for _, entry := range []struct {
		name    string
		builder workerFamilyBuilder
	}{
		{"operational", sources.buildOperational},
		{"daily", sources.buildDaily},
		{"workgraph", sources.buildWorkgraph},
	} {
		if entry.builder == nil {
			continue
		}
		family, familyErr := entry.builder(cfg, database, runtimeRegistry, observer, logger, workers)
		if err := build(entry.name, family, familyErr); err != nil {
			return workerFamily{}, err
		}
	}
	for _, entry := range []struct {
		name    string
		builder func(
			context.Context,
			config.Config,
			workerDatabase,
			*jobruntime.Registry,
			jobruntime.Observer,
			*slog.Logger,
			*river.Workers,
		) (workerFamily, error)
	}{
		{"reports", sources.buildReports},
		{"providerSync", sources.buildProviderSync},
		{"syncCoordinator", sources.buildSyncCoordinator},
	} {
		if entry.builder == nil {
			continue
		}
		family, familyErr := entry.builder(ctx, cfg, database, runtimeRegistry, observer, logger, workers)
		if err := build(entry.name, family, familyErr); err != nil {
			return workerFamily{}, err
		}
	}
	// A registry that failed to load is already reported by the job_registry
	// readiness check; failing here too would turn an attributable not-ready
	// process into an opaque construction failure.
	if runtimeRegistry != nil {
		if err := registerRescueCoverage(workers, runtimeRegistry, active.handlers, active.ownedKinds...); err != nil {
			_ = closeWorkerFamily(active)
			return workerFamily{}, dependencyUnavailable("rescue_coverage_registration_failed")
		}
	}
	return active, nil
}

func formatQueueBudgets(budgets []jobruntime.QueueBudget) string {
	values := make([]string, 0, len(budgets))
	for _, budget := range budgets {
		values = append(values, fmt.Sprintf("%s=%d", budget.Queue, budget.MaxWorkers))
	}
	sort.Strings(values)
	return strings.Join(values, ",")
}

// githubProjectsV2StartupReadiness implements CHAOS-3506's one warning-only
// D18 bridge. It first executes the existing domain authorization check (which
// proves migration 0088's snapshot-table posture without selecting Alembic
// state), then asks whether any enabled integration owns the durable target
// key. The environment value itself is never logged or read by the hot route.
func githubProjectsV2StartupReadiness(
	database workerDatabase,
	logger *slog.Logger,
) health.CheckFunc {
	if logger == nil {
		logger = slog.Default()
	}
	var warned sync.Once
	return func(ctx context.Context) error {
		orphaned, err := githubProjectsV2EnvironmentNeedsStartupWarning(
			ctx,
			func(ctx context.Context) (bool, error) {
				if database == nil {
					return false, errWorkerDependencyUnavailable
				}
				// Keep migration/least-privilege verification ahead of the
				// advisory query. DomainReady intentionally reaches only
				// postgres.CheckDomainAuthorization, never public.alembic_version.
				if err := database.DomainReady(ctx); err != nil {
					return false, errWorkerDependencyUnavailable
				}
				reader, ok := database.(githubProjectsV2DurableConfigReader)
				if !ok {
					return false, errWorkerDependencyUnavailable
				}
				return reader.GitHubProjectsV2Configured(ctx)
			},
		)
		if err != nil {
			return errWorkerDependencyUnavailable
		}
		if orphaned {
			warned.Do(func() {
				logger.Warn(
					"GITHUB_PROJECTS_V2 is set but no enabled GitHub integration has durable github_projects_v2 configuration; Go ignores the environment setting",
					"environment", "GITHUB_PROJECTS_V2",
				)
			})
		}
		return nil
	}
}

func composeWorkerFamily(existing, additional workerFamily) (workerFamily, error) {
	result := workerFamily{
		handlers:   append([]jobruntime.HandlerSpec(nil), existing.handlers...),
		queues:     append([]jobruntime.QueueBudget(nil), existing.queues...),
		cleanups:   append([]func() error(nil), existing.cleanups...),
		ownedKinds: append([]string(nil), existing.ownedKinds...),
	}
	if len(existing.metricsSource) > 0 {
		result.metricsSource = make(map[string]health.MetricsSource, len(existing.metricsSource)+len(additional.metricsSource))
		for name, source := range existing.metricsSource {
			result.metricsSource[name] = source
		}
	}
	result.cleanups = append(result.cleanups, additional.cleanups...)
	for name, source := range additional.metricsSource {
		if result.metricsSource == nil {
			result.metricsSource = make(map[string]health.MetricsSource, len(additional.metricsSource))
		}
		if _, duplicate := result.metricsSource[name]; duplicate {
			// Two families both naming the SAME metrics fragment would
			// silently drop one of them at registration; fail closed instead.
			// Two DIFFERENT names from two different families is the normal,
			// supported case (CHAOS-4586) -- each gets its own registry slot.
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		result.metricsSource[name] = source
	}
	seen := make(map[string]struct{}, len(result.handlers)+len(additional.handlers))
	for _, handler := range result.handlers {
		if handler.Kind == "" {
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		if _, duplicate := seen[handler.Kind]; duplicate {
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		seen[handler.Kind] = struct{}{}
	}
	for _, handler := range additional.handlers {
		if handler.Kind == "" {
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		if _, duplicate := seen[handler.Kind]; duplicate {
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		seen[handler.Kind] = struct{}{}
		result.handlers = append(result.handlers, handler)
	}
	// ownedKinds share the kind namespace with handlers: a kind may be claimed
	// exactly once across all families, whether it is reported as a handler
	// spec or registered directly. Fail closed on any overlap so a duplicate
	// registration surfaces here rather than as a River duplicate-kind panic.
	for _, kind := range result.ownedKinds {
		if kind == "" {
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		if _, duplicate := seen[kind]; duplicate {
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		seen[kind] = struct{}{}
	}
	for _, kind := range additional.ownedKinds {
		if kind == "" {
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		if _, duplicate := seen[kind]; duplicate {
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		seen[kind] = struct{}{}
		result.ownedKinds = append(result.ownedKinds, kind)
	}
	queues := make(map[string]struct{}, len(result.queues)+len(additional.queues))
	for _, queue := range result.queues {
		queues[queue.Queue] = struct{}{}
	}
	for _, queue := range additional.queues {
		if _, duplicate := queues[queue.Queue]; duplicate {
			// Two families cannot both own one queue's worker budget: the
			// deployment manifest budgets each queue exactly once.
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		queues[queue.Queue] = struct{}{}
		result.queues = append(result.queues, queue)
	}
	return result, nil
}

func closeWorkerFamily(family workerFamily) error {
	var closeErrors []error
	for index := len(family.cleanups) - 1; index >= 0; index-- {
		if family.cleanups[index] == nil {
			continue
		}
		if err := family.cleanups[index](); err != nil {
			closeErrors = append(closeErrors, err)
		}
	}
	return errors.Join(closeErrors...)
}

func queueSelected(queues []string, target string) bool {
	for _, queue := range queues {
		if queue == target {
			return true
		}
	}
	return false
}

func anyQueueSelected(queues []string, targets ...string) bool {
	for _, target := range targets {
		if queueSelected(queues, target) {
			return true
		}
	}
	return false
}

func selectedQueueBudgets(queues, targets []string, concurrency map[string]int) []jobruntime.QueueBudget {
	selected := make([]jobruntime.QueueBudget, 0, len(targets))
	for _, queue := range targets {
		if queueSelected(queues, queue) {
			selected = append(selected, jobruntime.QueueBudget{
				Queue: queue, MaxWorkers: concurrency[queue],
			})
		}
	}
	return selected
}

// providerRouteSwitchesReady asserts the serving plane agrees with itself.
//
// CHAOS-4054 removed the route enablement plane: capability is always on in the
// binary, so there is no per-route switch to reconcile against the registry.
// What remains is the -Q topology contract — a process that selected the
// provider-unit queue must actually have constructed the provider-sync runtime
// (and validated the work-item runtime config it captures), or it consumes a
// queue whose units nothing can execute.
func providerRouteSwitchesReady(
	cfg config.Config,
	runtimeConstructed *bool,
) health.CheckFunc {
	if !queueSelected(cfg.Queues, providerUnitQueue) {
		return func(context.Context) error { return nil }
	}
	return func(context.Context) error {
		// The same helper feeds the production BuildExecutor closure below.
		// Ambient STATUS_MAPPING_PATH is rejected before either side opens a
		// provider connection (D19).
		if _, err := workItemsRuntimeConfigFrom(cfg); err != nil {
			return errWorkerDependencyUnavailable
		}
		if runtimeConstructed == nil || !*runtimeConstructed {
			return errWorkerDependencyUnavailable
		}
		return nil
	}
}

type workerMetricsSource struct {
	collector              *jobruntime.MetricsCollector
	database               workerDatabase
	queueTelemetry         queueTelemetrySampler
	queueTelemetryRequired bool
}

func (source workerMetricsSource) WritePrometheus(output io.Writer) error {
	if source.collector == nil {
		return errWorkerDependencyUnavailable
	}
	if source.database != nil {
		domain, queueControl := source.database.PoolSaturation()
		if err := source.collector.SetDatabasePoolSaturation("domain", domain); err != nil {
			return err
		}
		if err := source.collector.SetDatabasePoolSaturation("queue_control", queueControl); err != nil {
			return err
		}
	}
	if source.queueTelemetryRequired {
		if source.queueTelemetry == nil {
			return errWorkerDependencyUnavailable
		}
		snapshot, err := source.queueTelemetry.Snapshot(context.Background())
		if err != nil {
			return errWorkerDependencyUnavailable
		}
		for _, job := range snapshot.Jobs {
			if err := source.collector.SetJobsAvailable(jobruntime.JobLabels{
				Queue: job.Queue,
				Kind:  job.Kind,
			}, job.Available); err != nil {
				return err
			}
		}
		for _, queue := range snapshot.Queues {
			if err := source.collector.SetJobOldestAge(queue.Queue, queue.OldestAvailableAge); err != nil {
				return err
			}
		}
		for _, queue := range snapshot.QueueStates {
			if err := source.collector.SetJobsScheduled(queue.Queue, queue.Scheduled); err != nil {
				return err
			}
			if err := source.collector.SetJobsRetryable(queue.Queue, queue.Retryable); err != nil {
				return err
			}
		}
		for _, queue := range snapshot.QueueCapacities {
			if err := source.collector.SetExecutionSaturation(queue.Queue, queue.Saturation); err != nil {
				return err
			}
		}
	}
	return source.collector.WritePrometheus(output)
}

func buildWorkerDependencies(
	ctx context.Context,
	cfg config.Config,
	sources workerDependencySources,
) *workerDependencies {
	dependencies := &workerDependencies{}
	if sources.newRiverClientID == nil {
		dependencies.startupErr = errWorkerDependencyUnavailable
		dependencies.instanceID = ""
	} else {
		dependencies.instanceID = sources.newRiverClientID()
	}
	if sources.openDatabase == nil {
		dependencies.databaseErr = errWorkerDependencyUnavailable
	} else {
		dependencies.database, dependencies.databaseErr = sources.openDatabase(ctx, cfg)
		if dependencies.databaseErr == nil && dependencies.database != nil &&
			schemagate.Enforce(ctx, slog.Default(), "worker", dependencies.database) != nil {
			dependencies.databaseErr = dependencyUnavailable("worker_schema_behind")
		}
		if dependencies.databaseErr == nil && dependencies.database != nil && sources.checkClickHouseSchema != nil &&
			sources.checkClickHouseSchema(ctx, cfg) != nil {
			dependencies.databaseErr = dependencyUnavailable("worker_clickhouse_schema_behind")
		}
		if dependencies.databaseErr != nil && dependencies.database != nil {
			dependencies.database.Close()
			dependencies.database = nil
		}
	}
	if dependencies.database != nil {
		// CHAOS-5437: bound now, while dependencies.database is confirmed
		// non-nil -- taking a method value off a nil interface panics, so
		// this cannot happen inside postureManifestLockstepReady itself,
		// which runs on every readiness probe.
		dependencies.postureGuard = postureguard.New(
			"dev-health-worker", dependencies.database.PostureManifestLockstep, postgres.PostureManifestDigest(),
		)
	}

	if sources.loadRuntimeRegistry == nil || sources.contractRoot == "" {
		dependencies.registryErr = errWorkerDependencyUnavailable
		dependencies.startupErr = errWorkerDependencyUnavailable
		dependencies.metrics, dependencies.metricsErr = buildWorkerMetrics(ctx, cfg, nil)
		return dependencies
	}
	dependencies.runtimeRegistry, dependencies.registryErr = sources.loadRuntimeRegistry(sources.contractRoot)
	dependencies.metrics, dependencies.metricsErr = buildWorkerMetrics(ctx, cfg, dependencies.runtimeRegistry)
	if dependencies.registryErr != nil {
		dependencies.startupErr = errWorkerDependencyUnavailable
		return dependencies
	}
	if len(cfg.Queues) == 0 || len(cfg.WorkerQueueConcurrency) != len(cfg.Queues) {
		dependencies.startupErr = errWorkerDependencyUnavailable
		return dependencies
	}
	descriptors, err := dependencies.runtimeRegistry.SelectedQueues(cfg.Queues)
	if err != nil || len(descriptors) == 0 {
		dependencies.startupErr = errWorkerDependencyUnavailable
		return dependencies
	}
	longestTimeout := time.Duration(0)
	for _, descriptor := range descriptors {
		if descriptor.Timeout > longestTimeout {
			longestTimeout = descriptor.Timeout
		}
	}
	dependencies.workerGroup = cfg.WorkerGroup
	if dependencies.workerGroup == "" {
		dependencies.workerGroup = "worker"
	}
	dependencies.shutdownGrace = cfg.ShutdownTimeout
	// The drain budget is the shutdown grace minus a finalization buffer and
	// must cover the longest selected timeout. The 30s config default cannot
	// satisfy that for any real selection -- it yields a NEGATIVE budget -- so
	// every default-configured worker failed with the opaque sentinel
	// (CHAOS-3873). An unset timeout is derived from the selection; an operator
	// who set one explicitly still gets a hard, attributable failure.
	requiredGrace := longestTimeout + workerFinalizationBuffer
	dependencies.longestQueueTimeout = longestTimeout
	dependencies.requiredShutdownGrace = requiredGrace
	// Only an unset timeout is derived. A value the operator chose -- including
	// one that happens to equal the default -- still fails closed, so the
	// contract check keeps its teeth.
	if !cfg.ShutdownTimeoutExplicit && dependencies.shutdownGrace <= config.DefaultShutdownTimeout {
		// The release buffer on top keeps a derived soft stop positive for the
		// shortest selection (CHAOS-8783); the requirement itself is unchanged.
		dependencies.shutdownGrace = requiredGrace + workerReleaseBuffer
	}
	dependencies.workerDrainBudget = dependencies.shutdownGrace - workerFinalizationBuffer
	if dependencies.workerDrainBudget < longestTimeout {
		dependencies.startupErr = dependencyUnavailable(reasonShutdownTimeoutBelowDrainBudget)
		return dependencies
	}
	// River reads a SoftStopTimeout <= 0 as "off", which is the defect CHAOS-8783
	// removes (a stop signal then cancels every job at once). A shutdown timeout
	// too small to leave a positive soft stop is a startup error, not a silent
	// fallback to that.
	dependencies.workerSoftStop = dependencies.workerDrainBudget - workerReleaseBuffer
	if dependencies.workerSoftStop <= 0 {
		dependencies.startupErr = dependencyUnavailable(reasonShutdownTimeoutBelowDrainBudget)
		return dependencies
	}
	// Queues and Handlers stay empty here on purpose: they are filled in only by
	// concretely constructed handler families. The deployment-selected queue
	// concurrency is an expectation to prove against, never a capability claim.
	configuredQueues := make([]jobruntime.QueueBudget, 0, len(cfg.Queues))
	for _, queue := range cfg.Queues {
		workers := cfg.WorkerQueueConcurrency[queue]
		if workers < 1 || workers > 10_000 {
			dependencies.startupErr = errWorkerDependencyUnavailable
			return dependencies
		}
		configuredQueues = append(configuredQueues, jobruntime.QueueBudget{Queue: queue, MaxWorkers: workers})
	}
	dependencies.startup = jobruntime.StartupSpec{
		SelectedQueues:   append([]string(nil), cfg.Queues...),
		ConfiguredQueues: configuredQueues,
		Connections: jobruntime.ConnectionBudget{
			QueueControl: int(cfg.QueueDatabaseMaxConns),
			Domain:       int(cfg.DomainDatabaseMaxConns),
		},
		ConfiguredConnections: jobruntime.ConnectionBudget{
			QueueControl: int(cfg.QueueDatabaseMaxConns),
			Domain:       int(cfg.DomainDatabaseMaxConns),
		},
	}
	dependencies.buildQueueTelemetry(cfg, configuredQueues, descriptors, sources)
	return dependencies
}

func (dependencies *workerDependencies) buildQueueTelemetry(
	cfg config.Config,
	queueBudgets []jobruntime.QueueBudget,
	descriptors []jobruntime.Descriptor,
	sources workerDependencySources,
) {
	if len(descriptors) == 0 || len(queueBudgets) == 0 {
		return
	}
	dependencies.queueTelemetryRequired = true
	if dependencies.databaseErr != nil || dependencies.database == nil || dependencies.instanceID == "" {
		dependencies.queueTelemetryErr = errWorkerDependencyUnavailable
		return
	}
	queues := make([]riverstore.QueueTelemetryQueue, 0, len(queueBudgets))
	for _, queue := range queueBudgets {
		queues = append(queues, riverstore.QueueTelemetryQueue{Name: queue.Queue, MaxWorkers: queue.MaxWorkers})
	}
	jobs := make([]riverstore.QueueTelemetryJob, 0, len(descriptors))
	for _, descriptor := range descriptors {
		jobs = append(jobs, riverstore.QueueTelemetryJob{
			Queue:             descriptor.Queue,
			Kind:              descriptor.Kind,
			SupportedVersions: append([]int(nil), descriptor.SupportedVersions...),
		})
	}
	dependencies.queueTelemetry, dependencies.queueTelemetryErr = dependencies.database.NewQueueTelemetrySampler(
		riverstore.QueueTelemetryConfig{
			Schema: cfg.RiverDatabaseSchema,
			// CHAOS-5615: previously unset, so every deploy silently ran on
			// riverstore's own hardcoded 2s default regardless of any
			// operator-configured budget -- the prod incident's
			// --health-check-timeout=10s workaround had NO effect on this
			// query's own timeout without this wire-up.
			QueryTimeout: cfg.QueueTelemetryTimeout,
			ClientID:     dependencies.instanceID,
			Queues:       queues,
			Jobs:         jobs,
			Occupants:    nonRegistryQueueOccupants(queueBudgets),
		},
	)
	// CHAOS-6934: prove the queued contract versions at construction, before the first probe.
	dependencies.contractVersionsOptions = postgres.PostureCheckOptions{RunTimeout: cfg.QueueTelemetryTimeout, Logger: slog.Default()}
	if dependencies.queueTelemetryErr == nil && dependencies.queueTelemetry != nil {
		dependencies.contractVersionsProbe.Warm(
			"queued_contract_versions", dependencies.contractVersionsRun, dependencies.contractVersionsOptions,
		)
	}
}

// nonRegistryQueueOccupants is the second half of "who may legitimately have
// rows in the selected River queues". The first half is the bounded jobs
// registry, already projected into Jobs above from
// jobruntime.Registry.SelectedQueues.
//
// river.river_job is shared by two route planes that are deliberately distinct:
// worker_job_routes governs the bounded registry kinds, and
// sync_dispatch_transport_routes governs the coordinator kinds, which carry no
// registry descriptor at all (see syncdispatchruntime.RegisterWorkers). Nothing
// merges them, and nothing should -- the sync-dispatch kinds are outside the
// registry until CUT-10 brings them in, and giving dispatch_sync_run a
// registry entry today would additionally subject it to registry startup
// validation, which is precisely the coverage this binary does NOT report for
// it. So the reader unions the planes instead of the planes being merged.
//
// The union is derived, not enumerated: the occupancy comes from
// syncdispatchruntime.RiverQueueOccupancy(), which is itself derived from the
// frozen contract kinds. Adding one registry line for dispatch_sync_run would
// have fixed exactly one kind and left the next one to trip the same wire
// (CHAOS-3938).
func nonRegistryQueueOccupants(queueBudgets []jobruntime.QueueBudget) []riverstore.QueueTelemetryOccupant {
	selected := make(map[string]struct{}, len(queueBudgets))
	for _, budget := range queueBudgets {
		selected[budget.Queue] = struct{}{}
	}
	occupants := make([]riverstore.QueueTelemetryOccupant, 0, len(queueBudgets))
	for _, occupancy := range syncdispatchruntime.RiverQueueOccupancy() {
		if _, ok := selected[occupancy.Queue]; !ok {
			continue
		}
		occupants = append(occupants, riverstore.QueueTelemetryOccupant{
			Queue:             occupancy.Queue,
			Kind:              occupancy.Kind,
			SupportedVersions: append([]int(nil), occupancy.SupportedVersions...),
		})
	}
	return occupants
}

func buildWorkerMetrics(
	ctx context.Context,
	cfg config.Config,
	runtimeRegistry *jobruntime.Registry,
) (*jobruntime.MetricsCollector, error) {
	dimensions := jobruntime.MetricDimensions{}
	if runtimeRegistry != nil {
		derived, err := jobruntime.DimensionsForQueues(
			runtimeRegistry, cfg.Queues, nil,
			budgetDimensionsForQueues(cfg.Queues), syncLeaseDimensionsForQueues(cfg.Queues),
			concurrencyBudgetDimensionsForQueues(runtimeRegistry, cfg.Queues),
		)
		if err != nil {
			return nil, err
		}
		dimensions = derived
	}
	collector, err := jobruntime.NewMetricsCollector(dimensions)
	if err != nil {
		return nil, err
	}
	build := version.Current(cfg.Service)
	if err := jobruntime.RegisterRuntime(ctx, collector, jobruntime.RuntimeInfo{
		Version: build.Version,
		Commit:  build.Commit,
	}); err != nil {
		return nil, err
	}
	return collector, nil
}

func concurrencyBudgetDimensionsForQueues(registry *jobruntime.Registry, queues []string) []jobruntime.ConcurrencyBudgetLabels {
	if registry == nil {
		return nil
	}
	descriptors, err := registry.SelectedQueues(queues)
	if err != nil {
		return nil
	}
	seen := make(map[jobruntime.ConcurrencyBudgetLabels]struct{})
	var labels []jobruntime.ConcurrencyBudgetLabels
	for _, descriptor := range descriptors {
		if descriptor.ConcurrencyScope != "fleet" && descriptor.ConcurrencyScope != "organization" {
			continue
		}
		label := jobruntime.ConcurrencyBudgetLabels{Kind: descriptor.Kind, Scope: descriptor.ConcurrencyScope}
		if _, ok := seen[label]; ok {
			continue
		}
		seen[label] = struct{}{}
		labels = append(labels, label)
	}
	sort.Slice(labels, func(i, j int) bool {
		if labels[i].Kind == labels[j].Kind {
			return labels[i].Scope < labels[j].Scope
		}
		return labels[i].Kind < labels[j].Kind
	})
	return labels
}

// syncLeaseDimensionsForQueues registers the frozen provider/dataset matrix
// (providersync.MatrixProviders + Capabilities, TRD §10.1) as the bounded
// worker_sync_lease_expired_total dimension set. Only a process that selects
// the provider-unit queue constructs the handler that can observe a recovered
// claim, so other queue selections keep an empty, harmless set. The matrix is static
// deployment configuration, not runtime or tenant data, so this stays well
// under maxMetricSyncLeases regardless of which providers are feature-flag
// enabled today.
func syncLeaseDimensionsForQueues(queues []string) []jobruntime.SyncLeaseLabels {
	if !queueSelected(queues, providerUnitQueue) {
		return nil
	}
	var labels []jobruntime.SyncLeaseLabels
	for _, provider := range providersync.MatrixProviders() {
		for _, capability := range providersync.Capabilities(provider) {
			labels = append(labels, jobruntime.SyncLeaseLabels{
				Provider: capability.Provider, DatasetFamily: capability.Dataset,
			})
		}
	}
	return labels
}

// budgetDimensionsForQueues registers the same frozen provider matrix, paired
// with providersync's three static cost classes, as the bounded
// worker_budget_wait_seconds dimension set. Only a process selecting the
// provider-unit queue builds an executor that acquires a provider cost budget.
func budgetDimensionsForQueues(queues []string) []jobruntime.BudgetLabels {
	if !queueSelected(queues, providerUnitQueue) {
		return nil
	}
	costClasses := []providersync.CostClass{
		providersync.CostLight, providersync.CostMedium, providersync.CostHeavy,
	}
	var labels []jobruntime.BudgetLabels
	for _, provider := range providersync.MatrixProviders() {
		for _, costClass := range costClasses {
			labels = append(labels, jobruntime.BudgetLabels{
				Provider: provider, CostClass: string(costClass),
			})
			// The GitHub tests/cicd artifact prefetch waits on its class's own sub-budget (CHAOS-14542): an
			// unregistered class would be dropped from the histogram.
			if prefetch, ok := providersync.PrefetchBudgetCostClass(costClass); ok && provider == "github" {
				labels = append(labels, jobruntime.BudgetLabels{Provider: provider, CostClass: string(prefetch)})
			}
		}
	}
	return labels
}

func (dependencies *workerDependencies) domainReady(ctx context.Context) error {
	if dependencies == nil || dependencies.databaseErr != nil || dependencies.database == nil {
		return errWorkerDependencyUnavailable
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

func (dependencies *workerDependencies) queueReady(ctx context.Context) error {
	if dependencies == nil || dependencies.databaseErr != nil || dependencies.database == nil {
		return errWorkerDependencyUnavailable
	}
	if err := dependencies.database.QueueReady(ctx); err != nil {
		dependencies.logDependencyCheckFailure(ctx, "queue_postgres", err)
		return dependencyCheckFailed(err)
	}
	return nil
}

// postureManifestLockstepReady is the posture_manifest_lockstep check
// (CHAOS-5437): it refuses readiness the instant this binary's compiled-in
// posture manifest is OLDER than the one go-worker-migrate most recently
// applied, naming both digests via logDependencyCheckFailure -- the same
// diagnosability CHAOS-5435 gave domain_postgres/queue_postgres/
// river_schema/domain_transaction, but proactive rather than reactive: this
// is the check the 2026-09-07 incident had nothing to fail on, so
// go-worker-heavy/-ops/go-scheduler/go-reconciler and three stream runners
// sat not_ready for hours instead of naming the cause on their very first
// readiness probe.
func (dependencies *workerDependencies) postureManifestLockstepReady(ctx context.Context) error {
	if dependencies == nil || dependencies.databaseErr != nil || dependencies.database == nil || dependencies.postureGuard == nil {
		return errWorkerDependencyUnavailable
	}
	if err := dependencies.postureGuard.Ready(ctx); err != nil {
		dependencies.logDependencyCheckFailure(ctx, "posture_manifest_lockstep", err)
		return dependencyCheckFailed(err)
	}
	return nil
}

// logDependencyCheckFailure is domainReady/queueReady/riverSchemaReady/
// domainTransactionReady's single reporting path (CHAOS-5435). health.Registry
// never surfaces a CheckFunc's returned error anywhere (registry.go:
// "Error text is deliberately never returned by the HTTP surface") -- before
// this existed, all four checks collapsed into the same opaque
// errWorkerDependencyUnavailable, so an operator saw only
// failed_checks=domain_postgres with nothing anywhere saying why. That cost
// a real incident a 60+ minute crash loop diagnosed by check NAME alone: the
// underlying cause (a stale binary's posture manifest disagreeing with a
// freshly migrated grant) was invisible until someone diffed binaries by
// hand. err is always this package's own postgres.Check*Authorization /
// postgres.*Ready / selfprobe result, each of which already documents that
// it never exposes catalog or driver connection material, so its text is
// safe to log directly here.
func (dependencies *workerDependencies) logDependencyCheckFailure(ctx context.Context, check string, err error) {
	if dependencies == nil || dependencies.logger == nil || err == nil {
		return
	}
	if isTransientDialError(err) {
		// A refused or reset dial repeats on every retry and its text names the
		// dial address, so only the bounded cause is logged.
		dependencies.logger.Log(ctx, health.DependencyRefusalLevel(ctx), "worker readiness dependency check failed",
			"error_category", "dependency_unavailable",
			"check", check,
			"cause", health.CauseUnreachable,
		)
		return
	}
	dependencies.logger.Log(ctx, health.DependencyRefusalLevel(ctx), "worker readiness dependency check failed",
		"error_category", "dependency_unavailable",
		"check", check,
		"error", err.Error(),
	)
}

// domainTransactionReady is the domain_transaction check's CheckFunc (see its
// registration comment in configureWorkerDependenciesWithSources). It resolves
// dependencies.database at call time, exactly like domainReady/queueReady, so it
// correctly reports unavailable during the "database never opened"
// live-and-unready path.
func (dependencies *workerDependencies) domainTransactionReady(ctx context.Context) error {
	if dependencies == nil || dependencies.databaseErr != nil || dependencies.database == nil {
		return errWorkerDependencyUnavailable
	}
	if err := dependencies.database.DomainTransactionReady(ctx); err != nil {
		dependencies.logDependencyCheckFailure(ctx, "domain_transaction", err)
		return dependencyCheckFailed(err)
	}
	return nil
}

// queueControlConfigReady gives operators one bounded, actionable readiness
// category for queue-control configuration failures. The underlying error is
// never exposed because it may have originated at a DSN parsing boundary.
// Connectivity and schema failures remain separate readiness categories.
func (dependencies *workerDependencies) queueControlConfigReady(context.Context) error {
	if dependencies == nil {
		return errWorkerDependencyUnavailable
	}
	if dependencies.databaseErr == nil {
		return nil
	}
	for _, configurationError := range []error{
		postgres.ErrQueueControlRequired,
		postgres.ErrQueueControlTransactionMode,
		postgres.ErrRuntimeRolesNotSeparated,
		postgres.ErrRuntimeRoleConfiguration,
	} {
		if errors.Is(dependencies.databaseErr, configurationError) {
			return errWorkerDependencyUnavailable
		}
	}
	return nil
}

func (dependencies *workerDependencies) riverSchemaReady(schema string) health.CheckFunc {
	return func(ctx context.Context) error {
		if dependencies == nil || dependencies.databaseErr != nil || dependencies.database == nil {
			return errWorkerDependencyUnavailable
		}
		if err := dependencies.database.RiverSchemaReady(ctx, schema); err != nil {
			dependencies.logDependencyCheckFailure(ctx, "river_schema", err)
			return dependencyCheckFailed(err)
		}
		return nil
	}
}

func (dependencies *workerDependencies) jobRegistryReady(context.Context) error {
	if dependencies == nil || dependencies.registryErr != nil || dependencies.runtimeRegistry == nil {
		return errWorkerDependencyUnavailable
	}
	return nil
}

// logStartupContractFailure reports the OPERANDS behind a startup-contract
// refusal, at the one place a logger exists.
//
// The reason code is deliberately a compile-time constant -- it must never carry
// interpolated input, so that logging it cannot leak a DSN or a secret -- which
// means the numbers an operator actually needs are not in it. Without them,
// `shutdown_timeout_below_drain_budget` says the configured value is too low but
// not what it must be raised TO, and the floor is not a constant: it is derived
// from the longest timeout among the SELECTED queues, so it differs per
// deployment. On PR #2212 that gap turned a one-line config fix into an hour of
// source reading (CHAOS-5034).
func (dependencies *workerDependencies) logStartupContractFailure(err error) {
	if dependencies == nil || dependencies.logger == nil {
		return
	}
	var failure dependencyFailure
	if !errors.As(err, &failure) ||
		failure.reason != reasonShutdownTimeoutBelowDrainBudget {
		return
	}
	dependencies.logger.Error(
		"worker startup contract refused the configured shutdown timeout",
		"error_category", "dependency_configuration_failed",
		"reason", failure.reason,
		"configured_shutdown_timeout", dependencies.shutdownGrace.String(),
		"required_shutdown_timeout", dependencies.requiredShutdownGrace.String(),
		"longest_queue_timeout", dependencies.longestQueueTimeout.String(),
		"finalization_buffer", workerFinalizationBuffer.String(),
		"computed_drain_budget", dependencies.workerDrainBudget.String(),
	)
}

// queuesReady is the production call site for exact startup validation. It
// proves the registry's executable coverage, the constructed queue consumers,
// and the deployment budget in one place, so no other readiness path can
// approve a partially constructed queue selection.
func (dependencies *workerDependencies) queuesReady(context.Context) error {
	if dependencies == nil {
		return errWorkerDependencyUnavailable
	}
	// Four distinct faults used to leave here as one sentinel (CHAOS-5034): a
	// registry that never loaded, a registry that is nil for no recorded reason,
	// a startup contract already violated during construction, and genuine
	// queue-coverage drift. Only the last is actually about queue coverage;
	// reporting the others as coverage failures sends an operator to the wrong
	// knob.
	//
	// ORDER IS LOAD-BEARING (codex r1 P1). jobruntime.Load returns (nil, error)
	// on a load or validation failure, so a broken registry sets registryErr AND
	// leaves runtimeRegistry nil. The first version of this fix checked nil
	// FIRST, so that case still left as the bare sentinel and the caller still
	// relabelled it `queue_coverage_validation_failed` -- the exact masking this
	// change exists to remove, still live for the registry fault. Check the
	// recorded reason before the nil it caused.
	if dependencies.registryErr != nil {
		return preserveDependencyReason(
			dependencies.registryErr, "worker_job_registry_unavailable",
		)
	}
	if dependencies.runtimeRegistry == nil {
		// Nil with no recorded reason: still bounded, still not "coverage".
		return dependencyUnavailable("worker_job_registry_unavailable")
	}
	if dependencies.startupErr != nil {
		return preserveDependencyReason(
			dependencies.startupErr, "worker_startup_contract_failed",
		)
	}
	if err := dependencies.runtimeRegistry.ValidateStartup(dependencies.startup); err != nil {
		return dependencyUnavailable("queue_coverage_validation_failed")
	}
	return nil
}

func (dependencies *workerDependencies) queuedContractVersionsReady(ctx context.Context) error {
	if dependencies == nil || !dependencies.queueTelemetryRequired {
		return nil
	}
	if dependencies.queueTelemetryErr != nil {
		dependencies.logDependencyCheckFailure(ctx, "queued_contract_versions", dependencies.queueTelemetryErr)
		return dependencyCheckFailed(dependencies.queueTelemetryErr)
	}
	if dependencies.queueTelemetry == nil {
		// No error was ever recorded, so there is nothing to unwrap or log --
		// fail closed rather than silently passing on missing evidence.
		return errWorkerDependencyUnavailable
	}
	if err := dependencies.contractVersionsProbe.CheckWith(
		ctx, "queued_contract_versions", dependencies.contractVersionsRun, dependencies.contractVersionsOptions,
	); err != nil {
		// Name the offending contract. The health registry surface reports
		// check names only, so without this an operator sees
		// "failed_checks=queued_contract_versions" and has no way to tell
		// which kind, which queue, or which version refused the start -- which
		// is what turned a prior contract-version incident into a 20-minute
		// outage instead of a one-line diagnosis. Only bounded, re-validated
		// queue/kind/version labels are logged; see
		// riverstore.UnsupportedContractVersionError.
		var unsupported *riverstore.UnsupportedContractVersionError
		if errors.As(err, &unsupported) {
			// A genuine contract-version mismatch: it already gets its own
			// dedicated, change-deduplicated log line naming the offender
			// below, and it never unwraps to context.DeadlineExceeded or
			// context.Canceled, so it is already correctly non-retryable
			// without wrapping the cause.
			dependencies.reportUnsupportedContracts(ctx, strings.Join(unsupported.Offenders, ","))
			return errWorkerDependencyUnavailable
		}
		// Any other failure -- a context deadline, a dropped connection, a
		// pool-acquire timeout -- used to collapse into the same bare
		// sentinel as a genuine mismatch. That discarded whatever
		// context.DeadlineExceeded/context.Canceled the underlying error
		// wrapped, which made the readiness aggregate treat a merely slow
		// dependency exactly like a real, non-retryable refusal, and it left
		// no log line anywhere naming the cause -- unlike every sibling
		// dependency check.
		dependencies.logDependencyCheckFailure(ctx, "queued_contract_versions", err)
		return dependencyCheckFailed(err)
	}
	dependencies.reportUnsupportedContracts(ctx, "")
	return nil
}

// contractVersionsRun is the background census behind queued_contract_versions. An unsupported queued
// contract is a DEFINITIVE answer, so it is wrapped in ErrPostureRefused: it invalidates the cached
// pass at once. Any other failure (a deadline, a dropped connection) is an unanswered query.
func (dependencies *workerDependencies) contractVersionsRun(ctx context.Context) error {
	err := dependencies.queueTelemetry.CheckAvailableContractVersions(ctx)
	var unsupported *riverstore.UnsupportedContractVersionError
	if errors.As(err, &unsupported) {
		return fmt.Errorf("%w: %w", postgres.ErrPostureRefused, err)
	}
	return err
}

// reportUnsupportedContracts logs the offender set only when it CHANGES,
// including the change back to empty. A repeat of the same set is the same
// fact restated at probe rate; a different set, or a recurrence after
// recovery, is new information and is logged again.
func (dependencies *workerDependencies) reportUnsupportedContracts(ctx context.Context, offenders string) {
	dependencies.unsupportedContractsMu.Lock()
	changed := dependencies.reportedUnsupportedContracts != offenders
	dependencies.reportedUnsupportedContracts = offenders
	dependencies.unsupportedContractsMu.Unlock()
	if !changed || offenders == "" || dependencies.logger == nil {
		return
	}
	dependencies.logger.ErrorContext(
		ctx,
		"queued contract version is not supported by this worker",
		"error_category", "dependency_unavailable",
		"check", "queued_contract_versions",
		"unsupported_contracts", offenders,
	)
}

func (dependencies *workerDependencies) close() {
	if dependencies == nil {
		return
	}
	dependencies.contractVersionsProbe.Close()
	if dependencies.database != nil {
		dependencies.database.Close()
	}
}

type workerDatabaseLifecycle struct {
	database workerDatabase
	// contractVersions runs on the database's queue pool, so it stops before the pools close.
	contractVersions *postgres.LazyProbeCheck
}

func (workerDatabaseLifecycle) Name() string { return "postgres-runtime-pools" }

func (component workerDatabaseLifecycle) Start(context.Context) error {
	if component.database == nil {
		return errWorkerDependencyUnavailable
	}
	return nil
}

func (component workerDatabaseLifecycle) Shutdown(context.Context) error {
	component.Release()
	return nil
}

// Release stops the census, then closes the database (its readiness checks first); the runtime
// calls it when it never started this component.
func (component workerDatabaseLifecycle) Release() {
	if component.contractVersions != nil {
		component.contractVersions.Close()
	}
	if component.database != nil {
		component.database.Close()
	}
}

// enforceClickHouseSchema opens one short ClickHouse connection and gates on schema_migrations. A
// worker with no ClickHouse configured, or one that cannot connect, is not gated: the open
// failure is a WARN and the worker's own lazy opens report it where they happen.
func enforceClickHouseSchema(ctx context.Context, cfg config.Config) error {
	if !cfg.ClickHouseURI.Configured() {
		return nil
	}
	logger := slog.Default()
	conn, err := clickhousestore.Open(ctx, clickhousestore.DefaultConfig(cfg.ClickHouseURI.Reveal()))
	if err != nil {
		logger.WarnContext(ctx, "clickhouse schema gate skipped", "process", "worker", "class", "unreachable")
		return nil
	}
	defer func() { _ = conn.Close() }()
	return chgate.Enforce(ctx, logger, "worker", connRecorder{conn: conn})
}

type connRecorder struct{ conn driver.Conn }

func (recorder connRecorder) AppliedVersions(ctx context.Context) ([]string, error) {
	return chgate.ConnApplied(ctx, recorder.conn)
}

func (dependencies *workerDependencies) logDatabaseConfigurationRefused(err error) {
	if dependencies == nil || dependencies.logger == nil || err == nil {
		return
	}
	dependencies.logger.Error(
		"database configuration refused; process stays live and unready",
		"error_category", "dependency_configuration_failed",
		"reason", postgres.ConfigurationRejectedReason(err),
	)
}
