package workerservice

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/pgmigrate/schemagate"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
	"github.com/full-chaos/dev-health-ops/internal/platform/selfprobe"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/pgconfig"
	riverstore "github.com/full-chaos/dev-health-ops/internal/storage/river"
	"github.com/jackc/pgx/v5/pgxpool"
)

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
