package workerservice

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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
	"github.com/full-chaos/dev-health-ops/internal/platform/workersignals"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	clickhousestore "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	"github.com/full-chaos/dev-health-ops/internal/synccoverage"
	"github.com/full-chaos/dev-health-ops/internal/syncrunrollup"
	"github.com/google/uuid"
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
