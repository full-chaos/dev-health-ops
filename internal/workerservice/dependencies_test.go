package workerservice

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobcontract"
	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
	"github.com/full-chaos/dev-health-ops/internal/platform/lifecycle"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	riverstore "github.com/full-chaos/dev-health-ops/internal/storage/river"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
)

// requireDefiniteReadinessAnswers fails when any check in status TIMED OUT
// instead of answering: a check that hit its wait bound says nothing about the
// dependency (a slow answer and a wrong answer look alike in Failed), so a test
// asserting readiness -- or a definite failure -- must not accept a timeout as
// either (timeout-fallback masquerade).
func requireDefiniteReadinessAnswers(t *testing.T, status health.Readiness) {
	t.Helper()
	for _, check := range status.Checks {
		if check.TimedOut {
			t.Fatalf("readiness check %q timed out instead of answering: %#v", check.Name, status)
		}
	}
}

// The test files of this package never build a registry with a sub-second
// check timeout again (the source-level guard for the class above).
func TestNoWorkerServiceTestBuildsASubSecondReadinessTimeout(t *testing.T) {
	files, err := filepath.Glob("*_test.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("glob test files: %v (%d files)", err, len(files))
	}
	pattern := regexp.MustCompile(`health\.NewRegistry\(\s*\d+\s*\*\s*time\.(Millisecond|Microsecond|Nanosecond)\s*\)`)
	for _, file := range files {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if loc := pattern.FindIndex(raw); loc != nil {
			t.Errorf("%s builds a health registry with a sub-second check timeout (%q); use readinessTestCheckTimeout", file, raw[loc[0]:loc[1]])
		}
	}
}

func TestWorkerSpecConfiguresDependencies(t *testing.T) {
	if workerSpec.Service != "dev-health-worker" || workerSpec.DefaultProfile != "" {
		t.Fatalf("unexpected worker spec: %#v", workerSpec)
	}
	if len(workerSpec.Profiles) != 0 || !workerSpec.RequireQueues {
		t.Fatalf("worker must require queues and reject profile selection: %#v", workerSpec)
	}
	if workerSpec.ConfigureDependenciesWithLogger == nil {
		t.Fatal("worker dependency configuration is not wired")
	}
}

func TestWorkerGroupIsAnObservableLabelNotAQueueSelector(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	sources := productionWorkerDependencySources
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return &fakeWorkerDatabase{}, nil
	}
	dependencies := buildWorkerDependencies(context.Background(), config.Config{
		Queues:                 []string{"heartbeat"},
		WorkerQueueConcurrency: map[string]int{"heartbeat": 7},
		WorkerGroup:            "my-latency-pool",
	}, sources)
	defer dependencies.close()
	if dependencies.startupErr != nil {
		t.Fatal(dependencies.startupErr)
	}
	if dependencies.workerGroup != "my-latency-pool" ||
		!slices.Equal(dependencies.startup.SelectedQueues, []string{"heartbeat"}) ||
		!slices.Equal(dependencies.startup.ConfiguredQueues, []jobruntime.QueueBudget{{Queue: "heartbeat", MaxWorkers: 7}}) {
		t.Fatalf("worker dependencies = %#v", dependencies)
	}
}

func TestNoDatabaseConfigurationStaysLiveAndFailsReadiness(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	registry := health.NewRegistry(readinessTestCheckTimeout)
	components, err := configureWorkerDependencies(
		context.Background(),
		config.Config{
			Queues:                 []string{"coverage", "heartbeat", "retention", "webhooks"},
			WorkerQueueConcurrency: map[string]int{"coverage": 1, "heartbeat": 1, "retention": 1, "webhooks": 4},
			RiverDatabaseSchema:    "river",
		},
		registry,
	)
	if err != nil {
		t.Fatalf("configureWorkerDependencies() error = %v", err)
	}
	if len(components) != 0 {
		t.Fatalf("components = %d, want no pool lifecycle without DSNs", len(components))
	}
	if registry.RequiredCount() != 12 {
		t.Fatalf("required checks = %d, want 12", registry.RequiredCount())
	}
	// Every accepted queue set now owns registered kinds, so queue telemetry is
	// always required and a worker without a database cannot serve a complete
	// scrape. Partial metrics would understate a backlog, so the scrape fails
	// closed instead.
	var metrics bytes.Buffer
	if err := registry.WriteMetrics(&metrics); !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("write worker metrics error = %v, want stable unavailable error", err)
	}
	if metrics.Len() != 0 {
		t.Fatalf("failed scrape emitted partial metrics:\n%s", metrics.String())
	}
	if err := (health.Gate{Registry: registry}).Start(context.Background()); err != nil {
		t.Fatalf("open readiness gate: %v", err)
	}
	status := registry.Readiness(context.Background())
	want := []string{
		"domain_postgres",
		"domain_transaction",
		"execution_liveness",
		"posture_manifest_lockstep",
		"queue_completeness",
		"queue_postgres",
		"queued_contract_versions",
		"river_schema",
	}
	if status.Ready || !slices.Equal(status.Failed, want) {
		t.Fatalf("readiness = %#v, want failed %v", status, want)
	}
}

func TestLaunchDarklyReadinessRequiresConcreteProviderHandlerRegistration(
	t *testing.T,
) {
	t.Chdir(filepath.Join("..", ".."))
	runtimeRegistry, err := jobruntime.Load(defaultContractRoot)
	if err != nil {
		t.Fatal(err)
	}
	// sync.team_autoimport ships at go_default in the checked-in contract
	// too, so the selected queue set is only complete once something reports it.
	// A fake sync-coordinator builder supplies that coverage so this test
	// stays isolated to what it actually exercises: the LaunchDarkly
	// provider-route-switch gate on the provider_sync builder.
	autoimportSpec, ok := runtimeRegistry.Descriptor(jobcontract.KindTeamAutoimport)
	if !ok {
		t.Fatal("sync.team_autoimport descriptor missing")
	}
	// sync.team_repo_ownership_derivation (CHAOS-4365 item 1b) also lives on
	// queue "sync" and is river-unconditionally, so the real sync-coordinator
	// builder always reports it too -- this fake must match, or queue
	// coverage validation (correctly) sees the queue as incompletely served.
	teamRepoOwnershipSpec, ok := runtimeRegistry.Descriptor(jobcontract.KindTeamRepoOwnershipDerivation)
	if !ok {
		t.Fatal("sync.team_repo_ownership_derivation descriptor missing")
	}
	// sync.provider_oauth_revocations (CHAOS-12010) is on queue "sync" too.
	providerRevocationsSpec, ok := runtimeRegistry.Descriptor(jobcontract.KindProviderOAuthRevocations)
	if !ok {
		t.Fatal("sync.provider_oauth_revocations descriptor missing")
	}
	// sync.external_push_expiry_sweep (CHAOS-12332) is on queue "sync" too.
	pushExpirySpec, ok := runtimeRegistry.Descriptor(jobcontract.KindExternalPushExpirySweep)
	if !ok {
		t.Fatal("sync.external_push_expiry_sweep descriptor missing")
	}
	database := &fakeWorkerDatabase{}
	sources := productionWorkerDependencySources
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return database, nil
	}
	sources.buildRiverProcess = fakeRiverProcessBuilder("river-worker")
	sources.buildOperational = nil
	sources.buildSyncCoordinator = func(
		context.Context, config.Config, workerDatabase, *jobruntime.Registry,
		jobruntime.Observer, *slog.Logger, *river.Workers,
	) (workerFamily, error) {
		return workerFamily{
			handlers: []jobruntime.HandlerSpec{autoimportSpec, teamRepoOwnershipSpec, providerRevocationsSpec, pushExpirySpec},
			queues:   []jobruntime.QueueBudget{{Queue: syncCoordinatorQueue, MaxWorkers: 4}},
		}, nil
	}
	sources.buildProviderSync = func(
		_ context.Context,
		_ config.Config,
		_ workerDatabase,
		_ *jobruntime.Registry,
		_ jobruntime.Observer,
		_ *slog.Logger,
		_ *river.Workers,
	) (workerFamily, error) {
		spec, ok := runtimeRegistry.Descriptor("sync.provider_unit")
		if !ok {
			t.Fatal("sync.provider_unit descriptor missing")
		}
		fold, ok := runtimeRegistry.Descriptor(jobcontract.KindDimensionFold)
		if !ok {
			t.Fatal("system.dimension_fold descriptor missing")
		}
		return workerFamily{
			handlers: []jobruntime.HandlerSpec{spec, fold},
			queues: []jobruntime.QueueBudget{
				{Queue: "sync_provider", MaxWorkers: 2},
			},
		}, nil
	}
	registry := health.NewRegistry(readinessTestCheckTimeout)
	_, err = configureWorkerDependenciesWithSources(
		context.Background(),
		func() config.Config {
			// The provider-unit queue is selected here, so readiness now
			// requires real work-item artifacts (CHAOS-4054).
			cfg := validGitHubWorkItemsRuntimeConfig(t)
			cfg.Queues = []string{"sync", "sync_provider"}
			cfg.RiverDatabaseSchema = "river"
			cfg.WorkerQueueConcurrency = map[string]int{"sync": 4, "sync_provider": 2}
			cfg.DomainDatabaseMaxConns = 4
			cfg.QueueDatabaseMaxConns = 2
			return cfg
		}(),
		registry, sources,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := (health.Gate{Registry: registry}).Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	status := registry.Readiness(context.Background())
	requireDefiniteReadinessAnswers(t, status)
	if !status.Ready {
		t.Fatalf("registered provider runtime readiness=%#v", status)
	}

	sources.buildProviderSync = nil
	// Drop the sync-coordinator fake too: this half isolates the
	// provider-route queue-topology gate itself, and partial handler
	// coverage (team_autoimport alone) would instead fail closed at
	// construction time -- the invariant TestNestedRiverClientCapabilityIsValidated
	// already proves -- before the readiness gate this assertion inspects
	// ever opens.
	sources.buildSyncCoordinator = nil
	missingRegistry := health.NewRegistry(readinessTestCheckTimeout)
	_, err = configureWorkerDependenciesWithSources(
		context.Background(),
		config.Config{
			Queues: []string{"sync", "sync_provider"}, RiverDatabaseSchema: "river",
			WorkerQueueConcurrency: map[string]int{"sync": 4, "sync_provider": 2},
			DomainDatabaseMaxConns: 4,
			QueueDatabaseMaxConns:  2,
		},
		missingRegistry, sources,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := (health.Gate{Registry: missingRegistry}).Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	missing := missingRegistry.Readiness(context.Background())
	// The two checks must FAIL by answering, not by timing out.
	requireDefiniteReadinessAnswers(t, missing)
	if !slices.Contains(missing.Failed, "provider_route_switches") ||
		!slices.Contains(missing.Failed, "queue_completeness") {
		t.Fatalf("missing provider runtime readiness=%#v", missing)
	}
}

func TestTransactionModeQueueControlHasActionableReadinessCategory(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	registry := health.NewRegistry(readinessTestCheckTimeout)
	components, err := configureWorkerDependencies(
		context.Background(),
		config.Config{
			Service:                 "dev-health-worker",
			Queues:                  []string{"coverage", "heartbeat", "retention", "webhooks"},
			WorkerQueueConcurrency:  map[string]int{"coverage": 1, "heartbeat": 1, "retention": 1, "webhooks": 4},
			DomainDatabaseURI:       secrets.NewValue("postgresql://domain_role:secret@pgbouncer/app"),
			QueueDatabaseURI:        secrets.NewValue("postgresql://queue_role:secret@pgbouncer/app"),
			QueueDatabaseMode:       config.QueueControlTransaction,
			RiverDatabaseSchema:     "river",
			DomainDatabaseMaxConns:  4,
			QueueDatabaseMaxConns:   2,
			DomainTransactionPooler: true,
		},
		registry,
	)
	if err != nil {
		t.Fatalf("configureWorkerDependencies() error = %v", err)
	}
	if len(components) != 0 {
		t.Fatalf("components = %d, want no pools for rejected queue-control mode", len(components))
	}
	if err := (health.Gate{Registry: registry}).Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	status := registry.Readiness(context.Background())
	want := []string{
		"domain_postgres",
		"domain_transaction",
		"execution_liveness",
		"posture_manifest_lockstep",
		"queue_completeness",
		"queue_control_config",
		"queue_postgres",
		"queued_contract_versions",
		"river_schema",
	}
	if status.Ready || !slices.Equal(status.Failed, want) {
		t.Fatalf("readiness = %#v, want sanitized failures %v", status, want)
	}
}

func TestSelectedQueuesUseRegistryBoundedJobDimensions(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	database := &fakeWorkerDatabase{telemetry: &fakeQueueTelemetry{
		snapshot: riverstore.QueueTelemetrySnapshot{
			Jobs: []riverstore.QueueJobTelemetry{
				{Queue: "heartbeat", Kind: "system.heartbeat", Available: 3},
				{Queue: "retention", Kind: "system.retention_cleanup", Available: 2},
			},
			Queues: []riverstore.QueueAgeTelemetry{
				{Queue: "heartbeat", OldestAvailableAge: 12 * time.Second},
				{Queue: "retention", OldestAvailableAge: 4 * time.Second},
			},
			QueueCapacities: []riverstore.QueueCapacityTelemetry{
				{Queue: "heartbeat", Capacity: 1, Running: 1, Saturation: 0.5},
			},
			QueueStates: []riverstore.QueueStateTelemetry{
				{Queue: "heartbeat", Scheduled: 7, Retryable: 3},
				{Queue: "retention", Scheduled: 2, Retryable: 5},
			},
		},
	}}
	// The ops kinds now ship at go_default, so the production operational
	// builder would demand a real postgres pool this test's fake database
	// cannot satisfy. This test only exercises the metrics path (registry-
	// bounded dimensions over queue telemetry), so the selected queue handlers are
	// demoted back to Celery here to keep it dormant and out of the way.
	_, contractRoot := demotedContractRoot(t, celeryRoutedOperationalKinds...)
	sources := productionWorkerDependencySources
	sources.contractRoot = contractRoot
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return database, nil
	}
	sources.newRiverClientID = func() string { return "test-client" }
	registry := health.NewRegistry(readinessTestCheckTimeout)
	_, err := configureWorkerDependenciesWithSources(
		context.Background(),
		config.Config{
			Service: "dev-health-worker", Queues: []string{"coverage", "heartbeat", "retention", "webhooks"},
			WorkerQueueConcurrency: map[string]int{"coverage": 1, "heartbeat": 1, "retention": 1, "webhooks": 4},
			RiverDatabaseSchema:    "river",
		},
		registry,
		sources,
	)
	if err != nil {
		t.Fatalf("configureWorkerDependenciesWithSources() error = %v", err)
	}
	var metrics bytes.Buffer
	if err := registry.WriteMetrics(&metrics); err != nil {
		t.Fatalf("write worker metrics: %v", err)
	}
	for _, metric := range []string{
		`worker_jobs_available{queue="heartbeat",kind="system.heartbeat"} 3`,
		`worker_jobs_available{queue="retention",kind="system.retention_cleanup"} 2`,
		`worker_job_oldest_age_seconds{queue="heartbeat"} 12`,
		`worker_execution_saturation_ratio{queue="heartbeat"} 0.5`,
		`worker_jobs_scheduled{queue="heartbeat"} 7`,
		`worker_jobs_retryable{queue="heartbeat"} 3`,
		`worker_jobs_scheduled{queue="retention"} 2`,
		`worker_jobs_retryable{queue="retention"} 5`,
		`worker_domain_state_mismatch_total{domain_type="maintenance_run"} 0`,
	} {
		if !bytes.Contains(metrics.Bytes(), []byte(metric)) {
			t.Fatalf("worker metrics missing %q:\n%s", metric, metrics.String())
		}
	}
}

// celeryRoutedOperationalKinds is every operational queue kind. The checked-in
// contract now ships all six at go_default, so a genuinely dormant queue set has to be
// built explicitly by demoting them back to Celery in a scoped fixture.
var celeryRoutedOperationalKinds = []string{
	jobcontract.KindBillingNotification,
	jobcontract.KindWebhookDelivery,
	jobcontract.KindHeartbeat,
	jobcontract.KindRetentionCleanup,
	jobcontract.KindSyncCoverageRefresh,
	jobcontract.KindLLMBudgetStaleReservations,
}

func TestCeleryRoutedHandlersCannotPassQueueCompleteness(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	database := &fakeWorkerDatabase{domainSaturation: 0.25, queueSaturation: 0.5}
	_, contractRoot := demotedContractRoot(t, celeryRoutedOperationalKinds...)
	sources := productionWorkerDependencySources
	sources.contractRoot = contractRoot
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return database, nil
	}

	registry := health.NewRegistry(readinessTestCheckTimeout)
	components, err := configureWorkerDependenciesWithSources(
		context.Background(),
		config.Config{
			Queues:                 []string{"coverage", "heartbeat", "retention", "webhooks"},
			WorkerQueueConcurrency: map[string]int{"coverage": 1, "heartbeat": 1, "retention": 1, "webhooks": 4},
			RiverDatabaseSchema:    "river",
			DomainDatabaseMaxConns: 4,
			QueueDatabaseMaxConns:  2,
		},
		registry,
		sources,
	)
	if err != nil {
		t.Fatalf("configureWorkerDependenciesWithSources() error = %v", err)
	}
	if len(components) != 3 || components[0].Name() != "postgres-runtime-pools" ||
		components[1].Name() != "queue-health-monitor" ||
		components[2].Name() != "preclaim-readiness" {
		t.Fatalf("components = %#v, want pools, telemetry and preclaim readiness (no self-probe: CHAOS-6818)", components)
	}
	if err := components[0].Start(context.Background()); err != nil {
		t.Fatalf("start pool lifecycle: %v", err)
	}
	if err := (health.Gate{Registry: registry}).Start(context.Background()); err != nil {
		t.Fatalf("open readiness gate: %v", err)
	}
	status := registry.Readiness(context.Background())
	if status.Ready || !slices.Equal(status.Failed, []string{"queue_completeness"}) {
		t.Fatalf("readiness = %#v, want only queue_completeness failure", status)
	}
	if database.telemetryConfig.ClientID == "" || !slices.Equal(
		[]string{
			database.telemetryConfig.Queues[0].Name,
			database.telemetryConfig.Queues[1].Name,
			database.telemetryConfig.Queues[2].Name,
			database.telemetryConfig.Queues[3].Name,
		},
		[]string{"coverage", "heartbeat", "retention", "webhooks"},
	) || database.telemetryConfig.Queues[0].MaxWorkers != 1 ||
		database.telemetryConfig.Queues[1].MaxWorkers != 1 ||
		database.telemetryConfig.Queues[2].MaxWorkers != 1 ||
		database.telemetryConfig.Queues[3].MaxWorkers != 4 {
		t.Fatalf("queue telemetry did not use deployment capacities: %#v", database.telemetryConfig)
	}
	var metrics bytes.Buffer
	if err := registry.WriteMetrics(&metrics); err != nil {
		t.Fatalf("write worker metrics: %v", err)
	}
	for _, metric := range []string{
		`worker_database_pool_saturation_ratio{pool="domain"} 0.25`,
		`worker_database_pool_saturation_ratio{pool="queue_control"} 0.5`,
	} {
		if !bytes.Contains(metrics.Bytes(), []byte(metric)) {
			t.Fatalf("worker metrics missing %q", metric)
		}
	}
	if err := components[0].Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown pool lifecycle: %v", err)
	}
	if !database.closed.Load() {
		t.Fatal("pool lifecycle did not close both runtime pools")
	}
}

// TestQueueTelemetryConfigUsesConfiguredTimeout pins CHAOS-5615: before this,
// riverstore.QueueTelemetryConfig.QueryTimeout was never set by
// buildQueueTelemetry, so every deploy silently ran the queue-telemetry query
// on riverstore's own hardcoded 2s default regardless of cfg.HealthCheckTimeout
// or any other operator-configured budget -- the prod incident's
// --health-check-timeout=10s workaround had NO effect on this query's own
// timeout without this wire-up. config.Load's own floor (QueueTelemetryTimeout
// >= HealthCheckTimeout) is covered separately in internal/platform/config;
// this test pins only that buildQueueTelemetry actually reads and forwards
// whatever config.Config.QueueTelemetryTimeout already resolved to.
func TestQueueTelemetryConfigUsesConfiguredTimeout(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	database := &fakeWorkerDatabase{domainSaturation: 0.25, queueSaturation: 0.5}
	_, contractRoot := demotedContractRoot(t, celeryRoutedOperationalKinds...)
	sources := productionWorkerDependencySources
	sources.contractRoot = contractRoot
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return database, nil
	}

	_, err := configureWorkerDependenciesWithSources(
		context.Background(),
		config.Config{
			Queues:                 []string{"coverage", "heartbeat", "retention", "webhooks"},
			WorkerQueueConcurrency: map[string]int{"coverage": 1, "heartbeat": 1, "retention": 1, "webhooks": 4},
			RiverDatabaseSchema:    "river",
			DomainDatabaseMaxConns: 4,
			QueueDatabaseMaxConns:  2,
			QueueTelemetryTimeout:  17 * time.Second,
		},
		health.NewRegistry(readinessTestCheckTimeout),
		sources,
	)
	if err != nil {
		t.Fatalf("configureWorkerDependenciesWithSources() error = %v", err)
	}
	if database.telemetryConfig.QueryTimeout != 17*time.Second {
		t.Fatalf("QueueTelemetryConfig.QueryTimeout = %s, want the configured 17s forwarded from config.Config", database.telemetryConfig.QueryTimeout)
	}
}

// TestNoCompiledCapabilityClaimSurvives pins the CUT-02 removal of the
// compiled-kind advertisement. Capability is what a builder constructed; there
// is no list a dormant package can appear on to look registered.
func TestNoCompiledCapabilityClaimSurvives(t *testing.T) {
	t.Parallel()
	sources := productionWorkerDependencySources
	if sources.buildOperational == nil || sources.buildDaily == nil ||
		sources.buildWorkgraph == nil || sources.buildProviderSync == nil {
		t.Fatal("production dependency sources lost a concrete builder")
	}
}

func TestSelectedQueuesComposeMultipleBuilderFamilies(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	runtimeRegistry, contractRoot := executableHeavyRegistry(t, true)
	database := &fakeWorkerDatabase{}
	sources := productionWorkerDependencySources
	sources.contractRoot = contractRoot
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return database, nil
	}
	sources.loadRuntimeRegistry = func(string) (*jobruntime.Registry, error) {
		return runtimeRegistry, nil
	}
	sources.buildRiverProcess = fakeRiverProcessBuilder("river-worker")
	reportKinds := map[string]bool{
		jobcontract.KindReportExecuteOnDemand:  true,
		jobcontract.KindReportExecuteScheduled: true,
	}
	// dailyKinds also covers the remaining-metrics families: their route is
	// cross-validated against families.json's unconditional "river" value,
	// so they stay executable regardless of this fixture and the fake
	// "daily" builder below must report them or queue completeness sees
	// uncovered registry kinds.
	dailyKinds := map[string]bool{
		jobcontract.KindDailyMetricsDispatch:         true,
		jobcontract.KindDailyMetricsPartition:        true,
		jobcontract.KindDailyMetricsFinalize:         true,
		jobcontract.KindRemainingCapacity:            true,
		jobcontract.KindRemainingComplexity:          true,
		jobcontract.KindRemainingDORA:                true,
		jobcontract.KindRemainingMembership:          true,
		jobcontract.KindRemainingRecommendations:     true,
		jobcontract.KindRemainingReleaseImpact:       true,
		jobcontract.KindRemainingWorkItemAttribution: true,
	}
	// The real report builder is replaced by a fake here so the composition
	// rules are tested without a ClickHouse dependency; the production builder
	// has its own coverage.
	sources.buildReports = nil
	sources.buildOperational = fakeHandlerBuilder(
		"reports", selectSpecs(mustSelectedQueueSpecs(
			t, runtimeRegistry, "investment", "metrics", "reports", "workgraph",
		), reportKinds),
		jobruntime.QueueBudget{Queue: "reports", MaxWorkers: 2},
	)
	sources.buildDaily = fakeHandlerBuilder(
		"daily", selectSpecs(mustSelectedQueueSpecs(
			t, runtimeRegistry, "investment", "metrics", "reports", "workgraph",
		), dailyKinds),
		jobruntime.QueueBudget{Queue: "metrics", MaxWorkers: 2},
	)

	components, err := configureWorkerDependenciesWithSources(
		context.Background(),
		config.Config{
			Queues:                 []string{"metrics", "reports"},
			WorkerQueueConcurrency: map[string]int{"metrics": 2, "reports": 2},
			WorkerGroup:            "metrics-reports-test",
			ShutdownTimeout:        7_260 * time.Second,
			RiverDatabaseSchema:    "river",
			DomainDatabaseMaxConns: 4,
			QueueDatabaseMaxConns:  2,
		},
		health.NewRegistry(time.Second),
		sources,
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(components) != 4 || components[2].Name() != "preclaim-readiness" ||
		components[3].Name() != "river-workers" {
		t.Fatalf("composed components = %#v", components)
	}
	processWorkers, ok := components[3].(workerProcessComponent)
	if !ok || len(processWorkers.components) != 1 ||
		processWorkers.components[0].Name() != "river-worker" ||
		processWorkers.ShutdownBudget() != 7_200*time.Second {
		t.Fatalf("worker process = %#v", components[3])
	}
}

func TestSelectedQueuesRejectDuplicateOrMissingBuilderHandlers(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	for _, test := range []struct {
		name   string
		first  []string
		second []string
	}{
		{
			name: "duplicate",
			first: []string{
				jobcontract.KindReportExecuteOnDemand,
				jobcontract.KindReportExecuteScheduled,
			},
			second: []string{
				jobcontract.KindReportExecuteScheduled,
				jobcontract.KindDailyMetricsDispatch,
				jobcontract.KindDailyMetricsPartition,
				jobcontract.KindDailyMetricsFinalize,
			},
		},
		{
			name: "missing",
			first: []string{
				jobcontract.KindReportExecuteOnDemand,
			},
			second: []string{
				jobcontract.KindDailyMetricsDispatch,
				jobcontract.KindDailyMetricsPartition,
				jobcontract.KindDailyMetricsFinalize,
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			runtimeRegistry, contractRoot := executableHeavyRegistry(t, true)
			database := &fakeWorkerDatabase{}
			sources := productionWorkerDependencySources
			sources.contractRoot = contractRoot
			sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
				return database, nil
			}
			sources.loadRuntimeRegistry = func(string) (*jobruntime.Registry, error) {
				return runtimeRegistry, nil
			}
			sources.buildReports = nil
			sources.buildOperational = fakeHandlerBuilder(
				"first", selectNamedSpecs(runtimeRegistry, test.first),
				jobruntime.QueueBudget{Queue: "reports", MaxWorkers: 2},
			)
			sources.buildDaily = fakeHandlerBuilder(
				"second", selectNamedSpecs(runtimeRegistry, test.second),
				jobruntime.QueueBudget{Queue: "metrics", MaxWorkers: 2},
			)
			_, err := configureWorkerDependenciesWithSources(
				context.Background(),
				config.Config{Queues: []string{"investment", "metrics", "reports", "workgraph"}, RiverDatabaseSchema: "river"},
				health.NewRegistry(time.Second),
				sources,
			)
			if !errors.Is(err, errWorkerDependencyUnavailable) || !database.closed.Load() {
				t.Fatalf("configure error=%v database_closed=%t", err, database.closed.Load())
			}
		})
	}
}

// TestComposeSelectedWorkerFamiliesLogsTheBuilderFailureCause is the
// CHAOS-4993 regression test: composeSelectedWorkerFamilies's own error
// return carries no detail (a bare sentinel, no %w wrapping), so before this
// fix a composition failure gave an operator only
// "worker_family_composition_failed" and nothing else to diagnose from.
// dependencies.go now logs the builder's real cause at the point of failure
// (see the "worker family builder failed" logger.Error call in `build`
// inside composeSelectedWorkerFamilies) -- but nothing previously asserted
// that the cause text actually reaches the log surface, as opposed to just
// making composition fail. This test captures the logger's own output and
// checks the underlying error's distinctive text is present in it.
func TestComposeSelectedWorkerFamiliesLogsTheBuilderFailureCause(t *testing.T) {
	const causeMarker = "synthetic dependency failure: db61f3f4-marker"
	builderErr := errors.New(causeMarker)
	sources := workerDependencySources{
		buildOperational: func(
			config.Config, workerDatabase, *jobruntime.Registry,
			jobruntime.Observer, *slog.Logger, *river.Workers,
		) (workerFamily, error) {
			return workerFamily{}, builderErr
		},
	}
	var logOutput bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logOutput, nil))

	_, err := composeSelectedWorkerFamilies(
		context.Background(), config.Config{}, &fakeWorkerDatabase{}, nil,
		nil, logger, river.NewWorkers(), sources,
	)
	if !errors.Is(err, builderErr) {
		t.Fatalf("composeSelectedWorkerFamilies() error = %v, want errors.Is(err, builderErr)", err)
	}
	if !strings.Contains(logOutput.String(), causeMarker) {
		t.Fatalf(
			"composeSelectedWorkerFamilies() logged %q, want it to contain the builder failure cause %q -- "+
				"the cause did not survive to the log surface",
			logOutput.String(), causeMarker,
		)
	}
}

func TestProductionDailyBuilderFailsClosedWithoutClickHouse(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	runtimeRegistry, contractRoot := executableHeavyRegistry(t, false)
	ctx := context.Background()
	domainPool, err := pgxpool.New(ctx, "postgresql://domain@127.0.0.1:1/devhealth")
	if err != nil {
		t.Fatal(err)
	}
	queuePool, err := pgxpool.New(ctx, "postgresql://queue@127.0.0.1:1/devhealth")
	if err != nil {
		domainPool.Close()
		t.Fatal(err)
	}
	database := &postgresWorkerDatabase{
		pools: &postgres.RuntimePools{Domain: domainPool, QueueControl: queuePool},
	}
	sources := productionWorkerDependencySources
	sources.contractRoot = contractRoot
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return database, nil
	}
	sources.loadRuntimeRegistry = func(string) (*jobruntime.Registry, error) {
		return runtimeRegistry, nil
	}
	_, err = configureWorkerDependenciesWithSources(
		ctx,
		config.Config{
			Queues:                   []string{"investment", "metrics", "reports", "workgraph"},
			RiverDatabaseSchema:      "river",
			DomainDatabaseMaxConns:   4,
			QueueDatabaseMaxConns:    2,
			OperationalBridgeTimeout: time.Second,
		},
		health.NewRegistry(time.Second),
		sources,
		slog.Default(),
	)
	if !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("configure without ClickHouse = %v, want dependency refusal", err)
	}
}

func TestProductionOperationalBuilderConstructsNativeSyncCoverageRefresh(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	runtimeRegistry, err := jobruntime.Load("contracts/jobs/v1")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	domainPool, err := pgxpool.New(ctx, "postgresql://domain@127.0.0.1:1/devhealth")
	if err != nil {
		t.Fatal(err)
	}
	queuePool, err := pgxpool.New(ctx, "postgresql://queue@127.0.0.1:1/devhealth")
	if err != nil {
		domainPool.Close()
		t.Fatal(err)
	}
	database := &postgresWorkerDatabase{
		pools: &postgres.RuntimePools{Domain: domainPool, QueueControl: queuePool},
	}
	sources := productionWorkerDependencySources
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return database, nil
	}
	sources.loadRuntimeRegistry = func(string) (*jobruntime.Registry, error) {
		return runtimeRegistry, nil
	}
	components, err := configureWorkerDependenciesWithSources(
		ctx,
		config.Config{
			Queues:                   []string{"coverage", "heartbeat", "retention", "webhooks"},
			WorkerQueueConcurrency:   map[string]int{"coverage": 1, "heartbeat": 1, "retention": 1, "webhooks": 4},
			RiverDatabaseSchema:      "river",
			DomainDatabaseMaxConns:   4,
			QueueDatabaseMaxConns:    2,
			OperationalBridgeTimeout: time.Second,
		},
		health.NewRegistry(time.Second),
		sources,
		slog.Default(),
	)
	if err != nil {
		t.Fatal(err)
	}
	// 5 -> 6 under CHAOS-5296: the external-recompute drain is a lifecycle
	// component of this process now. Naming each position rather than only
	// counting is what makes an accidental reordering (which changes shutdown
	// order) fail here instead of in production.
	// CHAOS-10014 adds the admin cancel-request drain after it.
	if len(components) != 6 || components[0].Name() != "postgres-runtime-pools" ||
		components[1].Name() != "queue-health-monitor" ||
		components[2].Name() != "external-recompute-drain" ||
		components[3].Name() != "sync-run-cancel-request-drain" ||
		components[4].Name() != "preclaim-readiness" ||
		components[5].Name() != "river-workers" {
		t.Fatalf("production components = %#v", components)
	}
	queueWorkers, ok := components[5].(workerProcessComponent)
	if !ok || queueWorkers.presence == nil {
		t.Fatalf("production queue lifecycle = %#v", components[5])
	}
	presence, ok := queueWorkers.presence.(*jobruntime.WorkerPresence)
	if !ok || presence == nil {
		t.Fatalf("production worker presence = %#v", queueWorkers.presence)
	}
	if err := components[0].Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestWorkerQueueSelectionRejectsProcessShutdownTimeoutBelowContract(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	sources := productionWorkerDependencySources
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return &fakeWorkerDatabase{}, nil
	}
	dependencies := buildWorkerDependencies(context.Background(), config.Config{
		Queues:                 []string{"coverage", "heartbeat", "retention", "webhooks"},
		WorkerQueueConcurrency: map[string]int{"coverage": 1, "heartbeat": 1, "retention": 1, "webhooks": 4},
		ShutdownTimeout:        959 * time.Second,
	}, sources)
	defer dependencies.close()
	if !errors.Is(dependencies.startupErr, errWorkerDependencyUnavailable) {
		t.Fatalf("startup error = %v, want shutdown contract refusal", dependencies.startupErr)
	}
}

func TestUnsupportedAvailableContractVersionFailsClosed(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	database := &fakeWorkerDatabase{telemetry: &fakeQueueTelemetry{
		snapshot: riverstore.QueueTelemetrySnapshot{
			Jobs: []riverstore.QueueJobTelemetry{
				{Queue: "heartbeat", Kind: "system.heartbeat"},
				{Queue: "retention", Kind: "system.retention_cleanup"},
			},
			Queues: []riverstore.QueueAgeTelemetry{{Queue: "heartbeat"}, {Queue: "retention"}},
		},
		checkErr: riverstore.ErrUnsupportedAvailableContractVersion,
	}}
	// Demote the ops kinds so the production operational builder (which now
	// requires a real postgres pool once they are executable) stays a
	// no-op; this test only exercises the queued-contract-versions gate.
	_, contractRoot := demotedContractRoot(t, celeryRoutedOperationalKinds...)
	sources := productionWorkerDependencySources
	sources.contractRoot = contractRoot
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) { return database, nil }
	sources.newRiverClientID = func() string { return "test-client" }

	registry := health.NewRegistry(readinessTestCheckTimeout)
	if _, err := configureWorkerDependenciesWithSources(
		context.Background(),
		config.Config{
			Queues:                 []string{"coverage", "heartbeat", "retention", "webhooks"},
			WorkerQueueConcurrency: map[string]int{"coverage": 1, "heartbeat": 1, "retention": 1, "webhooks": 4},
			RiverDatabaseSchema:    "river",
		},
		registry,
		sources,
	); err != nil {
		t.Fatal(err)
	}
	if err := (health.Gate{Registry: registry}).Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	status := registry.Readiness(context.Background())
	want := []string{"queue_completeness", "queued_contract_versions"}
	if status.Ready || !slices.Equal(status.Failed, want) {
		t.Fatalf("readiness = %#v, want failed %v", status, want)
	}
}

func TestQueueTelemetryFailureMakesMetricsUnavailable(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	database := &fakeWorkerDatabase{telemetry: &fakeQueueTelemetry{
		snapshotErr: errors.New("postgresql://queue:secret@db/app"),
	}}
	// Demote the ops kinds so the production operational builder (which now
	// requires a real postgres pool once they are executable) stays a
	// no-op; this test only exercises the queue-telemetry metrics path.
	_, contractRoot := demotedContractRoot(t, celeryRoutedOperationalKinds...)
	sources := productionWorkerDependencySources
	sources.contractRoot = contractRoot
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) { return database, nil }
	sources.newRiverClientID = func() string { return "test-client" }

	registry := health.NewRegistry(readinessTestCheckTimeout)
	if _, err := configureWorkerDependenciesWithSources(
		context.Background(),
		config.Config{
			Queues:                 []string{"coverage", "heartbeat", "retention", "webhooks"},
			WorkerQueueConcurrency: map[string]int{"coverage": 1, "heartbeat": 1, "retention": 1, "webhooks": 4},
			RiverDatabaseSchema:    "river",
		},
		registry,
		sources,
	); err != nil {
		t.Fatal(err)
	}
	var metrics bytes.Buffer
	if err := registry.WriteMetrics(&metrics); !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("WriteMetrics() error = %v, want stable unavailable error", err)
	}
	if metrics.Len() != 0 {
		t.Fatalf("failed scrape emitted partial metrics:\n%s", metrics.String())
	}
}

func TestMissingContractArtifactsFailRegistryAndQueueChecks(t *testing.T) {
	database := &fakeWorkerDatabase{}
	sources := productionWorkerDependencySources
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return database, nil
	}
	sources.contractRoot = filepath.Join(t.TempDir(), "missing-contracts")

	registry := health.NewRegistry(readinessTestCheckTimeout)
	_, err := configureWorkerDependenciesWithSources(
		context.Background(),
		config.Config{Queues: []string{"coverage", "heartbeat", "retention", "webhooks"}, RiverDatabaseSchema: "river"},
		registry,
		sources,
	)
	if err != nil {
		t.Fatalf("configureWorkerDependenciesWithSources() error = %v", err)
	}
	if err := (health.Gate{Registry: registry}).Start(context.Background()); err != nil {
		t.Fatalf("open readiness gate: %v", err)
	}
	status := registry.Readiness(context.Background())
	want := []string{"job_registry", "queue_completeness"}
	if status.Ready || !slices.Equal(status.Failed, want) {
		t.Fatalf("readiness = %#v, want failed %v", status, want)
	}
}

func TestReadinessRegistrationFailureClosesConstructedPools(t *testing.T) {
	database := &fakeWorkerDatabase{}
	sources := productionWorkerDependencySources
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return database, nil
	}
	sources.contractRoot = filepath.Join(t.TempDir(), "missing-contracts")

	registry := health.NewRegistry(readinessTestCheckTimeout)
	if err := registry.RegisterRequired("domain_postgres", func(context.Context) error { return nil }); err != nil {
		t.Fatalf("register collision: %v", err)
	}
	if _, err := configureWorkerDependenciesWithSources(
		context.Background(),
		config.Config{Queues: []string{"coverage", "heartbeat", "retention", "webhooks"}, RiverDatabaseSchema: "river"},
		registry,
		sources,
	); err == nil {
		t.Fatal("duplicate readiness registration unexpectedly succeeded")
	}
	if !database.closed.Load() {
		t.Fatal("registration failure leaked constructed runtime pools")
	}
}

func fakeHandlerBuilder(
	_ string,
	specs []jobruntime.HandlerSpec,
	queues ...jobruntime.QueueBudget,
) workerFamilyBuilder {
	return func(
		config.Config,
		workerDatabase,
		*jobruntime.Registry,
		jobruntime.Observer,
		*slog.Logger,
		*river.Workers,
	) (workerFamily, error) {
		return workerFamily{
			handlers: specs, queues: queues,
		}, nil
	}
}

func fakeRiverProcessBuilder(name string) workerProcessBuilder {
	return func(
		config.Config,
		workerDatabase,
		*river.Workers,
		workerFamily,
		*slog.Logger,
	) (lifecycle.Component, error) {
		return namedComponent(name), nil
	}
}

func executableHeavyRegistry(
	t *testing.T,
	promoteReports bool,
) (*jobruntime.Registry, string) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "v1")
	if err := os.CopyFS(root, os.DirFS(defaultContractRoot)); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "migration-state.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var document struct {
		SchemaVersion int              `json:"schema_version"`
		Jobs          []map[string]any `json:"jobs"`
	}
	if err := json.Unmarshal(data, &document); err != nil {
		t.Fatal(err)
	}
	// The checked-in contract now ships every batch queue kind at
	// go_default, but this fixture only exercises the daily-metrics and
	// (optionally) report builders. work-graph and investment have no
	// builder in this binary at all, so they are demoted back to Celery here
	// -- otherwise the selected queue set would demand handlers nothing ever
	// constructs. The remaining-metrics families are left alone: their route
	// is cross-validated against families.json's own (unconditional) "river"
	// value, so demoting them independently would make the fixture
	// internally inconsistent rather than scoped.
	demoted := map[string]bool{
		jobcontract.KindWorkGraphBuild:        true,
		jobcontract.KindInvestmentMaterialize: true,
	}
	for _, job := range document.Jobs {
		kind, _ := job["kind"].(string)
		switch {
		case strings.HasPrefix(kind, "metrics.daily_"):
			// CHAOS-5320: the real checked-in rollback_route for these kinds
			// is "none" now (celery is no longer resolvable fleet-wide), but
			// this fixture deliberately exercises the plain go_default/river
			// shape, which requires rollback=celery per
			// validateMigrationPolicy's state table -- set it explicitly
			// rather than relying on the base document's real value.
			job["state"] = "go_default"
			job["route"] = "river"
			job["rollback_route"] = "celery"
		case strings.HasPrefix(kind, "report.execute_"):
			if promoteReports {
				job["state"] = "go_default"
				job["route"] = "river"
				job["rollback_route"] = "celery"
			} else {
				job["state"] = "go_implemented"
				job["route"] = "celery"
				job["rollback_route"] = "celery"
			}
		case demoted[kind]:
			job["state"] = "go_implemented"
			job["route"] = "celery"
			job["rollback_route"] = "celery"
		}
	}
	encoded, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	registry, err := jobruntime.Load(root)
	if err != nil {
		t.Fatal(err)
	}
	return registry, root
}

func selectSpecs(
	specs []jobruntime.HandlerSpec,
	kinds map[string]bool,
) []jobruntime.HandlerSpec {
	var result []jobruntime.HandlerSpec
	for _, spec := range specs {
		if kinds[spec.Kind] {
			result = append(result, spec)
		}
	}
	return result
}

func mustSelectedQueueSpecs(
	t *testing.T,
	registry *jobruntime.Registry,
	queues ...string,
) []jobruntime.HandlerSpec {
	t.Helper()
	specs, err := registry.SelectedQueues(queues)
	if err != nil {
		t.Fatal(err)
	}
	return specs
}

func selectNamedSpecs(
	registry *jobruntime.Registry,
	kinds []string,
) []jobruntime.HandlerSpec {
	result := make([]jobruntime.HandlerSpec, 0, len(kinds))
	for _, kind := range kinds {
		spec, _ := registry.Descriptor(kind)
		result = append(result, spec)
	}
	return result
}

// TestExecutableReportKindsWithoutAdaptersCloseReadiness is the CUT-02
// acceptance proof. With both report kinds routed to River, a heavy worker that
// constructs only the daily adapters must refuse to start: the registry says
// two more kinds are fetchable and nothing in this binary can execute them.
func TestExecutableReportKindsWithoutAdaptersCloseReadiness(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	runtimeRegistry, contractRoot := executableHeavyRegistry(t, true)
	ctx := context.Background()
	domainPool, err := pgxpool.New(ctx, "postgresql://domain@127.0.0.1:1/devhealth")
	if err != nil {
		t.Fatal(err)
	}
	defer domainPool.Close()
	queuePool, err := pgxpool.New(ctx, "postgresql://queue@127.0.0.1:1/devhealth")
	if err != nil {
		t.Fatal(err)
	}
	defer queuePool.Close()
	database := &postgresWorkerDatabase{
		pools: &postgres.RuntimePools{Domain: domainPool, QueueControl: queuePool},
	}
	sources := productionWorkerDependencySources
	sources.contractRoot = contractRoot
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return database, nil
	}
	sources.loadRuntimeRegistry = func(string) (*jobruntime.Registry, error) {
		return runtimeRegistry, nil
	}
	// The report family is deliberately absent, exactly as production was
	// before CUT-03 wired it.
	sources.buildReports = nil

	_, err = configureWorkerDependenciesWithSources(
		ctx,
		config.Config{
			Queues:                   []string{"investment", "metrics", "reports", "workgraph"},
			RiverDatabaseSchema:      "river",
			DomainDatabaseMaxConns:   4,
			QueueDatabaseMaxConns:    2,
			OperationalBridgeTimeout: time.Second,
		},
		health.NewRegistry(time.Second),
		sources,
		slog.Default(),
	)
	if !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("configure error = %v, want unconstructed report kinds to close readiness", err)
	}
}

// TestFakeBuilderCannotSatisfyQueueCoverage proves a builder cannot buy
// readiness by inventing handler specs. Coverage counts alone are not enough:
// every constructed spec is compared field by field with the registry.
func TestFakeBuilderCannotSatisfyQueueCoverage(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	runtimeRegistry, contractRoot := executableHeavyRegistry(t, true)
	heavy := mustSelectedQueueSpecs(t, runtimeRegistry, "investment", "metrics", "reports", "workgraph")
	reports := selectSpecs(heavy, map[string]bool{
		jobcontract.KindReportExecuteOnDemand:  true,
		jobcontract.KindReportExecuteScheduled: true,
	})
	daily := selectSpecs(heavy, map[string]bool{
		jobcontract.KindDailyMetricsDispatch:  true,
		jobcontract.KindDailyMetricsPartition: true,
		jobcontract.KindDailyMetricsFinalize:  true,
	})

	for _, test := range []struct {
		name   string
		mutate func([]jobruntime.HandlerSpec)
	}{
		{"drifted timeout", func(specs []jobruntime.HandlerSpec) {
			specs[0].Timeout += time.Second
		}},
		{"drifted route", func(specs []jobruntime.HandlerSpec) {
			specs[0].Route = "celery"
		}},
		{"drifted queue", func(specs []jobruntime.HandlerSpec) {
			specs[0].Queue = "metrics"
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			forged := append([]jobruntime.HandlerSpec(nil), reports...)
			test.mutate(forged)
			database := &fakeWorkerDatabase{}
			sources := productionWorkerDependencySources
			sources.contractRoot = contractRoot
			sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
				return database, nil
			}
			sources.loadRuntimeRegistry = func(string) (*jobruntime.Registry, error) {
				return runtimeRegistry, nil
			}
			sources.buildReports = nil
			sources.buildOperational = fakeHandlerBuilder(
				"forged-reports", forged,
				jobruntime.QueueBudget{Queue: "reports", MaxWorkers: 2},
			)
			sources.buildDaily = fakeHandlerBuilder(
				"daily", daily,
				jobruntime.QueueBudget{Queue: "metrics", MaxWorkers: 2},
			)
			sources.buildWorkgraph = nil
			_, err := configureWorkerDependenciesWithSources(
				context.Background(),
				config.Config{
					Queues:                 []string{"metrics"},
					RiverDatabaseSchema:    "river",
					DomainDatabaseMaxConns: 4,
					QueueDatabaseMaxConns:  2,
				},
				health.NewRegistry(time.Second),
				sources,
			)
			if !errors.Is(err, errWorkerDependencyUnavailable) {
				t.Fatalf("configure error = %v, want forged handler rejection", err)
			}
		})
	}
}

// TestConstructedQueueBudgetMustMatchDeploymentManifest proves the runtime
// cannot quietly consume a queue at a capacity the reviewed manifest never
// budgeted.
func TestConstructedQueueBudgetMustMatchDeploymentManifest(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	runtimeRegistry, contractRoot := executableHeavyRegistry(t, false)
	// The remaining-metrics families stay executable regardless of this
	// fixture (their route is cross-validated against families.json's
	// unconditional "river" value), so the fake "daily" builder below must
	// report them too or queue completeness sees uncovered registry kinds
	// before the queue-budget assertions this test actually exercises ever
	// run.
	daily := selectSpecs(mustSelectedQueueSpecs(
		t, runtimeRegistry, "investment", "metrics", "reports", "workgraph",
	), map[string]bool{
		jobcontract.KindDailyMetricsDispatch:         true,
		jobcontract.KindDailyMetricsPartition:        true,
		jobcontract.KindDailyMetricsFinalize:         true,
		jobcontract.KindRemainingCapacity:            true,
		jobcontract.KindRemainingComplexity:          true,
		jobcontract.KindRemainingDORA:                true,
		jobcontract.KindRemainingMembership:          true,
		jobcontract.KindRemainingRecommendations:     true,
		jobcontract.KindRemainingReleaseImpact:       true,
		jobcontract.KindRemainingWorkItemAttribution: true,
	})
	for _, test := range []struct {
		name    string
		queue   jobruntime.QueueBudget
		wantErr bool
	}{
		{
			name:  "matching budget",
			queue: jobruntime.QueueBudget{Queue: "metrics", MaxWorkers: 2},
		},
		{
			name:    "over-budget workers",
			queue:   jobruntime.QueueBudget{Queue: "metrics", MaxWorkers: 8},
			wantErr: true,
		},
		{
			name:    "unbudgeted queue",
			queue:   jobruntime.QueueBudget{Queue: "metrics_shadow", MaxWorkers: 2},
			wantErr: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			database := &fakeWorkerDatabase{}
			sources := productionWorkerDependencySources
			sources.contractRoot = contractRoot
			sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
				return database, nil
			}
			sources.loadRuntimeRegistry = func(string) (*jobruntime.Registry, error) {
				return runtimeRegistry, nil
			}
			sources.buildRiverProcess = fakeRiverProcessBuilder("river-worker")
			sources.buildReports = nil
			sources.buildWorkgraph = nil
			sources.buildOperational = nil
			sources.buildDaily = fakeHandlerBuilder("daily", daily, test.queue)
			_, err := configureWorkerDependenciesWithSources(
				context.Background(),
				config.Config{
					Queues:                 []string{"metrics"},
					WorkerQueueConcurrency: map[string]int{"metrics": 2},
					ShutdownTimeout:        7_260 * time.Second,
					RiverDatabaseSchema:    "river",
					DomainDatabaseMaxConns: 4,
					QueueDatabaseMaxConns:  2,
				},
				health.NewRegistry(time.Second),
				sources,
			)
			if test.wantErr != errors.Is(err, errWorkerDependencyUnavailable) {
				t.Fatalf("configure error = %v, wantErr = %t", err, test.wantErr)
			}
		})
	}
}

// TestSelectedQueueCapabilityIsValidatedAcrossBuilderFamilies proves a handler
// contributed by a separate builder is covered by exact startup validation.
// All builders now register into one River client, and capability reaches
// validation through one canonical channel before that client starts.
func TestSelectedQueueCapabilityIsValidatedAcrossBuilderFamilies(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	runtimeRegistry, contractRoot := promotedContractRoot(t, jobcontract.KindTeamAutoimport)
	providerSpec, ok := runtimeRegistry.Descriptor(jobcontract.KindSyncProviderUnit)
	if !ok {
		t.Fatal("sync.provider_unit descriptor missing")
	}
	foldSpec, ok := runtimeRegistry.Descriptor(jobcontract.KindDimensionFold)
	if !ok {
		t.Fatal("system.dimension_fold descriptor missing")
	}
	autoimportSpec, ok := runtimeRegistry.Descriptor(jobcontract.KindTeamAutoimport)
	if !ok {
		t.Fatal("sync.team_autoimport descriptor missing")
	}
	teamRepoOwnershipSpec, ok := runtimeRegistry.Descriptor(jobcontract.KindTeamRepoOwnershipDerivation)
	if !ok {
		t.Fatal("sync.team_repo_ownership_derivation descriptor missing")
	}
	// sync.provider_oauth_revocations (CHAOS-12010) is on queue "sync" too.
	providerRevocationsSpec, ok := runtimeRegistry.Descriptor(jobcontract.KindProviderOAuthRevocations)
	if !ok {
		t.Fatal("sync.provider_oauth_revocations descriptor missing")
	}
	pushExpirySpec, ok := runtimeRegistry.Descriptor(jobcontract.KindExternalPushExpirySweep)
	if !ok {
		t.Fatal("sync.external_push_expiry_sweep descriptor missing")
	}

	syncConfig := config.Config{
		Queues:                 []string{"sync", "sync_provider"},
		WorkerQueueConcurrency: map[string]int{"sync": 4, "sync_provider": 2},
		ShutdownTimeout:        7_260 * time.Second,
		RiverDatabaseSchema:    "river",
		DomainDatabaseMaxConns: 4,
		QueueDatabaseMaxConns:  2,
	}
	baseSources := func() workerDependencySources {
		sources := productionWorkerDependencySources
		sources.contractRoot = contractRoot
		sources.loadRuntimeRegistry = func(string) (*jobruntime.Registry, error) {
			return runtimeRegistry, nil
		}
		sources.buildRiverProcess = fakeRiverProcessBuilder("river-worker")
		sources.buildProviderSync = func(
			context.Context, config.Config, workerDatabase,
			*jobruntime.Registry, jobruntime.Observer, *slog.Logger, *river.Workers,
		) (workerFamily, error) {
			return workerFamily{
				handlers: []jobruntime.HandlerSpec{providerSpec, foldSpec},
				queues: []jobruntime.QueueBudget{
					{Queue: "sync_provider", MaxWorkers: 2},
				},
			}, nil
		}
		return sources
	}

	for _, test := range []struct {
		name      string
		reported  bool
		wantReady bool
	}{
		{name: "unreported nested handler closes readiness"},
		{name: "reported nested handler completes the queue set", reported: true, wantReady: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			database := &fakeWorkerDatabase{}
			sources := baseSources()
			sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
				return database, nil
			}
			sources.buildSyncCoordinator = func(
				context.Context, config.Config, workerDatabase, *jobruntime.Registry,
				jobruntime.Observer, *slog.Logger, *river.Workers,
			) (workerFamily, error) {
				family := workerFamily{}
				if test.reported {
					family.handlers = []jobruntime.HandlerSpec{autoimportSpec, teamRepoOwnershipSpec, providerRevocationsSpec, pushExpirySpec}
					family.queues = []jobruntime.QueueBudget{
						{Queue: "sync", MaxWorkers: 4},
					}
				}
				return family, nil
			}
			registry := health.NewRegistry(readinessTestCheckTimeout)
			_, err := configureWorkerDependenciesWithSources(
				context.Background(), syncConfig, registry, sources,
			)
			if test.wantReady {
				if err != nil {
					t.Fatalf("configure error = %v", err)
				}
			} else if !errors.Is(err, errWorkerDependencyUnavailable) {
				t.Fatalf("configure error = %v, want unavailable", err)
			}
			if err := (health.Gate{Registry: registry}).Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			status := registry.Readiness(context.Background())
			if failed := slices.Contains(status.Failed, "queue_completeness"); failed == test.wantReady {
				t.Fatalf("readiness = %#v, want queue_completeness failure = %t",
					status, !test.wantReady)
			}
		})
	}
}

// TestOperationalDatabaseFailureCrashesInsteadOfIdlingUnready is CHAOS-3873
// evidence. A DSN that cannot be opened for an operational reason used to
// return nil, nil: the shell started, readiness failed forever, and nothing
// terminated the process. Declared configuration rejections keep their
// live-but-unready behaviour, because those surface as named readiness checks.
func TestOperationalDatabaseFailureCrashesInsteadOfIdlingUnready(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	cfg := config.Config{
		Queues:                 []string{"coverage", "heartbeat", "retention", "webhooks"},
		WorkerQueueConcurrency: map[string]int{"coverage": 1, "heartbeat": 1, "retention": 1, "webhooks": 4},
		RiverDatabaseSchema:    "river",
	}

	sources := productionWorkerDependencySources
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return nil, errors.New("dial tcp 10.0.0.1:5432: connect: connection refused")
	}
	components, err := configureWorkerDependenciesWithSources(
		context.Background(), cfg, health.NewRegistry(readinessTestCheckTimeout), sources,
	)
	if !errors.Is(err, errWorkerDependencyUnavailable) || len(components) != 0 {
		t.Fatalf("operational open failure = %v, %d components; want dependency refusal", err, len(components))
	}
	var coded interface{ DependencyReason() string }
	if !errors.As(err, &coded) || coded.DependencyReason() != "worker_database_open_failed" {
		t.Fatalf("reason code = %v, want worker_database_open_failed", err)
	}

	rejected := productionWorkerDependencySources
	rejected.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return nil, postgres.ErrQueueControlTransactionMode
	}
	if _, err := configureWorkerDependenciesWithSources(
		context.Background(), cfg, health.NewRegistry(readinessTestCheckTimeout), rejected,
	); err != nil {
		t.Fatalf("configuration rejection must stay live and unready, got %v", err)
	}
}

// TestUnsetShutdownTimeoutIsDerivedFromTheSelectedQueues is CHAOS-3873
// evidence: the 30s package default yields a NEGATIVE drain budget, so every
// default-configured worker failed with the opaque sentinel. An unset timeout
// is derived from the selection; a value the operator chose still fails closed.
func TestUnsetShutdownTimeoutIsDerivedFromTheSelectedQueues(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	sources := productionWorkerDependencySources
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return &fakeWorkerDatabase{}, nil
	}
	base := config.Config{
		Queues:                 []string{"coverage", "heartbeat", "retention", "webhooks"},
		WorkerQueueConcurrency: map[string]int{"coverage": 1, "heartbeat": 1, "retention": 1, "webhooks": 4},
	}

	defaulted := base
	defaulted.ShutdownTimeout = config.DefaultShutdownTimeout
	derived := buildWorkerDependencies(context.Background(), defaulted, sources)
	defer derived.close()
	if derived.startupErr != nil {
		t.Fatalf("default-configured worker refused to start: %v", derived.startupErr)
	}
	if derived.workerDrainBudget <= 0 {
		t.Fatalf("derived drain budget = %s, want a positive window", derived.workerDrainBudget)
	}

	chosen := base
	chosen.ShutdownTimeout = config.DefaultShutdownTimeout
	chosen.ShutdownTimeoutExplicit = true
	refused := buildWorkerDependencies(context.Background(), chosen, sources)
	defer refused.close()
	if !errors.Is(refused.startupErr, errWorkerDependencyUnavailable) {
		t.Fatalf("explicit 30s timeout = %v, want shutdown contract refusal", refused.startupErr)
	}
}

// TestConfigureSurfacesTheShutdownReasonAndItsOperands closes the gap codex
// round 1 found (P2): the other two CHAOS-5034 tests call queuesReady() DIRECTLY,
// so neither exercises the SECOND flattening point -- the configuration caller.
// Reverting that caller to an unconditional
// `dependencyUnavailable("queue_coverage_validation_failed")` left both of them
// passing while the shutdown reason was masked again from the only path
// production actually takes. A test that cannot see the defect it was written
// for is not coverage.
//
// It also pins the P1 fix: the operand log must reach an operator on the
// no-database path, which returns live-but-unready BEFORE composition and so
// never reached the original log site at all.
func TestConfigureSurfacesTheShutdownReasonAndItsOperands(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	sources := productionWorkerDependencySources
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return &fakeWorkerDatabase{}, nil
	}
	sources.newRiverClientID = func() string { return "test-client" }

	var output bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&output, nil))

	_, err := configureWorkerDependenciesWithSources(
		context.Background(),
		config.Config{
			Service:                 "dev-health-worker",
			Queues:                  []string{"coverage", "heartbeat", "retention", "webhooks"},
			WorkerQueueConcurrency:  map[string]int{"coverage": 1, "heartbeat": 1, "retention": 1, "webhooks": 4},
			RiverDatabaseSchema:     "river",
			ShutdownTimeout:         30 * time.Second,
			ShutdownTimeoutExplicit: true,
		},
		health.NewRegistry(readinessTestCheckTimeout),
		sources,
		logger,
	)

	logged := output.String()

	// The reason must survive the configuration caller, not just queuesReady().
	if err != nil {
		var failure dependencyFailure
		if !errors.As(err, &failure) {
			t.Fatalf("configure error = %v, want a reason-carrying dependencyFailure", err)
		}
		if failure.DependencyReason() != reasonShutdownTimeoutBelowDrainBudget {
			t.Fatalf(
				"configure reason = %q, want %q -- the caller is masking it again",
				failure.DependencyReason(), reasonShutdownTimeoutBelowDrainBudget,
			)
		}
		if !errors.Is(err, errWorkerDependencyUnavailable) {
			t.Fatalf("configure error = %v, want the dependency sentinel to still match", err)
		}
	}

	// Whether or not an error is returned on this path, the operands must reach
	// the operator: readiness surfaces check NAMES only, so the log is the only
	// place the floor and the supplied value appear.
	if !strings.Contains(logged, reasonShutdownTimeoutBelowDrainBudget) {
		t.Fatalf("log did not name the reason; got %q", logged)
	}
	for _, field := range []string{
		"configured_shutdown_timeout",
		"required_shutdown_timeout",
		"longest_queue_timeout",
		"finalization_buffer",
		"computed_drain_budget",
	} {
		if !strings.Contains(logged, field) {
			t.Fatalf("log is missing operand %q; got %q", field, logged)
		}
	}
	// Exactly once: the reason is known before the logger is assigned, so a
	// second call site would emit the same line twice for one failure.
	if got := strings.Count(logged, "worker startup contract refused"); got != 1 {
		t.Fatalf("startup-contract log emitted %d times, want exactly 1: %q", got, logged)
	}
}

// TestUnrelatedStartupFaultDoesNotStealTheContractReason pins codex round 2's P1.
//
// `startupErr` is NOT exclusive to the drain-budget contract: it is also set to
// the BARE sentinel, carrying no reason, for unrelated faults (an absent River
// client-ID source, out-of-range queue concurrency -- six sites). The first
// version of the composition branch tested only `startupErr != nil`, so
// preserveDependencyReason attached `worker_startup_contract_failed` to those
// and hid the real composition fault.
//
// That inverts this PR's own defect and is worse than it: the original reason
// was vague, this one was confidently wrong, and a confident wrong reason sends
// an operator somewhere specific and false.
func TestUnrelatedStartupFaultDoesNotStealTheContractReason(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	sources := productionWorkerDependencySources
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return &fakeWorkerDatabase{}, nil
	}
	// Sets startupErr to the BARE sentinel: a fault with nothing to do with the
	// shutdown-timeout contract.
	sources.newRiverClientID = nil

	_, err := configureWorkerDependenciesWithSources(
		context.Background(),
		config.Config{
			Service:                "dev-health-worker",
			Queues:                 []string{"coverage", "heartbeat", "retention", "webhooks"},
			WorkerQueueConcurrency: map[string]int{"coverage": 1, "heartbeat": 1, "retention": 1, "webhooks": 4},
			RiverDatabaseSchema:    "river",
		},
		health.NewRegistry(readinessTestCheckTimeout),
		sources,
	)
	if err == nil {
		t.Fatal("an absent River client-ID source must not configure successfully")
	}
	var failure dependencyFailure
	if !errors.As(err, &failure) {
		t.Fatalf("configure error = %v, want a reason-carrying dependencyFailure", err)
	}
	if failure.DependencyReason() == "worker_startup_contract_failed" {
		t.Fatalf(
			"an unrelated startup fault reported the contract reason %q -- a bare "+
				"sentinel names nothing and must not displace the specific "+
				"composition fault",
			failure.DependencyReason(),
		)
	}
	if failure.DependencyReason() == reasonShutdownTimeoutBelowDrainBudget {
		t.Fatalf("unrelated fault reported the shutdown reason %q", failure.DependencyReason())
	}
	if !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("configure error = %v, want the dependency sentinel to still match", err)
	}
}

// TestOperationalDispatcherMisconfigurationReasonSurvivesComposition pins
// CHAOS-5384's codex r1 F1: composeErr can already name its own specific
// cause -- here, buildOperationalHTTPDispatcher's own
// operational_http_dispatcher_misconfigured dependencyFailure -- but the
// composition-failure branch used to flatten EVERY composeErr to the bare
// "worker_family_composition_failed" reason regardless of what it actually
// carried. An operator with a genuinely misconfigured operational HTTP
// bridge URL for an enabled kind (billing_notification or heartbeat) saw
// only the generic composition reason in the final structured error, never
// the specific misconfiguration reason the intermediate log line already
// had. Same preserve-don't-flatten shape CHAOS-5034 already applies to
// startupErr just above this branch.
func TestOperationalDispatcherMisconfigurationReasonSurvivesComposition(t *testing.T) {
	t.Chdir(filepath.Join("..", ".."))
	sources := productionWorkerDependencySources
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return &fakeWorkerDatabase{}, nil
	}
	sources.buildOperational = func(
		config.Config, workerDatabase, *jobruntime.Registry,
		jobruntime.Observer, *slog.Logger, *river.Workers,
	) (workerFamily, error) {
		return workerFamily{}, dependencyUnavailable("operational_http_dispatcher_misconfigured")
	}
	sources.buildDaily = nil
	sources.buildReports = nil
	sources.buildProviderSync = nil
	sources.buildSyncCoordinator = nil
	sources.buildWorkgraph = nil

	_, err := configureWorkerDependenciesWithSources(
		context.Background(),
		config.Config{Queues: []string{"heartbeat"}, RiverDatabaseSchema: "river"},
		health.NewRegistry(time.Second),
		sources,
	)
	var failure dependencyFailure
	if !errors.As(err, &failure) {
		t.Fatalf("configure error = %v, want a reason-carrying dependencyFailure", err)
	}
	if failure.DependencyReason() != "operational_http_dispatcher_misconfigured" {
		t.Fatalf(
			"reason = %q, want the family builder's own operational_http_dispatcher_misconfigured "+
				"reason to survive, not a flattened worker_family_composition_failed",
			failure.DependencyReason(),
		)
	}
}

// TestComposedWorkerWithSurvivingHandlerStillNamesTheShutdownViolation covers a
// worker that composes with a surviving executable handler and a violated
// shutdown contract, and asserts the specific reason survives.
//
// WHAT IT DOES NOT DO, stated so nobody mistakes it: it does NOT reach the
// caller guard at the queuesReady() call site. Measured, not assumed -- with
// this test alone the coverage profile still reports that line as `1 0`, and
// mutating the guard back to the unconditional relabel leaves this test GREEN.
// The error it observes comes from the composition branch earlier in the
// function. Codex round 3's P2 (that guard is unexercised) therefore STANDS; it
// is not closed by this test.
//
// Reaching that guard needs composition to succeed AND at least one executable
// handler to survive AND the contract to be violated, simultaneously. Demoting
// every operational kind kills the handlers, which skips the queuesReady block
// altogether; demoting a subset (as here) keeps a handler but the refusal still
// arrives from the composition branch first. I could not construct the
// combination in a unit fixture.
func TestComposedWorkerWithSurvivingHandlerStillNamesTheShutdownViolation(t *testing.T) {
	// demotedContractRoot copies the checked-in contract tree, which it resolves
	// relative to the repo root, so the chdir precedes it.
	t.Chdir(filepath.Join("..", ".."))
	// Demote all BUT heartbeat: demoting every operational kind leaves zero
	// executable handlers, and the caller's queuesReady block is then skipped
	// entirely -- so the guard under test is never reached. One surviving handler
	// is what makes composition succeed AND keep the block live.
	demoted := []string{
		jobcontract.KindBillingNotification,
		jobcontract.KindWebhookDelivery,
		jobcontract.KindRetentionCleanup,
		jobcontract.KindSyncCoverageRefresh,
	}
	_, contractRoot := demotedContractRoot(t, demoted...)
	sources := productionWorkerDependencySources
	sources.contractRoot = contractRoot
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return &fakeWorkerDatabase{}, nil
	}
	sources.newRiverClientID = func() string { return "test-client" }

	_, err := configureWorkerDependenciesWithSources(
		context.Background(),
		config.Config{
			Service:                 "dev-health-worker",
			Queues:                  []string{"coverage", "heartbeat", "retention", "webhooks"},
			WorkerQueueConcurrency:  map[string]int{"coverage": 1, "heartbeat": 1, "retention": 1, "webhooks": 4},
			RiverDatabaseSchema:     "river",
			ShutdownTimeout:         30 * time.Second,
			ShutdownTimeoutExplicit: true,
		},
		health.NewRegistry(readinessTestCheckTimeout),
		sources,
	)
	if err == nil {
		t.Fatal("an explicit 30s shutdown timeout must not configure successfully")
	}
	var failure dependencyFailure
	if !errors.As(err, &failure) {
		t.Fatalf("configure error = %v, want a reason-carrying dependencyFailure", err)
	}
	if failure.DependencyReason() == "queue_coverage_validation_failed" {
		t.Fatal(
			"the caller relabelled a shutdown-contract violation as queue coverage -- " +
				"this is the exact masking CHAOS-5034 removes, on the path a " +
				"successfully composed worker actually takes",
		)
	}
	if failure.DependencyReason() != reasonShutdownTimeoutBelowDrainBudget {
		t.Fatalf(
			"reason = %q, want %q",
			failure.DependencyReason(), reasonShutdownTimeoutBelowDrainBudget,
		)
	}
	if !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("configure error = %v, want the dependency sentinel to still match", err)
	}
}

// TestWorkerRefusesToStartWithAnUnusableRecomputeCap is the load-bearing half
// of the r1 P1-a fix (team-lead ruling 2026-09-07: never silently default).
//
// Before it, a cap the operator set but that this process could not parse fell
// back to the checked-in default — silently recomputing MORE than they asked
// for. Logging and carrying on would repeat this ticket's own failure shape: a
// consumer that quietly does the wrong amount of work is indistinguishable from
// one doing the right amount. The process refuses to start instead, so an
// operator typo is an attributable deploy-time failure.
func TestWorkerRefusesToStartWithAnUnusableRecomputeCap(t *testing.T) {
	t.Setenv("EXTERNAL_INGEST_RECOMPUTE_MAX_BACKFILL_DAYS", "soon")
	t.Chdir(filepath.Join("..", ".."))
	runtimeRegistry, err := jobruntime.Load("contracts/jobs/v1")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	domainPool, err := pgxpool.New(ctx, "postgresql://domain@127.0.0.1:1/devhealth")
	if err != nil {
		t.Fatal(err)
	}
	defer domainPool.Close()
	queuePool, err := pgxpool.New(ctx, "postgresql://queue@127.0.0.1:1/devhealth")
	if err != nil {
		t.Fatal(err)
	}
	defer queuePool.Close()
	database := &postgresWorkerDatabase{
		pools: &postgres.RuntimePools{Domain: domainPool, QueueControl: queuePool},
	}
	sources := productionWorkerDependencySources
	sources.openDatabase = func(context.Context, config.Config) (workerDatabase, error) {
		return database, nil
	}
	sources.loadRuntimeRegistry = func(string) (*jobruntime.Registry, error) {
		return runtimeRegistry, nil
	}
	components, err := configureWorkerDependenciesWithSources(
		ctx,
		config.Config{
			Queues:                   []string{"coverage", "heartbeat", "retention", "webhooks"},
			WorkerQueueConcurrency:   map[string]int{"coverage": 1, "heartbeat": 1, "retention": 1, "webhooks": 4},
			RiverDatabaseSchema:      "river",
			DomainDatabaseMaxConns:   4,
			QueueDatabaseMaxConns:    2,
			OperationalBridgeTimeout: time.Second,
		},
		health.NewRegistry(time.Second),
		sources,
		slog.Default(),
	)
	if err == nil {
		t.Fatalf("worker started with an unusable recompute cap: components = %d", len(components))
	}
	if !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("startup refusal = %v, want a dependency refusal", err)
	}
}

// A contract mismatch at boot names the remedy: the migrate Job's verb, and
// that a contract-1 database it refuses is unsupported (re-create it from the
// head; the Python chain is no longer a remedy).
func TestDORARefusalRemedyNamesTheMigrateVerb(t *testing.T) {
	remedy := doraRefusalRemedy(jobruntime.DORARefusedOrderingContractMismatch)
	for _, want := range []string{"dho migrate upgrade", "contract 2", "unsupported", "re-create it from the head", "dho migrate clickhouse status"} {
		if !strings.Contains(remedy, want) {
			t.Fatalf("remedy %q does not name %q", remedy, want)
		}
	}
	for _, banned := range []string{"Python", "dev-hops", "067"} {
		if strings.Contains(remedy, banned) {
			t.Fatalf("remedy %q still names %q as a remedy", remedy, banned)
		}
	}
	for _, reason := range []string{jobruntime.DORARefusedContractUnparseable, jobruntime.DORARefusedUnknownSchema, jobruntime.DORARefusedInspectFailed} {
		if doraRefusalRemedy(reason) == "" || strings.Contains(doraRefusalRemedy(reason), "dho migrate upgrade") {
			t.Fatalf("reason %s: remedy %q", reason, doraRefusalRemedy(reason))
		}
	}
}

func (preclaimNoopTx) Rollback(context.Context) error { return nil }
