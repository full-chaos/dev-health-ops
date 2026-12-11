// Package workersctl is `dho workers`, the payload-redacted River operator
// CLI. It has no network listener and no bearer token: exec access to a
// worker pod plus its database DSNs is the operator boundary, and every
// mutation is audited with its --reason and --correlation-id.
package workersctl

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/deploymentcontract"
	"github.com/full-chaos/dev-health-ops/internal/jobcontract"
	"github.com/full-chaos/dev-health-ops/internal/joboperator"
	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily"
	platformconfig "github.com/full-chaos/dev-health-ops/internal/platform/config"
	platformsecrets "github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"github.com/full-chaos/dev-health-ops/internal/platform/version"
	postgresstore "github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	riverstore "github.com/full-chaos/dev-health-ops/internal/storage/river"
	"github.com/full-chaos/dev-health-ops/internal/syncdispatchcontract"
	"github.com/full-chaos/dev-health-ops/internal/syncdispatchruntime"
	"github.com/full-chaos/dev-health-ops/internal/syncreconciler"
	"github.com/full-chaos/dev-health-ops/internal/syncroute"
	"github.com/jackc/pgx/v5"
)

const (
	serviceName            = "dho"
	operatorAdvisoryKey    = int64(30330001)
	defaultDomainRole      = "devhealth_domain"
	defaultQueueRole       = "devhealth_queue"
	defaultCoordinatorRole = "devhealth_coordinator"
)

// Command is the `dho workers` vertical: the operator CLI that was the
// dho workers binary (spec S2). Every word after `workers` goes to
// the verb tree below unchanged, so `dho workers <verb> ...` takes exactly
// the argv `dho workers <verb> ...` took and writes the same JSON.
// The trigger and replay paths log through slog.Default(); cli.Main has
// already made that the redacting JSON handler on stderr.
func Command() cli.Command {
	return cli.Command{
		Name:    "workers",
		Summary: "operate the Go job runtime: status, jobs, metrics, routes, queues, streams, repairs",
		Kind:    cli.Verb,
		Run: func(ctx context.Context, env cli.Env) int {
			return executeWithStdin(ctx, env.Args, env.Lookup, env.Stdin, env.Stdout, env.Stderr)
		},
	}
}

type operatorRuntime struct {
	// ctx is the 30 s verb ctx; cancel ends it at close.
	ctx                   context.Context
	cancel                context.CancelFunc
	service               *joboperator.Service
	principal             joboperator.Principal
	pools                 *postgresstore.RuntimePools
	lockTx                pgx.Tx
	streamDeploymentState string
	streams               []streamProfileStatus
	queueStatusSource     workerQueueStatusSource
	queueControlMode      platformconfig.QueueControlMode
	// routeReconciler leaves no delivery behind at the old generation after a route command (CHAOS-9964).
	// configureRuntime always sets it; a runtime built without pools (tests) has none.
	routeReconciler routeReconciler
	// registry is the same job-descriptor registry configureRuntime already
	// loads for jobRouteController -- `metrics daily-redrive` (CHAOS-4358)
	// reuses it to construct a daily.PostgresPublisher without a second
	// contracts/jobs/v1 load.
	registry *jobruntime.Registry
	// lookup is configureRuntime's own env accessor, kept for verbs that need
	// a SECOND secret this binary is not otherwise wired for -- `providersync
	// retire-linear-pseudo-projects` (CHAOS-4530 follow-up) resolves
	// CLICKHOUSE_URI lazily, on dispatch, rather than making every workerctl
	// invocation require a ClickHouse connection it does not otherwise need.
	lookup platformsecrets.LookupEnv
	// stdin is the process stdin; nil reads as empty. Only `--org-stdin`
	// reads it (CHAOS-8892).
	stdin io.Reader
	// retiredSlotPlan reads the plan of `metrics testops-slot-recompute`;
	// nil reads ClickHouse through CLICKHOUSE_URI. Unit tests set it.
	retiredSlotPlan func(context.Context, string, daily.RetiredSlotPlanRequest) (daily.RetiredSlotPlan, error)
}

func (runtime *operatorRuntime) close() {
	if runtime == nil {
		return
	}
	if runtime.lockTx != nil {
		rollbackOperatorLock(runtime.lockTx)
	}
	if runtime.pools != nil {
		runtime.pools.Close()
	}
	if runtime.cancel != nil {
		runtime.cancel()
	}
}

func execute(parent context.Context, args []string, lookup platformsecrets.LookupEnv, stdout, stderr io.Writer) int {
	return executeWithStdin(parent, args, lookup, nil, stdout, stderr)
}

// executeWithStdin is execute with the process stdin, which only the
// --org-stdin verbs read (CHAOS-8892).
func executeWithStdin(parent context.Context, args []string, lookup platformsecrets.LookupEnv, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 1 && args[0] == "--version" {
		if err := version.Current(serviceName).WriteJSON(stdout); err != nil {
			return writeError(stderr, "output_unavailable")
		}
		return 0
	}
	if len(args) > 0 && args[0] == "workers" {
		args = args[1:]
	}
	if len(args) == 0 {
		return writeError(stderr, "invalid_request")
	}

	stdin, code := preflightOrgStdin(args, stdin, stderr)
	if code != 0 {
		return code
	}
	runtime, code := configureRuntime(parent, lookup, stderr)
	if runtime == nil {
		return code
	}
	defer runtime.close()
	runtime.stdin = stdin
	if ownsItsBudget(args) {
		// The verb sets its own deadline; the 30 s verb ctx only covers setup.
		return dispatch(parent, runtime, args, stdout, stderr)
	}
	return dispatch(runtime.ctx, runtime, args, stdout, stderr)
}

// ownsItsBudget reports whether a verb bounds its own run time (flag
// --timeout) instead of using the 30 s verb deadline.
func ownsItsBudget(args []string) bool {
	return len(args) >= 2 && args[0] == "metrics" && args[1] == "generation-repair"
}

// configureRuntime waits for the first database connect under parent (its own
// bound, firstConnect), then runs setup and the verb under one 30 s ctx that
// starts after that connect.
func configureRuntime(parent context.Context, lookup platformsecrets.LookupEnv, stderr io.Writer) (*operatorRuntime, int) {
	domainURI, err := resolveDSNRequired("POSTGRES_URI", platformconfig.DomainDatabaseSpec, lookup)
	if err != nil {
		return nil, writeConfigError(stderr, err)
	}
	logResolvedDatabase(stderr, lookup, platformconfig.DomainDatabaseSpec, "domain", domainURI)
	queueURI, err := resolveDSNRequired("WORKER_DATABASE_URI", platformconfig.QueueDatabaseSpec, lookup)
	if err != nil {
		return nil, writeConfigError(stderr, err)
	}
	logResolvedDatabase(stderr, lookup, platformconfig.QueueDatabaseSpec, "queue", queueURI)
	// Required, not optional: workerctl is a coordinator binary. Its role
	// posture check, the route controllers and the operator audit all run on
	// the coordinator pool, so without this DSN the whole CLI is
	// non-functional. Failing here with
	// configuration_error is the honest outcome; falling back to the domain pool
	// would reproduce the 42501 this change exists to remove.
	coordinatorURI, err := resolveDSNRequired("COORDINATOR_DATABASE_URI", platformconfig.CoordinatorDatabaseSpec, lookup)
	if err != nil {
		return nil, writeConfigError(stderr, err)
	}
	logResolvedDatabase(stderr, lookup, platformconfig.CoordinatorDatabaseSpec, "coordinator", coordinatorURI)
	mode := databaseMode(lookup, "WORKER_DATABASE_MODE")
	if !sessionSafeMode(mode) {
		return nil, writeError(stderr, "queue_control_mode_unsupported")
	}
	coordinatorMode := databaseMode(lookup, "COORDINATOR_DATABASE_MODE")
	if !sessionSafeMode(coordinatorMode) {
		return nil, writeError(stderr, "coordinator_database_mode_unsupported")
	}
	domainRole := resolveName("RIVER_DOMAIN_DATABASE_ROLE", defaultDomainRole, lookup)
	queueRole := resolveName("RIVER_QUEUE_DATABASE_ROLE", defaultQueueRole, lookup)
	coordinatorRole := resolveName("RIVER_COORDINATOR_DATABASE_ROLE", defaultCoordinatorRole, lookup)
	schema := resolveName("RIVER_DATABASE_SCHEMA", "river", lookup)
	domainTransactionPooler := false
	if raw, configured := lookup("PGBOUNCER_TRANSACTION_MODE"); configured && raw != "" {
		var err error
		domainTransactionPooler, err = strconv.ParseBool(raw)
		if err != nil {
			// Must go through the shared writer, never a bare
			// {"code":"configuration_error"} with no indication which key
			// caused it -- every other configuration_error site in this
			// binary names the offending key through writeConfigError.
			return nil, writeConfigError(stderr, fmt.Errorf("PGBOUNCER_TRANSACTION_MODE must be a valid boolean"))
		}
	}

	runtimeConfig := postgresstore.DefaultRuntimeConfig(
		domainURI.Reveal(), queueURI.Reveal(), domainRole, queueRole,
	).WithCoordinator()
	runtimeConfig.QueueControlMode = mode
	runtimeConfig.CoordinatorMode = coordinatorMode
	runtimeConfig.RiverSchema = schema
	runtimeConfig.DomainTransactionPooler = domainTransactionPooler
	runtimeConfig.DomainMaxConns = 2
	runtimeConfig.QueueMaxConns = 2
	runtimeConfig.CoordinatorURI = coordinatorURI.Reveal()
	runtimeConfig.CoordinatorRole = coordinatorRole
	// 2 matches operator_cli.coordinator_max_connections in
	// deploy/go-workers/deployment.json, the same way DomainMaxConns and
	// QueueMaxConns above match their fields there.
	runtimeConfig.CoordinatorMaxConns = 2
	pools, err := postgresstore.OpenRuntimePoolsWaiting(parent, runtimeConfig, firstConnect.WithReport(jsonWaitReport(stderr)))
	if err != nil {
		return nil, writeError(stderr, "database_unavailable")
	}
	failed := true
	defer func() {
		if failed {
			pools.Close()
		}
	}()
	ctx, cancel := context.WithTimeout(parent, operatorVerbTimeout)
	defer func() {
		if failed {
			cancel()
		}
	}()
	// All three postures are checked. Cross-role attribution is a distributed
	// property: each CheckRolePosture call only ever proves its OWN role holds
	// nothing beyond its manifest, so the coordinator check is what would catch
	// a coordinator-exclusive privilege wrongly granted to the coordinator's
	// login, and the domain check is what catches the mirror image.
	coordinatorPool, err := pools.CoordinatorPool()
	if err != nil {
		return nil, writeError(stderr, "database_unavailable")
	}
	// Evaluated one at a time, in the same order and with the same
	// short-circuit as the `||` chain this replaces, so the success path does
	// no extra database work. What changed is the FAILURE path: a refusal now
	// names which check refused, which role, whether the database answered at
	// all, and -- via DiagnoseRolePosture -- the expected-vs-actual grant that
	// caused it. See runtime_role_diagnostics.go's header for the incident
	// this exists to make un-repeatable.
	if refusal := firstRuntimeRoleRefusal(ctx, []runtimeRolePostureCheck{
		{
			label: "domain",
			role:  domainRole,
			check: func(ctx context.Context) error {
				return postgresstore.CheckDomainAuthorization(ctx, pools.Domain, domainRole, schema)
			},
			diagnose: func(ctx context.Context) ([]postgresstore.PostureGap, error) {
				return postgresstore.DiagnoseRolePosture(ctx, pools.Domain, domainRole, postgresstore.DomainPosture())
			},
		},
		{
			label: "queue",
			role:  queueRole,
			check: func(ctx context.Context) error {
				return postgresstore.CheckQueueAuthorization(ctx, pools.QueueControl, queueRole, schema)
			},
			diagnose: func(ctx context.Context) ([]postgresstore.PostureGap, error) {
				return postgresstore.DiagnoseRolePosture(ctx, pools.QueueControl, queueRole, postgresstore.QueuePosture())
			},
		},
		{
			label: "coordinator",
			role:  coordinatorRole,
			check: func(ctx context.Context) error {
				return postgresstore.CheckCoordinatorAuthorization(ctx, coordinatorPool, coordinatorRole, schema)
			},
			diagnose: func(ctx context.Context) ([]postgresstore.PostureGap, error) {
				return postgresstore.DiagnoseRolePosture(ctx, coordinatorPool, coordinatorRole, postgresstore.CoordinatorPosture())
			},
		},
	}); refusal != nil {
		return nil, writeRuntimeRoleUnauthorized(stderr, refusal)
	}

	lockTx, err := pools.Domain.Begin(ctx)
	if err != nil {
		return nil, writeError(stderr, "operator_busy")
	}
	lockHeld := true
	defer func() {
		if failed && lockHeld {
			rollbackOperatorLock(lockTx)
		}
	}()
	var lockAcquired bool
	if err := lockTx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock($1)", operatorAdvisoryKey).Scan(&lockAcquired); err != nil || !lockAcquired {
		return nil, writeError(stderr, "operator_busy")
	}

	if _, err := riverstore.CheckSchema(ctx, pools.QueueControl, schema, nil); err != nil {
		return nil, writeError(stderr, "river_schema_unavailable")
	}
	registry, err := jobruntime.Load("contracts/jobs/v1")
	if err != nil {
		return nil, writeError(stderr, "contract_registry_invalid")
	}
	contractRegistry, err := jobcontract.LoadRegistry("contracts/jobs/v1")
	if err != nil {
		return nil, writeError(stderr, "contract_registry_invalid")
	}
	manifest, budget, err := deploymentcontract.Load("deploy/go-workers/deployment.json", contractRegistry)
	if err != nil {
		return nil, writeError(stderr, "deployment_contract_invalid")
	}
	routeRegistry, err := syncdispatchcontract.Load("contracts/sync-dispatch/v1")
	if err != nil {
		return nil, writeError(stderr, "contract_registry_invalid")
	}
	routeCapabilities, err := syncroute.NewCapabilities(syncdispatchruntime.RouteCapabilities())
	if err != nil {
		return nil, writeError(stderr, "contract_registry_invalid")
	}
	// Coordinator pool: syncroute.Controller UPDATEs
	// sync_dispatch_transport_routes (control.go:163,249) and takes FOR UPDATE
	// on it (control.go:338-343). That table is dual-granted, but UPDATE exists
	// only on the coordinator side of the split -- domainPosture declares it
	// SELECT-only -- so `workerctl routes pause|drain|resume` is a coordinator
	// path even though `routes status` would work on either. Its LOCK TABLE on
	// sync_dispatch_outbox (control.go:15) needs UPDATE too, which the
	// coordinator posture also carries.
	routeController, err := syncroute.NewController(coordinatorPool, routeRegistry, routeCapabilities)
	if err != nil {
		return nil, writeError(stderr, "operator_backend_unavailable")
	}
	jobRouteController, err := newJobRouteController(
		coordinatorPool, pools.Domain, pools.QueueControl, schema, registry,
	)
	if err != nil {
		return nil, writeError(stderr, "operator_backend_unavailable")
	}
	streams := make([]streamProfileStatus, 0, 2)
	for _, process := range manifest.Processes {
		if process.Runtime != "stream" {
			continue
		}
		streams = append(streams, streamProfileStatus{
			Profile: process.Name, Owner: "celery", EnabledByDefault: process.EnabledByDefault,
			MinReplicas: process.MinReplicas, MaxReplicas: process.MaxReplicas,
		})
	}
	if len(streams) == 0 {
		return nil, writeError(stderr, "deployment_contract_invalid")
	}
	backend, err := joboperator.NewDirectPostgresBackend(pools.QueueControl, schema, registry)
	if err != nil {
		return nil, writeError(stderr, "operator_backend_unavailable")
	}
	// Coordinator pool: INSERTs and UPDATEs worker_operator_audits, which is
	// coordinator-exclusive with no domain grant.
	auditor, err := joboperator.NewPostgresAuditor(coordinatorPool)
	if err != nil {
		return nil, writeError(stderr, "audit_unavailable")
	}
	// Stays on the domain pool: PostgresDomainGuard runs `SELECT true` and
	// touches no relation at all, so it needs nothing the domain role lacks.
	guard, err := joboperator.NewPostgresDomainGuard(pools.Domain)
	if err != nil {
		return nil, writeError(stderr, "domain_precondition_unavailable")
	}
	service, err := joboperator.New(joboperator.Dependencies{
		Registry: registry, Backend: backend, Authorizer: joboperator.OperatorAuthorizer(),
		DomainGuard: guard, Auditor: auditor,
		RouteController:    routeController,
		JobRouteController: jobRouteController,
	})
	if err != nil {
		return nil, writeError(stderr, "operator_backend_unavailable")
	}
	failed = false
	lockHeld = false
	runtime := &operatorRuntime{
		ctx: ctx, cancel: cancel,
		service: service, principal: joboperator.OperatorPrincipal, pools: pools, lockTx: lockTx,
		streamDeploymentState: string(manifest.DeploymentState), streams: streams, queueControlMode: mode,
		registry: registry, lookup: lookup,
	}
	reconciler, reconcilerErr := syncreconciler.NewTerminalDeliveryRepair(pools.QueueControl, coordinatorPool, schema)
	if reconcilerErr != nil {
		return nil, writeError(stderr, "operator_backend_unavailable")
	}
	runtime.routeReconciler = reconciler
	runtime.queueStatusSource = manifestQueueStatusSource{
		service: service, principal: runtime.principal, manifest: manifest, budget: budget,
		presence: func(ctx context.Context) ([]jobruntime.WorkerPresenceSummary, error) {
			return jobruntime.ReadWorkerPresence(ctx, pools.Domain)
		},
	}
	return runtime, 0
}

func databaseMode(lookup platformsecrets.LookupEnv, key string) platformconfig.QueueControlMode {
	if raw, configured := lookup(key); configured && raw != "" {
		return platformconfig.QueueControlMode(strings.ToLower(raw))
	}
	return platformconfig.QueueControlDirect
}

func sessionSafeMode(mode platformconfig.QueueControlMode) bool {
	return mode == platformconfig.QueueControlDirect || mode == platformconfig.QueueControlSession
}

// operatorVerbTimeout bounds setup and the verb after the first connect.
const operatorVerbTimeout = 30 * time.Second

// firstConnect bounds the wait for the first database connect (a hook Job's
// new pod can be refused while its NetworkPolicy rules are programmed).
var firstConnect = postgresstore.DefaultFirstConnect()

// jsonWaitReport writes one JSON line per retried first connect, without the
// DSN, the host or the error text.
func jsonWaitReport(stderr io.Writer) func(postgresstore.FirstConnectRetry) {
	return func(r postgresstore.FirstConnectRetry) {
		var record struct {
			Wait struct {
				Store     string `json:"store"`
				Attempt   int    `json:"attempt"`
				ElapsedMS int64  `json:"elapsed_ms"`
				Category  string `json:"category"`
				NextMS    int64  `json:"next_ms"`
			} `json:"database_wait"`
		}
		record.Wait.Store = "postgres"
		record.Wait.Attempt = r.Attempt
		record.Wait.ElapsedMS = r.Elapsed.Milliseconds()
		record.Wait.Category = r.Category
		record.Wait.NextMS = r.Wait.Milliseconds()
		_ = json.NewEncoder(stderr).Encode(record)
	}
}

func rollbackOperatorLock(lockTx pgx.Tx) {
	if lockTx == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = lockTx.Rollback(ctx)
}

func dispatch(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	switch args[0] {
	case "status":
		if len(args) != 1 {
			return writeError(stderr, "invalid_request")
		}
		if err := runtime.service.Status(ctx, runtime.principal); err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, map[string]any{
			"queue_control_mode":   runtime.queueControlMode,
			"river_schema_version": riverstore.PinnedSchemaVersion,
			"status":               "ready",
		})
	case "jobs":
		return dispatchJobs(ctx, runtime, args[1:], stdout, stderr)
	case "metrics":
		return dispatchMetrics(ctx, runtime, args[1:], stdout, stderr)
	case "workgraph":
		return dispatchWorkgraph(ctx, runtime, args[1:], stdout, stderr)
	case "investment":
		return dispatchInvestment(ctx, runtime, args[1:], stdout, stderr)
	case "external-recompute":
		return dispatchExternalRecompute(ctx, runtime, args[1:], stdout, stderr)
	case "queues":
		return dispatchQueues(ctx, runtime, args[1:], stdout, stderr)
	case "contracts":
		return dispatchContracts(ctx, runtime, args[1:], stdout, stderr)
	case "routes":
		return dispatchRoutes(ctx, runtime, args[1:], stdout, stderr)
	case "job-routes":
		return dispatchJobRoutes(ctx, runtime, args[1:], stdout, stderr)
	case "providersync":
		return dispatchProvidersync(ctx, runtime, args[1:], stdout, stderr)
	case "sync-dispatch-outbox":
		return dispatchSyncDispatchOutbox(ctx, runtime, args[1:], stdout, stderr)
	case "sync-runs":
		return dispatchSyncRuns(ctx, runtime, args[1:], stdout, stderr)
	case "streams":
		if len(args) != 2 || args[1] != "status" {
			return writeError(stderr, "invalid_request")
		}
		if err := runtime.service.Status(ctx, runtime.principal); err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, streamStatusResponse{
			DeploymentState: runtime.streamDeploymentState,
			Profiles:        runtime.streams,
		})
	default:
		return writeError(stderr, "invalid_request")
	}
}
