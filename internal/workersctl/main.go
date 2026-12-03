// Package workersctl is `dho workers`, the payload-redacted River operator
// CLI. It has no network listener and no bearer token: exec access to a
// worker pod plus its database DSNs is the operator boundary, and every
// mutation is audited with its --reason and --correlation-id.
package workersctl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/deploymentcontract"
	"github.com/full-chaos/dev-health-ops/internal/jobcontract"
	"github.com/full-chaos/dev-health-ops/internal/joboperator"
	"github.com/full-chaos/dev-health-ops/internal/jobroute"
	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/remaining"
	"github.com/full-chaos/dev-health-ops/internal/jobs/repair"
	platformconfig "github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
	platformsecrets "github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"github.com/full-chaos/dev-health-ops/internal/platform/version"
	"github.com/full-chaos/dev-health-ops/internal/providersync"
	chclickhouse "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	postgresstore "github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	riverstore "github.com/full-chaos/dev-health-ops/internal/storage/river"
	"github.com/full-chaos/dev-health-ops/internal/syncdispatchcontract"
	"github.com/full-chaos/dev-health-ops/internal/syncdispatchruntime"
	"github.com/full-chaos/dev-health-ops/internal/syncreconciler"
	"github.com/full-chaos/dev-health-ops/internal/syncroute"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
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

type streamProfileStatus struct {
	Profile          string `json:"profile"`
	Owner            string `json:"owner"`
	EnabledByDefault bool   `json:"enabled_by_default"`
	MinReplicas      int    `json:"min_replicas"`
	MaxReplicas      int    `json:"max_replicas"`
}

// workerQueueStatus is the operator view for a River worker group and its
// explicit canonical queue set. Stream runners keep profile-based commands.
type workerQueueStatus struct {
	Group                string   `json:"group"`
	Queues               []string `json:"queues"`
	ConfiguredInManifest bool     `json:"configured_in_manifest"`
	DesiredReplicas      int      `json:"desired_replicas"`
	LiveReplicas         int      `json:"live_replicas"`
	MaxReplicas          int      `json:"max_replicas"`
	QueueBacklog         int64    `json:"queue_backlog"`
	ActiveJobs           int64    `json:"active_jobs"`
	DrainState           string   `json:"drain_state"`
}

type workerQueueStatusSource interface {
	Status(context.Context) (workerQueueStatusResponse, error)
}

type workerQueueStatusSourceFunc func(context.Context) (workerQueueStatusResponse, error)

func (source workerQueueStatusSourceFunc) Status(ctx context.Context) (workerQueueStatusResponse, error) {
	return source(ctx)
}

type streamStatusResponse struct {
	DeploymentState string                `json:"deployment_state"`
	Profiles        []streamProfileStatus `json:"profiles"`
}

type workerQueueStatusResponse struct {
	DeploymentState  string                       `json:"deployment_state"`
	ConnectionBudget workerConnectionBudgetStatus `json:"connection_budget"`
	Groups           []workerQueueStatus          `json:"groups"`
}

type connectionBudgetStatus struct {
	Used     int `json:"used"`
	Limit    int `json:"limit"`
	Headroom int `json:"headroom"`
}

type workerConnectionBudgetStatus struct {
	QueueSession       connectionBudgetStatus `json:"queue_session"`
	CoordinatorSession connectionBudgetStatus `json:"coordinator_session"`
	DomainTransaction  connectionBudgetStatus `json:"domain_transaction"`
	Server             connectionBudgetStatus `json:"server"`
}

type manifestQueueStatusSource struct {
	service   *joboperator.Service
	principal joboperator.Principal
	manifest  deploymentcontract.Manifest
	budget    deploymentcontract.BudgetSummary
	presence  func(context.Context) ([]jobruntime.WorkerPresenceSummary, error)
}

func (source manifestQueueStatusSource) Status(ctx context.Context) (workerQueueStatusResponse, error) {
	if source.service == nil || source.presence == nil {
		return workerQueueStatusResponse{}, errors.New("queue status source is unavailable")
	}
	presenceRows, err := source.presence(ctx)
	if err != nil {
		return workerQueueStatusResponse{}, err
	}
	presence := make(map[string]jobruntime.WorkerPresenceSummary, len(presenceRows))
	for _, summary := range presenceRows {
		if _, duplicate := presence[summary.WorkerGroup]; duplicate {
			return workerQueueStatusResponse{}, errors.New("duplicate worker presence summary")
		}
		presence[summary.WorkerGroup] = summary
	}
	groups := make([]workerQueueStatus, 0, len(source.manifest.Processes)+len(presence))
	appendGroup := func(group string, queues []string, summary *jobruntime.WorkerPresenceSummary, desired, maximum int, configured bool) error {
		queueSummaries, err := source.service.Queues(ctx, source.principal, group, queues)
		if err != nil {
			return err
		}
		status := workerQueueStatus{
			Group: group, Queues: append([]string(nil), queues...),
			ConfiguredInManifest: configured,
			DesiredReplicas:      desired, MaxReplicas: maximum, DrainState: "inactive",
		}
		if summary != nil {
			status.LiveReplicas = summary.Live
			if summary.Draining > 0 {
				status.DrainState = "draining"
			} else {
				status.DrainState = "active"
			}
		}
		for _, queue := range queueSummaries {
			status.QueueBacklog += queue.Available + queue.Retryable + queue.Scheduled
			status.ActiveJobs += queue.Running
			if queue.Paused {
				status.DrainState = "draining"
			}
		}
		groups = append(groups, status)
		return nil
	}
	for _, process := range source.manifest.Processes {
		if process.Runtime != "river" {
			continue
		}
		if len(process.Queues) == 0 {
			return workerQueueStatusResponse{}, errors.New("river process is missing explicit queues")
		}
		queues := append([]string(nil), process.Queues...)
		var live *jobruntime.WorkerPresenceSummary
		if summary, ok := presence[process.Name]; ok {
			if !slices.Equal(summary.Queues, queues) {
				return workerQueueStatusResponse{}, errors.New("worker presence queue set differs from the deployment manifest")
			}
			live = &summary
			delete(presence, process.Name)
		}
		if err := appendGroup(process.Name, queues, live, process.DesiredReplicas, process.MaxReplicas, true); err != nil {
			return workerQueueStatusResponse{}, err
		}
	}
	customGroups := make([]string, 0, len(presence))
	for group := range presence {
		customGroups = append(customGroups, group)
	}
	sort.Strings(customGroups)
	for _, group := range customGroups {
		summary := presence[group]
		if err := appendGroup(group, summary.Queues, &summary, 0, 0, false); err != nil {
			return workerQueueStatusResponse{}, err
		}
	}
	if len(groups) == 0 {
		return workerQueueStatusResponse{}, errors.New("deployment manifest has no River worker groups")
	}
	return workerQueueStatusResponse{
		DeploymentState: string(source.manifest.DeploymentState),
		ConnectionBudget: workerConnectionBudgetStatus{
			QueueSession: connectionBudgetStatus{
				Used: source.budget.QueueSessionClientConnections,
				Limit: min(source.manifest.PostgresBudget.PgBouncerQueueSessionMaxClientConnections,
					source.manifest.PostgresBudget.PgBouncerQueueSessionPoolSize),
				Headroom: source.budget.QueueSessionHeadroom,
			},
			CoordinatorSession: connectionBudgetStatus{
				Used: source.budget.CoordinatorSessionClientConnections,
				Limit: min(source.manifest.PostgresBudget.PgBouncerCoordinatorSessionMaxClientConnections,
					source.manifest.PostgresBudget.PgBouncerCoordinatorSessionPoolSize),
				Headroom: source.budget.CoordinatorSessionHeadroom,
			},
			DomainTransaction: connectionBudgetStatus{
				Used:     source.budget.DomainTransactionClientConnections,
				Limit:    source.manifest.PostgresBudget.PgBouncerTransactionMaxClientConnections,
				Headroom: source.budget.DomainTransactionHeadroom,
			},
			Server: connectionBudgetStatus{
				Used:     source.budget.ServerConnectionFootprint,
				Limit:    source.manifest.PostgresBudget.ServerMaxConnections,
				Headroom: source.budget.ServerConnectionHeadroom,
			},
		},
		Groups: groups,
	}, nil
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

// newJobRouteController composes the only currently approved forward cutover:
// sync.provider_unit from its legacy Celery owner to the checked-in River
// canary. The controller remains fail-closed for every other kind because the
// Celery quiescer accepts that exact durable unit ledger only.
// The three pools are not interchangeable here, and the split is per-component
// rather than per-controller:
//
//   - coordinatorPool drives the Controller itself. It SELECTs and UPDATEs
//     worker_job_routes (control.go:159,229,257,270), which is
//     coordinator-exclusive — so even the read path 42501s on the domain role —
//     and Rollback runs LOCK TABLE public.worker_job_outbox IN SHARE ROW
//     EXCLUSIVE MODE (control.go:197), which PostgreSQL treats as requiring
//     UPDATE. The domain role holds only SELECT+INSERT there. That pair is
//     CHAOS-3113.
//   - domainPool stays on the Celery quiescer: it reads sync_run_units
//     (quiescer.go:88), a dual-granted table whose read is genuinely domain
//     work, so there is no reason to widen it to the coordinator.
//   - queuePool stays on the River quiescer, which only touches the River
//     schema.
func newJobRouteController(
	coordinatorPool, domainPool, queuePool *pgxpool.Pool,
	schema string,
	registry *jobruntime.Registry,
) (*jobroute.Controller, error) {
	riverQuiescer, err := jobroute.NewPostgresRiverQuiescer(queuePool, schema)
	if err != nil {
		return nil, err
	}
	celeryQuiescer, err := jobroute.NewPostgresCelerySyncProviderQuiescer(domainPool)
	if err != nil {
		return nil, err
	}
	return jobroute.NewControllerWithCeleryQuiescer(
		coordinatorPool, registry, riverQuiescer, celeryQuiescer,
	)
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

func dispatchJobRoutes(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	if len(args) == 2 && args[0] == "status" {
		state, err := runtime.service.InspectJobRoute(ctx, runtime.principal, args[1])
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, state)
	}
	if len(args) == 0 || (args[0] != "apply" && args[0] != "rollback") {
		return writeError(stderr, "invalid_request")
	}
	flags := quietFlags("job-routes " + args[0])
	reason := flags.String("reason", "", "bounded reason code")
	correlation := flags.String("correlation-id", "", "bounded correlation ID")
	if flags.Parse(args[1:]) != nil || flags.NArg() != 1 || *reason == "" || *correlation == "" {
		return writeError(stderr, "invalid_request")
	}
	var (
		state jobroute.State
		err   error
	)
	if args[0] == "apply" {
		state, err = runtime.service.ApplyCheckedInJobRoute(
			ctx, runtime.principal, flags.Arg(0), *reason, *correlation,
		)
	} else {
		state, err = runtime.service.RollbackJobRoute(
			ctx, runtime.principal, flags.Arg(0), *reason, *correlation,
		)
	}
	if err != nil {
		return writeServiceError(stderr, err)
	}
	return writeResult(stdout, stderr, state)
}

func dispatchRoutes(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		return writeError(stderr, "invalid_request")
	}
	if args[0] == "status" {
		if len(args) != 2 {
			return writeError(stderr, "invalid_request")
		}
		state, err := runtime.service.InspectRoute(ctx, runtime.principal, args[1])
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, state)
	}
	flags := quietFlags("routes " + args[0])
	reason := flags.String("reason", "", "bounded reason code")
	correlation := flags.String("correlation-id", "", "bounded correlation ID")
	quiescenceTimeout := flags.Duration("quiescence-timeout", 10*time.Second, "legacy compatibility; no-op for sync-dispatch routes")
	if flags.Parse(args[1:]) != nil || flags.NArg() != 1 || *reason == "" || *correlation == "" {
		return writeError(stderr, "invalid_request")
	}
	kind := flags.Arg(0)
	var (
		state syncroute.RouteState
		err   error
	)
	switch args[0] {
	case "apply":
		state, err = runtime.service.ApplyCheckedInRoute(
			ctx, runtime.principal, kind, *reason, *correlation,
		)
	case "pause":
		state, err = runtime.service.PauseRoute(ctx, runtime.principal, kind, *reason, *correlation)
	case "drain":
		state, err = runtime.service.DrainRoute(ctx, runtime.principal, kind, *reason, *correlation)
	case "resume":
		// The celery transport is retired (CHAOS-5589; ruling R146): it is
		// not a rollback target, so river is the only transport left to
		// resume onto.
		state, err = runtime.service.ResumeRoute(
			ctx, runtime.principal, kind, syncdispatchcontract.RouteRiver, *reason, *correlation, *quiescenceTimeout,
		)
	default:
		return writeError(stderr, "invalid_request")
	}
	if err != nil {
		return writeServiceError(stderr, err)
	}
	if runtime.routeReconciler == nil {
		return writeResult(stdout, stderr, state)
	}
	// A command shouldn't leave garbage around (CHAOS-9964): every routes verb, an apply that changed nothing included,
	// reconciles the kind's deliveries left at another generation before it ends. A route change is already committed.
	report, reconcileErr := runtime.routeReconciler.ReconcileOtherGenerations(ctx, time.Now().UTC(), kind)
	result := routeMutationResult{RouteState: state, Reconcile: &report}
	if reconcileErr != nil {
		result.ReconcileError = "reconcile_failed"
		writeResult(stdout, stderr, result)
		return 1
	}
	return writeResult(stdout, stderr, result)
}

type routeReconciler interface {
	ReconcileOtherGenerations(ctx context.Context, now time.Time, kind string) (syncreconciler.GenerationReconcileReport, error)
}

// routeMutationResult is the route state after a generation-changing command plus what the command did to the
// deliveries the change left at the old generation.
type routeMutationResult struct {
	syncroute.RouteState
	Reconcile      *syncreconciler.GenerationReconcileReport `json:"generation_reconcile,omitempty"`
	ReconcileError string                                    `json:"generation_reconcile_error,omitempty"`
}

func dispatchJobs(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		return writeError(stderr, "invalid_request")
	}
	switch args[0] {
	case "list":
		flags := quietFlags("jobs list")
		var states stringList
		flags.Var(&states, "state", "inspectable River state (repeatable)")
		kind := flags.String("kind", "", "exact registered job kind")
		queue := flags.String("queue", "", "exact registered queue")
		limit := flags.Int("limit", 100, "maximum rows (1-500)")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 {
			return writeError(stderr, "invalid_request")
		}
		if len(states) == 0 {
			states = stringList{"available", "retryable", "running", "scheduled"}
		}
		sort.Strings(states)
		filter := joboperator.ListFilter{Kind: *kind, Queue: *queue, Limit: *limit}
		for _, state := range states {
			filter.States = append(filter.States, joboperator.JobState(state))
		}
		jobs, err := runtime.service.List(ctx, runtime.principal, filter)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, jobs)
	case "inspect":
		if len(args) != 2 {
			return writeError(stderr, "invalid_request")
		}
		id, ok := positiveID(args[1])
		if !ok {
			return writeError(stderr, "invalid_request")
		}
		job, err := runtime.service.Inspect(ctx, runtime.principal, id)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, job)
	case "cancel", "retry":
		flags := quietFlags("jobs " + args[0])
		reason := flags.String("reason", "", "bounded reason code")
		correlation := flags.String("correlation-id", "", "bounded correlation ID")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 1 {
			return writeError(stderr, "invalid_request")
		}
		id, ok := positiveID(flags.Arg(0))
		if !ok || *reason == "" || *correlation == "" {
			return writeError(stderr, "invalid_request")
		}
		var (
			job joboperator.JobSummary
			err error
		)
		if args[0] == "cancel" {
			job, err = runtime.service.Cancel(ctx, runtime.principal, id, *reason, *correlation)
		} else {
			job, err = runtime.service.Retry(ctx, runtime.principal, id, *reason, *correlation)
		}
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, job)
	default:
		return writeError(stderr, "invalid_request")
	}
}

// dispatchMetrics handles `metrics daily-redrive` (CHAOS-4358): the operator
// entry point that repairs a daily-metrics run stranded because River
// discarded every daily_partition job it ever dispatched for it, and nothing
// else ever re-enqueues metrics.daily_dispatch for that run on its own.
//
// This deliberately bypasses joboperator.Service's Action/audit pipeline
// (Cancel/Retry's path) -- it is gated only by the operator boundary
// configureRuntime already applies to every workerctl command (exec access
// plus the database DSNs). See the PR's RISK-NOTES for why that scope limit was accepted
// here rather than adding a new Action end-to-end under time pressure.
func dispatchMetrics(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		return writeError(stderr, "invalid_request")
	}
	switch args[0] {
	case "remaining":
		return dispatchMetricsRemaining(ctx, runtime, args[1:], stdout, stderr)
	case "daily-start":
		return dispatchMetricsDailyStart(ctx, runtime, args[1:], stdout, stderr)
	case "testops-slot-recompute":
		return dispatchMetricsTestopsSlotRecompute(ctx, runtime, args[1:], stdout, stderr)
	case "daily-redrive":
		return dispatchMetricsDailyRedrive(ctx, runtime, args[1:], stdout, stderr)
	case "daily-blocked":
		return dispatchMetricsDailyBlocked(ctx, runtime, args[1:], stdout, stderr)
	case "daily-marker-backfill":
		return dispatchMetricsDailyMarkerBackfill(ctx, runtime, args[1:], stdout, stderr)
	case "daily-finalize":
		return dispatchMetricsDailyFinalize(ctx, runtime, args[1:], stdout, stderr)
	case "finalize-redrive":
		return dispatchMetricsFinalizeRedrive(ctx, runtime, args[1:], stdout, stderr)
	case "partition-recompute":
		return dispatchMetricsPartitionRecompute(ctx, runtime, args[1:], stdout, stderr)
	case "generation-repair":
		return dispatchMetricsGenerationRepair(ctx, runtime, args[1:], stdout, stderr)
	case "execution-repair":
		return dispatchMetricsExecutionRepair(ctx, runtime, args[1:], stdout, stderr)
	case "list-ambiguous-executions":
		return dispatchMetricsListAmbiguousExecutions(ctx, runtime, args[1:], stdout, stderr)
	default:
		return writeError(stderr, "invalid_request")
	}
}

// canonicalDedupedRepositoryIDs canonicalizes AND de-duplicates rawIDs
// (codex adversarial review round 3, P1). Both steps matter: canonicalizing
// alone (as an earlier fix already did) is not enough, because
// ManualDailyRunGeneration hashes this returned slice verbatim BEFORE
// daily.normalizeRepositoryPartitions deduplicates the persisted partition
// set downstream. `--repo-id R --repo-id R` used to mint a DIFFERENT
// generation than a single `--repo-id R`, even though both persist the
// identical single-repository partition -- and because a repository-scoped
// request skips StartManualDailyRun's cross-generation coverage check
// entirely (that check is deferred-discovery-only by design), the two
// generations dispatched two independent, genuinely duplicate computations
// of the same (org, day, repo) scope.
func canonicalDedupedRepositoryIDs(rawIDs []string) ([]daily.RepositoryID, error) {
	seen := make(map[daily.RepositoryID]struct{}, len(rawIDs))
	repositoryIDs := make([]daily.RepositoryID, 0, len(rawIDs))
	for _, id := range rawIDs {
		canonical, err := canonicalUUID(id)
		if err != nil {
			return nil, err
		}
		repositoryID := daily.RepositoryID(canonical)
		if _, duplicate := seen[repositoryID]; duplicate {
			continue
		}
		seen[repositoryID] = struct{}{}
		repositoryIDs = append(repositoryIDs, repositoryID)
	}
	return repositoryIDs, nil
}

// dispatchMetricsDailyStart handles `metrics daily-start` (CHAOS-5055): the
// operator entry point that dispatches a daily-metrics run for one
// (organization, day-range[, repository set]) through the SAME StartRunTx
// coordinator transaction the post-sync and fixed-schedule fanout paths use.
// This is the intended replacement for `dev-hops metrics daily`/`rebuild`
// calling run_daily_metrics_job directly: that bare-Python path never passed
// skip_families the way worker_metrics.py's own bridge call does, so it
// recomputed AND rewrote every native family (file_hotspots included -- a
// SUM-aggregated, non-dedup table) on top of whatever the worker had already
// written for the same scope. Dispatching through the worker instead means
// the worker decides the native/bridge split, exactly as it does for every
// other trigger source.
func dispatchMetricsDailyStart(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	flags := quietFlags("metrics daily-start")
	org := flags.String("org", "", "organization id (uuid)")
	orgStdin := flags.Bool("org-stdin", false, orgStdinUsage)
	day := flags.String("day", "", "first target_day, inclusive (YYYY-MM-DD, UTC)")
	to := flags.String("to", "", "last target_day, inclusive (YYYY-MM-DD, UTC) -- defaults to --day for a single day")
	var repoIDs stringList
	flags.Var(&repoIDs, "repo-id", "repository uuid to scope this run to (repeatable); omit for every org repository (deferred discovery, same as the fixed-schedule fanout)")
	rerunTag := flags.String("rerun-tag", "", "optional tag (1-32 characters of A-Z a-z 0-9 . _ -) that is part of the run generation: the same tag for the same org, day and repository set starts nothing a second time, a new tag starts a new run for a day that already has one (a recompute after a data repair)")
	var excludeFamilies []string
	flags.Func("exclude-family", "optional family the run leaves out; the only value is testops_test: the run computes every other family and leaves the stored testops_test_metrics_daily rows as they are (the scope is part of the run generation)", func(value string) error {
		excludeFamilies = append(excludeFamilies, value)
		return nil
	})
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(false) {
		return writeError(stderr, "invalid_request")
	}
	rerunTagSet := false
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "rerun-tag" {
			rerunTagSet = true
		}
	})
	if rerunTagSet && !daily.ValidRerunTag(*rerunTag) {
		return writeError(stderr, "invalid_request")
	}
	excludeTestopsTest := len(excludeFamilies) == 1
	if len(excludeFamilies) > 1 || (excludeTestopsTest && excludeFamilies[0] != daily.ExcludeTestopsTestFamily) {
		return writeError(stderr, "invalid_request")
	}
	canonicalOrg, code := resolveOrgFlag(runtime, *org, *orgStdin, stderr)
	if code != 0 {
		return code
	}
	*org = canonicalOrg
	fromDay, err := time.Parse("2006-01-02", *day)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	toRaw := *to
	if toRaw == "" {
		toRaw = *day
	}
	toDay, err := time.Parse("2006-01-02", toRaw)
	if err != nil || toDay.Before(fromDay) {
		return writeError(stderr, "invalid_request")
	}
	// Reuses `metrics remaining start`'s own range bound (manualBackfillMaxDays,
	// 31): both are operator-triggered day-range fanouts over the same
	// per-day StartRunTx-style dispatch shape, so a single mistyped year
	// cannot silently create a month's worth of runs beyond that either.
	if int(toDay.Sub(fromDay).Hours()/24)+1 > manualBackfillMaxDays {
		return writeError(stderr, "invalid_request")
	}
	repositoryIDs, err := canonicalDedupedRepositoryIDs(repoIDs)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil || runtime.registry == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := daily.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		publisher, err := daily.NewPostgresPublisher(runtime.pools.Domain, runtime.registry)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		results, err := startDailyDaysExcluding(ctx, store, publisher, *org, fromDay, toDay, repositoryIDs, *rerunTag, rerunTagSet, excludeTestopsTest)
		if errors.Is(err, daily.ErrDayAlreadyCovered) {
			// A clean, distinguishable code (codex adversarial review round
			// 2, P1) rather than the generic operator_request_failed
			// writeServiceError would otherwise report -- an operator
			// re-running `metrics daily` over a range needs to see WHICH
			// day was already covered by a different trigger, not just
			// that the range as a whole failed partway through.
			return writeError(stderr, "already_covered")
		}
		if err != nil {
			return writeServiceError(stderr, err)
		}
		result := dailyStartResult(*rerunTag, rerunTagSet, results, len(repositoryIDs) == 0)
		if excludeTestopsTest {
			result["exclude_family"] = daily.ExcludeTestopsTestFamily
		}
		return writeResult(stdout, stderr, result)
	}
	return auditedWriteWith(ctx, runtime, stderr, mutation, joboperator.ActionMetricsDailyStart, "organization", *org, !*orgStdin, perform)
}

// manualDailyStarter is the part of daily.PostgresStore that
// `metrics daily-start` calls once per day.
type manualDailyStarter interface {
	StartManualDailyRun(
		ctx context.Context, organizationID, day, generation string,
		repositoryIDs []daily.RepositoryID, publisher daily.RunPublisher,
	) (daily.ManualDailyRunOutcome, error)
	StartManualDailyRerun(
		ctx context.Context, organizationID, day, generation string,
		repositoryIDs []daily.RepositoryID, publisher daily.RunPublisher, rerunTag string,
	) (daily.ManualDailyRunOutcome, error)
}

// startDailyDays starts one manual daily run per day of [fromDay, toDay]. The
// rerun tag (when set) is part of every day's generation. It stops at the first
// error and returns the days started before it.
func startDailyDays(
	ctx context.Context, starter manualDailyStarter, publisher daily.RunPublisher, org string,
	fromDay, toDay time.Time, repositoryIDs []daily.RepositoryID, rerunTag string, rerunTagSet bool,
) ([]daily.ManualDailyRunOutcome, error) {
	return startDailyDaysExcluding(ctx, starter, publisher, org, fromDay, toDay, repositoryIDs, rerunTag, rerunTagSet, false)
}

// startDailyDaysExcluding is startDailyDays for a call that may leave testops_test out: the exclusion is part of every day's
// generation (daily.ManualDailyExcludeTestopsTestGeneration).
func startDailyDaysExcluding(
	ctx context.Context, starter manualDailyStarter, publisher daily.RunPublisher, org string,
	fromDay, toDay time.Time, repositoryIDs []daily.RepositoryID, rerunTag string, rerunTagSet, excludeTestopsTest bool,
) ([]daily.ManualDailyRunOutcome, error) {
	var results []daily.ManualDailyRunOutcome
	for cursor := fromDay; !cursor.After(toDay); cursor = cursor.AddDate(0, 0, 1) {
		dayString := cursor.Format("2006-01-02")
		generation := daily.ManualDailyRerunGeneration(org, dayString, repositoryIDs, rerunTag)
		if excludeTestopsTest {
			generation = daily.ManualDailyExcludeTestopsTestGeneration(org, dayString, repositoryIDs, rerunTag)
		}
		var (
			outcome daily.ManualDailyRunOutcome
			err     error
		)
		if rerunTagSet {
			outcome, err = starter.StartManualDailyRerun(ctx, org, dayString, generation, repositoryIDs, publisher, rerunTag)
		} else {
			outcome, err = starter.StartManualDailyRun(ctx, org, dayString, generation, repositoryIDs, publisher)
		}
		if rerunTagSet {
			logRerunOutcome(ctx, rerunTag, dayString, outcome, err)
		}
		if err != nil {
			return results, err
		}
		results = append(results, outcome)
	}
	return results, nil
}

// dailyStartResult is the output of `metrics daily-start`. Only a tagged call
// changes the shape: the plain call prints exactly what it printed before the
// option existed. deferred_discovery is true when no --repo-id was given: the
// run(s) cover every org repository, resolved later by the worker from live
// ClickHouse identity, not this command's own (possibly stale) view of the
// org's repository set.
func dailyStartResult(tag string, tagSet bool, results []daily.ManualDailyRunOutcome, deferredDiscovery bool) map[string]any {
	if !tagSet {
		return map[string]any{"days": results, "deferred_discovery": deferredDiscovery}
	}
	return taggedDailyStartResult(tag, results, deferredDiscovery)
}

// taggedDailyStartResult is the output of a tagged call: the plain fields of
// each day plus whether this call started it.
func taggedDailyStartResult(tag string, results []daily.ManualDailyRunOutcome, deferredDiscovery bool) map[string]any {
	days := make([]map[string]any, 0, len(results))
	for _, outcome := range results {
		day := map[string]any{
			"Day": outcome.Day, "RunID": outcome.RunID, "Generation": outcome.Generation,
			"started": !outcome.AlreadyStarted,
		}
		if outcome.CoveredDayOverriddenBy != "" {
			day["covered_day_overridden_by"] = outcome.CoveredDayOverriddenBy
		}
		days = append(days, day)
	}
	return map[string]any{"days": days, "rerun_tag": tag, "deferred_discovery": deferredDiscovery}
}

// logRerunOutcome is the loud line of a tagged `metrics daily-start` day: one
// line when a rerun run is started, one when the same tag finds the run
// already there (nothing started), one with the reason when a guard refuses.
// A one-shot CLI has no metrics endpoint to scrape (see the note on
// dispatchMetricsRemaining), so the signal is this line, the result JSON and
// the durable run row (generation hashed from the tag) plus the audit row.
// The organization id is never logged (--org-stdin rule).
func logRerunOutcome(ctx context.Context, tag, day string, outcome daily.ManualDailyRunOutcome, err error) {
	attrs := []slog.Attr{slog.String("rerun_tag", tag), slog.String("day", day)}
	switch {
	case errors.Is(err, daily.ErrDayAlreadyCovered):
		slog.Default().LogAttrs(ctx, slog.LevelWarn, "dho workers: metrics daily-start rerun refused",
			append(attrs, slog.String("reason", "already_covered"))...)
	case err != nil:
		slog.Default().LogAttrs(ctx, slog.LevelWarn, "dho workers: metrics daily-start rerun refused",
			append(attrs, slog.String("reason", "start_failed"), slog.Any("error", err))...)
	case outcome.CoveredDayOverriddenBy != "":
		// The tag lifted the coverage check: say which run covered the day.
		slog.Default().LogAttrs(ctx, slog.LevelWarn, "dho workers: metrics daily-start rerun admitted on a covered day",
			append(attrs, slog.String("run_id", outcome.RunID), slog.String("overrides_run_id", outcome.CoveredDayOverriddenBy),
				slog.Bool("already_started", outcome.AlreadyStarted))...)
	case outcome.AlreadyStarted:
		slog.Default().LogAttrs(ctx, slog.LevelInfo, "dho workers: metrics daily-start rerun already started, nothing new",
			append(attrs, slog.String("run_id", outcome.RunID))...)
	default:
		slog.Default().LogAttrs(ctx, slog.LevelInfo, "dho workers: metrics daily-start rerun started",
			append(attrs, slog.String("run_id", outcome.RunID))...)
	}
}

// dispatchMetricsDailyBlocked handles `metrics daily-blocked` (CHAOS-5040):
// the read-only operator view of runs that can never reach finalize. It
// writes nothing -- there is deliberately no --repair here, because the only
// safe way out is `metrics daily-redrive`, which requires the operator to
// state what they verified first.
//
// "blocked_runs" is the level the CHAOS-5041 alert names as its
// human-checkable counterpart: the marked/cleared metrics are counters (a
// per-organization pass cannot correctly SET a fleet-wide gauge), so the
// alert fires on increase(..._marked_total[24h]) > 0 and an operator answers
// "how many right now" with this command.
func dispatchMetricsDailyBlocked(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("metrics daily-blocked")
	org := flags.String("org", "", "organization id (uuid)")
	limit := flags.Int("limit", 0, "maximum runs to list (default: the sweep limit)")
	if flags.Parse(args) != nil || flags.NArg() != 0 {
		return writeError(stderr, "invalid_request")
	}
	if _, err := uuid.Parse(*org); err != nil {
		return writeError(stderr, "invalid_request")
	}
	if code, ok := authorizeRead(ctx, runtime, stderr, "daily_metrics_run", *org); !ok {
		return code
	}
	if runtime.pools == nil {
		return writeError(stderr, "operator_backend_unavailable")
	}
	store, err := daily.NewPostgresStore(runtime.pools.Domain)
	if err != nil {
		return writeError(stderr, "operator_backend_unavailable")
	}
	blocked, err := store.BlockedRuns(ctx, *org, *limit)
	if err != nil {
		return writeServiceError(stderr, err)
	}
	runs := make([]map[string]any, 0, len(blocked))
	for _, run := range blocked {
		runs = append(runs, map[string]any{
			"run_id":     run.RunID,
			"target_day": run.TargetDay.UTC().Format("2006-01-02"),
			"blocked_at": run.BlockedAt.UTC().Format(time.RFC3339),
			"reason":     run.Reason,
			// The bounded failure_reason values on the failed_permanent
			// partitions -- what actually refused, not just that something
			// did.
			"partition_failure_reasons": run.FailureReasons,
			// How much real output a redrive would recompute. Families whose
			// readers SUM raw rows rather than deduplicating by computed_at
			// inflate on a duplicate write, so this is the number that
			// decides whether a redrive is safe.
			"failed_permanent_partitions": run.PermanentPartitions,
			"succeeded_partitions":        run.SucceededPartitions,
			"failed_partitions":           run.FailedPartitions,
		})
	}
	return writeResult(stdout, stderr, map[string]any{
		"blocked_runs": len(runs),
		"runs":         runs,
	})
}

// finalizeRedriveWritesMarker reports whether a finalize-redrive pass can append
// a run marker: only a real (not dry-run) reset of a succeeded run does.
func finalizeRedriveWritesMarker(dryRun, includeSucceeded bool) bool {
	return !dryRun && includeSucceeded
}

// attachRunMarker opens ClickHouse and gives the store the CHAOS-8710 run
// marker writer. A verb that reopens a succeeded run needs it: the reopen
// appends 'reopened' first and is refused when that append fails.
func attachRunMarker(
	ctx context.Context, runtime *operatorRuntime, store *daily.PostgresStore, stderr io.Writer,
) (func(), int) {
	markerStore, closeConn, err := openRunMarkerStore(ctx, runtime, stderr)
	if err != nil {
		return nil, writeRunMarkerStoreError(stderr, err)
	}
	store.SetRunMarkerWriter(markerStore)
	store.SetRunMarkerReader(markerStore)
	return closeConn, 0
}

// writeRunMarkerStoreError keeps the stable operator_backend_unavailable code
// and adds the setting openRunMarkerStore connects with and the redacted
// cause, so a process whose CLICKHOUSE_URI does not reach ClickHouse says so.
func writeRunMarkerStoreError(stderr io.Writer, err error) int {
	payload := struct {
		Error struct {
			Code   string `json:"code"`
			DSNKey string `json:"dsn_key"`
			Detail string `json:"detail"`
		} `json:"error"`
	}{}
	payload.Error.Code = "operator_backend_unavailable"
	payload.Error.DSNKey = "CLICKHOUSE_URI"
	payload.Error.Detail = logging.RedactText(err.Error())
	_ = json.NewEncoder(stderr).Encode(payload)
	return cli.ExitFailure
}

func openRunMarkerStore(
	ctx context.Context, runtime *operatorRuntime, stderr io.Writer,
) (*daily.ClickHouseRunMarkerStore, func(), error) {
	if runtime.lookup == nil {
		return nil, nil, errors.New("operator lookup unavailable")
	}
	dsn, err := resolveDSNRequired("CLICKHOUSE_URI", platformconfig.ClickHouseSpec, runtime.lookup)
	if err != nil {
		return nil, nil, err
	}
	logResolvedDatabase(stderr, runtime.lookup, platformconfig.ClickHouseSpec, "clickhouse", dsn)
	conn, err := chclickhouse.Open(ctx, chclickhouse.DefaultConfig(dsn.Reveal()))
	if err != nil {
		return nil, nil, err
	}
	markerStore, err := daily.NewClickHouseRunMarkerStore(conn)
	if err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	return markerStore, func() { _ = conn.Close() }, nil
}

// dispatchMetricsDailyMarkerBackfill handles `metrics daily-marker-backfill`
// (CHAOS-8710): makes the ClickHouse daily_metrics_run_marker agree with
// Postgres daily_metrics_runs for one organization and a day range. It is a
// verb and not a migration because a ClickHouse migration cannot read
// Postgres, and because the same pass repairs a day whose live append failed.
// Idempotent: a second pass appends nothing. It writes ClickHouse marker rows
// only and changes no Postgres state besides its audit row: a real pass
// needs --reason and --correlation-id and runs as one audited operator
// write; --dry-run needs the same authority and writes no row.
func dispatchMetricsDailyMarkerBackfill(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("metrics daily-marker-backfill")
	org := flags.String("org", "", "organization id (uuid)")
	from := flags.String("from", "", "first target_day, inclusive (YYYY-MM-DD, UTC)")
	to := flags.String("to", "", "last target_day, inclusive (YYYY-MM-DD, UTC)")
	dryRun := flags.Bool("dry-run", false, "report what a real pass would append without writing")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	parsedOrg, err := uuid.Parse(*org)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	// One spelling of the organization reaches the marker path.
	canonicalOrg := parsedOrg.String()
	fromDay, err := time.Parse("2006-01-02", *from)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	toDay, err := time.Parse("2006-01-02", *to)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := daily.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		markerStore, closeConn, err := openRunMarkerStore(ctx, runtime, stderr)
		if err != nil {
			return writeRunMarkerStoreError(stderr, err)
		}
		defer closeConn()
		store.SetRunMarkerWriter(markerStore)
		store.SetRunMarkerReader(markerStore)
		outcome, err := store.BackfillRunMarkers(ctx, canonicalOrg, fromDay, toDay, *dryRun)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, map[string]any{"marker_backfill": outcome, "dry_run": *dryRun})
	}
	if *dryRun {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionMetricsDailyMarkerBackfill, "organization", canonicalOrg, perform)
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionMetricsDailyMarkerBackfill, "organization", canonicalOrg, perform)
}

// dispatchMetricsDailyFinalize handles `metrics daily-finalize` (CHAOS-4389):
// the operator entry point that repairs a daily-metrics run stranded because
// River discarded the ONE metrics.daily_finalize job CompletePartition ever
// enqueues for it (fixed idempotency key, permanently deduped by the
// outbox), leaving the run status='running' forever despite 100% of its
// partitions having succeeded. Exactly one of --run/--all-complete selects
// the scope: --run repairs one named run; --all-complete sweeps every
// organization for runs in this exact stranded shape (bounded by --limit)
// and redrives each one found. Mirrors `metrics daily-redrive`'s shape
// (the configureRuntime operator boundary, --review-evidence required,
// quiet flags, JSON result) and, like it,
// deliberately bypasses joboperator.Service's Action/audit pipeline.
//
// CHAOS-4409: a run's finalize ledger row (metric_compatibility_executions,
// worker_kind='daily', operation='finalize') can be stuck 'ambiguous' or
// stuck-'executing' the exact same way a partition row can -- the api
// process that owned the original finalize claim died before any exception
// handler ran, or a progress-having finalize failure never got a human
// /repair call. Before CHAOS-4409, this command republished a fresh
// metrics.daily_finalize job straight into that wall: ClaimFinalize->
// Finalize reaches the Python bridge fine, but _reserve_execution refuses
// the IDENTICAL execution identity 409 ambiguous_refused forever, because
// nothing had ever repaired the finalize row specifically (the bridge's own
// bulk-redrive endpoint only ever selected operation='partition' rows).
// Prod evidence: 13 daily_metrics_runs stuck in exactly the CHAOS-4389
// stranded shape whose finalize ledger row was the thing actually blocking
// them -- `daily-finalize --run` answered JobCancelError ambiguous_refused
// on every one, forever. This now calls the SAME bulk-redrive endpoint
// `daily-redrive` already calls for partitions (CHAOS-4304's ordering
// requirement applies identically here: the ledger repair MUST land before
// any finalize job publishes, not after) and aborts on the same
// skipped_claim_active>0 signal daily-redrive already treats as unsafe to
// proceed past.
func dispatchMetricsDailyFinalize(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("metrics daily-finalize")
	run := flags.String("run", "", "single daily_metrics_runs id (uuid) to finalize")
	allComplete := flags.Bool("all-complete", false, "sweep every organization for runs status='running' with 100% partitions succeeded whose finalize was NEVER attempted (finalization_status='pending'), and redrive each one found -- see --run for a run whose finalize already ran at least once")
	limit := flags.Int("limit", 0, "max runs one --all-complete sweep pass redrives (default 500)")
	// codex review round 3 on daily-redrive (CHAOS-4358) established the bar
	// this mirrors: an operator authorizing a repeat execution must state in
	// their own words what they verified, no default, no generic hardcoded
	// string. Finalize is not a mechanical retry either -- the finalize-scope
	// native families (ic_finalize and its siblings; CHAOS-3092 PR-A' deleted
	// the CompatibilityExecutor.Finalize call this comment used to name)
	// write user_metrics_daily/ic_landscape_rolling_30d directly, so the
	// evidence an operator should state here is that the ORIGINAL finalize
	// never durably wrote (e.g. no completion fence, no rows for the run's
	// target_day yet) rather than the partition-redrive concern about
	// per-row output_evidence.
	//
	// codex review (CHAOS-4389, P1): finalization_status='failed' does NOT
	// mean finalize never ran -- FinalizeHandler.Work sets it both when the
	// native finalize families themselves failed AND when they SUCCEEDED (writing real
	// user_metrics_daily/compounding_risk_daily/team_cognitive_load_daily
	// rows) but the bookkeeping CompleteFinalize write failed afterward.
	// --all-complete's bulk sweep only ever redrives the provably-safe
	// 'pending' (never attempted) subset for exactly this reason; a run
	// whose finalize was already claimed at least once needs a human to
	// name it individually with --run, after actually checking whether it
	// already wrote real output -- mirrors `daily-redrive`'s own split
	// between its bulk retry_safe path and confirm_succeeded's
	// single-execution-only endpoint.
	reviewEvidence := flags.String("review-evidence", "", "REQUIRED: what you verified before authorizing a repeat finalize -- for --run, state whether the run's finalize already wrote real output (e.g. \"confirmed all partitions succeeded and no user_metrics_daily/ic_landscape_rolling_30d/compounding_risk_daily rows exist yet for this run's target_day -- the prior metrics.daily_finalize job never reached CompleteFinalize\"); for --all-complete, why this sweep is authorized now (--all-complete never touches a run whose finalize already ran at least once, regardless of this text)")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(false) {
		return writeError(stderr, "invalid_request")
	}
	if strings.TrimSpace(*reviewEvidence) == "" {
		return writeError(stderr, "invalid_request")
	}
	hasRun := strings.TrimSpace(*run) != ""
	if hasRun == *allComplete {
		// Exactly one of --run/--all-complete must be set: neither named a
		// scope, or both did and this command cannot tell which one governs.
		return writeError(stderr, "invalid_request")
	}
	if hasRun {
		parsedRun, err := uuid.Parse(*run)
		if err != nil {
			return writeError(stderr, "invalid_request")
		}
		// codex review (P2, round 2): uuid.Parse accepts uppercase/mixed-case
		// input, but jobcontract.MarshalCanonical rejects a non-lowercase
		// domain id -- passing the raw (possibly uppercase) *run through
		// would pass this validation and then fail later inside
		// PublishRedriveFinalizeTx, turning a legitimately valid --run into
		// a confusing publish-time error instead of a repair. Canonicalize
		// once, here, so every downstream use (the DB query, the envelope)
		// sees the same lowercase string.
		canonicalRun := parsedRun.String()
		run = &canonicalRun
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil || runtime.registry == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := daily.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		publisher, err := daily.NewPostgresPublisher(runtime.pools.Domain, runtime.registry)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		var candidates []string
		if hasRun {
			candidates = []string{*run}
		} else {
			// CHAOS-4405 (team-lead escalation, 2026-08-28): close the residual
			// silent-exclusion gap before scanning for stranded runs -- a
			// finalize-redrive event whose published River job was
			// discarded/cancelled (or never reached River at all) before
			// ClaimFinalize ever ran for it stays 'open' forever otherwise,
			// permanently excluding its run from the scan below. Only this
			// branch runs it: --run never consults FindStrandedFinalizeRuns or
			// this table's exclusion at all, so it has nothing to reconcile.
			// riverSchema is resolved directly from the env var here (matching
			// configureRuntime's own default) rather than threading a new field
			// through operatorRuntime, since this is the ONLY call site that
			// needs it.
			riverSchema := os.Getenv("RIVER_DATABASE_SCHEMA")
			if strings.TrimSpace(riverSchema) == "" {
				riverSchema = "river"
			}
			if _, err := store.ReconcileOrphanedFinalizeRedriveRuns(ctx, runtime.pools.QueueControl, riverSchema); err != nil {
				return writeServiceError(stderr, err)
			}
			candidates, err = store.FindStrandedFinalizeRuns(ctx, *limit)
			if err != nil {
				return writeServiceError(stderr, err)
			}
		}
		// CHAOS-4409: repair the named candidate's finalize ledger row BEFORE
		// publishing anything -- see this function's own doc comment for why
		// the ordering matters (a stuck row answers ambiguous_refused the
		// instant the redriven job reaches it, permanently, undoing this same
		// pass). ledgerRepair/abort are reported/checked the identical way
		// daily-redrive already does for its partition-ledger repair.
		//
		// codex review (round 1, P1): this ONLY ever runs for --run, mirroring
		// RedriveStrandedFinalize's own allowPriorAttempt=hasRun boundary
		// exactly. FindStrandedFinalizeRuns' candidates (--all-complete's own
		// input) deliberately include 'failed'/expired-running runs for
		// VISIBILITY, not redrive -- RedriveStrandedFinalize below already
		// refuses to publish for any of them. Repairing their ledger rows
		// anyway (the pre-fix behavior) would authorize retry_authorized for a
		// run --all-complete itself never touches, letting some LATER
		// unrelated call redrive it without an operator ever having reviewed
		// that specific run's output -- exactly the shape --all-complete's own
		// 'pending'-only safety split exists to prevent. A truly
		// never-attempted 'pending' run cannot have a stuck ledger row in the
		// first place (ClaimFinalize never claimed this generation to attempt
		// Finalize() at all), so --all-complete loses no real repair capacity
		// here -- only the unauthorized side effect.
		ledgerRepair := map[string]any{"repaired": 0, "skipped_claim_active": 0}
		if hasRun {
			var abort bool
			redrive, redriveErr := ledgerRedriverFor(ctx, runtime)
			if redriveErr != nil {
				return writeRepairSetupError(stderr, redriveErr)
			}
			ledgerRepair, abort, err = finalizeLedgerRepairGate(ctx, redrive, candidates, *reviewEvidence)
			if err != nil {
				return writeError(stderr, "ledger_repair_unavailable")
			}
			if abort {
				return writeResult(stdout, stderr, map[string]any{
					"candidates":    candidates,
					"ledger_repair": ledgerRepair,
					"finalize":      nil,
					"status":        "ledger_repair_incomplete_retry_after_claims_settle",
				})
			}
		}
		// allowPriorAttempt = hasRun: a specific --run is an explicit, reviewed,
		// single-target operator action that MAY authorize redriving a run whose
		// finalize already ran at least once; --all-complete's bulk sweep never
		// does, regardless of --review-evidence's text (see the flag's own help
		// and RedriveStrandedFinalize's doc comment for why).
		outcome, err := store.RedriveStrandedFinalize(ctx, publisher, candidates, uuid.NewString(), hasRun)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, map[string]any{
			"candidates":    candidates,
			"ledger_repair": ledgerRepair,
			"finalize":      outcome,
		})
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionMetricsDailyFinalize, "daily_metrics_run", scopeOrAll(strings.TrimSpace(*run)), perform)
}

// finalizeLedgerRepairGate repairs the compatibility-bridge finalize ledger
// for candidates and reports whether the caller must abort rather than
// proceed to republish (CHAOS-4409) -- pulled out of
// dispatchMetricsDailyFinalize as its own function, mirroring
// ledgerRepairWasIncomplete's own reasoning, so the gating decision is unit
// testable against a mock bridge without needing a real Postgres store.
func finalizeLedgerRepairGate(
	ctx context.Context, redrive ledgerRedriver, candidates []string, reviewEvidence string,
) (ledgerRepair map[string]any, abort bool, err error) {
	// "finalize" (codex review, round 1, P1): this call's review_evidence is
	// about finalize output, never partition output -- it must never repair
	// an unrelated partition ledger row under the DailyMetricsRedriveRequest
	// default. See that field's own doc comment.
	ledgerRepair, err = redriveDailyMetricsLedger(ctx, redrive, candidates, reviewEvidence, "finalize")
	if err != nil {
		return nil, false, err
	}
	return ledgerRepair, ledgerRepairWasIncomplete(ledgerRepair), nil
}

// dispatchMetricsFinalizeRedrive handles `metrics finalize-redrive`
// (CHAOS-4405): the historical-backfill operator entry point that re-runs
// metrics.daily_finalize for one organization across [--from, --to], one
// calendar day at a time. Distinct from `daily-finalize` (CHAOS-4389, which
// only ever repairs a run still stuck non-terminal): this command's whole
// point is to re-execute a day's finalize AFTER it already completed,
// because run_daily_metrics_finalize now also writes
// compounding_risk_daily(scope='team') and team_cognitive_load_daily
// (CHAOS-4399, #1963) -- a day finalized before that landed has zero rows
// in either table and needs finalize re-run purely to backfill them.
//
// --include-succeeded defaults true (this verb exists specifically to touch
// already-succeeded days); pass --include-succeeded=false to restrict this
// pass to the same safe never-attempted/failed/expired-lease subset
// `daily-finalize --all-complete` uses, scoped to this org+day-range --
// useful as a dry run of the eligibility scan before authorizing the
// state-mutating succeeded case. See RedriveFinalizeForRange's doc comment
// for exactly why an already-'succeeded' row needs a transient state reset
// (not a bare republish) to reach FinalizeHandler.Work again at all.
func dispatchMetricsFinalizeRedrive(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("metrics finalize-redrive")
	org := flags.String("org", "", "organization id (uuid)")
	from := flags.String("from", "", "first target_day, inclusive (YYYY-MM-DD, UTC)")
	to := flags.String("to", "", "last target_day, inclusive (YYYY-MM-DD, UTC)")
	includeSucceeded := flags.Bool("include-succeeded", true, "also redrive a day whose run already reached status='succeeded' -- the whole point of this verb; set false to restrict to the never-attempted/failed/expired-lease subset")
	// codex review round 3 on daily-redrive (CHAOS-4358) established the bar
	// every operator-authorized repeat execution in this CLI mirrors: state
	// in your own words what you verified, no default, no generic hardcoded
	// string. This verb is the most consequential of the three (it
	// deliberately re-executes a day that already completed, across a
	// potentially wide date range), so the bar applies here too, not just
	// to the narrower single-run daily-finalize --run case. Not required
	// under --dry-run: a preview makes no durable write, so there is
	// nothing yet to justify.
	reviewEvidence := flags.String("review-evidence", "", "REQUIRED unless --dry-run: why this historical re-run is authorized (e.g. \"CHAOS-4405: backfilling compounding_risk_daily(team)/team_cognitive_load_daily for days finalized before #1963 landed the team-aggregation write\")")
	// Team-lead's approval condition (4): list days + current state before
	// any write. Computes and reports the identical eligibility scan a real
	// pass would, under the identical row lock, but every transaction it
	// opens is rolled back, never committed -- see
	// RedriveFinalizeForRange's dryRun doc comment.
	dryRun := flags.Bool("dry-run", false, "report what a real pass would do (which days, which runs, which would need a terminal-state reset) without writing anything -- no reset, no provenance row, no publish")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	if _, err := uuid.Parse(*org); err != nil {
		return writeError(stderr, "invalid_request")
	}
	if !*dryRun && strings.TrimSpace(*reviewEvidence) == "" {
		return writeError(stderr, "invalid_request")
	}
	fromDay, err := time.Parse("2006-01-02", *from)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	toDay, err := time.Parse("2006-01-02", *to)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil || runtime.registry == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := daily.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		publisher, err := daily.NewPostgresPublisher(runtime.pools.Domain, runtime.registry)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		nonce := ""
		if !*dryRun {
			nonce = uuid.NewString()
		}
		// Only a reset of a succeeded run writes a marker, and that happens
		// only with --include-succeeded, so ClickHouse is opened (and its
		// credential read) only on that path.
		if finalizeRedriveWritesMarker(*dryRun, *includeSucceeded) {
			closeMarker, code := attachRunMarker(ctx, runtime, store, stderr)
			if code != 0 {
				return code
			}
			defer closeMarker()
		}
		outcome, err := store.RedriveFinalizeForRange(ctx, publisher, *org, fromDay, toDay, nonce, *includeSucceeded, *reviewEvidence, *dryRun)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, map[string]any{
			"finalize_redrive": outcome,
			"dry_run":          *dryRun,
		})
	}
	if *dryRun {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionMetricsFinalizeRedrive, "organization", *org, perform)
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionMetricsFinalizeRedrive, "organization", *org, perform)
}

// dispatchMetricsGenerationRepair handles `metrics generation-repair`
// (CHAOS-10072): restores the scheduled fan-out generation of runs the
// pre-CHAOS-4442 finalize redrive rewrote to "redrive:<nonce>". A row is
// rewritten only when its run id proves the original generation; every other
// row is counted and left alone. Idempotent. Audited under the
// finalize-redrive action: the damage and its repair are the same family.
// Telemetry: dho is a one-shot CLI with no exporter (as with the remaining
// backfill counter above), so the dev_health_generation_repair_* counters are
// not observed here; the Warn failure line and the Info partial line carry
// the counter name in their "metric" attribute and are the telemetry.
func dispatchMetricsGenerationRepair(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("metrics generation-repair")
	org := flags.String("org", "", "organization id (uuid)")
	from := flags.String("from", "", "first target_day, inclusive (YYYY-MM-DD, UTC)")
	to := flags.String("to", "", "last target_day, inclusive (YYYY-MM-DD, UTC)")
	dryRun := flags.Bool("dry-run", false, "report which rows a real pass would restore, and which cannot be proven, without writing")
	budget := flags.Duration("timeout", 10*time.Minute, "time budget of this pass (at most 1h); when it ends the command exits 0 with generation_repair.partial=true and resume_from, and a rerun with --from set to resume_from continues")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) || *budget <= 0 || *budget > time.Hour {
		return writeError(stderr, "invalid_request")
	}
	parsedOrg, err := uuid.Parse(*org)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	canonicalOrg := parsedOrg.String()
	fromDay, err := time.Parse("2006-01-02", *from)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	toDay, err := time.Parse("2006-01-02", *to)
	if err != nil || toDay.Before(fromDay) {
		return writeError(stderr, "invalid_request")
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := daily.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		budgetCtx, cancelBudget := context.WithTimeout(ctx, *budget)
		defer cancelBudget()
		outcome, err := store.RepairLegacyRedriveGenerations(budgetCtx, canonicalOrg, fromDay, toDay, *dryRun, *mutation.reason)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, map[string]any{"generation_repair": outcome, "dry_run": *dryRun})
	}
	if *dryRun {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionMetricsFinalizeRedrive, "organization", canonicalOrg, perform)
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionMetricsFinalizeRedrive, "organization", canonicalOrg, perform)
}

// dispatchProvidersync handles the `providersync` verb group.
func dispatchProvidersync(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		return writeError(stderr, "invalid_request")
	}
	switch args[0] {
	case "retire-linear-pseudo-projects":
		return dispatchProvidersyncRetireLinearPseudoProjects(ctx, runtime, args[1:], stdout, stderr)
	case "retire-stale-linear-project-ownership":
		return dispatchProvidersyncRetireStaleLinearProjectOwnership(ctx, runtime, args[1:], stdout, stderr)
	case "retire-jira-key-projects":
		return dispatchProvidersyncRetireJiraKeyProjects(ctx, runtime, args[1:], stdout, stderr)
	case "retire-jira-project-as-team":
		return dispatchProvidersyncRetireJiraProjectAsTeam(ctx, runtime, args[1:], stdout, stderr)
	case "carry-team-ids":
		return dispatchProvidersyncCarryTeamIDs(ctx, runtime, args[1:], stdout, stderr)
	case "compact-ownership-intervals":
		return dispatchProvidersyncCompactOwnershipIntervals(ctx, runtime, args[1:], stdout, stderr)
	case "drain-removed-dependencies":
		return dispatchProvidersyncDrainRemovedDependencies(ctx, runtime, args[1:], stdout, stderr)
	default:
		return writeError(stderr, "invalid_request")
	}
}

// dispatchProvidersyncRetireLinearPseudoProjects handles `providersync
// retire-linear-pseudo-projects` (CHAOS-4530 follow-up, CF/acr finding): a
// ONE-TIME, operator-invoked cleanup that physically deletes every
// {org_id}:linear:{team_key} pseudo-project row still present in `projects`
// -- across every org, or one org with --org -- because CF found neither an
// active row NOR CHAOS-4530's original is_active=0 tombstone shape is a
// signal acr's identity resolution recognizes: the row must be GONE, not
// soft-deleted. providersync.RetireLinearPseudoProjectRows does the actual
// work; this dispatcher only resolves CLICKHOUSE_URI (lazily -- no other
// workerctl verb needs a ClickHouse connection, so this is not required at
// configureRuntime time) and wires --org/--dry-run, mirroring `metrics
// partition-recompute`'s shape (quiet invalid_request on any malformed
// input, --dry-run reports without writing).
func dispatchProvidersyncRetireLinearPseudoProjects(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("providersync retire-linear-pseudo-projects")
	org := flags.String("org", "", "organization id (uuid) -- omit to run across every org")
	dryRun := flags.Bool("dry-run", false, "report which pseudo-project rows would be deleted, across every org unless --org scopes it, without deleting anything")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	// Canonicalize, never pass the raw flag value onward: uuid.Parse accepts
	// mixed/upper case, but ClickHouse's org_id comparison is case-sensitive
	// string equality (codex review, 2026-08-29) -- an uppercase --org would
	// otherwise silently match zero rows and report a "successful" no-op
	// instead of the actual scoped org.
	scopedOrg := ""
	if *org != "" {
		parsedOrg, err := uuid.Parse(*org)
		if err != nil {
			return writeError(stderr, "invalid_request")
		}
		scopedOrg = parsedOrg.String()
	}
	if runtime.service == nil {
		return writeError(stderr, "operator_backend_unavailable")
	}
	authorizeResource := scopedOrg
	if authorizeResource == "" {
		authorizeResource = "*"
	}
	// Authorized BEFORE anything ClickHouse-related is even attempted (codex
	// review, 2026-08-29, P1), dry-run included; the delete itself then runs
	// through auditedWrite.
	if err := runtime.service.Authorize(ctx, runtime.principal, joboperator.ActionProvidersyncCleanup, "organization", authorizeResource); err != nil {
		return writeServiceError(stderr, err)
	}
	run := func(ctx context.Context) int {
		return runProvidersyncCleanup(ctx, runtime, stdout, stderr, "retire_linear_pseudo_projects",
			func(ctx context.Context, conn clickhousedriver.Conn) (any, error) {
				return providersync.RetireLinearPseudoProjectRows(ctx, conn, scopedOrg, *dryRun)
			})
	}
	if *dryRun {
		return run(ctx)
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionProvidersyncCleanup, "organization", authorizeResource, run)
}

// dispatchProvidersyncRetireJiraKeyProjects handles `providersync
// retire-jira-key-projects`: a ONE-TIME, operator-invoked cleanup that
// physically deletes the Jira `projects` rows whose id was built from the
// project key ({org_id}:jira:{KEY}), the second identity the Jira team
// catalog used to give a project the work-items route identifies by its
// native id. A row is deleted only when a native-id row of the same
// organization and project key exists, so it is run AFTER one Jira team
// catalog sync on the native-id writer; before that it refuses
// (no_native_jira_project_rows). It prints counts only.
// providersync.RetireJiraKeyProjectRows does the work; the shape (lazy
// CLICKHOUSE_URI, --org/--dry-run, authorize first, an explicit empty --org
// refused) is retire-stale-linear-project-ownership's.
func dispatchProvidersyncRetireJiraKeyProjects(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("providersync retire-jira-key-projects")
	org := flags.String("org", "", "organization id (uuid) -- omit to run across every org")
	dryRun := flags.Bool("dry-run", false, "count the key-built jira project rows that would be deleted, across every org unless --org scopes it, without deleting anything")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	orgFlagWasSet := false
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "org" {
			orgFlagWasSet = true
		}
	})
	if orgFlagWasSet && *org == "" {
		return writeError(stderr, "invalid_request")
	}
	scopedOrg := ""
	if *org != "" {
		parsedOrg, err := uuid.Parse(*org)
		if err != nil {
			return writeError(stderr, "invalid_request")
		}
		scopedOrg = parsedOrg.String()
	}
	if runtime.service == nil {
		return writeError(stderr, "operator_backend_unavailable")
	}
	authorizeResource := scopedOrg
	if authorizeResource == "" {
		authorizeResource = "*"
	}
	if err := runtime.service.Authorize(ctx, runtime.principal, joboperator.ActionProvidersyncCleanup, "organization", authorizeResource); err != nil {
		return writeServiceError(stderr, err)
	}
	run := func(ctx context.Context) int {
		return runProvidersyncCleanup(ctx, runtime, stdout, stderr, "retire_jira_key_projects",
			func(ctx context.Context, conn clickhousedriver.Conn) (any, error) {
				return providersync.RetireJiraKeyProjectRows(ctx, conn, scopedOrg, *dryRun)
			})
	}
	if *dryRun {
		return run(ctx)
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionProvidersyncCleanup, "organization", authorizeResource, run)
}

// dispatchProvidersyncRetireJiraProjectAsTeam handles `providersync
// retire-jira-project-as-team` (CHAOS-8888): it retires the Jira
// project-as-team rows of ONE organization now, the same
// providersync.RetireJiraProjectAsTeamRows every Jira team catalog run calls.
// The team rows go inactive; their open ownership and membership rows and the
// repository ownership derived from them are closed. Nothing is deleted. The
// organization comes from stdin only (--org-stdin; there is no --org), so it
// is on no command line, in no output and in no log line of this process; the
// audit row holds it. It prints counts only. A second run reports zero.
func dispatchProvidersyncRetireJiraProjectAsTeam(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("providersync retire-jira-project-as-team")
	orgStdin := flags.Bool("org-stdin", false, orgStdinUsage)
	dryRun := flags.Bool("dry-run", false, "count the Jira project-as-team rows (teams, ownership, memberships, derived repository ownership) that a real run would retire, without writing anything")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !*orgStdin || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	org, code := resolveOrgFlag(runtime, "", true, stderr)
	if code != 0 {
		return code
	}
	perform := func(ctx context.Context) int {
		return runProvidersyncCleanup(ctx, runtime, stdout, stderr, "retire_jira_project_as_team",
			func(ctx context.Context, conn clickhousedriver.Conn) (any, error) {
				return providersync.RetireJiraProjectAsTeamRows(ctx, conn, org, time.Now().UTC(), *dryRun)
			})
	}
	if *dryRun {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionProvidersyncCleanup, "organization", org, perform)
	}
	return auditedWriteWith(ctx, runtime, stderr, mutation, joboperator.ActionProvidersyncCleanup, "organization", org, false, perform)
}

// dispatchProvidersyncCarryTeamIDs handles `providersync carry-team-ids`
// (CHAOS-8940): it moves the bare team ids of ONE organization to their
// provider-prefixed form now, the same providersync.CarryTeamIDs every
// writer of a prefixed team id calls before it writes. The old team rows go
// inactive and their open links are closed; nothing is deleted. Computed
// attribution rows are not rewritten (a recompute writes them under the new
// id). The organization comes from stdin only (--org-stdin; there is no
// --org). It prints counts only. A second run reports zero.
func dispatchProvidersyncCarryTeamIDs(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("providersync carry-team-ids")
	orgStdin := flags.Bool("org-stdin", false, orgStdinUsage)
	dryRun := flags.Bool("dry-run", false, "count the team ids and the rows that name them (teams, memberships, ownership, observations, sync policies, drift changes, identities, fallbacks) that a real run would move, without writing anything")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !*orgStdin || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	org, code := resolveOrgFlag(runtime, "", true, stderr)
	if code != 0 {
		return code
	}
	perform := func(ctx context.Context) int {
		return runProvidersyncCleanup(ctx, runtime, stdout, stderr, "carry_team_ids",
			func(ctx context.Context, conn clickhousedriver.Conn) (any, error) {
				return providersync.CarryTeamIDs(ctx, conn, org, time.Now().UTC(), *dryRun)
			})
	}
	if *dryRun {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionProvidersyncCleanup, "organization", org, perform)
	}
	return auditedWriteWith(ctx, runtime, stderr, mutation, joboperator.ActionProvidersyncCleanup, "organization", org, false, perform)
}

// dispatchProvidersyncCompactOwnershipIntervals handles `providersync
// compact-ownership-intervals` (CHAOS-9556): a ONE-TIME data step that merges
// each run of adjacent closed ownership intervals of one shape into one
// interval and drops the supersede tombstones that cover no instant, in
// team_project_ownership (source native) and team_repo_ownership (source
// inferred). It DELETES rows, so unlike the other verbs of this group it
// writes nothing unless --apply is given; without it, it reads, plans, proves
// the owner-at-T differential and reports. --restore-run puts the rows of an
// earlier run back from its backup table (also dry by default). The
// organization comes from stdin (--org-stdin) or the verb takes every
// organization (--all-orgs); the output holds counts only.
func dispatchProvidersyncCompactOwnershipIntervals(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("providersync compact-ownership-intervals")
	orgStdin := flags.Bool("org-stdin", false, orgStdinUsage)
	allOrgs := flags.Bool("all-orgs", false, "compact every organization that holds a row of the compacted source")
	batchSize := flags.Int("batch-size", providersync.OwnershipCompactionDefaultBatchSize, "runs per insert block")
	apply := flags.Bool("apply", false, "write: merge the runs and delete the rows they fold. EXCEPTION to the house pattern (the sibling verbs write unless --dry-run is given): this verb deletes rows, so it is dry unless --apply is given")
	dryRun := flags.Bool("dry-run", false, "the default, accepted for the habit of the other verbs; refused together with --apply")
	restoreRun := flags.String("restore-run", "", "put the rows of this earlier run back from its backup table (with --apply; without it, counts only)")
	workersPaused := flags.Bool("workers-paused", false, "required with --apply: the statement that the sync workers that write ownership rows are paused for the organization (no per-organization lease exists for the tool to take)")
	quietSeconds := flags.Int("quiet-seconds", 60, "with --apply: refuse while a row of the organization's ownership tables was written within this many seconds (0 turns the check off)")
	timeout := flags.Duration("timeout", 10*time.Minute, "bounds the read-and-plan phase of a compaction run (every table and organization); the run writes only after every plan finished, so on a timeout it exits non-zero with ownership_compaction_timeout and has written nothing (--restore-run does not use it)")
	progressEvery := flags.Int("progress-every", 5000, "print a counts-only progress line to stderr every this many rows of each plan phase (0 turns it off)")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || *orgStdin == *allOrgs || (*apply && *dryRun) || *batchSize < 1 || *quietSeconds < 0 ||
		*timeout <= 0 || *progressEvery < 0 || !mutation.valid(!*apply) {
		return writeError(stderr, "invalid_request")
	}
	org, scope := "", "*"
	if *orgStdin {
		var code int
		if org, code = resolveOrgFlag(runtime, "", true, stderr); code != 0 {
			return code
		}
		scope = org
	}
	options := providersync.OwnershipCompactionOptions{AllOrgs: *allOrgs, BatchSize: *batchSize, Apply: *apply,
		WorkersPaused: *workersPaused, QuietSeconds: *quietSeconds, PlanTimeout: *timeout, ProgressEvery: *progressEvery}
	if *progressEvery > 0 {
		progress := json.NewEncoder(stderr)
		options.Progress = func(line providersync.OwnershipCompactionProgress) {
			_ = progress.Encode(map[string]any{"progress": line})
		}
	}
	if org != "" {
		options.Orgs = []string{org}
	}
	perform := func(ctx context.Context) int {
		if *apply && !*workersPaused {
			return writeError(stderr, "ownership_compaction_workers_not_paused")
		}
		if runtime.lookup == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		dsn, err := resolveDSNRequired("CLICKHOUSE_URI", platformconfig.ClickHouseSpec, runtime.lookup)
		if err != nil {
			return writeConfigError(stderr, err)
		}
		logResolvedDatabase(stderr, runtime.lookup, platformconfig.ClickHouseSpec, "clickhouse", dsn)
		conn, err := chclickhouse.Open(ctx, chclickhouse.DefaultConfig(dsn.Reveal()))
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		defer func() { _ = conn.Close() }()
		var outcome providersync.OwnershipCompactionOutcome
		key := "compact_ownership_intervals"
		if *restoreRun != "" {
			key = "restore_ownership_compaction"
			outcome, err = providersync.RestoreOwnershipCompaction(ctx, conn, *restoreRun, options)
		} else {
			outcome, err = providersync.CompactOwnershipIntervals(ctx, conn, options)
		}
		if err != nil {
			// The report so far goes to stdout so that an operator sees how far
			// the run got; the error is a fixed code, never the driver text.
			_ = writeResult(stdout, stderr, map[string]any{key: outcome, "error": ownershipCompactionErrorCode(err)})
			return writeError(stderr, ownershipCompactionErrorCode(err))
		}
		return writeResult(stdout, stderr, map[string]any{key: outcome})
	}
	if !*apply {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionProvidersyncCleanup, "organization", scope, perform)
	}
	return auditedWriteWith(ctx, runtime, stderr, mutation, joboperator.ActionProvidersyncCleanup, "organization", scope, false, perform)
}

// dispatchProvidersyncDrainRemovedDependencies handles `providersync
// drain-removed-dependencies` (CHAOS-9706): a data step that deletes the
// blocking rows of work_item_dependencies that the provider no longer reports
// (the end rule of the blocked intervals) and that were last seen before the
// retention. It DELETES rows, so it is dry unless --apply is given; the dry
// run reads, plans, proves that every interval inside the retention is the
// same without the rows, and reports. --restore-run puts the rows of an
// earlier run back from the backup table (also dry by default). The
// organization comes from stdin (--org-stdin) or the verb takes every
// organization (--all-orgs); the output holds counts only.
func dispatchProvidersyncDrainRemovedDependencies(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("providersync drain-removed-dependencies")
	orgStdin := flags.Bool("org-stdin", false, orgStdinUsage)
	allOrgs := flags.Bool("all-orgs", false, "drain every organization that holds a blocking row")
	retainDays := flags.Int("retain-days", providersync.WorkItemDependencyDrainDefaultRetainDays, fmt.Sprintf("keep every removed row last seen within this many days (floor %d)", providersync.WorkItemDependencyDrainMinRetainDays))
	apply := flags.Bool("apply", false, "write: back up and delete the drainable rows. EXCEPTION to the house pattern (the sibling verbs write unless --dry-run is given): this verb deletes rows, so it is dry unless --apply is given")
	dryRun := flags.Bool("dry-run", false, "the default, accepted for the habit of the other verbs; refused together with --apply")
	restoreRun := flags.String("restore-run", "", "put the rows of this earlier run back from its backup table (with --apply; without it, counts only)")
	workersPaused := flags.Bool("workers-paused", false, "required with --apply: the statement that the sync workers that write work_item_dependencies are paused (no per-organization lease exists for the tool to take)")
	quietSeconds := flags.Int("quiet-seconds", 60, "with --apply: refuse while a part of work_item_dependencies or work_items was modified within this many seconds (0 turns the check off)")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || *orgStdin == *allOrgs || (*apply && *dryRun) || *quietSeconds < 0 ||
		*retainDays < providersync.WorkItemDependencyDrainMinRetainDays || !mutation.valid(!*apply) {
		return writeError(stderr, "invalid_request")
	}
	org, scope := "", "*"
	if *orgStdin {
		var code int
		if org, code = resolveOrgFlag(runtime, "", true, stderr); code != 0 {
			return code
		}
		scope = org
	}
	options := providersync.WorkItemDependencyDrainOptions{AllOrgs: *allOrgs, RetainDays: *retainDays, Apply: *apply,
		WorkersPaused: *workersPaused, QuietSeconds: *quietSeconds}
	if org != "" {
		options.Orgs = []string{org}
	}
	perform := func(ctx context.Context) int {
		if *apply && !*workersPaused {
			return writeError(stderr, "work_item_dependency_drain_workers_not_paused")
		}
		if runtime.lookup == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		dsn, err := resolveDSNRequired("CLICKHOUSE_URI", platformconfig.ClickHouseSpec, runtime.lookup)
		if err != nil {
			return writeConfigError(stderr, err)
		}
		logResolvedDatabase(stderr, runtime.lookup, platformconfig.ClickHouseSpec, "clickhouse", dsn)
		conn, err := chclickhouse.Open(ctx, chclickhouse.DefaultConfig(dsn.Reveal()))
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		defer func() { _ = conn.Close() }()
		var outcome providersync.WorkItemDependencyDrainOutcome
		key := "drain_removed_dependencies"
		if *restoreRun != "" {
			key = "restore_removed_dependencies"
			outcome, err = providersync.RestoreWorkItemDependencyDrain(ctx, conn, *restoreRun, options)
		} else {
			outcome, err = providersync.DrainWorkItemDependencies(ctx, conn, options)
		}
		if err != nil {
			// The report so far goes to stdout so that an operator sees how far the run got; the error is a
			// fixed code, never the driver text.
			_ = writeResult(stdout, stderr, map[string]any{key: outcome, "error": workItemDependencyDrainErrorCode(err)})
			return writeError(stderr, workItemDependencyDrainErrorCode(err))
		}
		return writeResult(stdout, stderr, map[string]any{key: outcome})
	}
	if !*apply {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionProvidersyncCleanup, "organization", scope, perform)
	}
	return auditedWriteWith(ctx, runtime, stderr, mutation, joboperator.ActionProvidersyncCleanup, "organization", scope, false, perform)
}

// workItemDependencyDrainErrorCode names why a drain run stopped, with a fixed code. Nothing of the error text is
// printed: it can hold ids.
func workItemDependencyDrainErrorCode(err error) string {
	switch {
	case errors.Is(err, providersync.ErrWorkItemDependencyDrainDifferential):
		return "work_item_dependency_drain_differential_failed"
	case errors.Is(err, providersync.ErrWorkItemDependencyDrainBackup):
		return "work_item_dependency_drain_backup_failed"
	case errors.Is(err, providersync.ErrWorkItemDependencyDrainReadback):
		return "work_item_dependency_drain_readback_failed"
	case errors.Is(err, providersync.ErrWorkItemDependencyDrainMutation):
		return "work_item_dependency_drain_mutation_failed"
	case errors.Is(err, providersync.ErrWorkItemDependencyDrainNotPaused):
		return "work_item_dependency_drain_workers_not_paused"
	case errors.Is(err, providersync.ErrWorkItemDependencyDrainWritesActive):
		return "work_item_dependency_drain_writes_active"
	case errors.Is(err, providersync.ErrWorkItemDependencyDrainTable):
		return "work_item_dependency_drain_table_unexpected"
	case errors.Is(err, providersync.ErrWorkItemDependencyDrainRetention):
		return "work_item_dependency_drain_retention_below_floor"
	default:
		return "work_item_dependency_drain_failed"
	}
}

// ownershipCompactionErrorCode names why a compaction run stopped, with a fixed
// code. Nothing of the error text is printed: it can hold ids.
func ownershipCompactionErrorCode(err error) string {
	switch {
	case errors.Is(err, providersync.ErrOwnershipCompactionDifferential):
		return "ownership_compaction_differential_failed"
	case errors.Is(err, providersync.ErrOwnershipCompactionBackup):
		return "ownership_compaction_backup_failed"
	case errors.Is(err, providersync.ErrOwnershipCompactionReadback):
		return "ownership_compaction_readback_failed"
	case errors.Is(err, providersync.ErrOwnershipCompactionMutation):
		return "ownership_compaction_mutation_failed"
	case errors.Is(err, providersync.ErrOwnershipCompactionNotPaused):
		return "ownership_compaction_workers_not_paused"
	case errors.Is(err, providersync.ErrOwnershipCompactionWritesActive):
		return "ownership_compaction_writes_active"
	case errors.Is(err, providersync.ErrOwnershipCompactionTable):
		return "ownership_compaction_table_unexpected"
	case errors.Is(err, providersync.ErrOwnershipCompactionTimeout):
		return "ownership_compaction_timeout"
	default:
		return "ownership_compaction_failed"
	}
}

// runProvidersyncCleanup opens ClickHouse and runs one providersync cleanup,
// printing its outcome under key.
func runProvidersyncCleanup(
	ctx context.Context, runtime *operatorRuntime, stdout, stderr io.Writer, key string,
	cleanup func(context.Context, clickhousedriver.Conn) (any, error),
) int {
	if runtime.lookup == nil {
		return writeError(stderr, "operator_backend_unavailable")
	}
	dsn, err := resolveDSNRequired("CLICKHOUSE_URI", platformconfig.ClickHouseSpec, runtime.lookup)
	if err != nil {
		return writeConfigError(stderr, err)
	}
	logResolvedDatabase(stderr, runtime.lookup, platformconfig.ClickHouseSpec, "clickhouse", dsn)
	conn, err := chclickhouse.Open(ctx, chclickhouse.DefaultConfig(dsn.Reveal()))
	if err != nil {
		return writeError(stderr, "operator_backend_unavailable")
	}
	defer func() { _ = conn.Close() }()
	outcome, err := cleanup(ctx, conn)
	if errors.Is(err, providersync.ErrJiraKeyProjectCleanupNoNativeRows) {
		return writeError(stderr, "no_native_jira_project_rows")
	}
	if err != nil {
		return writeServiceError(stderr, err)
	}
	return writeResult(stdout, stderr, map[string]any{key: outcome})
}

// dispatchProvidersyncRetireStaleLinearProjectOwnership handles `providersync
// retire-stale-linear-project-ownership` (CHAOS-4548): a ONE-TIME,
// operator-invoked cleanup that physically deletes every
// team_project_ownership row for a REAL Linear project (project_id is the
// provider UUID) that still carries the historical team-key project_key
// stamp (written by every sync cycle before CHAOS-4530's writer fix). Pure
// hygiene, not a correctness fix: acr's projectOwnershipJoinSQL only ever
// matches a `projects` row through project_key, and every real Linear
// project's project_key has been NULL since CHAOS-4530, so these rows were
// never reachable through that join; the project_id-keyed readers
// (loadTeamRepoOwnershipProjectLinks, load_team_attribution_context) never
// select project_key at all. providersync.RetireStaleLinearProjectOwnershipRows
// does the actual work and explicitly excludes the
// {org_id}:linear:{team_key} pseudo-identity row -- CHAOS-4560's still-open
// concern, not this verb's. Mirrors `providersync
// retire-linear-pseudo-projects`'s shape exactly (lazy CLICKHOUSE_URI
// resolution, --org/--dry-run, quiet invalid_request on any malformed
// input, authorize before anything ClickHouse-related is attempted).
func dispatchProvidersyncRetireStaleLinearProjectOwnership(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("providersync retire-stale-linear-project-ownership")
	org := flags.String("org", "", "organization id (uuid) -- omit to run across every org")
	dryRun := flags.Bool("dry-run", false, "report which stale team_project_ownership rows would be deleted, across every org unless --org scopes it, without deleting anything")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	// An explicitly-provided EMPTY --org (e.g. `--org "$UNSET_VAR"` from a
	// caller's shell scripting mistake) must never be silently treated the
	// same as omitting the flag entirely (codex review, 2026-08-30, P1):
	// this is a physically destructive command, and the difference between
	// "operator omitted --org on purpose" and "operator's script passed an
	// empty value by accident" must not collapse into the same global-scope
	// outcome. flags.Visit only reports flags Parse actually saw on the
	// command line, so this distinguishes the two cases the default value
	// alone cannot.
	orgFlagWasSet := false
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "org" {
			orgFlagWasSet = true
		}
	})
	if orgFlagWasSet && *org == "" {
		return writeError(stderr, "invalid_request")
	}
	// Canonicalize, never pass the raw flag value onward (same reasoning as
	// retire-linear-pseudo-projects): ClickHouse's org_id comparison is
	// case-sensitive string equality, so an uppercase --org would otherwise
	// silently match zero rows.
	scopedOrg := ""
	if *org != "" {
		parsedOrg, err := uuid.Parse(*org)
		if err != nil {
			return writeError(stderr, "invalid_request")
		}
		scopedOrg = parsedOrg.String()
	}
	if runtime.service == nil {
		return writeError(stderr, "operator_backend_unavailable")
	}
	authorizeResource := scopedOrg
	if authorizeResource == "" {
		authorizeResource = "*"
	}
	// Authorized BEFORE anything ClickHouse-related is even attempted, dry-run
	// included -- the same gate retire-linear-pseudo-projects uses; the delete
	// itself then runs through auditedWrite.
	if err := runtime.service.Authorize(ctx, runtime.principal, joboperator.ActionProvidersyncOwnershipCleanup, "organization", authorizeResource); err != nil {
		return writeServiceError(stderr, err)
	}
	run := func(ctx context.Context) int {
		return runProvidersyncCleanup(ctx, runtime, stdout, stderr, "retire_stale_linear_project_ownership",
			func(ctx context.Context, conn clickhousedriver.Conn) (any, error) {
				return providersync.RetireStaleLinearProjectOwnershipRows(ctx, conn, scopedOrg, *dryRun)
			})
	}
	if *dryRun {
		return run(ctx)
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionProvidersyncOwnershipCleanup, "organization", authorizeResource, run)
}

// dispatchSyncDispatchOutbox handles the `sync-dispatch-outbox` verb group.
func dispatchSyncDispatchOutbox(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		return writeError(stderr, "invalid_request")
	}
	switch args[0] {
	case "close-backlog":
		return dispatchSyncDispatchOutboxCloseBacklog(ctx, runtime, args[1:], stdout, stderr)
	default:
		return writeError(stderr, "invalid_request")
	}
}

// dispatchSyncDispatchOutboxCloseBacklog handles `sync-dispatch-outbox
// close-backlog` (CHAOS-4583): the one-time/as-needed operator verb that
// drains the EXISTING sync_dispatch_outbox backlog TerminalOutboxClose's own
// reconciler stage only prevents from growing further (it runs forward, one
// bounded pass per tick, on newly-arriving rows). Mirrors `providersync
// retire-stale-linear-project-ownership`'s shape (--dry-run reports without
// writing, authorize before anything is attempted) but runs against Postgres
// via the coordinator pool -- the same pool TerminalOutboxClose itself
// requires, see its doc comment -- rather than ClickHouse, and is not
// org-scoped: it only closes rows whose own domain state already proves the
// close safe, the same unscoped bounded pass the production reconciler
// already runs every tick.
func dispatchSyncDispatchOutboxCloseBacklog(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("sync-dispatch-outbox close-backlog")
	dryRun := flags.Bool("dry-run", false, "report the exact backlog size per kind that a real pass would close, without writing anything")
	batchSize := flags.Int("batch-size", 100, "rows closed per kind per pass when not --dry-run (1-100); a real run loops passes until the backlog is drained or the pass cap is hit")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	// Bounds-checked here rather than left to ReapTerminalOutboxBacklog's own
	// validation: that call is unwrapped syncreconciler.ErrInvalidConfiguration,
	// not a *joboperator.ServiceError, so writeServiceError would otherwise
	// fall through to the generic "operator_request_failed" instead of the
	// "invalid_request" every other malformed-flag path in this binary reports.
	if *batchSize < 1 || *batchSize > 100 {
		return writeError(stderr, "invalid_request")
	}
	if runtime.service == nil {
		return writeError(stderr, "operator_backend_unavailable")
	}
	// Authorized BEFORE anything Postgres-related is even attempted, dry-run
	// included -- the same gate the providersync cleanup verbs use; the close
	// itself then runs through auditedWrite.
	if err := runtime.service.Authorize(ctx, runtime.principal, joboperator.ActionSyncDispatchOutboxClose, "sync_dispatch_outbox", "*"); err != nil {
		return writeServiceError(stderr, err)
	}
	run := func(ctx context.Context) int {
		if runtime.pools == nil || runtime.pools.Coordinator == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		outcome, err := syncreconciler.ReapTerminalOutboxBacklog(ctx, runtime.pools.Coordinator, time.Now().UTC(), *batchSize, *dryRun)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, map[string]any{
			"sync_dispatch_outbox_close_backlog": outcome,
		})
	}
	if *dryRun {
		return run(ctx)
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionSyncDispatchOutboxClose, "sync_dispatch_outbox", "*", run)
}

// dispatchMetricsPartitionRecompute handles `metrics partition-recompute`
// (CHAOS-4459): the operator entry point that repairs the class
// `daily-redrive`/`finalize-redrive` cannot touch -- a daily_metrics_run
// whose partitions are ALL status='succeeded' (the ledger reports the day
// complete) but whose family output was computed under a writer that is now
// known to have been wrong (CHAOS-4341: the native repo_user_commit
// executor wrote org_id="" on repo_metrics_daily/user_metrics_daily/
// commit_metrics before PR #1960 -- historical partitions computed under
// the old writer stay wrong forever, since a 'succeeded' partition is never
// dispatchable again through any existing path). Mirrors
// `metrics finalize-redrive`'s command shape exactly (the configureRuntime
// operator boundary, --review-evidence required unless
// --dry-run, quiet invalid_request on any malformed input).
//
// --family is restricted to daily.SupportedPartitionRecomputeFamilies --
// see that var's doc comment for why the reset itself recomputes every
// family in the partition, not just the named one, and why --family is
// audit/intent scoping rather than a real narrowing of the blast radius.
func dispatchMetricsPartitionRecompute(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("metrics partition-recompute")
	org := flags.String("org", "", "organization id (uuid)")
	orgStdin := flags.Bool("org-stdin", false, orgStdinUsage)
	from := flags.String("from", "", "first target_day, inclusive (YYYY-MM-DD, UTC)")
	to := flags.String("to", "", "last target_day, inclusive (YYYY-MM-DD, UTC)")
	family := flags.String("family", "", "metrics.daily family this recompute is repairing (supported: repo_user_commit) -- recorded for audit; every family in the partition is recomputed, not just this one (see docs)")
	reviewEvidence := flags.String("review-evidence", "", "REQUIRED unless --dry-run: why this historical re-run is authorized (e.g. \"CHAOS-4459: org-scoped commit_metrics/repo_metrics_daily/user_metrics_daily rows are 0 for this day because the partition succeeded under the pre-#1960 writer that stamped org_id=''\")")
	dryRun := flags.Bool("dry-run", false, "report what a real pass would do (which days, which runs would be reset) without writing anything -- no reset, no provenance row, no publish")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	if *orgStdin {
		stdinOrg, code := resolveOrgFlag(runtime, *org, true, stderr)
		if code != 0 {
			return code
		}
		*org = stdinOrg
	} else if _, err := uuid.Parse(*org); err != nil {
		return writeError(stderr, "invalid_request")
	}
	if !slices.Contains(daily.SupportedPartitionRecomputeFamilies, *family) {
		return writeError(stderr, "invalid_request")
	}
	if !*dryRun && strings.TrimSpace(*reviewEvidence) == "" {
		return writeError(stderr, "invalid_request")
	}
	fromDay, err := time.Parse("2006-01-02", *from)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	toDay, err := time.Parse("2006-01-02", *to)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil || runtime.registry == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := daily.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		publisher, err := daily.NewPostgresPublisher(runtime.pools.Domain, runtime.registry)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		nonce := ""
		if !*dryRun {
			nonce = uuid.NewString()
		}
		if !*dryRun {
			closeMarker, code := attachRunMarker(ctx, runtime, store, stderr)
			if code != 0 {
				return code
			}
			defer closeMarker()
		}
		outcome, err := store.RedrivePartitionsForRange(ctx, publisher, *org, fromDay, toDay, nonce, *family, *reviewEvidence, *dryRun)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, map[string]any{
			"partition_recompute": outcome,
			"dry_run":             *dryRun,
		})
	}
	if *dryRun {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionMetricsPartitionRecompute, "organization", *org, perform)
	}
	return auditedWriteWith(ctx, runtime, stderr, mutation, joboperator.ActionMetricsPartitionRecompute, "organization", *org, !*orgStdin, perform)
}

// manualBackfillGeneration derives a deterministic generation for one
// `metrics remaining start` request from its own request shape (codex
// review, P1) -- NOT from wall-clock time, so a retried CLI invocation with
// identical flags reuses the SAME generation and lands on
// remaining.PostgresStore's ON CONFLICT DO NOTHING idempotency instead of
// inserting a second run per day while the first is still pending/running
// (StartManualBackfillRun's coverage check only recognizes SUCCEEDED
// partitions). remaining.maxGenerationLength is 128 runes; the widest inputs
// here (a 15-rune family, a 36-rune UUID, two 10-rune dates) fit with room
// to spare.
func manualBackfillGeneration(family, org, day, to string) string {
	return "manual-backfill:" + family + ":" + org + ":" + day + ".." + to
}

// manualBackfillDayResult is one day's outcome from `metrics remaining
// start`, in the shape printed under the response's "days" array.
type manualBackfillDayResult struct {
	Day         string `json:"day"`
	Status      string `json:"status"`
	RunID       string `json:"run_id,omitempty"`
	PartitionID string `json:"partition_id,omitempty"`
	// Generation is the ACTUAL generation this day's run was inserted (or
	// found) under -- codex review round 3, P2: it can differ from the
	// top-level request generation printed once for the whole command, if
	// StartManualBackfillRun had to bump past an exhausted 0-row/failed
	// generation. Use THIS value, not the top-level one, when building a
	// durable lookup query for this specific day's run.
	Generation string `json:"generation,omitempty"`
	Error      string `json:"error,omitempty"`
}

// anyManualBackfillDayErrored reports whether any day's result is an
// unexpected error or a generation-exhaustion failure (codex review, P2:
// both mean no new work was dispatched for that day) -- pulled out of
// dispatchMetricsRemaining as its own function so it can be unit tested
// directly against realistic
// result shapes, the same testability reasoning
// redriveDailyMetricsLedger's ledgerRepairWasIncomplete documents.
func anyManualBackfillDayErrored(results []manualBackfillDayResult) bool {
	for _, result := range results {
		if result.Status == "error" || result.Status == "exhausted" {
			return true
		}
	}
	return false
}

// manualBackfillReadbackTable names the primary ClickHouse table each
// day-scoped remaining-metrics family writes (families.json's "writes"
// list), for the readback hint dispatchMetricsRemaining prints after
// starting a run. All three tables carry an org_id String and a day Date
// column (migrations 023b/024, 007/024, 034), so the same hint shape works
// for all of them.
var manualBackfillReadbackTable = map[string]string{
	"complexity":     "repo_complexity_daily",
	"dora":           "dora_metrics_daily",
	"release_impact": "release_impact_daily",
}

// manualBackfillMaxDays bounds a single `metrics remaining start` command's
// [--day, --to] span. This is a manual, human-invoked recovery tool for a
// handful of never-dispatched historical days (CHAOS-4254's motivating case
// is 3 days), not a bulk backfill mechanism -- an operator who wants more
// than a month of days should be reconsidering whether this is the right
// tool, not stepping through a larger constant.
const manualBackfillMaxDays = 31

// dispatchMetricsRemaining handles `metrics remaining start` (CHAOS-4254):
// the operator entry point that dispatches a NEW remaining-metrics run for a
// historical (organization, family, day) that no automatic trigger
// (post-sync or fixed-schedule) ever dispatched -- the day was never
// computed at all, which is outside what `jobs retry` or `metrics
// daily-redrive` can recover (those both require a run that was dispatched
// and then discarded/stranded). This is also the prod recovery path for
// CHAOS-4384: a day frozen at 0 rows by the pre-fix same-day coverage bug is
// backfillable here even though it already has a "succeeded" partition,
// because that partition wrote nothing.
//
// Mirrors `metrics daily-redrive`'s command shape (the configureRuntime
// operator boundary, --review-evidence required, quiet
// invalid_request on any malformed input) but does NOT wire a
// jobruntime.MetricsCollector to remaining.PostgresStore's
// SetManualBackfillObserver: workerctl is a one-shot CLI with no metrics
// endpoint to scrape, so a counter incremented in this process before exit
// is never observed. dev_health_remaining_metrics_manual_backfill_total
// exists in internal/jobruntime for when a long-running process calls
// StartManualBackfillRun; daily-redrive's own SetRedriveObserver is wired
// the identical way (internal/workerservice/daily.go only, never here) for
// the same reason -- see this command's PR RISK-NOTES.
func dispatchMetricsRemaining(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		return writeError(stderr, "invalid_request")
	}
	switch args[0] {
	case "start":
		return dispatchMetricsRemainingStart(ctx, runtime, args[1:], stdout, stderr)
	case "trigger-backstop":
		return dispatchMetricsRemainingTriggerBackstop(ctx, runtime, args[1:], stdout, stderr)
	case "redrive":
		return dispatchMetricsRemainingRedrive(ctx, runtime, args[1:], stdout, stderr)
	default:
		return writeError(stderr, "invalid_request")
	}
}

// dispatchMetricsRemainingRedrive handles `metrics remaining redrive`: the
// operator entry point that closes the gap `metrics daily-redrive` already
// closes for the daily family -- a remaining_metric_runs row stuck
// status='running' forever behind a 'failed' partition nothing will ever
// automatically retry (River permanently discarded the one job it ever
// published for that partition, or the run predates the automatic
// last-partition terminalize this same change adds -- see
// ReleasePartitionTerminally), AND a remaining_metric_runs row stuck
// status='pending' forever because its handoff to a worker never delivered
// and never can (no worker_job_outbox row for its partition, the row is
// 'dead', or it is still 'pending' behind a prerequisite completion key
// whose fence will never be written -- see UnstartableRuns). Scoped to
// --org, optionally narrowed to one --family and/or one --run.
//
// Always prints both read-only tables first (StrandedRuns and
// UnstartableRuns), in both --dry-run and real invocations, mirroring
// `metrics daily-blocked`'s read-first shape. Exactly one action then runs:
// by default, a fresh job is published for every currently-'failed'
// partition of every matching StrandedRuns run (re-enqueue) -- an
// UnstartableRuns row has no failed partition to re-enqueue and is
// untouched by this path; with --terminalize, every matching StrandedRuns
// run with no partition still pending/running AND every matching
// UnstartableRuns run are instead moved straight to status='failed' (a
// one-way trip with no automatic path back). --review-evidence is REQUIRED
// unless --dry-run -- required doubly so for --terminalize, since
// terminalizing a run destroys nothing but forecloses ever automatically
// finishing it.
func dispatchMetricsRemainingRedrive(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("metrics remaining redrive")
	org := flags.String("org", "", "organization id (uuid)")
	family := flags.String("family", "", "optional remaining-metrics family to narrow the scope to ("+strings.Join(remainingRedriveFamilyNames(), ", ")+")")
	run := flags.String("run", "", "optional single remaining_metric_runs id (uuid) to narrow the scope to")
	terminalize := flags.Bool("terminalize", false, "move every matching run with no partition still pending/running straight to status='failed', instead of re-enqueuing its failed partitions")
	reviewEvidence := flags.String("review-evidence", "", "REQUIRED unless --dry-run: what you verified before authorizing this action (for --terminalize, why no automatic or manual redrive will ever finish this run)")
	dryRun := flags.Bool("dry-run", false, "print the run/partition table without publishing or terminalizing anything")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	canonicalOrg, err := canonicalUUID(*org)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	*org = canonicalOrg
	if *family != "" && !slices.Contains(remainingRedriveFamilyNames(), *family) {
		return writeError(stderr, "invalid_request")
	}
	canonicalRun := ""
	if strings.TrimSpace(*run) != "" {
		canonicalRun, err = canonicalUUID(*run)
		if err != nil {
			return writeError(stderr, "invalid_request")
		}
	}
	if !*dryRun && strings.TrimSpace(*reviewEvidence) == "" {
		return writeError(stderr, "invalid_request")
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil || runtime.registry == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := remaining.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		candidates, err := store.StrandedRuns(ctx, *org, *family, canonicalRun)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		// UnstartableRuns is the OTHER class this same verb now surfaces: a
		// 'pending' run (never claimed at all) whose handoff is provably dead,
		// rather than a 'running' run stranded behind a 'failed' partition.
		// Always printed alongside StrandedRuns, mirroring the same
		// read-first-in-both-modes shape.
		unstartable, err := store.UnstartableRuns(ctx, *org, *family, canonicalRun)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		if *dryRun {
			status := "would_redrive"
			if *terminalize {
				status = "would_terminalize"
			}
			return writeResult(stdout, stderr, map[string]any{
				"stranded_runs":    candidates,
				"unstartable_runs": unstartable,
				"terminalize":      *terminalize,
				"status":           status,
			})
		}
		publisher, err := remaining.NewPostgresPublisher(runtime.pools.Domain, runtime.registry)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		outcome, err := store.Redrive(ctx, publisher, *org, *family, canonicalRun, uuid.NewString(), *terminalize, *reviewEvidence)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, map[string]any{
			"stranded_runs":    candidates,
			"unstartable_runs": unstartable,
			"outcome":          outcome,
		})
	}
	if *dryRun {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionMetricsRemainingRedrive, "organization", *org, perform)
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionMetricsRemainingRedrive, "organization", *org, perform)
}

// remainingRedriveFamilyNames returns every family name `metrics remaining
// redrive`'s --family flag accepts, derived from families.json -- the
// single source for the family list this CLI already uses elsewhere,
// rather than a second hand-maintained copy. A families.json load failure
// here means the embedded artifact itself is corrupt -- the same
// build-time-defect condition remaining.Load's other callers panic on --
// so this does too, rather than silently accepting every --family value.
func remainingRedriveFamilyNames() []string {
	inventory, err := remaining.Load()
	if err != nil {
		panic(fmt.Sprintf("remaining metrics redrive: families.json failed to load: %v", err))
	}
	names := make([]string, len(inventory.Families))
	for index, family := range inventory.Families {
		names[index] = family.Name
	}
	return names
}

// manualBackstopTriggerReadbackHint returns the ClickHouse readback query
// for one trigger-backstop family. A switch, not a map: a family added to
// remaining.ManualBackstopTriggerFamilies without a case here fails loud
// (dispatchMetricsRemainingTriggerBackstop below refuses to print a result
// with no hint) instead of silently printing an empty/broken query the way
// a map-with-no-entry would (manualBackfillReadbackTable has exactly that
// gap for families outside complexity/dora/release_impact -- see
// remaining.ManualBackfillDayScopedFamilies's doc comment). day is UNUSED
// deliberately: work_item_attribution_backstop_runs has no day column (it is
// keyed on completed_at, not a calendar day) -- see
// manualBackfillDayScope's work_item_attribution case.
func manualBackstopTriggerReadbackHint(family, org string) (string, bool) {
	switch family {
	case "work_item_attribution":
		return fmt.Sprintf(
			"ClickHouse: SELECT run_id, completed_at, promoted_reason FROM work_item_attribution_backstop_runs FINAL WHERE org_id = '%s' ORDER BY completed_at DESC LIMIT 5",
			org,
		), true
	case "complexity":
		// repo_complexity_daily is a plain MergeTree (not Replacing) -- no
		// FINAL needed, every row is a distinct write.
		return fmt.Sprintf(
			"ClickHouse: SELECT repo_id, day, computed_at FROM repo_complexity_daily WHERE org_id = '%s' ORDER BY computed_at DESC LIMIT 5",
			org,
		), true
	case "dora":
		return fmt.Sprintf(
			"ClickHouse: SELECT repo_id, day, metric_name, computed_at FROM dora_metrics_daily WHERE org_id = '%s' ORDER BY computed_at DESC LIMIT 5",
			org,
		), true
	case "release_impact":
		return fmt.Sprintf(
			"ClickHouse: SELECT repo_id, day, computed_at FROM release_impact_daily WHERE org_id = '%s' ORDER BY computed_at DESC LIMIT 5",
			org,
		), true
	case "capacity":
		// capacity_forecasts IS ReplacingMergeTree(computed_at) -- FINAL
		// collapses to the latest forecast per key.
		return fmt.Sprintf(
			"ClickHouse: SELECT forecast_id, team_id, computed_at FROM capacity_forecasts FINAL WHERE org_id = '%s' ORDER BY computed_at DESC LIMIT 5",
			org,
		), true
	case "recommendations":
		// recommendations_daily IS ReplacingMergeTree(computed_at).
		return fmt.Sprintf(
			"ClickHouse: SELECT team_id, rule_id, fired, computed_at FROM recommendations_daily FINAL WHERE org_id = '%s' ORDER BY computed_at DESC LIMIT 5",
			org,
		), true
	case "membership_backfill":
		// work_unit_membership_runs IS ReplacingMergeTree(completed_at); a
		// run is visible to readers only once its marker row is written.
		return fmt.Sprintf(
			"ClickHouse: SELECT run_id, completed_at FROM work_unit_membership_runs FINAL WHERE org_id = '%s' ORDER BY completed_at DESC LIMIT 5",
			org,
		), true
	default:
		return "", false
	}
}

// canonicalUUID parses s as a UUID and returns its canonical lowercase
// string form (codex adversarial review round 2, P1). Any caller that
// folds a UUID's TEXT verbatim into a generation string or persisted scope
// JSON -- rather than only ever passing it through as a `$N::uuid`-typed SQL
// parameter, which Postgres itself case-normalizes -- MUST canonicalize
// first: dispatchMetricsDailyStart's `--org`/`--repo-id` and
// dispatchMetricsRemainingTriggerBackstop's `--org`/`--team` all do exactly
// that (ManualDailyRunGeneration's hash, manualBackstopTriggerGeneration's
// concatenation, and the capacity/recommendations scope JSON's "team_id"
// field are all plain string operations with no type-level normalization).
// Without this, two callers of the identical logical request differing only
// in UUID case (uppercase vs lowercase) mint two DIFFERENT generations (or
// two different scope JSON values) and dispatch two separate computations
// for the same scope -- reopening the exact duplicate-write class this
// dispatch migration exists to close.
func canonicalUUID(s string) (string, error) {
	parsed, err := uuid.Parse(s)
	if err != nil {
		return "", err
	}
	return parsed.String(), nil
}

// manualBackstopTriggerGeneration derives a deterministic generation for one
// `metrics remaining trigger-backstop` request, distinct from BOTH the
// fixed-schedule fanout's own "fixed-schedule:<schedule-id>:<time>" format
// (internal/scheduler/fixed/producers.go) and `metrics remaining start`'s
// "manual-backfill:" prefix -- so a trigger-backstop run is identifiable as
// its own trigger source in remaining_metric_runs.generation without
// resorting to a side table, and a retried CLI invocation with identical
// flags lands on insertRun's ON CONFLICT DO NOTHING idempotency path instead
// of inserting a second run for the same org/day (same reasoning as
// manualBackfillGeneration above).
//
// scopeDiscriminator MUST be non-empty for any family whose real scope is
// not fully described by (org, day) -- see
// manualBackstopTriggerScopeDiscriminator below -- or two genuinely distinct
// requests (different team, different recommendations window) collide onto
// the SAME deterministic run identity (codex adversarial review round 1,
// P1): remaining.deterministicRunID hashes (org, family, generation,
// scope_key), scope_key is unconditionally the day for every trigger-backstop
// family (startManualTriggerRun's own doc comment), so generation was the
// ONLY axis available to keep team-A's and team-B's same-day capacity
// triggers from being treated as the identical retried request.
func manualBackstopTriggerGeneration(family, org, day, scopeDiscriminator string) string {
	generation := "manual-trigger:" + family + ":" + org + ":" + day
	if scopeDiscriminator != "" {
		generation += ":" + scopeDiscriminator
	}
	return generation
}

// manualBackstopTriggerScopeDiscriminator returns the extra text
// manualBackstopTriggerGeneration folds into a trigger-backstop generation
// for families whose real scope is not fully described by (org, day):
// capacity and recommendations, both scoped by team (or explicitly "every
// team"), and recommendations additionally by an evaluation window.
// Day-scoped families (complexity/dora/release_impact/work_item_attribution)
// return "" unchanged -- day IS their complete scope, and widening their
// generation format would needlessly risk the existing
// TestManualBackstopTriggerGenerationsAreStableAndRequestScoped contract for
// no benefit.
func manualBackstopTriggerScopeDiscriminator(family string, teamID *string, allTeams bool, window int) string {
	switch family {
	case "capacity":
		if allTeams {
			return "all-teams"
		}
		return "team:" + *teamID
	case "recommendations":
		scope := "all-teams"
		if teamID != nil {
			scope = "team:" + *teamID
		}
		return fmt.Sprintf("%s:window:%d", scope, window)
	default:
		return ""
	}
}

// dispatchMetricsRemainingTriggerBackstop handles `metrics remaining
// trigger-backstop` (CHAOS-5016): a same-day-capable manual trigger for a
// fixed-schedule backstop family (currently only work_item_attribution) so
// an operator does not have to wait for the family's own daily cron
// occurrence -- work_item_attribution_daily_fanout runs once at 02:30Z, and
// the FIRST occurrence after any cold start (a fresh schedule row, or one
// whose anchor was reset) is always skipped as cold_start_baseline
// (internal/scheduler/fixed/producers.go's coldStartBaselineReason,
// engine.go's stepSchedule), so without this command the very first real run
// is invisible until the SECOND 02:30Z after deploy.
//
// This deliberately reuses remaining.PostgresStore.StartManualBackfillRun --
// the SAME core `metrics remaining start` uses -- rather than adding any new
// path through internal/scheduler/fixed's Engine/Ledger. That choice IS the
// anchor-safety design: StartManualBackfillRun only ever reads/writes
// remaining_metric_runs and remaining_metric_partitions; it has no reference
// to fixed_schedule_occurrences (internal/scheduler/fixed/ledger.go) or to
// Engine.lastRecorded's anchor at all. A trigger-backstop run can therefore
// never become the schedule's own lastRecorded anchor, never marks a real
// occurrence as satisfied, and never disturbs cold_start_baseline/DueOccurrence
// bookkeeping for the SAME schedule the operator is impatient about -- the
// 02:30Z cron keeps firing on its own unmodified cadence regardless of how
// many manual triggers ran in between.
//
// Idempotency reuses StartManualBackfillRun's own findManualBackfillBlocker
// coverage check, keyed on (org, family, day) via remaining_metric_runs.scope_key
// (manual_backfill.go) -- a repeat trigger for the same org/day either finds
// the prior run already succeeded (ErrDayAlreadyCovered) or still in flight
// under the same generation (surfaced as "already_ran", not a new run) --
// the same dedup key the automatic 02:30Z occurrence uses for that day, so a
// manual trigger and that night's real occurrence for the SAME day cannot
// both dispatch a live ComputeOrg run.
//
// day is a DEDUP KEY, not a compute window: WorkItemAttributionExecutor.ComputeOrg
// (internal/jobs/metrics/remaining/work_item_attribution_native_clickhouse.go)
// takes only an org id and always recomputes from its own live watermark
// (work_item_attribution_backstop_runs.completed_at) -- --day only labels
// which remaining_metric_runs row this trigger becomes/dedupes against, it
// never scopes or windows what gets recomputed. Two different --day values
// dispatch the exact same computation; the value only changes which prior
// run (if any) findManualBackfillBlocker matches against.
//
// --day defaults to yesterday UTC, mirroring `start`'s day-scoping caution
// (main.go's "today itself is ALSO excluded" comment on dispatchMetricsRemaining)
// without inheriting its hard refusal: work_item_attribution's Scope carries
// no day-window (manualBackfillDayScope's case), and ComputeOrg is
// watermark-driven and safely re-entrant, so --today (an explicit flag,
// never silently inferred from an operator typing today's date) is
// supported here where `start` refuses it outright for every family it
// serves.
//
// Manual-vs-schedule interaction, answered precisely (team-lead's review
// note) -- a manual trigger COEXISTS with the schedule's own 02:30Z
// occurrence, it never SUPPRESSES it, on EITHER side of a --day match:
//   - StartRunTx (the automatic path's own call, via
//     RemainingMetricsFanoutProducer.Produce) has a coverage-merging
//     advisory-lock block ONLY for family=="dora" (postgres.go); for
//     work_item_attribution it falls straight through to insertRun's plain
//     ON CONFLICT DO NOTHING on (org_id, family, generation, scope_key).
//   - The automatic generation ("fixed-schedule:work_item_attribution_daily_fanout:<time>")
//     and this command's ("manual-trigger:work_item_attribution:<org>:<day>",
//     manualBackstopTriggerGeneration below) are NEVER equal, so that
//     uniqueness constraint never fires between them -- even when --day
//     happens to equal the UTC calendar date the 02:30Z boundary falls on
//     (rare: 02:30Z is 19:30 PDT the PRIOR PDT day, so "today" here and
//     "tonight's" occurrence usually land on DIFFERENT UTC dates already).
//   - Verified in TestStartManualBackfillRunWorkItemAttributionCoexistsWithASameDayAutomaticOccurrence
//     (manual_backstop_trigger_integration_test.go): a manual trigger
//     followed by a same-day simulated automatic StartRunTx call both
//     succeed as two DISTINCT runs/partitions, neither blocked nor merged.
//
// This is safe, not merely permitted: ComputeOrg is watermark-driven, so a
// second dispatch (whichever runs second) finds nothing changed since the
// first one's watermark write and either no-ops (SkippedNoop) or writes a
// benign, redundant completion marker -- it never double-counts or corrupts
// work_item_team_attributions. The real cost of triggering --today right
// before the schedule's own occurrence is CONTENTION, not correctness:
// work_item_attribution's max_concurrency is 1 (families.json), so two
// independent runs queue behind each other for the family's single worker
// slot, and whichever one loses that race is delayed, not lost. That
// tradeoff -- and not a data-safety concern -- is the actual reason --day
// defaults to yesterday and today needs an explicit ask.
func dispatchMetricsRemainingTriggerBackstop(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("metrics remaining trigger-backstop")
	family := flags.String("family", "work_item_attribution", "fixed-schedule backstop family to trigger now ("+strings.Join(remaining.ManualBackstopTriggerFamilies, ", ")+")")
	org := flags.String("org", "", "organization id (uuid)")
	day := flags.String("day", "", "dedup key for the run this trigger becomes, NOT a compute window (YYYY-MM-DD, UTC) -- defaults to yesterday UTC; today requires --today")
	today := flags.Bool("today", false, "REQUIRED to target today's UTC date -- otherwise --day=today is refused; a same-day manual run COEXISTS with (never suppresses) tonight's own 02:30Z occurrence, but both compete for this family's max_concurrency=1 worker slot (families.json), so today should be an explicit choice, not an accident")
	reviewEvidence := flags.String("review-evidence", "", "REQUIRED: why this backstop is being triggered manually (e.g. \"CHAOS-5016 -- chris wants same-day confirmation, not waiting for the 02:30Z schedule\")")
	team := flags.String("team", "", "team id (uuid) to scope this trigger to -- capacity/recommendations only, exactly one of --team/--all-teams required for those families; ignored for every other family")
	allTeams := flags.Bool("all-teams", false, "scope this trigger to every team in the organization -- capacity/recommendations only; ignored for every other family")
	window := flags.Int("window", 14, "evaluation window in days -- recommendations only, ignored for every other family (default: 14, matching the fixed-schedule fanout)")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(false) {
		return writeError(stderr, "invalid_request")
	}
	if !slices.Contains(remaining.ManualBackstopTriggerFamilies, *family) {
		return writeError(stderr, "invalid_request")
	}
	canonicalOrg, err := canonicalUUID(*org)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	*org = canonicalOrg
	if strings.TrimSpace(*reviewEvidence) == "" {
		return writeError(stderr, "invalid_request")
	}
	// capacity/recommendations scope by team, not by day-window -- exactly
	// one of --team/--all-teams is required for them (mirroring
	// capacityScope's own all_teams-XOR-team_id validation, scopes.go);
	// every other family ignores both flags entirely. Canonicalized for the
	// same reason *org is above -- it ends up in both the generation string
	// and the persisted capacity/recommendations scope JSON's "team_id".
	var teamID *string
	if strings.TrimSpace(*team) != "" {
		canonicalTeam, err := canonicalUUID(*team)
		if err != nil {
			return writeError(stderr, "invalid_request")
		}
		teamID = &canonicalTeam
	}
	if (*family == "capacity" || *family == "recommendations") && (teamID != nil) == *allTeams {
		return writeError(stderr, "invalid_request")
	}
	todayUTC := time.Now().UTC().Truncate(24 * time.Hour)
	var targetDay time.Time
	if strings.TrimSpace(*day) == "" {
		if *today {
			targetDay = todayUTC
		} else {
			targetDay = todayUTC.AddDate(0, 0, -1)
		}
	} else {
		parsed, err := time.Parse("2006-01-02", *day)
		if err != nil {
			return writeError(stderr, "invalid_request")
		}
		targetDay = parsed
	}
	if targetDay.After(todayUTC) {
		// A future day carries no intent this command can act on -- there is
		// nothing to have missed yet.
		return writeError(stderr, "invalid_request")
	}
	if targetDay.Equal(todayUTC) && !*today {
		// codex-review-shaped guard, matching `start`'s round-3 P1 fix: an
		// operator who wants today MUST say so explicitly via --today, never
		// by --day's value alone -- so this command's help text and its
		// actual gate agree, and a scripted caller cannot silently target
		// today by constructing today's date string.
		return writeError(stderr, "invalid_request")
	}
	dayString := targetDay.Format("2006-01-02")
	perform := func(ctx context.Context) int {
		if runtime.pools == nil || runtime.registry == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := remaining.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		publisher, err := remaining.NewPostgresPublisher(runtime.pools.Domain, runtime.registry)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		readbackHint, ok := manualBackstopTriggerReadbackHint(*family, *org)
		if !ok {
			// Unreachable while ManualBackstopTriggerFamilies and this switch stay
			// in sync (mirrors the *_test.go sync test guarding the `start` verb's
			// own family list against manualBackfillDayScope) -- refuse loud
			// rather than print a result with a missing readback hint.
			return writeError(stderr, "operator_backend_unavailable")
		}
		scopeDiscriminator := manualBackstopTriggerScopeDiscriminator(*family, teamID, *allTeams, *window)
		generation := manualBackstopTriggerGeneration(*family, *org, dayString, scopeDiscriminator)
		var outcome remaining.ManualBackfillOutcome
		var startErr error
		switch *family {
		case "capacity":
			outcome, startErr = store.StartManualCapacityTriggerRun(ctx, *org, dayString, generation, teamID, *allTeams, publisher)
		case "recommendations":
			outcome, startErr = store.StartManualRecommendationsTriggerRun(ctx, *org, dayString, generation, teamID, *window, publisher)
		case "membership_backfill":
			graphBuild, err := newManualMembershipGraphBuild(runtime.registry, *org)
			if err != nil {
				return writeError(stderr, "operator_backend_unavailable")
			}
			outcome, startErr = store.StartManualMembershipTriggerRun(ctx, *org, dayString, generation, graphBuild, publisher)
		default:
			outcome, startErr = store.StartManualBackfillRun(ctx, *family, *org, dayString, generation, publisher)
		}
		status := "started"
		switch {
		case errors.Is(startErr, remaining.ErrDayAlreadyCovered):
			status = "already_covered"
		case errors.Is(startErr, remaining.ErrDayInProgress):
			status = "in_progress"
		case errors.Is(startErr, remaining.ErrManualBackfillGenerationExhausted):
			status = "exhausted"
		case startErr != nil:
			status = "error"
		case outcome.AlreadyRan:
			status = "already_ran"
		}
		// A ":retry-N" run carries its own generation; print the one the run
		// (and, for membership, its graph build) is stored under.
		printedGeneration := generation
		if outcome.Generation != "" {
			printedGeneration = outcome.Generation
		}
		result := map[string]any{
			"family":          *family,
			"org":             *org,
			"day":             dayString,
			"generation":      printedGeneration,
			"review_evidence": *reviewEvidence,
			"status":          status,
			"run_id":          outcome.RunID,
			"readback_hint":   readbackHint,
		}
		if startErr != nil && status == "error" {
			result["error"] = startErr.Error()
		}
		if outcome.PartitionID != "" {
			result["partition_id"] = outcome.PartitionID
		}
		code := writeResult(stdout, stderr, result)
		if code == 0 && (status == "error" || status == "exhausted") {
			return 1
		}
		return code
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionMetricsRemainingTriggerBackstop, "organization", *org, perform)
}

const dailyMetricsRedriveMaxRunIDsPerRequest = repair.MaxRedriveRuns

// ledgerRedriver authorises retries for stranded daily ledger rows; production
// runs it on the coordinator pool (repair.RedriveDaily).
type ledgerRedriver func(ctx context.Context, request repair.RedriveRequest) (repair.RedriveResult, error)

// ledgerRedriverFor binds the bulk redrive to the coordinator pool: the role
// the operator verbs run as, which alone holds the ledger repair grants.
func ledgerRedriverFor(ctx context.Context, runtime *operatorRuntime) (ledgerRedriver, error) {
	pool, err := coordinatorPoolOf(ctx, runtime)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, request repair.RedriveRequest) (repair.RedriveResult, error) {
		return repair.RedriveDaily(ctx, pool, request, false)
	}, nil
}

// redriveDailyMetricsLedger repairs the compatibility ledger for every run id,
// chunking into calls no larger than the repair's own bound and summing the
// aggregate outcome across chunks.
//
// operations scopes which metric_compatibility_executions.operation this call
// is authorized to repair -- omit it (the daily-redrive call site does) for
// partition rows only; pass "finalize" (the daily-finalize call site does, via
// finalizeLedgerRepairGate) to repair finalize rows instead. A caller's
// review_evidence means something different for each operation, so this is
// never a caller-set default: daily-redrive must never repair finalize rows
// under its own partition-scoped review_evidence.
func redriveDailyMetricsLedger(ctx context.Context, redrive ledgerRedriver, runIDs []string, reviewEvidence string, operations ...string) (map[string]any, error) {
	totalRepaired, totalSkipped := 0, 0
	for start := 0; start < len(runIDs); start += dailyMetricsRedriveMaxRunIDsPerRequest {
		end := min(start+dailyMetricsRedriveMaxRunIDsPerRequest, len(runIDs))
		ids := make([]uuid.UUID, 0, end-start)
		for _, raw := range runIDs[start:end] {
			id, err := uuid.Parse(raw)
			if err != nil {
				return nil, fmt.Errorf("run id %q is not a uuid", raw)
			}
			ids = append(ids, id)
		}
		outcome, err := redrive(ctx, repair.RedriveRequest{RunIDs: ids, ReviewEvidence: reviewEvidence, Operations: operations})
		if err != nil {
			return nil, err
		}
		totalRepaired += outcome.Repaired
		totalSkipped += outcome.SkippedClaimActive
	}
	return map[string]any{"repaired": totalRepaired, "skipped_claim_active": totalSkipped}, nil
}

// ledgerRepairWasIncomplete reports whether any ambiguous/stuck-executing
// ledger row was left unrepaired (the abort gate), pulled out of
// dispatchMetrics as its own function so it can be unit tested directly
// against redriveDailyMetricsLedger's actual return shape (plain Go ints).
func ledgerRepairWasIncomplete(ledgerRepair map[string]any) bool {
	skipped, _ := ledgerRepair["skipped_claim_active"].(int)
	return skipped > 0
}

func dispatchQueues(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		return writeError(stderr, "invalid_request")
	}
	switch args[0] {
	case "status":
		if len(args) != 1 || runtime.queueStatusSource == nil {
			return writeError(stderr, "invalid_request")
		}
		if err := runtime.service.Status(ctx, runtime.principal); err != nil {
			return writeServiceError(stderr, err)
		}
		status, err := runtime.queueStatusSource.Status(ctx)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		return writeResult(stdout, stderr, status)
	case "pause", "resume":
		action := args[0]
		flags := quietFlags("queues " + action)
		reason := flags.String("reason", "", "bounded reason code")
		correlation := flags.String("correlation-id", "", "bounded correlation ID")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 1 || *reason == "" || *correlation == "" {
			return writeError(stderr, "invalid_request")
		}
		queue := flags.Arg(0)
		var err error
		if action == "pause" {
			err = runtime.service.PauseQueue(ctx, runtime.principal, queue, *reason, *correlation)
		} else {
			err = runtime.service.ResumeQueue(ctx, runtime.principal, queue, *reason, *correlation)
		}
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, map[string]string{"queue": queue, "status": action + "d"})
	case "drain", "undrain":
		action := args[0]
		flags := quietFlags("queues " + action)
		group := flags.String("group", "", "worker group")
		reason := flags.String("reason", "", "bounded reason code")
		correlation := flags.String("correlation-id", "", "bounded correlation ID")
		var queues stringList
		flags.Var(&queues, "queue", "canonical queue (repeatable)")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *group == "" || *reason == "" || *correlation == "" || len(queues) == 0 {
			return writeError(stderr, "invalid_request")
		}
		var (
			result joboperator.DrainResult
			err    error
		)
		if action == "drain" {
			result, err = runtime.service.Drain(ctx, runtime.principal, *group, queues, *reason, *correlation)
		} else {
			result, err = runtime.service.Undrain(ctx, runtime.principal, *group, queues, *reason, *correlation)
		}
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, result)
	default:
		return writeError(stderr, "invalid_request")
	}
}

func dispatchContracts(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	flags := quietFlags("contracts")
	var queues stringList
	flags.Var(&queues, "queue", "canonical queue (repeatable)")
	if flags.Parse(args) != nil || flags.NArg() != 0 || len(queues) == 0 {
		return writeError(stderr, "invalid_request")
	}
	contracts, err := runtime.service.Contracts(ctx, runtime.principal, queues)
	if err != nil {
		return writeServiceError(stderr, err)
	}
	return writeResult(stdout, stderr, contracts)
}

type stringList []string

func (values *stringList) String() string { return strings.Join(*values, ",") }
func (values *stringList) Set(value string) error {
	*values = append(*values, value)
	return nil
}

func quietFlags(name string) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	return flags
}

func positiveID(raw string) (int64, bool) {
	id, err := strconv.ParseInt(raw, 10, 64)
	return id, err == nil && id > 0
}

func resolveRequired(key string, lookup platformsecrets.LookupEnv) (platformsecrets.Value, bool) {
	value, configured, err := platformsecrets.Resolve(key, lookup)
	return value, err == nil && configured
}

// resolveDSNRequired is CHAOS-5560's component-aware counterpart to
// resolveRequired, for the DSNs this binary needs. It must resolve DSNs
// through config.ResolveDSN, never read them directly -- reading them
// directly would mean this binary could never use the component
// form at all, unlike every long-running worker binary.
//
// It must never collapse ResolveDSN's
// error to a bare bool, discarding the specific, SAFE (key names only,
// never values -- every error ResolveDSN/ResolveDSNFromComponents builds
// is assembled purely from ComponentSpec's own key-name strings) diagnostic
// it already constructs: collapsing it would leave an operator hitting a
// mutual-exclusion or missing-host-key mistake with only a bare
// "configuration_error", no way to tell which keys were involved. The
// error is returned so every call site can pass it to writeConfigError,
// which keeps the existing stable JSON `code` and adds a `detail` field
// carrying it.
func resolveDSNRequired(rawKey string, spec platformconfig.ComponentSpec, lookup platformsecrets.LookupEnv) (platformsecrets.Value, error) {
	value, configured, err := platformconfig.ResolveDSN(lookup, rawKey, spec)
	if err != nil {
		return platformsecrets.Value{}, err
	}
	if !configured {
		return platformsecrets.Value{}, fmt.Errorf("%s is required", rawKey)
	}
	return value, nil
}

// logResolvedDatabase writes one structured JSON line to stderr recording
// which form (uri|components) name's DSN resolved through -- and, for the
// component form only, the database identifier the DRIVER reports for
// the assembled DSN -- what will actually be connected to, not the
// string the operator requested. Mirrors internal/rivermigrate's identical rule and
// internal/platform/config's own Load() binding loop: the rule that
// every entry point resolving one of these DSNs must make the resolution
// observable applies here too -- workerctl resolves these same five DSNs
// through its own resolveDSNRequired, bypassing config.Load entirely, so
// it needs its own wiring for this. A pre-built
// URI is NEVER parsed for this purpose: the URI form's record omits
// "database" entirely. The component form's name comes from the driver
// that will consume the DSN, so a lossy assembly shows up here instead
// of hiding behind the requested string.
//
// workerctl has no slog logger of its own (unlike the four long-running
// daemons and migrate) -- this emits in workerctl's OWN
// existing JSON convention instead of introducing slog just for this one
// record. Emitted after a successful resolve, before the connection
// attempt: workerctl is a short-lived CLI, so this line in the operator's
// terminal IS the observability -- without it, a
// "database_unavailable" failure gives no way to tell which form/db had been
// tried.
func logResolvedDatabase(stderr io.Writer, lookup platformsecrets.LookupEnv, spec platformconfig.ComponentSpec, name string, resolved platformsecrets.Value) {
	var record struct {
		DSN struct {
			Name     string `json:"name"`
			Form     string `json:"form"`
			Database string `json:"database,omitempty"`
		} `json:"dsn"`
	}
	record.DSN.Name = name
	if host, present := lookup(spec.HostKey); present && host != "" {
		record.DSN.Form = "components"
		record.DSN.Database = platformconfig.ComponentDatabaseIdentity(spec.Scheme, resolved)
	} else {
		record.DSN.Form = "uri"
	}
	_ = json.NewEncoder(stderr).Encode(record)
}

func resolveName(key, fallback string, lookup platformsecrets.LookupEnv) string {
	if value, configured := lookup(key); configured && strings.TrimSpace(value) != "" {
		return value
	}
	return fallback
}

func writeResult(stdout, stderr io.Writer, value any) int {
	encoder := json.NewEncoder(stdout)
	encoder.SetEscapeHTML(true)
	if err := encoder.Encode(value); err != nil {
		return writeError(stderr, "output_unavailable")
	}
	return 0
}

func writeServiceError(stderr io.Writer, err error) int {
	var serviceError *joboperator.ServiceError
	if errors.As(err, &serviceError) {
		return writeError(stderr, string(serviceError.Code))
	}
	return writeError(stderr, "operator_request_failed")
}

// writeConfigError is resolveDSNRequired's fix for its own previously
// swallowed diagnostics: keeps the existing stable "configuration_error"
// JSON code (an operator script parsing it must not break) and adds a
// `detail` field carrying err's message.
//
// Every such error must be "built purely from ComponentSpec's own
// key-name strings" -- true for ResolveDSN's OWN error constructions,
// but it would be false for the error path it can pass through unchanged
// if secrets.Resolve's KEY_FILE read failure ever again wrapped the raw
// os.PathError, which embeds the exact `*_FILE` value an operator
// configured; a KEY_FILE misconfigured to a raw credential string would
// have that string echoed back verbatim on stderr. secrets.Resolve's
// message is key-name-only at the source. logging.RedactText is applied
// here too, as defense in depth, in case any future error text this
// function has not audited slips a credential-shaped substring through.
// Uses encoding/json, never `%q` (Go string escaping, not JSON escaping
// -- a control byte in the underlying text would produce invalid JSON).
//
// writeConfigError delegates to config.WriteConfigError -- ONE JSON
// diagnostic writer shared by every entry point that can surface a
// configuration error: workerctl and migrate for a config.ResolveDSN
// error, and internal/platform/shell.Execute (dev-health-worker, the
// reconciler, the scheduler and the stream-runner) for a resolveProfile
// or config.Load error -- rather than each binary keeping its own,
// separately-maintained copy.
func writeConfigError(stderr io.Writer, err error) int {
	platformconfig.WriteConfigError(stderr, err)
	return 1
}

// writeError writes the JSON error and returns the exit code of the dho
// contract (spec §3): a malformed invocation is a usage error (2), every
// other failure is 1.
func writeError(stderr io.Writer, code string) int {
	_, _ = fmt.Fprintf(stderr, "{\"error\":{\"code\":%q}}\n", code)
	if code == "invalid_request" {
		return cli.ExitUsage
	}
	return cli.ExitFailure
}

// dispatchMetricsDailyRedrive handles `metrics daily-redrive`: it repairs
// the compatibility ledger for an org/day window, then redrives the stranded
// partitions.
func dispatchMetricsDailyRedrive(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	flags := quietFlags("metrics daily-redrive")
	org := flags.String("org", "", "organization id (uuid)")
	from := flags.String("from", "", "first target_day, inclusive (YYYY-MM-DD, UTC)")
	to := flags.String("to", "", "last target_day, inclusive (YYYY-MM-DD, UTC)")
	reviewEvidence := flags.String("review-evidence", "", "REQUIRED: what you verified before authorizing retry for ambiguous/stuck-executing ledger rows in this window (e.g. \"confirmed zero output rows for the affected families via ClickHouse readback\") -- see CHAOS-4304 note below")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(false) {
		return writeError(stderr, "invalid_request")
	}
	if _, err := uuid.Parse(*org); err != nil {
		return writeError(stderr, "invalid_request")
	}
	// codex review round 3: "ambiguous" means a progress-having failure
	// MAY have partially written real output -- claim expiration alone
	// is explicitly not evidence retry is safe (worker_metrics.py's own
	// _repair_execution requires a human to pick retry_safe vs
	// confirm_succeeded per execution, based on actual review). A bulk
	// path cannot inspect per-row evidence, so it stays restricted to
	// retry_safe only (never confirm_succeeded, which needs per-row
	// output_evidence) and REQUIRES the operator to state in their own
	// words what they verified -- no default, no generic hardcoded
	// string. This is friction by design: an operator who has not
	// actually checked (e.g. the redriven families' zero-row counters,
	// or a fresh ClickHouse readback showing no output yet for these
	// partitions) should not be able to bulk-authorize retries for
	// non-argMax-deduped families (file_hotspots is the known example
	// where a retry-caused duplicate silently inflates scores).
	if strings.TrimSpace(*reviewEvidence) == "" {
		return writeError(stderr, "invalid_request")
	}
	fromDay, err := time.Parse("2006-01-02", *from)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	toDay, err := time.Parse("2006-01-02", *to)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil || runtime.registry == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := daily.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		publisher, err := daily.NewPostgresPublisher(runtime.pools.Domain, runtime.registry)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		// CHAOS-4304 ordering requirement (codex review, round 1): a
		// partition whose Python compatibility-bridge ledger row is still
		// 'ambiguous'/stuck-'executing' answers ambiguous_refused the
		// instant a redriven job reaches it, which Go classifies Permanent
		// and re-terminalizes failed_permanent -- undoing this same pass's
		// own reset. The ledger repair MUST land before any partition job
		// publishes, not after, so this repairs the ledger through the
		// coordinator role first, over every run this org+day window's runs (not
		// just the ones with a currently-dispatchable partition -- a run
		// can carry an ambiguous ledger row on a partition already
		// terminalized failed_permanent, which step 2 below is about to
		// reset back into the redrive set).
		runIDs, err := store.RunningRunIDs(ctx, *org, fromDay, toDay)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		redrive, err := ledgerRedriverFor(ctx, runtime)
		if err != nil {
			return writeRepairSetupError(stderr, err)
		}
		ledgerRepair, err := redriveDailyMetricsLedger(ctx, redrive, runIDs, *reviewEvidence)
		if err != nil {
			return writeError(stderr, "ledger_repair_unavailable")
		}
		// codex review round 2: a nonzero skipped_claim_active means at
		// least one ambiguous/stuck-executing ledger row was left
		// unrepaired because its original claim still read as active at
		// that moment. Publishing partition jobs anyway is unsafe -- if
		// that claim is released between this call and the redriven job
		// reaching the bridge (a real, observed race, not hypothetical),
		// the unrepaired row answers ambiguous_refused immediately and the
		// partition is re-terminalized failed_permanent, undoing this same
		// pass. Stop here and report it; the operator re-runs once those
		// claims have settled (their own owning job will finish or expire).
		if ledgerRepairWasIncomplete(ledgerRepair) {
			return writeResult(stdout, stderr, map[string]any{
				"ledger_repair": ledgerRepair,
				"partitions":    nil,
				"status":        "ledger_repair_incomplete_retry_after_claims_settle",
			})
		}
		// codex review round 3 (residual, accepted risk): the ledger repair
		// above takes a SNAPSHOT of run ids and repairs whatever is
		// ambiguous/stuck-executing at that instant; a partition that
		// starts a NEW execution and reaches ambiguous in the window
		// between that call and this one is not covered by it, and this
		// query will still pick it up (still 'failed'/'pending'/expired-
		// lease at the moment it runs). Closing that window fully would
		// need a single fenced transaction spanning both the Python ledger
		// and the Go partition tables across a network call, which does
		// not exist today. This is self-healing, not silent: a fresh
		// ambiguous row here still surfaces as a 409/failed_permanent, and
		// the NEXT invocation of this same command repairs it (the ledger
		// repair step is idempotent by construction -- a row already
		// 'retry_authorized' or 'succeeded' is simply not selected again).
		outcome, err := store.RedriveStrandedPartitions(ctx, publisher, *org, fromDay, toDay, uuid.NewString())
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, map[string]any{
			"ledger_repair": ledgerRepair,
			"partitions":    outcome,
		})
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionMetricsDailyRedrive, "organization", *org, perform)
}

// dispatchMetricsRemainingStart handles `metrics remaining start`: a
// manual backfill of one day-scoped remaining-metrics family over a day range.
func dispatchMetricsRemainingStart(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	flags := quietFlags("metrics remaining start")
	// CHAOS-4254: derived from the family list itself so this help text
	// can never silently drift from ManualBackfillDayScopedFamilies again
	// (capacity/recommendations/membership_backfill are deliberately NOT
	// in that list -- see its own doc comment -- and work_item_attribution
	// has its own separate `trigger-backstop` verb/family list below).
	family := flags.String("family", "", "day-scoped remaining-metrics family ("+strings.Join(remaining.ManualBackfillDayScopedFamilies, ", ")+")")
	day := flags.String("day", "", "first target day, inclusive (YYYY-MM-DD, UTC)")
	to := flags.String("to", "", "last target day, inclusive (YYYY-MM-DD, UTC) -- defaults to --day for a single day")
	org := flags.String("org", "", "organization id (uuid)")
	reviewEvidence := flags.String("review-evidence", "", "REQUIRED (unless --dry-run with --recompute): why this historical day needs a manual backfill or recompute (e.g. \"CHAOS-4384 -- day frozen at 0 rows by the pre-fix same-day coverage bug, source data has since landed\")")
	recompute := flags.Bool("recompute", false, recomputeUsage)
	basis := flags.String("basis", "", "REQUIRED with --recompute: label of the basis change being applied (1-40 of a-z 0-9 . _ -, e.g. cfr-125). The same basis never recomputes a day twice; a new basis change takes a new label")
	dryRun := flags.Bool("dry-run", false, "only with --recompute: report the outcome each day would reach without writing anything (no run, no audit row)")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	if !slices.Contains(remaining.ManualBackfillDayScopedFamilies, *family) {
		return writeError(stderr, "invalid_request")
	}
	if _, err := uuid.Parse(*org); err != nil {
		return writeError(stderr, "invalid_request")
	}
	if *recompute {
		canonicalOrg, err := canonicalUUID(*org)
		if err != nil {
			return writeError(stderr, "invalid_request")
		}
		*org = canonicalOrg
	}
	if !*recompute && (*basis != "" || *dryRun) {
		return writeError(stderr, "invalid_request")
	}
	if *recompute && (!remaining.ValidRecomputeBasis(*basis) || *to == "" || !slices.Contains(remaining.ManualRecomputeFamilies, *family)) {
		return writeError(stderr, "invalid_request")
	}
	if strings.TrimSpace(*reviewEvidence) == "" && !(*recompute && *dryRun) {
		return writeError(stderr, "invalid_request")
	}
	fromDay, err := time.Parse("2006-01-02", *day)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	toRaw := *to
	if toRaw == "" {
		toRaw = *day
	}
	toDay, err := time.Parse("2006-01-02", toRaw)
	if err != nil || toDay.Before(fromDay) {
		return writeError(stderr, "invalid_request")
	}
	if int(toDay.Sub(fromDay).Hours()/24)+1 > manualBackfillMaxDays {
		return writeError(stderr, "invalid_request")
	}
	// codex review round 2, P2: this is a HISTORICAL recovery tool -- a
	// future --day/--to (a mistyped year, most likely) would still
	// create a durable run and, for release_impact/dora's
	// backfill_days window, silently compute PAST days as a side
	// effect of an operator error that should have been an
	// invalid_request instead.
	//
	// codex review round 3, P1: today itself is ALSO excluded, not just
	// the future. dora's automatic triggers (post-sync's first-sync-of-
	// day, the fixed-schedule dora_daily_fanout occurrence) both only
	// ever target the current UTC day -- never a closed one. A manual
	// backfill for today could therefore commit its own pending run,
	// release the advisory lock, and then race an automatic trigger
	// that starts a SEPARATE generation for the same day (StartRunTx's
	// dora coverage check only recognizes SUCCEEDED runs, so a manual
	// run still pending is invisible to it): both eventually execute
	// and append duplicate dora_metrics_daily rows. Restricting this
	// command to strictly closed days removes the race entirely --
	// automatic triggers never revisit a day once it has closed -- and
	// matches the command's whole purpose (a day that was never
	// dispatched at all is, by construction, already in the past).
	if !toDay.Before(time.Now().UTC().Truncate(24 * time.Hour)) {
		return writeError(stderr, "invalid_request")
	}
	if *recompute {
		return dispatchMetricsRemainingRecompute(ctx, runtime, stdout, stderr, remainingRecomputeRequest{
			family: *family, org: *org, from: fromDay, to: toDay, fromRaw: *day, toRaw: toRaw,
			basis: *basis, reviewEvidence: *reviewEvidence, dryRun: *dryRun, mutation: mutation,
		})
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil || runtime.registry == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := remaining.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		publisher, err := remaining.NewPostgresPublisher(runtime.pools.Domain, runtime.registry)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		// codex review, P1: a wall-clock generation made a retried CLI
		// invocation (identical flags, rerun after the first commit but
		// before its result was observed) indistinguishable from a
		// genuinely new request -- coverage only recognizes SUCCEEDED
		// partitions, so the retry could insert and dispatch a second run
		// per day while the first was still pending/running. Deriving
		// generation from the request's own shape makes an identical rerun
		// land on insertRun's ON CONFLICT DO NOTHING path (surfaced as
		// "already_ran") instead of a duplicate.
		generation := manualBackfillGeneration(*family, *org, *day, toRaw)
		var results []manualBackfillDayResult
		for cursor := fromDay; !cursor.After(toDay); cursor = cursor.AddDate(0, 0, 1) {
			dayString := cursor.Format("2006-01-02")
			outcome, startErr := store.StartManualBackfillRun(ctx, *family, *org, dayString, generation, publisher)
			switch {
			case errors.Is(startErr, remaining.ErrDayAlreadyCovered):
				results = append(results, manualBackfillDayResult{
					Day: dayString, Status: "already_covered", RunID: outcome.RunID,
				})
			case errors.Is(startErr, remaining.ErrDayInProgress):
				results = append(results, manualBackfillDayResult{
					Day: dayString, Status: "in_progress", RunID: outcome.RunID,
				})
			case errors.Is(startErr, remaining.ErrManualBackfillGenerationExhausted):
				results = append(results, manualBackfillDayResult{
					Day: dayString, Status: "exhausted", RunID: outcome.RunID, Generation: outcome.Generation,
				})
			case startErr != nil:
				results = append(results, manualBackfillDayResult{Day: dayString, Status: "error", Error: startErr.Error()})
			case outcome.AlreadyRan:
				results = append(results, manualBackfillDayResult{
					Day: dayString, Status: "already_ran", RunID: outcome.RunID, PartitionID: outcome.PartitionID, Generation: outcome.Generation,
				})
			default:
				results = append(results, manualBackfillDayResult{
					Day: dayString, Status: "started", RunID: outcome.RunID, PartitionID: outcome.PartitionID, Generation: outcome.Generation,
				})
			}
		}
		// codex review, P2: an "error" status buried in one day's result
		// object must not read as overall success -- a caller that checks
		// only the process exit code (a shell script, a scheduled job)
		// would otherwise treat a partially or completely undispatched
		// backfill as clean. Print the same full JSON to stdout either way
		// (the per-day detail is the actual diagnostic), but fail the
		// process if anything errored.
		hadDayError := anyManualBackfillDayErrored(results)
		code := writeResult(stdout, stderr, map[string]any{
			"family":          *family,
			"org":             *org,
			"generation":      generation,
			"review_evidence": *reviewEvidence,
			"days":            results,
			"readback_hint": fmt.Sprintf(
				"ClickHouse: SELECT day, count() FROM %s WHERE org_id = '%s' AND day BETWEEN '%s' AND '%s' GROUP BY day ORDER BY day",
				manualBackfillReadbackTable[*family], *org, *day, toRaw,
			),
		})
		if code == 0 && hadDayError {
			return 1
		}
		return code
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionMetricsRemainingStart, "organization", *org, perform)
}

// orgStdinUsage is the shared help text of the `--org-stdin` flag
// (CHAOS-8892).
const orgStdinUsage = "read the organization id (uuid) from ONE line of stdin instead of --org, so it is on no command line (kubectl exec -i ... < the value); exclusive with --org. Empty stdin, more than one line, a line over 128 bytes, no end of input within 10 seconds, or a malformed id is a usage error that never prints the value. The answer already_covered (daily-start) is a normal answer, not a fault"

// orgStdinMaxBytes bounds the one line --org-stdin reads (a canonical uuid is
// 36 bytes; the longest form uuid.Parse accepts is 45).
const orgStdinMaxBytes = 128

// orgStdinTimeout bounds the wait for the stdin line, so a terminal or a pipe
// that never closes ends in a clear refusal and not a hang. A var so a test
// can shorten it.
var orgStdinTimeout = 10 * time.Second

// parseOrgStdin reads the whole stdin (bounded) and returns the canonical id,
// the bytes it consumed, and, on refusal, a fixed reason. It never returns the
// value in the reason.
func parseOrgStdin(stdin io.Reader) (canonical string, consumed []byte, reason string) {
	if stdin == nil {
		return "", nil, "empty"
	}
	type readResult struct {
		data []byte
		err  error
	}
	done := make(chan readResult, 1)
	go func() {
		data, err := io.ReadAll(io.LimitReader(stdin, orgStdinMaxBytes+1))
		done <- readResult{data, err}
	}()
	var result readResult
	select {
	case result = <-done:
	case <-time.After(orgStdinTimeout):
		return "", nil, "timeout"
	}
	data := result.data
	if result.err != nil {
		return "", data, "read_failed"
	}
	if len(data) > orgStdinMaxBytes {
		return "", data, "too_long"
	}
	line := bytes.TrimSuffix(data, []byte("\n"))
	line = bytes.TrimSuffix(line, []byte("\r"))
	if len(line) == 0 {
		return "", data, "empty"
	}
	if bytes.ContainsAny(line, "\r\n") {
		return "", data, "not_one_line"
	}
	canonical, err := canonicalUUID(string(line))
	if err != nil {
		return "", data, "malformed"
	}
	return canonical, data, ""
}

// orgStdinVerbNames are the verbs (group and name) that take --org-stdin.
var orgStdinVerbNames = map[string]bool{
	"metrics daily-start":                      true,
	"metrics partition-recompute":              true,
	"metrics testops-slot-recompute":           true,
	"providersync retire-jira-project-as-team": true,
	"providersync carry-team-ids":              true,
	"providersync compact-ownership-intervals": true,
	"providersync drain-removed-dependencies":  true,
	"sync-runs cancel":                         true,
}

// orgStdinVerb reports whether args (after the optional leading "workers")
// name a verb that takes --org-stdin and carry that flag.
func orgStdinVerb(args []string) (hasFlag, hasOrg bool) {
	if len(args) < 3 || !orgStdinVerbNames[args[0]+" "+args[1]] {
		return false, false
	}
	for _, arg := range args[2:] {
		switch {
		case arg == "--":
			return hasFlag, hasOrg
		case arg == "--org-stdin" || arg == "-org-stdin":
			hasFlag = true
		case strings.HasPrefix(arg, "--org-stdin=") || strings.HasPrefix(arg, "-org-stdin="):
			value, _ := strconv.ParseBool(arg[strings.IndexByte(arg, '=')+1:])
			hasFlag = value
		case arg == "--org" || arg == "-org" || strings.HasPrefix(arg, "--org=") || strings.HasPrefix(arg, "-org="):
			hasOrg = true
		}
	}
	return hasFlag, hasOrg
}

// preflightOrgStdin reads and validates the stdin organization BEFORE any
// runtime (and so any database) is built: a refusal must not need a database.
// On success it returns a reader that replays the consumed bytes for the verb.
func preflightOrgStdin(args []string, stdin io.Reader, stderr io.Writer) (io.Reader, int) {
	hasFlag, hasOrg := orgStdinVerb(args)
	if !hasFlag {
		return stdin, 0
	}
	if hasOrg {
		return nil, writeError(stderr, "invalid_request")
	}
	_, consumed, reason := parseOrgStdin(stdin)
	if reason != "" {
		return nil, writeOrgStdinError(stderr, reason, len(consumed))
	}
	return bytes.NewReader(consumed), 0
}

// resolveOrgFlag returns the canonical organization id from --org, or from
// stdin when --org-stdin is set. It returns a non-zero exit code after
// writing a quiet error. No error text holds the value: the stdin path names
// a fixed reason and a byte length only.
func resolveOrgFlag(runtime *operatorRuntime, org string, fromStdin bool, stderr io.Writer) (string, int) {
	if !fromStdin {
		canonical, err := canonicalUUID(org)
		if err != nil {
			return "", writeError(stderr, "invalid_request")
		}
		return canonical, 0
	}
	if org != "" {
		return "", writeError(stderr, "invalid_request")
	}
	canonical, consumed, reason := parseOrgStdin(runtime.stdin)
	if reason != "" {
		return "", writeOrgStdinError(stderr, reason, len(consumed))
	}
	return canonical, 0
}

// writeOrgStdinError is a usage error (exit 2) that carries a fixed reason
// and a byte length, never the stdin bytes.
func writeOrgStdinError(stderr io.Writer, reason string, length int) int {
	_, _ = fmt.Fprintf(stderr, "{\"error\":{\"code\":\"invalid_request\",\"detail\":\"org_stdin_%s\",\"length\":%d}}\n", reason, length)
	return cli.ExitUsage
}
