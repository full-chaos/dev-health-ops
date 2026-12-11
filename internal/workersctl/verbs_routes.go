package workersctl

import (
	"context"
	"io"
	"sort"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/joboperator"
	"github.com/full-chaos/dev-health-ops/internal/jobroute"
	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/syncdispatchcontract"
	"github.com/full-chaos/dev-health-ops/internal/syncreconciler"
	"github.com/full-chaos/dev-health-ops/internal/syncroute"
	"github.com/jackc/pgx/v5/pgxpool"
)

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
