// Package schedulerservice is the scheduler service: `dho scheduler`, the
// long-running process that materializes due schedules and produces their
// jobs. It was the dev-health-scheduler binary; its shell.Spec keeps the
// service identity "dev-health-scheduler", so the option registry, telemetry
// service.name, the posture guards and the deployment contract see the same
// service as before the fold.
package schedulerservice

import (
	"context"
	"errors"
	"log/slog"

	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/egressguard"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/dsnclass"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
	"github.com/full-chaos/dev-health-ops/internal/platform/lifecycle"
	"github.com/full-chaos/dev-health-ops/internal/platform/shell"
	"github.com/full-chaos/dev-health-ops/internal/processreadiness"
	schedulersync "github.com/full-chaos/dev-health-ops/internal/scheduler/sync"
)

var schedulerSpec = shell.Spec{
	DSNClass:                        dsnclass.Control,
	Service:                         "dev-health-scheduler",
	ConfigureDependenciesWithLogger: configureSchedulerDependencies,
}

// schedulerOwnership is intentionally fixed in the binary. Do not make it an
// environment setting.
//
// CHAOS-3128: this is now schedulersync.TransferScheduleMarkerOwnershipToGo(),
// the reviewed, in-source ownership transfer -- see that function's doc
// comment for what calling it does and does not activate, and for why a
// concurrently running Celery Beat cannot also mutate a marker once this
// policy is in effect. productionSchedulerRuntimeSources.newRepository below
// is what actually wires this value into the repository construction Go
// uses, so this variable is the single source of truth for which ownership
// policy the binary runs with, not a decorative check.
//
// The checked-in activation below now makes this ownership effective. The
// deployment contract must still provide the separate domain, queue, and
// coordinator PostgreSQL connections, and must not run Celery Beat against the
// same marker tables.
//
// CHAOS-3114 repointed every database call site in dependencies.go onto the
// coordinator pool: first the sync-path repository and occurrence reconciler
// (schedulersync.NewMutationRepository/NewOccurrenceCoordinator/
// NewOccurrenceReconciler's SQL -- scheduled_jobs, sync_configurations
// UPDATE, scheduled_sync_occurrences), then the fixed maintenance engine,
// whose runOccurrence transaction is now covered end to end by
// coordinatorPosture (internal/storage/postgres/domain_authorization.go).
// The materializer now uses both role-specific pools: coordinator policy and
// ledger work stays on the coordinator pool while sync_runs, sync_run_units,
// and FK-dependent provider inventory repair commit on the domain pool.
var schedulerOwnership = schedulersync.TransferScheduleMarkerOwnershipToGo()

var errSchedulerActivationUnavailable = errors.New("scheduler activation is unavailable")

// dependencyFailure attaches a bounded reason code to the generic activation
// sentinel, mirroring internal/workerservice/dependencies.go's dependencyFailure
// exactly. Before this, every distinct construction failure in this binary --
// a missing coordinator pool, a failed handoff repository, a broken sync loop
// -- collapsed into the same bare errSchedulerActivationUnavailable, so the
// shell logged "dependency_configuration_failed" with no reason and an
// operator could not tell which knob was wrong (CHAOS-3873/CHAOS-3907). The
// reason is always a compile-time constant, never interpolated input, so
// logging it cannot leak a DSN or a secret.
type dependencyFailure struct {
	reason string
}

func (failure dependencyFailure) Error() string {
	return errSchedulerActivationUnavailable.Error() + ": " + failure.reason
}

func (dependencyFailure) Unwrap() error { return errSchedulerActivationUnavailable }

// DependencyReason satisfies the shell's reason-code interface.
func (failure dependencyFailure) DependencyReason() string { return failure.reason }

func dependencyUnavailable(reason string) error { return dependencyFailure{reason: reason} }

// errSchedulerDatabaseUnconfigured marks the one non-fatal outcome of building
// the loop: the database contract was DECLARED-rejected (typically no DSN), so
// buildSchedulerLoopWithSources has already closed the readiness names and the
// process must stay live and unready rather than exit. It is a distinct
// sentinel rather than a (nil, nil) return so that a loop factory returning nil
// by mistake still fails loudly.
var errSchedulerDatabaseUnconfigured = errors.New("scheduler database is not configured")

// schedulerActivation is a source-reviewed, package-private composition seam.
// It deliberately cannot be influenced by process environment or deployment
// profile. The production loop factory is reached only through the checked-in
// ownership decision below.
//
// coordinatorPolicyParity was removed deliberately (program-owner decision,
// CHAOS-3114) rather than left at false: it was a bare bool with a prose
// comment and no test, checklist, or document anywhere in this repository
// defining what "the coordinator behaves equivalently to the Python one"
// means or how it would be proven. A gate whose precondition is undefined
// cannot honestly gate anything -- it only blocks indefinitely while
// implying a rigour that does not exist. Do not re-add a field like this as
// a placeholder; if a coordinator-parity gate is ever needed again, it must
// ship together with the test/checklist/document that defines what it
// proves.
//
// CHAOS-3128 transferred marker-mutation ownership itself (schedulerOwnership
// above). The materializer and fixed-schedule producers now satisfy the source
// precondition for activation; the deployment owner separately supplies the
// required role-specific connections and removes the competing Beat process.
type schedulerActivation struct {
	goOwnsMarkers bool
}

var checkedInSchedulerActivation = schedulerActivation{goOwnsMarkers: true}

type schedulerDependencySources struct {
	buildLoop func(context.Context, config.Config, *health.Registry, ...*slog.Logger) (lifecycle.Component, error)
}

var productionSchedulerDependencySources = schedulerDependencySources{
	buildLoop: buildProductionSchedulerLoop,
}

// Command is `dho scheduler`.
func Command() cli.Command {
	return cli.Command{
		Name:    "scheduler",
		Summary: "materialize due schedules and produce their jobs",
		Kind:    cli.Service,
		// dev-hops's root --log-level, typed before the command, is this service's own flag.
		RootFlags: []cli.RootFlag{cli.RootLogLevel},
		Run: func(ctx context.Context, env cli.Env) int {
			return shell.Execute(ctx, schedulerSpec, env.Args, env.Lookup, shell.IO{
				Stdout: env.Stdout,
				Stderr: env.Stderr,
			})
		},
	}
}

func configureSchedulerDependencies(
	ctx context.Context,
	cfg config.Config,
	registry *health.Registry,
	logger *slog.Logger,
) ([]lifecycle.Component, error) {
	egressguard.LoadAllowList()
	return configureSchedulerDependenciesWithSources(
		ctx,
		cfg,
		registry,
		checkedInSchedulerActivation,
		productionSchedulerDependencySources,
		logger,
	)
}

func configureSchedulerDependenciesWithSources(
	ctx context.Context,
	cfg config.Config,
	registry *health.Registry,
	activation schedulerActivation,
	sources schedulerDependencySources,
	loggers ...*slog.Logger,
) ([]lifecycle.Component, error) {
	if err := schedulerOwnership.Validate(); err != nil {
		return nil, err
	}
	if registry == nil {
		return nil, dependencyUnavailable("scheduler_registry_unavailable")
	}
	if !activation.goOwnsMarkers {
		// schedulerOwnership alone (CHAOS-3128) is not activation: until this
		// gate is true this process must not even open a PostgreSQL client.
		// Keep all externally visible readiness names closed.
		return nil, processreadiness.RegisterUnavailable(
			registry,
			"domain_postgres",
			"queue_postgres",
			"coordinator_postgres",
			"river_schema",
			"scheduler_loop",
		)
	}
	if sources.buildLoop == nil {
		return nil, dependencyUnavailable("scheduler_loop_factory_missing")
	}
	loop, err := sources.buildLoop(ctx, cfg, registry, loggers...)
	if errors.Is(err, errSchedulerDatabaseUnconfigured) {
		// Live, unready, no components: the readiness names are already
		// registered unavailable by the loop factory.
		return nil, nil
	}
	if err != nil {
		// buildSchedulerLoopWithSources already names its own failing
		// construction site with a bounded reason (see dependencies.go). Preserve
		// it rather than flattening back to the bare sentinel here -- errors.Is
		// still matches for any caller (or test double) that returns an
		// unrelated error, which normalizes below to a reason of its own.
		if errors.Is(err, errSchedulerActivationUnavailable) {
			return nil, err
		}
		return nil, dependencyUnavailable("scheduler_loop_construction_failed")
	}
	if loop == nil {
		return nil, dependencyUnavailable("scheduler_loop_unavailable")
	}
	return []lifecycle.Component{loop}, nil
}
