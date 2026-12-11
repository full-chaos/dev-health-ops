package workerservice

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/full-chaos/dev-health-ops/internal/platform/health"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	riverstore "github.com/full-chaos/dev-health-ops/internal/storage/river"
)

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
