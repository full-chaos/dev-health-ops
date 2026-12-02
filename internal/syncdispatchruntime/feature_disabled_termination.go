package syncdispatchruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	scheduledsync "github.com/full-chaos/dev-health-ops/internal/scheduler/sync"
	"github.com/full-chaos/dev-health-ops/internal/syncrunrollup"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ErrFeatureDisabledPlanNotTerminal ports terminalize_feature_disabled_plan's
// RuntimeError. reference_discovery runs before dispatch, so every unit
// should still be unclaimed (planned/retrying/dispatching) or RUNNING at
// this point -- terminalizeFeatureDisabledRun folds both into a terminal
// state (success/failed) unconditionally. A non-terminal result here means
// some OTHER mechanism already moved a unit somewhere terminalizeFeatureDisabledRun
// doesn't know how to close out, an invariant violation this port surfaces
// the same way Python does (loudly), not by silently proceeding to graph
// termination against a run that isn't actually done.
var ErrFeatureDisabledPlanNotTerminal = errors.New("feature-disabled planned run retained nonterminal units")

// canonicalIncidentFeatureDisabledMessage ports
// CanonicalIncidentFeatureDisabledError.__str__ verbatim:
// f"{FEATURE_DISABLED_ERROR_CATEGORY}: canonical incident ingestion is
// disabled ({reason.value})". The reason comes from
// scheduler/sync.CanonicalIncidentDecisionForUpdate -- the SAME decision
// path CanonicalIncidentAllowedForUpdate uses, extended to also surface the
// FeatureDecisionReason it was already computing internally. Losing this
// text (an earlier draft used a fixed "unspecified_reason" placeholder) was
// ruled a cause-erasure regression of the same class CHAOS-4159/#1881
// exists to prevent: a generic label overwriting a specific diagnostic
// cause, just one layer up (the native gate's own denial reason, not a
// planner result's).
func canonicalIncidentFeatureDisabledMessage(reason scheduledsync.FeatureDecisionReason) string {
	return fmt.Sprintf("%s: canonical incident ingestion is disabled (%s)", featureDisabledErrorCategory, reason)
}

// FeatureDisabledRunTransition mirrors feature_denial.py's dataclass of the
// same name.
type FeatureDisabledRunTransition struct {
	FailedUnits  int
	RunningUnits int
	RunTerminal  bool
	// operatorUnitIDs are the units an operator termination's own writes failed.
	operatorUnitIDs []string
}

// syncRunRequiresCanonicalIncidentFeature ports
// canonical_incident_gate.py::sync_run_requires_canonical_incident_feature:
// unit-level dataset scopes take precedence when any units exist (the
// common case once planning has run), falling back to the integration's
// enabled dataset scopes only for a run with no units yet. Provider strings
// are passed through UNMODIFIED, matching Python's `str(provider)` -- any
// normalization is providersync.Capability's job, not this caller's.
func syncRunRequiresCanonicalIncidentFeature(ctx context.Context, tx pgx.Tx, runID, integrationID string) (bool, error) {
	rows, err := tx.Query(ctx, `SELECT provider, dataset_key FROM public.sync_run_units WHERE sync_run_id = $1::uuid`, runID)
	if err != nil {
		return false, ErrReferenceDiscoveryUnavailable
	}
	var unitScopes [][2]string
	for rows.Next() {
		var provider, dataset string
		if err := rows.Scan(&provider, &dataset); err != nil {
			rows.Close()
			return false, ErrReferenceDiscoveryUnavailable
		}
		unitScopes = append(unitScopes, [2]string{provider, dataset})
	}
	if rows.Err() != nil {
		rows.Close()
		return false, ErrReferenceDiscoveryUnavailable
	}
	rows.Close()

	if len(unitScopes) > 0 {
		for _, scope := range unitScopes {
			if datasetScopeRequiresCanonicalIncident(scope[0], scope[1]) {
				return true, nil
			}
		}
		return false, nil
	}

	if integrationID == "" {
		return false, nil
	}
	integrationRows, err := tx.Query(ctx, `
SELECT integrations.provider, integration_datasets.dataset_key
FROM public.integration_datasets
JOIN public.integrations ON integrations.id = integration_datasets.integration_id
WHERE integration_datasets.integration_id = $1::uuid
  AND integration_datasets.is_enabled = true`, integrationID)
	if err != nil {
		return false, ErrReferenceDiscoveryUnavailable
	}
	defer integrationRows.Close()
	for integrationRows.Next() {
		var provider, dataset string
		if err := integrationRows.Scan(&provider, &dataset); err != nil {
			return false, ErrReferenceDiscoveryUnavailable
		}
		if datasetScopeRequiresCanonicalIncident(provider, dataset) {
			return true, nil
		}
	}
	return false, integrationRows.Err()
}

func datasetScopeRequiresCanonicalIncident(provider, dataset string) bool {
	targets, ok := providersyncCapabilityLegacyTargets(provider, dataset)
	if !ok {
		return false
	}
	return scheduledsync.SyncTargetsRequireCanonicalIncident(targets)
}

// terminalizeFeatureDisabledRun is terminalizeRun with the feature_disabled category, the
// reference-discovery and dispatch callers' termination.
func terminalizeFeatureDisabledRun(
	ctx context.Context, tx pgx.Tx, run *finalizeSyncRun, errorText string, now time.Time,
) (FeatureDisabledRunTransition, error) {
	return terminalizeRun(ctx, tx, run, runTermination{errorCategory: featureDisabledErrorCategory}, errorText, now)
}

// runTermination is what one caller of terminalizeRun/terminalizeRunGraph writes: the
// error_category of every unit, run, ledger and observer result. operator marks the operator
// cancel: its unit writes return the ids they changed, a RUNNING unit is failed only while its
// lease is expired unless allowRunning, and the run status is read again under the run lock. The
// feature-disabled callers leave operator false and send the statements they always sent.
type runTermination struct {
	errorCategory string
	operator      bool
	allowRunning  bool
}

// errRunTerminalUnderLock is a termination that found the run already terminal once it held the run lock: a cancel or a
// finalizer committed after the first read. The caller rolls back and writes nothing.
var errRunTerminalUnderLock = errors.New("sync run was terminal under the run lock")

// operatorReturning is appended to an operator termination's unit writes.
const operatorReturning = `
RETURNING id::text`

// returnedUnitIDs runs one unit write that ends in operatorReturning and returns the ids it changed.
func returnedUnitIDs(ctx context.Context, tx pgx.Tx, sql string, args ...any) ([]string, error) {
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// terminalizeRun ports feature_denial.py::terminalize_feature_disabled_run
// verbatim, including its two-phase unit termination: a bulk update for
// units with no active lease (planned/retrying/dispatching), then a
// per-unit, lease-owner-matched update for units that were RUNNING at the
// moment this function READ them -- re-checked against the CURRENT
// lease_owner (including the NULL case, via IS NOT DISTINCT FROM) so a unit
// that finished or was reclaimed in between is never clobbered. Mutates run
// in place (completedUnits/failedUnits/errorText/result, and status/
// completedAt when terminal) the same way Python's ORM-attached `run`
// object is mutated by the SQLAlchemy session -- callers downstream (the
// graph termination) read those fields off the same run value afterward.
func terminalizeRun(
	ctx context.Context, tx pgx.Tx, run *finalizeSyncRun, termination runTermination, errorText string, now time.Time,
) (FeatureDisabledRunTransition, error) {
	resultPayload := map[string]any{"error_category": termination.errorCategory}
	resultJSON, err := json.Marshal(resultPayload)
	if err != nil {
		return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
	}

	// CHAOS-4586 (codex round 11, P1): take the SAME sorted per-bucket
	// advisory locks AuthorizeRun/LeaseRepair.Step/UnreclaimableSweep.Step
	// already take, before this function locks or writes ANY sync_run_units
	// row below. Without this, this function's own bulk UPDATE (two
	// statements further down: a bare `status IN (...)` predicate matching
	// potentially many rows of this run, with no explicit row-lock order --
	// Postgres locks matching rows in whatever order its plan finds them)
	// can deadlock against UnreclaimableSweep.Step's now-deterministic
	// ascending-unit-id lock order (round 4, lockSyncRunUnitsAscending): a
	// nonterminal run with two stale units A<B by id, if this function's own
	// unordered scan happens to visit B before A while the sweep (having
	// locked A first, per its own ascending order) then wants B, is a
	// classic ABBA cycle -- Postgres detects it and aborts one side,
	// stranding either this termination or the sweep's repair until a later
	// retry. This function was never part of the bucket-lock convention the
	// other four bulk/multi-row writers of sync_run_units already follow;
	// acquiring it here, before any row touch, closes that gap the same way
	// for a fifth.
	rows, err := tx.Query(ctx, `
SELECT DISTINCT org_id, provider, cost_class FROM public.sync_run_units
WHERE sync_run_id = $1::uuid AND status IN ('planned', 'retrying', 'dispatching', 'running')`, run.id)
	if err != nil {
		return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
	}
	var buckets []dispatchBucket
	for rows.Next() {
		var bucket dispatchBucket
		if err := rows.Scan(&bucket.orgID, &bucket.provider, &bucket.costClass); err != nil {
			rows.Close()
			return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
		}
		buckets = append(buckets, bucket)
	}
	if rows.Err() != nil {
		rows.Close()
		return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
	}
	rows.Close()
	sort.Slice(buckets, func(left, right int) bool {
		if buckets[left].orgID != buckets[right].orgID {
			return buckets[left].orgID < buckets[right].orgID
		}
		if buckets[left].provider != buckets[right].provider {
			return buckets[left].provider < buckets[right].provider
		}
		return buckets[left].costClass < buckets[right].costClass
	})
	if err := acquireBucketAdvisoryLocks(ctx, tx, buckets); err != nil {
		return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
	}

	type runningLease struct {
		unitID string
		owner  *string
	}
	// The feature-disabled callers send this statement unchanged. An operator termination without
	// allowRunning reads only the running units whose lease has expired.
	keepLiveLeases := termination.operator && !termination.allowRunning
	runningSQL := `
SELECT id::text, lease_owner FROM public.sync_run_units
WHERE sync_run_id = $1::uuid AND status = 'running'`
	runningArgs := []any{run.id}
	if keepLiveLeases {
		runningSQL += `
  AND lease_expires_at IS NOT NULL AND lease_expires_at <= $2`
		runningArgs = append(runningArgs, now)
	}
	rows, err = tx.Query(ctx, runningSQL, runningArgs...)
	if err != nil {
		return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
	}
	var runningLeases []runningLease
	for rows.Next() {
		var lease runningLease
		if err := rows.Scan(&lease.unitID, &lease.owner); err != nil {
			rows.Close()
			return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
		}
		runningLeases = append(runningLeases, lease)
	}
	if rows.Err() != nil {
		rows.Close()
		return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
	}
	rows.Close()

	bulkSQL := `
UPDATE public.sync_run_units
SET status = $2, available_at = NULL, error = $3, result = $4::json,
    lease_owner = NULL, lease_expires_at = NULL, updated_at = $5
WHERE sync_run_id = $1::uuid AND status IN ('planned', 'retrying', 'dispatching')`
	var operatorUnitIDs []string
	if termination.operator {
		if operatorUnitIDs, err = returnedUnitIDs(ctx, tx, bulkSQL+operatorReturning, run.id, syncRunUnitStatusFailed, errorText, resultJSON, now); err != nil {
			return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
		}
	} else if _, err := tx.Exec(ctx, bulkSQL,
		run.id, syncRunUnitStatusFailed, errorText, resultJSON, now); err != nil {
		return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
	}

	leaseSQL := `
UPDATE public.sync_run_units
SET status = $2, available_at = NULL, error = $3, result = $4::json,
    lease_owner = NULL, lease_expires_at = NULL, updated_at = $5
WHERE id = $1::uuid AND sync_run_id = $6::uuid AND status = 'running'
  AND lease_owner IS NOT DISTINCT FROM $7`
	if keepLiveLeases {
		// A same-owner renewal between the read above and this write keeps the unit running.
		leaseSQL += `
  AND lease_expires_at IS NOT NULL AND lease_expires_at <= $5`
	}
	for _, lease := range runningLeases {
		if termination.operator {
			ids, err := returnedUnitIDs(ctx, tx, leaseSQL+operatorReturning, lease.unitID, syncRunUnitStatusFailed, errorText, resultJSON, now,
				run.id, lease.owner)
			if err != nil {
				return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
			}
			operatorUnitIDs = append(operatorUnitIDs, ids...)
			continue
		}
		if _, err := tx.Exec(ctx, leaseSQL,
			lease.unitID, syncRunUnitStatusFailed, errorText, resultJSON, now,
			run.id, lease.owner); err != nil {
			return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
		}
	}

	// CHAOS-4586 (codex round 10, P1): lock the run's sync_runs row BEFORE
	// counting unit statuses below. Without this, a concurrent
	// syncrunrollup.Bump call on this SAME run (providersync's Complete,
	// or any of this package's own denial/exhaustion paths) that commits
	// strictly AFTER this counting read but BEFORE this function's own
	// later `UPDATE sync_runs` can have its fresh, correct
	// completed_units/failed_units silently overwritten by this
	// function's now-stale ones: this write is a bare column assignment,
	// not a compare-and-swap, so whichever transaction commits LAST wins
	// outright regardless of which one started first. This function was
	// documented as "already correct" in the cross-package registry
	// (internal/syncrunrollup/cross_package_registry_test.go) on the
	// strength of it doing a full COUNT(*) recompute every time, which is
	// necessary but not sufficient -- Bump's OWN doc comment already
	// explains why the recompute must also be lock-protected, and this
	// function's separate-query-then-Go-variable shape had neither the
	// lock nor Bump's atomic same-statement subqueries. See
	// syncrunrollup.LockRun's doc comment for the full scenario.
	if err := syncrunrollup.LockRun(ctx, tx, run.id); err != nil {
		return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
	}
	// Every termination reads the run again under the run lock: a run that ended in between (an operator or admin
	// cancel, a finalizer) keeps its own status, category and reason, and the caller rolls back.
	var status string
	if err := tx.QueryRow(ctx, `SELECT status FROM public.sync_runs WHERE id = $1::uuid`, run.id).Scan(&status); err != nil {
		return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
	}
	if terminalSyncRunStatus(status) {
		run.status = status
		return FeatureDisabledRunTransition{}, errRunTerminalUnderLock
	}

	statusRows, err := tx.Query(ctx, `SELECT status FROM public.sync_run_units WHERE sync_run_id = $1::uuid`, run.id)
	if err != nil {
		return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
	}
	var failedUnits, runningUnits, successUnits, totalUnits int
	for statusRows.Next() {
		var status string
		if err := statusRows.Scan(&status); err != nil {
			statusRows.Close()
			return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
		}
		totalUnits++
		switch status {
		case syncRunUnitStatusFailed:
			failedUnits++
		case "running":
			runningUnits++
		case syncRunUnitStatusSuccess:
			successUnits++
		}
	}
	if statusRows.Err() != nil {
		statusRows.Close()
		return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
	}
	statusRows.Close()
	runTerminal := failedUnits+successUnits == totalUnits

	run.failedUnits = failedUnits
	run.completedUnits = successUnits
	run.errorText = &errorText
	run.result = resultPayload

	if runTerminal {
		completedAt := now
		if run.completedAt != nil {
			completedAt = *run.completedAt
		}
		if _, err := tx.Exec(ctx, `
UPDATE public.sync_runs
SET failed_units = $2, completed_units = $3, error = $4, result = `+resultKeepingSkippedDatasets("$5")+`,
    status = $6, completed_at = $7
WHERE id = $1::uuid`,
			run.id, failedUnits, successUnits, errorText, resultJSON, syncRunStatusFailed, completedAt); err != nil {
			return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
		}
		run.status = syncRunStatusFailed
		run.completedAt = &completedAt
	} else {
		if _, err := tx.Exec(ctx, `
UPDATE public.sync_runs
SET failed_units = $2, completed_units = $3, error = $4, result = `+resultKeepingSkippedDatasets("$5")+`
WHERE id = $1::uuid`,
			run.id, failedUnits, successUnits, errorText, resultJSON); err != nil {
			return FeatureDisabledRunTransition{}, ErrReferenceDiscoveryUnavailable
		}
	}
	// CHAOS-4586 (codex round 10): this write just recomputed
	// sync_runs.failed_units/completed_units the same as every other
	// terminal-status path in this package -- tally it under the SAME
	// counter those paths use so a feature-disabled termination is not
	// the one rollup write in the whole codebase telemetry never sees.
	// Callers that own the transaction (Dispatch, the reference-discovery
	// gate) install withRollupBumpTally on ctx and flush it after their
	// own commit succeeds, same as every other path here.
	recordRollupBump(ctx, rollupPathFeatureDisabled)

	return FeatureDisabledRunTransition{
		FailedUnits:     failedUnits,
		RunningUnits:    runningUnits,
		RunTerminal:     runTerminal,
		operatorUnitIDs: operatorUnitIDs,
	}, nil
}

// terminalizeFeatureDisabledGraph ports _terminalize_feature_disabled_graph:
// terminalizes the reference-discovery ledger, marks every pending outbox
// row for this run "dispatched" with the feature_disabled sentinel
// (preserved verbatim by every native upsert's terminal-denial CASE branch
// -- see upsertDiscoveryOutboxWakeup/upsertPostSyncOutboxWakeup), ensures a
// terminally-dispatched finalize_sync_run outbox row exists via the same
// ON CONFLICT (sync_run_id, kind) upsert those functions already use, and
// reuses observeTerminalSyncRun (built for finalize_sync_run, CHAOS-4175
// family 1 -- same package, no export needed) for the BackfillJob/JobRun
// observer updates Python drives through sync_observers_for_terminal_sync_run.
//
// completedAt must be run.completedAt as left by terminalizeFeatureDisabledRun
// (Python: `run.completed_at or datetime.now(...)`, evaluated AFTER that
// call already coalesced it) -- callers must invoke terminalizeFeatureDisabledRun
// first and pass its mutated run through unchanged.
func terminalizeFeatureDisabledGraph(
	ctx context.Context, tx pgx.Tx, run *finalizeSyncRun, errorText string, completedAt time.Time,
) error {
	return terminalizeRunGraph(ctx, tx, run, featureDisabledErrorCategory, errorText, completedAt)
}

// terminalizeRunGraph is terminalizeFeatureDisabledGraph with the category of the ledger and
// observer results given. The outbox rows keep last_error 'feature_disabled' whatever the
// category: ck_sync_dispatch_outbox_dispatched_route_coherence admits a dispatched row with no
// transport only with that value, and the native wakeup upserts keep such a row terminal by it.
func terminalizeRunGraph(
	ctx context.Context, tx pgx.Tx, run *finalizeSyncRun, errorCategory, errorText string, completedAt time.Time,
) error {
	sanitized := sanitizeErrorText(errorText)
	resultJSON, err := json.Marshal(map[string]any{"error_category": errorCategory})
	if err != nil {
		return ErrReferenceDiscoveryUnavailable
	}

	if _, err := tx.Exec(ctx, `
UPDATE public.sync_run_reference_discoveries
SET status = $2, lease_owner = NULL, lease_expires_at = NULL, last_heartbeat_at = $3,
    completed_at = $3, error = $4, result = $5::json, updated_at = $3
WHERE sync_run_id = $1::uuid AND status IN ($6, $7, $8)`,
		run.id, discoveryStatusFailed, completedAt, sanitized, resultJSON,
		discoveryStatusPlanned, discoveryStatusRetrying, discoveryStatusRunning); err != nil {
		return ErrReferenceDiscoveryUnavailable
	}

	if _, err := tx.Exec(ctx, `
UPDATE public.sync_dispatch_outbox
SET status = 'dispatched', dispatched_at = $2, last_error = $3, claim_token = NULL,
    claim_expires_at = NULL, claim_transport = NULL, claim_route_generation = NULL,
    dispatched_transport = NULL, dispatched_route_generation = NULL, transport_job_id = NULL,
    updated_at = $2
WHERE sync_run_id = $1::uuid AND status = 'pending'`,
		run.id, completedAt, featureDisabledErrorCategory); err != nil {
		return ErrReferenceDiscoveryUnavailable
	}

	newID := uuid.New().String()
	if _, err := tx.Exec(ctx, `
INSERT INTO public.sync_dispatch_outbox (
    id, org_id, sync_run_id, kind, status, available_at, attempts,
    dispatched_at, last_error, created_at, updated_at
) VALUES ($1::uuid, $2, $3::uuid, $4, 'dispatched', $5, 0, $5, $6, $5, $5)
ON CONFLICT (sync_run_id, kind) DO UPDATE
SET status = 'dispatched',
    last_error = EXCLUDED.last_error,
    dispatched_at = EXCLUDED.dispatched_at,
    claim_token = NULL,
    claim_expires_at = NULL,
    claim_transport = NULL,
    claim_route_generation = NULL,
    dispatched_transport = NULL,
    dispatched_route_generation = NULL,
    transport_job_id = NULL,
    updated_at = EXCLUDED.updated_at`,
		newID, run.orgID, run.id, outboxKindFinalizeSyncRun, completedAt, featureDisabledErrorCategory); err != nil {
		return ErrReferenceDiscoveryUnavailable
	}

	return observeTerminalSyncRun(ctx, tx, run, completedAt, syncRunStatusFailed, run.completedUnits, run.failedUnits,
		map[string]any{"error_category": errorCategory}, &sanitized)
}

// terminalizeFeatureDisabledPlan ports terminalize_feature_disabled_plan:
// the reference_discovery caller's variant, which REQUIRES the run to have
// gone fully terminal (discovery runs before dispatch, so every unit is
// still a fresh plan with no in-flight dispatched work) and always
// terminalizes the graph immediately after. reason is the
// FeatureDecisionReason CanonicalIncidentDecisionForUpdate produced for the
// denial that triggered this call -- callers must not reuse a message
// computed for a different decision.
func terminalizeFeatureDisabledPlan(
	ctx context.Context, tx pgx.Tx, run *finalizeSyncRun, reason scheduledsync.FeatureDecisionReason, now time.Time,
) (FeatureDisabledRunTransition, error) {
	message := canonicalIncidentFeatureDisabledMessage(reason)
	transition, err := terminalizeFeatureDisabledRun(ctx, tx, run, message, now)
	if err != nil {
		return FeatureDisabledRunTransition{}, err
	}
	if !transition.RunTerminal {
		return transition, ErrFeatureDisabledPlanNotTerminal
	}
	// run.completedAt is guaranteed non-nil here: terminalizeFeatureDisabledRun
	// sets it whenever it returns RunTerminal true.
	if err := terminalizeFeatureDisabledGraph(ctx, tx, run, message, *run.completedAt); err != nil {
		return transition, err
	}
	return transition, nil
}

// armFeatureDisabledFinalize ports _arm_feature_disabled_finalize: a
// best-effort insert of a PENDING finalize_sync_run outbox row for the
// dispatch_sync_run caller's NON-terminal case (some units still running,
// so that run isn't ready to finalize inline the way reference_discovery's
// always-terminal case is). ON CONFLICT (sync_run_id, kind) DO NOTHING
// reproduces Python's begin_nested/IntegrityError/rollback race guard
// without needing to classify the driver error by SQLSTATE: true only when
// this call actually created the row, matching _arm_feature_disabled_finalize's
// bool return exactly. Not yet called from this family -- landing now,
// alongside its terminal sibling, per the "port once, share" instruction,
// ready for dispatch_sync_run to use when that family lands.
func armFeatureDisabledFinalize(ctx context.Context, tx pgx.Tx, orgID, runID string, availableAt time.Time) (bool, error) {
	newID := uuid.New().String()
	tag, err := tx.Exec(ctx, `
INSERT INTO public.sync_dispatch_outbox (id, org_id, sync_run_id, kind, status, available_at, attempts, created_at, updated_at)
VALUES ($1::uuid, $2, $3::uuid, $4, 'pending', $5, 0, $5, $5)
ON CONFLICT (sync_run_id, kind) DO NOTHING`,
		newID, orgID, runID, outboxKindFinalizeSyncRun, availableAt)
	if err != nil {
		return false, ErrReferenceDiscoveryUnavailable
	}
	return tag.RowsAffected() > 0, nil
}
