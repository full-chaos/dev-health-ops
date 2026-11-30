package syncreconciler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// StrandedKindCount is the number of deliveries of one kind that sit at another route generation than the route's,
// with a missing or terminal River job, on a run that is not terminal, and that the route command did not re-arm.
// Only finalize_sync_run and reference_discovery have a re-arm rule; the other kinds are counted only.
type StrandedKindCount struct {
	Kind     string `json:"kind"`
	Stranded int    `json:"stranded"`
}

// GenerationReconcileReport is what a route command prints about the deliveries its generation change left behind.
type GenerationReconcileReport struct {
	Kind             string              `json:"kind"`
	Rearmed          int                 `json:"rearmed"`
	SkippedNotReady  int                 `json:"skipped_not_ready"`
	SkippedLiveJob   int                 `json:"skipped_live_job"`
	SkippedLockedJob int                 `json:"skipped_locked_job"`
	OtherKinds       []StrandedKindCount `json:"other_kinds"`
}

// GenerationReconcileCounter counts what a route command did to deliveries at another generation, by kind and action
// (rearmed, counted_not_rearmed).
const GenerationReconcileCounter = "sync_route_generation_stranded_total"

const referenceDiscoveryKind = "reference_discovery"

const (
	discoveryMissingEvidence  = "reference_discovery_delivery_missing"
	discoveryTerminalEvidence = "reference_discovery_delivery_terminal"
)

// selectOtherGenerationDiscoverySQL selects the reference_discovery deliveries a route command may re-arm: dispatched
// through river at a generation other than the route's, on a route that is river and not paused, no live claim, a run
// that is not terminal, a well-formed job id whose River job is missing or terminal. The queue role cannot read the
// ledger, so the caller asks the coordinator pool whether the ledger is still open.
const selectOtherGenerationDiscoverySQL = `
SELECT outbox.id::text, outbox.sync_run_id::text, outbox.transport_job_id::bigint, job.id IS NOT NULL,
    outbox.dispatched_route_generation, route.generation, outbox.dispatched_at
FROM public.sync_dispatch_outbox AS outbox
JOIN public.sync_runs AS run ON run.id=outbox.sync_run_id
JOIN public.sync_dispatch_transport_routes AS route ON route.kind=outbox.kind
LEFT JOIN %s AS job ON job.id=CASE
    WHEN outbox.transport_job_id ~ '^[1-9][0-9]{0,17}$' THEN outbox.transport_job_id::bigint END
WHERE outbox.kind='reference_discovery'
    AND outbox.status='dispatched'
    AND outbox.last_error IS DISTINCT FROM 'feature_disabled'
    AND outbox.dispatched_transport='river'
    AND outbox.dispatched_route_generation IS DISTINCT FROM route.generation
    AND route.transport='river' AND NOT route.paused
    AND ` + nonterminalSyncRunStatusPredicate + `
    AND outbox.dispatched_at IS NOT NULL
    AND (outbox.claim_expires_at IS NULL OR outbox.claim_expires_at <= $1)
    AND outbox.transport_job_id ~ '^[1-9][0-9]{0,17}$'
    AND (job.id IS NULL OR (job.kind='reference_discovery' AND job.state IN ('completed','discarded','cancelled') AND job.finalized_at IS NOT NULL))
    AND (outbox.dispatched_at, outbox.id) > ($2::timestamptz, $3::uuid)
ORDER BY outbox.dispatched_at,outbox.id
FOR UPDATE OF outbox SKIP LOCKED
LIMIT $4`

// lockOtherGenerationDiscoveryJobSQL re-reads a present job under lock; true means River ended it.
const lockOtherGenerationDiscoveryJobSQL = `
SELECT job.state IN ('completed','discarded','cancelled') AND job.finalized_at IS NOT NULL
FROM %s AS job WHERE job.id=$1 AND job.kind='reference_discovery'
FOR UPDATE SKIP LOCKED`

// openDiscoveryLedgerRunsSQL runs on the coordinator pool: the runs whose discovery ledger is not finished.
const openDiscoveryLedgerRunsSQL = `
SELECT discovery.sync_run_id::text
FROM public.sync_run_reference_discoveries AS discovery
WHERE discovery.sync_run_id = ANY($1::uuid[]) AND discovery.status IN ('planned', 'retrying', 'running')`

// countOtherGenerationStrandedSQL counts, per kind other than finalize_sync_run, the deliveries a generation change
// can strand: dispatched through river at a generation other than the route's, on a route that is river and not
// paused, with a river job that is missing or terminal, on a run that is not terminal.
const countOtherGenerationStrandedSQL = `
SELECT outbox.kind, count(*)
FROM public.sync_dispatch_outbox AS outbox
JOIN public.sync_runs AS run ON run.id=outbox.sync_run_id
JOIN public.sync_dispatch_transport_routes AS route ON route.kind=outbox.kind
LEFT JOIN %s AS job ON job.id=CASE
    WHEN outbox.transport_job_id ~ '^[1-9][0-9]{0,17}$' THEN outbox.transport_job_id::bigint END
WHERE outbox.kind <> 'finalize_sync_run'
    AND outbox.status='dispatched'
    AND outbox.dispatched_transport='river'
    AND outbox.dispatched_route_generation IS DISTINCT FROM route.generation
    AND route.transport='river' AND NOT route.paused
    AND ` + nonterminalSyncRunStatusPredicate + `
    AND (job.id IS NULL OR job.state IN ('completed','discarded','cancelled'))
GROUP BY outbox.kind
ORDER BY outbox.kind`

// countOtherGenerationLiveFinalizeSQL counts the finalize deliveries at another generation that the reconcile must
// not touch because their River job is live (available, pending, retryable, running, scheduled). They are candidates of
// no re-arm, so without this count an operator could not see them.
const countOtherGenerationLiveFinalizeSQL = `
SELECT count(*)
FROM public.sync_dispatch_outbox AS outbox
JOIN public.sync_runs AS run ON run.id=outbox.sync_run_id
JOIN public.sync_dispatch_transport_routes AS route ON route.kind=outbox.kind
JOIN %s AS job ON job.id=CASE
    WHEN outbox.transport_job_id ~ '^[1-9][0-9]{0,17}$' THEN outbox.transport_job_id::bigint END
WHERE outbox.kind='finalize_sync_run'
    AND outbox.status='dispatched'
    AND outbox.dispatched_transport='river'
    AND outbox.dispatched_route_generation IS DISTINCT FROM route.generation
    AND route.transport='river' AND NOT route.paused
    AND ` + nonterminalSyncRunStatusPredicate + `
    AND job.state NOT IN ('completed','discarded','cancelled')`

// ReconcileOtherGenerations is run by the route commands (apply, pause, resume) after they changed a route's
// generation, so the command does not leave deliveries of the old generation behind (chris, CHAOS-9964: "A command
// shouldn't leave garbage around."). For finalize_sync_run it re-arms every delivery dispatched at another generation
// whose River job is missing or completed and whose run is finalize-ready, with the guards and the code of the
// scheduled ready-finalize repair; only the equality of the delivery's generation with the route's is dropped, and
// only here: the scheduled repair keeps it (CHAOS-5462). A live job is never touched. A reference_discovery delivery
// is re-armed when its River job is missing or terminal and its ledger (sync_run_reference_discoveries) is still
// planned, retrying or running; a finished ledger is counted, not re-armed. Deliveries of the other kinds are counted
// and warned about, not re-armed.
func (repair *TerminalDeliveryRepair) ReconcileOtherGenerations(
	ctx context.Context, now time.Time, kind string,
) (GenerationReconcileReport, error) {
	report := GenerationReconcileReport{Kind: kind, OtherKinds: []StrandedKindCount{}}
	if repair == nil || repair.begin == nil || ctx == nil || now.IsZero() {
		return report, ErrInvalidConfiguration
	}
	meter := otel.GetMeterProvider().Meter("github.com/full-chaos/dev-health-ops/internal/syncreconciler")
	counter, counterErr := meter.Int64Counter(GenerationReconcileCounter, metric.WithUnit("{delivery}"),
		metric.WithDescription("deliveries left at another route generation that a route command handled, by kind and action"))
	record := func(kindName, action string, count int) {
		if counterErr == nil && count > 0 {
			counter.Add(ctx, int64(count), metric.WithAttributes(attribute.String("kind", kindName), attribute.String("action", action)))
		}
	}

	if kind == "finalize_sync_run" || kind == referenceDiscoveryKind {
		// The walk is by keyset (dispatched_at, id): a page of deliveries it skips never hides the ones behind it, and
		// every delivery is seen once, so the skip counts add up. There is no pass ceiling. A cancelled context fails the
		// next pass.
		cursor := &finalizeCursor{at: time.Unix(0, 0).UTC(), id: "00000000-0000-0000-0000-000000000000"}
		for {
			pass := repair.reconcileFinalizePass
			if kind == referenceDiscoveryKind {
				pass = repair.reconcileDiscoveryPass
			}
			outcome, err := pass(ctx, now, cursor)
			if err != nil {
				return report, err
			}
			report.Rearmed += outcome.Recovered
			report.SkippedNotReady += outcome.SkippedNotReady
			report.SkippedLiveJob += outcome.SkippedLiveJob
			report.SkippedLockedJob += outcome.SkippedLockedJob
			if outcome.Candidates < maximumStepLimit {
				break
			}
			cursor = &finalizeCursor{at: outcome.LastDispatchedAt, id: outcome.LastID}
		}
		live, err := repair.countOtherGenerationLive(ctx, kind)
		if err != nil {
			return report, err
		}
		report.SkippedLiveJob += live
		record(kind, "rearmed", report.Rearmed)
		record(kind, "skipped_live_job", report.SkippedLiveJob)
		record(kind, "skipped_not_ready", report.SkippedNotReady)
		record(kind, "skipped_locked_job", report.SkippedLockedJob)
		slog.InfoContext(ctx, "syncreconciler.generation_reconcile",
			"kind", kind, "rearmed", report.Rearmed, "skipped_not_ready", report.SkippedNotReady,
			"skipped_live_job", report.SkippedLiveJob, "skipped_locked_job", report.SkippedLockedJob)
	}

	tx, err := repair.begin(ctx)
	if err != nil || tx == nil {
		return report, ErrUnavailable
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rows, err := tx.Query(ctx, repair.otherGenerationCountQuery)
	if err != nil {
		return report, fmt.Errorf("count deliveries at another generation: %w", ErrUnavailable)
	}
	for rows.Next() {
		var count StrandedKindCount
		if err := rows.Scan(&count.Kind, &count.Stranded); err != nil {
			rows.Close()
			return report, fmt.Errorf("count deliveries at another generation: %w", ErrUnavailable)
		}
		report.OtherKinds = append(report.OtherKinds, count)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return report, fmt.Errorf("count deliveries at another generation: %w", ErrUnavailable)
	}
	if err := tx.Commit(ctx); err != nil {
		return report, ErrUnavailable
	}
	for _, count := range report.OtherKinds {
		slog.WarnContext(ctx, "syncreconciler.generation_reconcile_other_kind_not_rearmed",
			"kind", count.Kind, "stranded", count.Stranded)
		record(count.Kind, "counted_not_rearmed", count.Stranded)
	}
	return report, nil
}

func (repair *TerminalDeliveryRepair) reconcileFinalizePass(ctx context.Context, now time.Time, cursor *finalizeCursor) (readyFinalizeOutcome, error) {
	tx, err := repair.begin(ctx)
	if err != nil || tx == nil {
		return readyFinalizeOutcome{}, ErrUnavailable
	}
	defer func() { _ = tx.Rollback(ctx) }()
	outcome, err := repair.repairReadyFinalizersWith(ctx, tx, now.UTC(), maximumStepLimit, repair.otherGenerationQuery, repair.otherGenerationLockSQL, now.UTC(), cursor, true)
	if err != nil {
		return readyFinalizeOutcome{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return readyFinalizeOutcome{}, ErrUnavailable
	}
	return outcome, nil
}

func (repair *TerminalDeliveryRepair) countOtherGenerationLive(ctx context.Context, kind string) (int, error) {
	query := repair.otherGenerationLiveQuery
	if kind == referenceDiscoveryKind {
		query = repair.otherGenerationDiscoveryLiveQuery
	}
	tx, err := repair.begin(ctx)
	if err != nil || tx == nil {
		return 0, ErrUnavailable
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var live int
	if err := tx.QueryRow(ctx, query).Scan(&live); err != nil {
		return 0, fmt.Errorf("count %s deliveries at another generation with a live job: %w", kind, ErrUnavailable)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, ErrUnavailable
	}
	return live, nil
}

var countOtherGenerationLiveDiscoverySQL = replaceOnce(countOtherGenerationLiveFinalizeSQL, "outbox.kind='finalize_sync_run'", "outbox.kind='reference_discovery'")

func (repair *TerminalDeliveryRepair) reconcileDiscoveryPass(ctx context.Context, now time.Time, cursor *finalizeCursor) (readyFinalizeOutcome, error) {
	tx, err := repair.begin(ctx)
	if err != nil || tx == nil {
		return readyFinalizeOutcome{}, ErrUnavailable
	}
	defer func() { _ = tx.Rollback(ctx) }()
	outcome, err := repair.rearmOtherGenerationDiscoveries(ctx, tx, now.UTC(), cursor)
	if err != nil {
		return readyFinalizeOutcome{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return readyFinalizeOutcome{}, ErrUnavailable
	}
	return outcome, nil
}

// rearmOtherGenerationDiscoveries is one page of the reference_discovery re-arm. SkippedNotReady counts the deliveries
// whose ledger is finished: they are not re-armed and stay in the counted_not_rearmed count.
func (repair *TerminalDeliveryRepair) rearmOtherGenerationDiscoveries(
	ctx context.Context, tx pgx.Tx, now time.Time, cursor *finalizeCursor,
) (readyFinalizeOutcome, error) {
	outcome := readyFinalizeOutcome{RemainingBudget: maximumStepLimit}
	rows, err := tx.Query(ctx, repair.otherGenerationDiscoveryQuery, now, cursor.at, cursor.id, maximumStepLimit)
	if err != nil {
		return outcome, repair.readyFinalizeError(ctx, "discovery_candidates", err)
	}
	type candidate struct {
		id, runID string
		jobID     int64
		present   bool
		delivered *int64
		current   int64
		at        time.Time
	}
	var candidates []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.id, &c.runID, &c.jobID, &c.present, &c.delivered, &c.current, &c.at); err != nil {
			rows.Close()
			return outcome, repair.readyFinalizeError(ctx, "discovery_candidate_scan", err)
		}
		candidates = append(candidates, c)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return outcome, repair.readyFinalizeError(ctx, "discovery_candidate_rows", err)
	}
	outcome.Candidates = len(candidates)
	if len(candidates) == 0 {
		return outcome, nil
	}
	last := candidates[len(candidates)-1]
	outcome.LastDispatchedAt, outcome.LastID = last.at, last.id

	runIDs := make([]string, 0, len(candidates))
	for _, c := range candidates {
		runIDs = append(runIDs, c.runID)
	}
	open := make(map[string]bool, len(runIDs))
	ledgerRows, err := repair.coordinator.Query(ctx, openDiscoveryLedgerRunsSQL, runIDs)
	if err != nil {
		return outcome, repair.readyFinalizeError(ctx, "discovery_ledger", err)
	}
	for ledgerRows.Next() {
		var id string
		if err := ledgerRows.Scan(&id); err != nil {
			ledgerRows.Close()
			return outcome, repair.readyFinalizeError(ctx, "discovery_ledger_scan", err)
		}
		open[id] = true
	}
	err = ledgerRows.Err()
	ledgerRows.Close()
	if err != nil {
		return outcome, repair.readyFinalizeError(ctx, "discovery_ledger_rows", err)
	}

	for _, c := range candidates {
		if !open[c.runID] {
			outcome.SkippedNotReady++
			continue
		}
		evidence := discoveryMissingEvidence
		if c.present {
			var ended bool
			err := tx.QueryRow(ctx, repair.otherGenerationDiscoveryLockSQL, c.jobID).Scan(&ended)
			if errors.Is(err, pgx.ErrNoRows) {
				outcome.SkippedLockedJob++
				continue
			}
			if err != nil {
				return outcome, repair.readyFinalizeError(ctx, "discovery_river_lock", err)
			}
			if !ended {
				outcome.SkippedLiveJob++
				continue
			}
			evidence = discoveryTerminalEvidence
		}
		tag, err := tx.Exec(ctx, rearmReadyFinalizeSQL, c.id, now, evidence)
		if err != nil {
			return outcome, repair.readyFinalizeError(ctx, "discovery_rearm", err)
		}
		if tag.RowsAffected() != 1 {
			return outcome, fmt.Errorf("discovery rearm count: %w", ErrUnavailable)
		}
		outcome.Recovered++
		delivered := int64(-1)
		if c.delivered != nil {
			delivered = *c.delivered
		}
		slog.WarnContext(ctx, "syncreconciler.discovery_delivery_other_generation_rearmed",
			"sync_run_id", c.runID, "outbox_id", c.id, "delivered_route_generation", delivered,
			"current_route_generation", c.current, "evidence", evidence)
	}
	return outcome, nil
}
