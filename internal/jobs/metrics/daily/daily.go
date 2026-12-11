// Package daily owns the dormant, ID-only River boundary for daily metrics.
//
// CHAOS-3092 (PR-A): the Python compatibility bridge is GONE. Every
// families.json family -- partition- and finalize-scope alike -- is computed
// natively in Go by a registered executor. There is no HTTP seam left, no
// skip-families negotiation, and nothing for a missing or failing family to
// fall open to: a family with no registered executor, or one that fails at
// runtime, is a loud failure rather than a silent hand-off to Python.
//
// All three kinds deliberately use the registered metrics queue. Celery's
// current all-org fanout is lightweight and uses default, but this dispatcher
// owns durable run/partition publication and must share the same bounded
// ClickHouse-facing queue as its partitions and finalizer.
package daily

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

var (
	ErrInvalidState = errors.New("daily metrics durable state is invalid")
	ErrLeaseLost    = errors.New("daily metrics execution lease was lost")
	ErrLeaseActive  = errors.New("daily metrics execution lease is still active")
	ErrUnavailable  = errors.New("daily metrics dependency is unavailable")
	// ErrZeroRowsWithSourceData means a family's upstream source data existed
	// for a partition's repos+day but its output table had zero rows for that
	// scope (CHAOS-4263). Distinct from a genuinely empty day: the partition
	// must not report success. This is classified Permanent, not Retryable
	// (codex adversarial review, round 2). The original rationale was the
	// Python bridge's execution ledger, which marked the (run, partition,
	// family, generation, scope_digest) identity "succeeded" the moment
	// ComputePartition returned, so a bare retry was answered "skipped"
	// without recomputing anything. CHAOS-3092 (PR-A) deleted that bridge
	// and its ledger. The source can move between attempts (a sync can land
	// rows at any time), so a retry is not certain to write the same nothing.
	// The cause this error exists for -- a family that reads the rows the
	// check counts and writes none -- does repeat on every attempt, because
	// the check reads the source before the families compute and with each
	// family's own predicate (SourceDataChecker). Permanent fails loud and at
	// once for it; recomputation needs a new run/partition identity.
	ErrZeroRowsWithSourceData = errors.New("daily metrics family produced zero rows despite source data")
	// ErrDayAlreadyCovered means a deferred-discovery `metrics daily-start`
	// request (no --repo-id) found an ALREADY-succeeded run for the same
	// (org, day) under a DIFFERENT generation -- a prior scheduled fan-out,
	// post-sync re-drive, or earlier manual trigger. Refused rather than
	// dispatched (CHAOS-5055, codex adversarial review round 2, P1):
	// StartRunTx's (org_id, target_day, generation) uniqueness constraint
	// only makes ONE trigger idempotent against ITS OWN replays -- it does
	// nothing to stop a genuinely DIFFERENT trigger from inserting a second,
	// independent all-repository run for the same org+day, which would
	// recompute and duplicate-write every native daily family (file_hotspots
	// included -- an append-only table with no dedup on replay, see
	// 083_dedup_file_hotspots_windowed_view.sql) a second time. Scoped to the
	// deferred-discovery (all-repository) case only, and to StartManualDailyRun
	// only: this is the operator-facing surface CHAOS-5055 added, not a
	// change to the scheduled fan-out or post-sync triggers' own behavior
	// (which have carried this same cross-generation gap since CHAOS-4263,
	// unrelated to this diff, and are out of this fix's scope -- see the
	// doc comment on StartManualDailyRun).
	ErrDayAlreadyCovered = errors.New("daily metrics day is already covered by a succeeded run")
	// ErrPostBridgeFamilyIncomplete means computePostBridgeNativeFamilies hit
	// a refusal or a partial write for at least one post_bridge family this
	// partition (CHAOS-5190, astra scale review F1). Work uses it to hold the
	// partition out of CompletePartition -- see computePostBridgeNativeFamilies's
	// doc comment for why a post_bridge failure can never fall back to the
	// bridge the way a pre_bridge one can.
	ErrPostBridgeFamilyIncomplete = errors.New("daily metrics post_bridge native family did not complete")
)

// ErrPreBridgeFamilyIncomplete means computeNativeFamilies hit an error --
// ANY error, not only ErrPartialWrite -- for at least one pre_bridge family
// this partition. Work uses it to hold the partition out of
// CompletePartition instead of letting it complete 'succeeded' over a
// silent gap.
//
// CHAOS-5243 (chris, 09-05, "it should fail loudly so we find it"): the
// CHAOS-4276 fail-open-to-Python-bridge path for an ORDINARY (non-partial)
// native refusal is DELETED, not gated behind any per-family opt-in marker.
// The comment this doc comment replaces claimed an ordinary refusal was
// "UNAFFECTED... stays fail-open exactly as before... a safe, correct
// fallback" -- that was true only in the narrow sense that nothing was
// written YET for that family, but it meant a native executor could fail
// silently, forever, with the partition still completing 'succeeded' and
// the only trace being an anonymous counter increment nobody was paged on.
// A native family failing is now ALWAYS loud: this error, a durable
// failure_reason, an ErrorContext log naming the family/error/phase, and
// the partition held 'failed' (re-dispatchable) rather than completing.
//
// History: an EARLIER revision of this error covered ONLY the
// ErrPartialWrite case (CHAOS-5078 codex round 3, astra scale review F1's
// pre_bridge twin -- see lane-ci-required-to-arc's CHAOS-5190/#2276 for the
// post_bridge sibling, same reason-code shape, no code dependency between
// the two PRs). That was never backed by any re-drive code either: neither
// redrive.go nor postgres.go ever inspected PartialWrite, so nothing
// automatic re-drove anything even in the partial-write case -- this error
// is what actually closes that gap, for every native failure now, not just
// partial writes.
var ErrPreBridgeFamilyIncomplete = errors.New("daily metrics pre_bridge native family did not complete")

// ErrRepositoryCapExceeded means live ClickHouse repository discovery
// (MaterializeScheduledFanout) resolved more repositories than
// maxDailyMetricsRepositoriesPerRun for one run (CHAOS-4263, codex
// adversarial review round 3). It wraps ErrInvalidState so existing
// classification call sites (errors.Is(err, ErrInvalidState) -> Permanent)
// need no changes: retrying cannot reduce the discovered repository count,
// so this must fail loud and immediately, exactly like any other invalid
// durable state, never silently truncate to the cap.
var ErrRepositoryCapExceeded = fmt.Errorf("%w: repository count exceeds cap", ErrInvalidState)

// LeaseActiveError reports that the claim target is held by a lease that has
// not expired yet, and carries how long is left on it.
//
// It exists because "I could not take this lease" and "there is nothing to do"
// are not the same answer, even though one conditional UPDATE reports both as
// zero matched rows. A claimant that reports a live lease as success lets the
// job runtime retire the job -- and that job is the only thing that would have
// come back to reclaim the lease once it expired. The lease is bounded but the
// retry budget that could outlive it is not: it is spent in tens of seconds
// against a ten-minute lease, so an orphaned lease strands its run forever, and
// with it every handoff fenced on that run's completion key.
type LeaseActiveError struct {
	RetryAfter time.Duration
}

func (err *LeaseActiveError) Error() string { return ErrLeaseActive.Error() }
func (err *LeaseActiveError) Unwrap() error { return ErrLeaseActive }

// retryClaim maps a failed claim onto the job runtime. A live lease becomes a
// snooze that wakes when the lease expires, which does not consume an attempt,
// so the reclaim path stays reachable however long the holder takes to die.
func retryClaim(err error) error {
	var active *LeaseActiveError
	if errors.As(err, &active) {
		return jobruntime.RetryableAfter(err, active.RetryAfter)
	}
	return jobruntime.Retryable(err)
}

// permanentWithCause marks a permanent failure so the River error row names
// why and the adapter writes one WARN "job failed" line with cause. cause must be
// built from fixed labels only: no identifier, day or driver text.
func permanentWithCause(err error, why jobruntime.Reason, cause string) error {
	return jobruntime.WithReason(jobruntime.Permanent(jobruntime.WithSafeCauseText(err, cause)), why)
}

// scopeMismatchCondition names the first failed check of the run-scope guard
// the three handlers share.
func scopeMismatchCondition(idMatches bool, idMismatch, status string, executionOrganization *string, runOrganization string) string {
	switch {
	case !idMatches:
		return idMismatch
	case status != "running":
		return "run_not_running"
	case executionOrganization == nil:
		return "organization_missing"
	case runOrganization != *executionOrganization:
		return "organization_mismatch"
	}
	return "unknown"
}

// zeroRowSourceFamilies is the closed set of names ZeroRowFamilies
// returns; any other name is logged as "other".
var zeroRowSourceFamilies = map[string]struct{}{"cicd": {}, "deploy": {}, "incident": {}, "testops_risk": {}}

func zeroRowsCause(families []string) string {
	names := make([]string, 0, len(families))
	for _, family := range families {
		if _, ok := zeroRowSourceFamilies[family]; !ok {
			family = "other"
		}
		names = append(names, family)
	}
	slices.Sort(names)
	return "step=source_check zero_rows_with_source_data families=" + strings.Join(slices.Compact(names), ",")
}

// RepositoryID is a ClickHouse repos.id -- the identity space
// daily.RepositoryDiscoverer resolves against (CHAOS-4263, chris's ruling
// 2026-08-25). It is a distinct type from any Postgres integration_sources.id
// (sync_run_units.source_id) so the compiler rejects passing one for the
// other: that exact confusion -- embedding an integration_sources.id where a
// repos.id was expected -- was this ticket's root cause.
type RepositoryID string

type Run struct {
	ID             string
	OrganizationID string
	Generation     string
	Status         string
	// FullOrg is true when the run computes every repository of the
	// organization (no explicit repository list at creation). Only such a run
	// may certify an org-day in the ClickHouse run marker (CHAOS-8710).
	FullOrg bool
	// RepositoryDiscoveryRequired is true only for the fixed daily fan-out
	// generation while it has no durable partitions. A metrics-queue worker owns the
	// ClickHouse read and resolves this state before it can publish a partition.
	RepositoryDiscoveryRequired bool
	// DiscoveredRepoIDs is the UNION of this run's partition scopes -- the
	// set the partitions were actually cut from, read back from
	// daily_metrics_partitions rather than re-derived from a live source.
	//
	// CHAOS-4288, codex r1 on #2235. benchmarking computes ONCE per org/day and
	// picks an anchor partition to do it in. That anchor used to come from a
	// live `min(id)` read of the `repos` table, which is a DIFFERENT set from
	// the one partitions were cut from: a run over a subset of the org's repos,
	// or a repo inserted between discovery and execution, could name an anchor
	// that no partition contains. Every partition then answered "not mine",
	// returned zero rows and SUCCESS, and the org silently got no benchmarking
	// output at all.
	//
	// Choosing the anchor from this field makes anchor-and-partition agreement
	// true BY CONSTRUCTION rather than by two reads happening to agree, which
	// is the invariant that was missing. An empty union means the caller built
	// a Run without partitions and is a bug, not a quiet no-op.
	DiscoveredRepoIDs []RepositoryID
	// TargetDay is the UTC calendar day this run computes metrics for
	// (`daily_metrics_runs.target_day`). CHAOS-4276: a native family
	// executor needs this to scope its own ClickHouse reads/writes -- the
	// compatibility bridge never needed it in Go because the Python side
	// re-derives it from the run id itself.
	TargetDay time.Time
}

// StartRunRequest is the immutable post-sync input for one daily generation.
// Repository IDs are server-owned durable references and are partitioned in
// deterministic order by PostgresStore.
type StartRunRequest struct {
	OrganizationID            string
	TargetDay                 time.Time
	Generation                string
	RepositoryIDs             []RepositoryID
	PrerequisiteCompletionKey string
}

// ScheduledFanoutRequest creates the durable state for the nightly all-org
// fan-out. Repository discovery intentionally happens later in the heavy
// worker: the scheduler owns only the coordinator Postgres transaction and
// must never make a remote ClickHouse read while holding it.
type ScheduledFanoutRequest struct {
	OrganizationID string
	TargetDay      time.Time
	Generation     string
}

type Partition struct {
	ID    string
	RunID string
	// RepoIDs is the partition's repository scope
	// (`daily_metrics_partitions.repo_ids`). CHAOS-4276: a native family
	// executor needs this the same way TargetDay is needed on Run -- the
	// compatibility bridge never surfaced it in Go because Python re-derives
	// it from the partition id.
	RepoIDs []RepositoryID
}

type PartitionClaim struct {
	Partition     Partition
	Token         string
	LeaseDuration time.Duration
}

type FinalizeClaim struct {
	Run           Run
	Token         string
	LeaseDuration time.Duration
}

// Store is the authoritative execution-state boundary. Implementations must
// use bounded leases and fence renew, release, and completion transitions with
// both the current token and a live lease. An expired claimant has lost all
// mutation authority even when no replacement has claimed yet.
type Store interface {
	LoadRun(context.Context, string) (Run, error)
	ClaimDispatch(context.Context, string) (*Run, error)
	DispatchablePartitions(context.Context, string) ([]Partition, error)
	MaterializeScheduledFanout(context.Context, Run, []RepositoryID, Publisher) (bool, error)
	ClaimPartition(context.Context, string) (*PartitionClaim, error)
	RenewPartition(context.Context, PartitionClaim) error
	CompletePartition(context.Context, PartitionClaim, Publisher) error
	ReleasePartition(context.Context, PartitionClaim) error
	// ReleasePartitionWithReason is ReleasePartition plus a bounded
	// failure_reason (CHAOS-4316): status stays 'failed' (silently
	// re-dispatchable, unlike FailPartitionPermanently's 'failed_permanent')
	// -- a liveness kill is not a claim this row can never satisfy, a fresh
	// attempt might simply not hang. reason must be in the same closed
	// vocabulary FailPartitionPermanently validates against.
	ReleasePartitionWithReason(ctx context.Context, claim PartitionClaim, reason string) error
	// FailPartitionPermanently durably terminalizes a partition whose
	// compatibility-bridge ledger row is stuck ambiguous (CHAOS-4319):
	// unlike ReleasePartition (status='failed', silently re-dispatchable),
	// this sets status='failed_permanent' with a bounded reason and is
	// deliberately excluded from DispatchablePartitions's reclaim set, so a
	// partition that can never succeed without a human /repair call stops
	// being retried instead of spinning forever back into the same 409.
	FailPartitionPermanently(ctx context.Context, claim PartitionClaim, reason string) error
	ClaimFinalize(context.Context, string) (*FinalizeClaim, error)
	RenewFinalize(context.Context, FinalizeClaim) error
	CompleteFinalize(context.Context, FinalizeClaim) error
	ReleaseFinalize(context.Context, FinalizeClaim) error
	// FailFinalizePermanently writes the TERMINAL finalize state --
	// status='failed' AND finalization_status='failed' -- on the final River
	// attempt (CHAOS-4290, #2241 confirmation pass).
	//
	// Nothing produced that state for a finalize before this. ReleaseFinalize
	// sets finalization_status='failed' and leaves status='running', which
	// ClaimFinalize treats as CLAIMABLE, so attempt 1 and an exhausted run were
	// indistinguishable forever. The blocked marker keyed on the only state
	// that existed and therefore fired on healthy retryable runs while never
	// seeing a stranded one.
	//
	// Named after FailPartitionPermanently, which is the same shape one layer
	// down: the point at which retrying stops and an operator has to look.
	FailFinalizePermanently(ctx context.Context, claim FinalizeClaim) error
	// PartitionCompletionCounts reports how many of a run's partitions exist
	// (total) and how many have reached status='succeeded' (succeeded),
	// independent of ClaimFinalize's own gating (CHAOS-5194). ClaimFinalize
	// already refuses to hand out a finalize claim until every partition for
	// the run has succeeded (its own `NOT EXISTS (... status <> 'succeeded')`
	// check) -- but a finalize-scope native family must not TRUST that
	// upstream guarantee blindly (the same discipline CHAOS-5141's own
	// repoNamesByID gate follows for a different upstream invariant): this
	// method lets an executor verify the barrier itself, log what it saw, and
	// refuse loudly if the guarantee it depends on ever silently regresses.
	PartitionCompletionCounts(ctx context.Context, runID string) (total int, succeeded int, err error)
}

// RepositoryDiscoverer reads the authoritative repository IDs for one
// organization. It is deliberately called only by the heavy worker after the
// scheduler transaction has committed the daily run and dispatch handoff.
type RepositoryDiscoverer interface {
	RepositoryIDs(context.Context, string) ([]RepositoryID, error)
}

// RepositoriesNotDiscoveredReporter is a discoverer that can say which stored
// rows its discovery cannot reach. It reports through the log and returns
// nothing: the report never changes or fails a run.
type RepositoriesNotDiscoveredReporter interface {
	ReportRepositoriesNotDiscovered(ctx context.Context, organizationID string)
}

// Publisher persists a child handoff. Its production implementation must use
// the checked-in outbox contract rather than inserting a River job directly.
type Publisher interface {
	PublishPartition(context.Context, Run, Partition) error
	PublishFinalizeTx(context.Context, pgx.Tx, Run) error
}

type RunPublisher interface {
	PublishDispatchTx(context.Context, pgx.Tx, Run, string) error
}

// NativeFamilyExecutor computes and writes ONE families.json family's rows
// for a partition natively in Go (CHAOS-4276, originally the per-family
// counterpart to the remaining bridge's per-kind native executors). It
// returns how many rows it wrote so PartitionHandler can report it through
// telemetry without a separate readback.
//
// Every family of one partition is computed inside ONE Work call, so a
// NativeFamilyExecutor is consulted -- and can fail -- PER PARTITION rather
// than once at worker startup. CHAOS-3092 (PR-A) deleted the Python
// compatibility bridge that a runtime failure used to degrade to, and
// CHAOS-5243 had already deleted the fail-open policy that pointed at it:
// a family's runtime failure now holds the whole partition incomplete (see
// computeNativeFamilies and ErrPreBridgeFamilyIncomplete). Construction-time
// refusal is handled one layer up, in internal/workerservice, where it is a
// startup error rather than a silently unregistered family (two families
// have a scoped refusal there, logged and counted: dailyFamilyRefusal).
type NativeFamilyExecutor interface {
	ComputeFamily(ctx context.Context, run Run, partition Partition) (rowsWritten int, err error)
}

// CONTRACT: THE CONTEXT IS BINDING (CHAOS-4290, #2241 r1 Finding 3).
//
// The ctx handed to ComputeFinalizeFamily is the LEASE context. It is
// cancelled the moment lease renewal fails, which means another worker may
// legitimately reclaim this run and start computing the same families. An
// executor MUST pass this ctx to every ClickHouse and Postgres call it makes
// and MUST return promptly once it is cancelled.
//
// An executor that blocks past cancellation is a CONTRACT VIOLATION, not a
// slow executor. runWithLeaseRenewal waits for the work function to return
// before it reports the renewal failure, so a non-cooperative executor keeps
// FinalizeHandler.Work blocked while the lease it lost is held by someone
// else -- the two-writer hazard again, arriving through liveness rather than
// through the skip list.
//
// This cannot be enforced from the caller: Go has no way to interrupt a
// goroutine that will not look at its context. It is enforced by review, by
// the ctx-bound I/O rule above, and by the between-family cancellation check
// in computeNativeFinalizeFamilies, which at least stops the REMAINING
// families from running after the lease is gone.
//
// NativeFinalizeFamilyExecutor computes and writes ONE families.json family
// whose scope is the RUN, not a partition -- the finalize-scope families that
// run once after every partition has landed (CHAOS-4290, ic_finalize being
// the first).
//
// It is a SEPARATE interface from NativeFamilyExecutor rather than the same
// one with a nil Partition. The scopes are genuinely different: a finalize
// family reads back what the partitions wrote, so handing it a partition
// would be meaningless. Keeping them distinct makes registering a
// finalize-scope family on the partition path (or vice versa) a COMPILE
// error instead of a convention nobody enforces.
type NativeFinalizeFamilyExecutor interface {
	ComputeFinalizeFamily(ctx context.Context, run Run) (rowsWritten int, err error)
}

type Dispatcher struct {
	store      Store
	publisher  Publisher
	discoverer RepositoryDiscoverer
	// blockedObserver counts CHAOS-5040 blocked-run marker transitions.
	// Optional: nil is a silent no-op.
	blockedObserver jobruntime.DailyMetricsBlockedRunObserver
	// touchedDrainer starts runs for the pending touched days when a nightly
	// run is dispatched (CHAOS-8846). Optional: nil is no pass.
	touchedDrainer TouchedDaysDrainer
}

func NewDispatcher(store Store, publisher Publisher, discoverer RepositoryDiscoverer) (*Dispatcher, error) {
	if store == nil || publisher == nil || discoverer == nil {
		return nil, ErrUnavailable
	}
	return &Dispatcher{store: store, publisher: publisher, discoverer: discoverer}, nil
}

// SetBlockedRunObserver attaches the CHAOS-5040 blocked-run counters. Nil is
// a silent no-op, matching every other observer here.
func (handler *Dispatcher) SetBlockedRunObserver(observer jobruntime.DailyMetricsBlockedRunObserver) {
	if handler != nil {
		handler.blockedObserver = observer
	}
}

// blockedRunReconciler is the narrow, OPTIONAL capability the dispatch
// fan-out uses to keep the blocked marker current. It is deliberately NOT on
// the Store interface: this is a visibility concern, and putting it there
// would force every implementation -- including the test fakes that have
// nothing to do with it -- to carry a method they never call. The type
// assertion below mirrors how the observers in this package are wired.
type blockedRunReconciler interface {
	ReconcileBlockedRuns(ctx context.Context, orgID string) (BlockedReconcileOutcome, error)
}

// SupportsBlockedRunReconcile reports whether store carries the optional
// blocked-run reconcile capability (CHAOS-5040). It exists so the wiring can
// say so ONCE at construction rather than counting a wiring fact on every
// pass: a store lacking the method is a permanent, deployment-constant
// condition, and a per-pass counter for it would be noise that never changes.
//
// Exported deliberately rather than duplicating the interface at the call
// site: a second copy of the method set in another package is free to drift
// from this one, and the drift would be silent -- the assertion would simply
// stop matching and the reconcile would disable itself with nobody noticing.
// One definition, asked from outside.
func SupportsBlockedRunReconcile(store Store) bool {
	_, ok := store.(blockedRunReconciler)
	return ok
}

// reconcileBlockedRuns keeps this organization's blocked markers in step with
// live partition state. It runs at the END of the fan-out and is FAIL-OPEN by
// construction: the marker exists to make a wedged run visible, and a
// visibility mechanism must never be able to fail the job that computes the
// day's metrics. Every error path here returns without touching the caller's
// result -- the same rule the lease observers in this package follow, for the
// same reason.
//
// This is the periodic tick. The daily fan-out is genuinely scheduled
// (fixed-scheduler entry daily_metrics_fanout, DailyAt(1, 0), per
// organization), whereas the stranded-finalize sweep it might otherwise have
// hung off is NOT periodic -- FindStrandedFinalizeRuns has exactly one
// non-test caller, the workerctl CLI, so hanging this off it would mean a
// wedged run only becomes visible once an operator already went looking,
// which is the situation the marker exists to end.
func (handler *Dispatcher) reconcileBlockedRuns(ctx context.Context, organizationID string) {
	reconciler, ok := handler.store.(blockedRunReconciler)
	if !ok {
		return
	}
	outcome, err := reconciler.ReconcileBlockedRuns(ctx, organizationID)
	if handler.blockedObserver == nil {
		return
	}
	if err != nil {
		// Silent to the JOB, never silent to METRICS. Swallowing the error
		// here is deliberate, but a fail-open path with no counter is
		// indistinguishable from one that is working: "marked" and "cleared"
		// would both sit at zero, which reads exactly like a healthy fleet
		// with nothing wedged.
		_ = handler.blockedObserver.ObserveDailyMetricsBlockedRun("failed", 1)
		return
	}
	// Both are reported every pass, including zeros: a series that
	// disappears when nothing changed cannot be told apart from a reconcile
	// that stopped running.
	_ = handler.blockedObserver.ObserveDailyMetricsBlockedRun("marked", outcome.Marked)
	_ = handler.blockedObserver.ObserveDailyMetricsBlockedRun("cleared", outcome.Cleared)
}

func (handler *Dispatcher) Work(ctx context.Context, execution *jobruntime.Execution[jobruntime.DailyMetricsDispatchArgs]) error {
	if handler == nil || handler.store == nil || handler.publisher == nil || handler.discoverer == nil || execution == nil {
		return jobruntime.Permanent(ErrUnavailable)
	}
	runID := execution.Args.Payload.RunID
	if execution.Envelope.Domain.ID != runID {
		return permanentWithCause(ErrInvalidState, jobruntime.ReasonInvalidState, "step=dispatch_domain_mismatch")
	}
	run, err := handler.store.ClaimDispatch(ctx, runID)
	if err != nil {
		if errors.Is(err, ErrInvalidState) {
			return permanentWithCause(err, jobruntime.ReasonInvalidState, "step=dispatch_claim")
		}
		return jobruntime.Retryable(err)
	}
	if run == nil {
		return nil
	}
	if run.ID != runID || run.Status != "running" || execution.OrganizationID == nil || run.OrganizationID != *execution.OrganizationID {
		condition := scopeMismatchCondition(run.ID == runID, "run_id_mismatch", run.Status, execution.OrganizationID, run.OrganizationID)
		return permanentWithCause(ErrInvalidState, jobruntime.ReasonInvalidState, "step=dispatch_scope condition="+condition)
	}
	// codex review round 3 (P2). This used to run LAST, after the publish loop,
	// on the reasoning that a visibility mechanism must never affect what the job
	// had to do. The ordering was right; placing it after the early returns was
	// not. Every failure path between here and the end -- a publish error, a
	// DispatchablePartitions error, an invalid partition -- returned before the
	// reconcile, so the marker sweep silently stopped running for that
	// organization for as long as those failures lasted.
	//
	// The reasoning error was conflating the run being DISPATCHED with the runs
	// being MARKED. I argued this was benign because a run I would mark has only
	// terminal partitions, so its publish loop cannot fail. True, and irrelevant:
	// the reconcile is ORG-scoped, so a DIFFERENT, already-wedged historical run
	// in the same organization goes unmarked because THIS run's publish failed.
	//
	// A defer covers every exit including the panic path, and keeps the
	// "cannot affect the job's outcome" property: reconcileBlockedRuns is
	// fail-open and returns nothing.
	defer handler.reconcileBlockedRuns(ctx, run.OrganizationID)
	// The floor of the touched-day drain (CHAOS-8846): the nightly run is the
	// one periodic event of every active organization, so a pending day is
	// found again each night without a later sync. A defer for the same reason
	// as the reconcile above: a failed publish of THIS run must not stop the
	// drain of the organization.
	defer handler.drainTouchedDaysAfterDispatch(ctx, *run)
	if run.RepositoryDiscoveryRequired {
		// A run that no attempt materializes keeps no partition and no
		// finalize handoff: on the last attempt, and on a permanent refusal,
		// the run is ended failed (failUnmaterializedRun, dispatch_fail.go).
		repositoryIDs, err := handler.discoverer.RepositoryIDs(ctx, run.OrganizationID)
		if err != nil {
			if lastDispatchAttempt(execution) {
				handler.failUnmaterializedRun(ctx, execution, *run, "dispatch_discovery")
			}
			return jobruntime.Retryable(err)
		}
		if _, err := handler.store.MaterializeScheduledFanout(ctx, *run, repositoryIDs, handler.publisher); err != nil {
			if errors.Is(err, ErrInvalidState) {
				handler.failUnmaterializedRun(ctx, execution, *run, "dispatch_materialize")
				return permanentWithCause(err, jobruntime.ReasonInvalidState, "step=dispatch_materialize")
			}
			if lastDispatchAttempt(execution) {
				handler.failUnmaterializedRun(ctx, execution, *run, "dispatch_materialize")
			}
			return jobruntime.Retryable(err)
		}
		// Once for the discovery this run stored, after it is stored: the
		// report is a scan of the source tables, and a dispatch that is
		// retried before the partitions exist discovers again.
		if reporter, ok := handler.discoverer.(RepositoriesNotDiscoveredReporter); ok {
			reporter.ReportRepositoriesNotDiscovered(ctx, run.OrganizationID)
		}
	}
	partitions, err := handler.store.DispatchablePartitions(ctx, runID)
	if err != nil {
		return jobruntime.Retryable(err)
	}
	for _, partition := range partitions {
		if partition.ID == "" || partition.RunID != runID {
			return permanentWithCause(ErrInvalidState, jobruntime.ReasonInvalidState, "step=dispatch_partition_scope")
		}
		if err := handler.publisher.PublishPartition(ctx, *run, partition); err != nil {
			return jobruntime.Retryable(err)
		}
	}
	return nil
}

type PartitionHandler struct {
	store             Store
	publisher         Publisher
	sourceChecker     SourceDataChecker
	zeroRowsObserver  jobruntime.DailyMetricsZeroRowsObserver
	nativeFamilies    map[string]NativeFamilyExecutor
	nativeFamilyNames []string
	// nativeFamilyDependencies (CHAOS-5078 codex r2 F3) is each pre_bridge
	// native family's DIRECT `after` dependencies, restricted to the
	// registered subset -- see registeredDependencies. computeNativeFamilies
	// uses it to block a family's runtime execution when its dependency
	// already failed or was itself blocked this same pass, so a reader can
	// never run natively against a stale/absent snapshot its writer failed
	// to produce THIS partition.
	nativeFamilyDependencies map[string][]string
	nativeObserver           jobruntime.DailyMetricsNativeFamilyObserver
	nativeFamilyLogger       NativeFamilyRefusalLogger
	nativeFamiliesNow        func() time.Time
	compatRetryObserver      jobruntime.DailyMetricsCompatRetryObserver

	// postBridgeFamilies/postBridgeFamilyNames (CHAOS-4278) are native
	// families that must run AFTER every pre_bridge family of the SAME
	// partition, not before -- see computePostBridgeNativeFamilies's doc
	// comment for why families.json's "pre_bridge" (default) vs
	// "post_bridge" phase exists at all. The phase names are historical:
	// CHAOS-3092 (PR-A) deleted the bridge call the boundary used to sit
	// on, but the ORDERING the two phases encode (a family whose input
	// another family writes in the same partition runs second) is exactly
	// as load-bearing as it was, so the families.json contract keeps them.
	postBridgeFamilies    map[string]NativeFamilyExecutor
	postBridgeFamilyNames []string
}

func NewPartitionHandler(store Store, publisher Publisher) (*PartitionHandler, error) {
	if store == nil || publisher == nil {
		return nil, ErrUnavailable
	}
	return &PartitionHandler{
		store: store, publisher: publisher,
		nativeFamiliesNow: func() time.Time { return time.Now().UTC() },
	}, nil
}

// SetSourceDataChecker wires the optional zero-rows-with-source-data check
// (CHAOS-4263). A nil checker (the default) is a no-op, leaving the
// partition contract exactly as it was before this capability existed.
func (handler *PartitionHandler) SetSourceDataChecker(checker SourceDataChecker) {
	if handler == nil {
		return
	}
	handler.sourceChecker = checker
}

// SetZeroRowsObserver wires the optional telemetry observer for the same
// check. Never gates behavior on its own: a checker with no observer still
// fails the partition, it just fails silently on the metric.
func (handler *PartitionHandler) SetZeroRowsObserver(observer jobruntime.DailyMetricsZeroRowsObserver) {
	if handler == nil {
		return
	}
	handler.zeroRowsObserver = observer
}

// SetNativeFamilies registers the families.json pre_bridge families this
// handler computes natively in Go (CHAOS-4276). CHAOS-3092 (PR-A): there is
// no compatibility path left for an unregistered family to stay on, so a
// nil/empty map means this handler computes NOTHING for a partition. The
// caller (internal/workerservice/daily.go) is what guarantees the map is
// complete: a native executor that cannot be constructed is a startup
// error there, not a silently absent map entry. The exception is a scoped
// refusal (dailyFamilyRefusal in that package): the family is absent from
// the map, and the refusal is logged at ERROR and counted.
func (handler *PartitionHandler) SetNativeFamilies(families map[string]NativeFamilyExecutor) error {
	if handler == nil {
		return nil
	}
	names := make([]string, 0, len(families))
	for name := range families {
		names = append(names, name)
	}
	registry, err := LoadRegistry()
	if err != nil {
		return err
	}
	// CHAOS-4283 PR2: run order comes from families.json's `after` edges, not
	// from sort.Strings. Alphabetical order silently put the readers of
	// work_item_team_attributions ahead of the family that writes it.
	//
	// On error we register NOTHING and return it. That is deliberate on both
	// counts. Registering nothing is fail-SAFE, not fail-open: an unregistered
	// family is computed by the Python compatibility bridge exactly as it was
	// before any native executor existed, which is the same degradation policy
	// a refused executor already follows. What we must never do is fall back to
	// alphabetical -- that produces a plausible order in which a reader
	// precedes its writer, which is the very defect this ordering exists to
	// prevent, reintroduced through the error path.
	ordered, err := FamilyRunOrder(registry, names)
	if err != nil {
		handler.nativeFamilies = nil
		handler.nativeFamilyNames = nil
		handler.nativeFamilyDependencies = nil
		return err
	}
	handler.nativeFamilies = families
	handler.nativeFamilyNames = ordered
	handler.nativeFamilyDependencies = registeredDependencies(registry, names)
	return nil
}

// SetPostBridgeNativeFamilies registers the families.json families that
// declare `"phase":"post_bridge"` (CHAOS-4278) -- native families that must
// run AFTER the compatibility bridge call for the SAME partition, because
// their compute depends on a table the bridge itself writes this partition
// (see computePostBridgeNativeFamilies's doc comment). Mirrors
// SetNativeFamilies exactly (REPLACES its map on every call, sorts names for
// deterministic iteration) -- the only difference is WHEN the dispatcher
// runs these executors, in Work.
func (handler *PartitionHandler) SetPostBridgeNativeFamilies(families map[string]NativeFamilyExecutor) error {
	if handler == nil {
		return nil
	}
	names := make([]string, 0, len(families))
	for name := range families {
		names = append(names, name)
	}
	registry, err := LoadRegistry()
	if err != nil {
		return err
	}
	// post_bridge families get the SAME `after` treatment as pre_bridge ones.
	// Today no post_bridge family depends on another, so the result equals the
	// alphabetical order it replaced -- but leaving this phase on sort.Strings
	// would mean the ordering guarantee silently depended on WHICH phase a
	// family happened to be in, and CHAOS-5078 moves families between phases.
	ordered, err := FamilyRunOrder(registry, names)
	if err != nil {
		handler.postBridgeFamilies = nil
		handler.postBridgeFamilyNames = nil
		return err
	}
	handler.postBridgeFamilies = families
	handler.postBridgeFamilyNames = ordered
	return nil
}

// SetNativeFamilyObserver wires the optional telemetry observer for native
// family computation. Never gates behavior on its own. Shared by both
// pre_bridge (computeNativeFamilies) and post_bridge
// (computePostBridgeNativeFamilies) families -- the observer interface
// carries a family name, not a phase, so one wiring covers both.
func (handler *PartitionHandler) SetNativeFamilyObserver(observer jobruntime.DailyMetricsNativeFamilyObserver) {
	if handler == nil {
		return
	}
	handler.nativeObserver = observer
}

// NativeFamilyRefusalLogger is the narrow logging capability
// computeNativeFamilies/computePostBridgeNativeFamilies need to report a
// per-partition native family error (CHAOS-5139). Before this, a runtime
// refusal was recorded ONLY as an anonymous DailyMetricsNativeFamilyOutcomeRefused
// counter increment -- the wrapped error itself was discarded at the call
// site, so an operator (or an E2E gate reading /metrics) could see a family
// was refused but never learn why, and no CI artifact could ever answer that
// question without a code change (CHAOS-5138's own root cause). *slog.Logger
// satisfies this directly, matching remaining/membership_native.go's
// MembershipLogger shape.
type NativeFamilyRefusalLogger interface {
	Error(msg string, args ...any)
	// Info carries the per-partition "which families ran" summary
	// (CHAOS-3092 PR-A observability gate). *slog.Logger satisfies both
	// methods directly, so production wiring is unchanged.
	Info(msg string, args ...any)
}

// SetNativeFamilyLogger wires optional logging for a native family's
// per-partition refusal. Nil is tolerated everywhere it is read (same
// discipline as SetNativeFamilyObserver) and never gates behavior on its
// own -- this only makes the reason visible.
// Shared by both pre_bridge (computeNativeFamilies) and post_bridge
// (computePostBridgeNativeFamilies) families, same as the observer above.
func (handler *PartitionHandler) SetNativeFamilyLogger(logger NativeFamilyRefusalLogger) {
	if handler == nil {
		return
	}
	handler.nativeFamilyLogger = logger
}

// SetCompatRetryObserver wires the optional telemetry observer counting the
// durable dispositions Work writes when a partition is released 'failed'
// rather than completed (CHAOS-4319, CHAOS-5078, CHAOS-5190). CHAOS-3092
// (PR-A) deleted the compat-bridge dispositions this counter was named
// after -- what remains are the two native-family-incomplete decisions, on
// the SAME counter deliberately, so an operator has one place to look for
// "a partition did not complete and why". Never gates behavior on its own:
// a nil observer (the default) still fails the partition and writes the
// durable record, it just does not also increment the counter.
func (handler *PartitionHandler) SetCompatRetryObserver(observer jobruntime.DailyMetricsCompatRetryObserver) {
	if handler == nil {
		return
	}
	handler.compatRetryObserver = observer
}

// observeCompatRetry is a nil-safe helper (CHAOS-4543) around
// compatRetryObserver.ObserveDailyMetricsCompatRetry -- every
// releasePartitionWithReason branch in Work calls this immediately after,
// mirroring the ambiguous_stuck branch's own inline nil-check + call, so a
// new released-with-reason decision can never be added to one without the
// other (the risk this ticket's own root cause was: a branch existing with
// no accompanying telemetry).
func (handler *PartitionHandler) observeCompatRetry(decision jobruntime.DailyMetricsCompatRetryDecision) {
	if handler.compatRetryObserver != nil {
		_ = handler.compatRetryObserver.ObserveDailyMetricsCompatRetry(decision)
	}
}

// computeNativeFamilies runs every registered pre_bridge native family
// executor for one partition, in the same sorted order SetNativeFamilies
// stored -- deterministic so a failure in one family never makes another
// family's execution depend on Go map iteration order.
//
// FAIL LOUD BY DESIGN (CHAOS-5243, chris: "it should fail loudly so we find
// it" -- supersedes the CHAOS-4276 fail-open ruling for this, pre_bridge,
// phase). A native family's runtime failure IS a partition failure: the
// family is added to `incomplete`, and Work holds the partition out of
// CompletePartition. The original CHAOS-4276 rationale (one family
// degrading to Python must never take the other 22 down with it) traded
// correctness for availability: a family failing silently, forever, with
// the partition still completing 'succeeded' and only an anonymous counter
// incremented, is exactly the failure mode this closes. CHAOS-3092 (PR-A)
// then removed the option entirely -- there is no Python bridge left to
// degrade to at all.
//
// THIS DOES NOT MEAN "RUN ANYWAY" FOR A FAMILY'S OWN DEPENDENTS
// (CHAOS-5078 codex round 2 F3, on the PR that first put
// work_item_attribution into this SAME loop ahead of its three readers): a
// dependency's runtime failure must stop this loop from still calling
// ComputeFamily on the families declaring `after` on it. A reader that ran
// anyway would read the PREVIOUS partition's snapshot (today's write never
// landed) and report success over a stale or absent team-derived output.
// Every family is still attempted exactly once, and a failure blocks only
// that family plus its transitive dependents -- see blockedNativeDependency.
//
// The returned error is non-nil exactly when at least one family did not
// complete this partition -- an outright refusal, a block behind a failed
// dependency's own failure, or a failure AFTER already writing rows
// (ErrPartialWrite). The three are distinguished in the per-family
// telemetry (outcome Refused vs PartialWrite, and the row count reported:
// PartialWrite reports the executor's TRUE count, since zero would
// understate what landed and mislead a re-drive decision), never in whether
// the partition may complete. Work surfaces this error to hold the
// partition 'failed' (re-dispatchable) instead of letting it complete over
// the gap.
func (handler *PartitionHandler) computeNativeFamilies(ctx context.Context, run Run, partition Partition) error {
	if handler == nil || len(handler.nativeFamilyNames) == 0 {
		return nil
	}
	// Families in this pass that derive the same record from the same source
	// rows compute it once; the share ends with this call, so a retried
	// partition always reads afresh. See testopsTestMetricShare.
	ctx = withTestopsTestMetricShare(ctx)
	// incomplete (CHAOS-5078 codex r3, widened by CHAOS-5243) names every
	// family that did not complete this pass -- the partition-level signal
	// Work uses to decide whether to hold the partition out of
	// CompletePartition. Deliberately separate from `blocked`, which is the
	// dependency-propagation set consulted BEFORE a family runs.
	var incomplete []string
	// blocked (CHAOS-5078 codex r2 F3) accumulates every family that did NOT
	// successfully compute this pass -- both an outright ComputeFamily error
	// and a family skipped here because ITS dependency is already in this
	// set. Checked before every family runs, so a failure propagates
	// transitively through the run order for free: work_item_attribution
	// fails -> added here -> work_item_state (after: work_item_attribution)
	// is blocked and added here in turn -> anything declaring `after:
	// work_item_state` would be blocked by IT, without needing to walk the
	// dependency graph more than one edge at a time.
	blocked := make(map[string]struct{}, len(handler.nativeFamilyNames))
	computed := make([]string, 0, len(handler.nativeFamilyNames))
	for _, name := range handler.nativeFamilyNames {
		if !familyInRunScope(run, name) {
			continue
		}
		executor := handler.nativeFamilies[name]
		if executor == nil {
			// CHAOS-3092 (PR-A, r1 finding): a name in nativeFamilyNames
			// with no executor behind it is a HARD FAILURE, not a skip.
			// This branch used to `continue` silently, which was defensible
			// only while the Python compatibility bridge computed whatever
			// this handler did not: the family landed in neither `computed`
			// nor `incomplete`, so the partition completed 'succeeded' with
			// NO writer for it and nothing in the telemetry said so. With
			// the bridge deleted that is the exact silent-success shape
			// this whole change exists to remove, so it is now reported and
			// held exactly like a refusal.
			//
			// SetNativeFamilies makes this unreachable from the current
			// constructor path (it derives nativeFamilyNames from the map
			// it was handed, and internal/workerservice fails worker
			// construction on any executor that could not be built), so
			// this is a defensive invariant rather than a live bug. It is
			// enforced anyway because "unreachable today" is exactly how
			// the pre-bridge fail-open path survived as long as it did.
			if handler.nativeFamilyLogger != nil {
				handler.nativeFamilyLogger.Error(
					"native metrics.daily family has NO registered executor; the "+
						"partition is held incomplete -- nothing would write this "+
						"family's rows, and there is no Python compatibility bridge "+
						"left to fall back to (CHAOS-3092)",
					"family", name,
					"reason", "native_executor_missing",
					"organization_id", run.OrganizationID,
					"target_day", run.TargetDay,
					"partition_id", partition.ID,
					"repo_ids", partition.RepoIDs,
					"run_id", run.ID,
				)
			}
			if handler.nativeObserver != nil {
				_ = handler.nativeObserver.ObserveDailyMetricsNativeFamily(
					name, jobruntime.DailyMetricsNativeFamilyOutcomeRefused, 0, 0,
				)
			}
			// Blocked as well as incomplete: a family with no writer at all
			// is not a trustworthy input, so anything declaring `after` on
			// it must not run natively against a stale snapshot either --
			// the same rule blockedNativeDependency applies to a refusal.
			blocked[name] = struct{}{}
			incomplete = append(incomplete, name)
			continue
		}
		if dependency, isBlocked := handler.blockedNativeDependency(name, blocked); isBlocked {
			// The dependency failed or was itself blocked THIS pass -- the
			// table this family reads may be stale (still holding an
			// earlier partition's snapshot) or entirely unwritten today.
			// Running anyway would report success over that stale or absent
			// input. CHAOS-3092 (PR-A): there is no Python bridge left to
			// recompute either family, so a block is reported exactly like
			// a direct refusal -- it holds the partition incomplete.
			if handler.nativeFamilyLogger != nil {
				handler.nativeFamilyLogger.Error(
					"native metrics.daily family blocked for this partition because its "+
						"declared dependency failed or was blocked; the partition is held "+
						"incomplete for both (CHAOS-5078 codex r2 F3, CHAOS-3092)",
					"family", name,
					"blocked_by", dependency,
					"organization_id", run.OrganizationID,
					"target_day", run.TargetDay,
					"partition_id", partition.ID,
					"repo_ids", partition.RepoIDs,
					"run_id", run.ID,
				)
			}
			if handler.nativeObserver != nil {
				_ = handler.nativeObserver.ObserveDailyMetricsNativeFamily(
					name, jobruntime.DailyMetricsNativeFamilyOutcomeRefused, 0, 0,
				)
			}
			blocked[name] = struct{}{}
			continue
		}
		started := handler.nativeFamiliesNow()
		rows, err := executor.ComputeFamily(ctx, run, partition)
		duration := handler.nativeFamiliesNow().Sub(started)
		if err != nil {
			blocked[name] = struct{}{}
			// CHAOS-5243 (chris, "it should fail loudly so we find it"): EVERY
			// native executor error now holds the partition incomplete -- the
			// CHAOS-4276 fail-open-to-Python-bridge path for an ORDINARY
			// (non-partial) refusal is DELETED, not gated behind a marker. A
			// native family failing silently, forever, with the partition
			// still completing 'succeeded' and only an anonymous counter
			// incremented, is exactly the failure mode this closes.
			//
			// PARTIAL WRITE gets its own outcome/log wording (matches CHAOS-4288
			// / codex r1 on #2235: the rows count reported is the executor's
			// TRUE count, not zero, since zero would understate what landed and
			// mislead the re-drive decision) -- an ordinary refusal reports 0,
			// genuinely nothing written. Both are `incomplete`.
			//
			// Still added to `blocked` above (CHAOS-5078 codex r2 F3): an
			// incomplete family is not a trustworthy result for this
			// partition. A family declaring `after` on it must not run
			// natively either.
			outcome := jobruntime.DailyMetricsNativeFamilyOutcomeRefused
			if errors.Is(err, ErrPartialWrite) {
				outcome = jobruntime.DailyMetricsNativeFamilyOutcomePartialWrite
			} else {
				rows = 0
			}
			incomplete = append(incomplete, name)
			if handler.nativeFamilyLogger != nil {
				handler.nativeFamilyLogger.Error(
					"native metrics.daily family failed for this partition; "+
						"the partition is held incomplete -- there is no Python "+
						"compatibility bridge left to fall back to "+
						"(CHAOS-5243, CHAOS-3092)",
					"family", name,
					"organization_id", run.OrganizationID,
					"target_day", run.TargetDay,
					"partition_id", partition.ID,
					"repo_ids", partition.RepoIDs,
					"run_id", run.ID,
					"rows", rows,
					"phase", "pre_bridge",
					"outcome", outcome,
					"error", err,
				)
			}
			if handler.nativeObserver != nil {
				_ = handler.nativeObserver.ObserveDailyMetricsNativeFamily(name, outcome, rows, duration)
			}
			continue
		}
		computed = append(computed, name)
		if handler.nativeObserver != nil {
			_ = handler.nativeObserver.ObserveDailyMetricsNativeFamily(
				name, jobruntime.DailyMetricsNativeFamilyOutcomeComputed, rows, duration,
			)
		}
	}
	if handler.nativeFamilyLogger != nil {
		// CHAOS-3092 (PR-A) observability gate: with the bridge gone, the
		// per-partition question an operator asks is "which families
		// actually ran here?" -- answered once per partition, at Info, so a
		// silently shrinking family set is visible without correlating
		// per-family counters.
		handler.nativeFamilyLogger.Info(
			"native metrics.daily pre_bridge families computed for this partition",
			"organization_id", run.OrganizationID,
			"target_day", run.TargetDay,
			"partition_id", partition.ID,
			"run_id", run.ID,
			"computed", computed,
			"incomplete", incomplete,
		)
	}
	if len(incomplete) > 0 {
		return fmt.Errorf("%w: %s", ErrPreBridgeFamilyIncomplete, strings.Join(incomplete, ","))
	}
	return nil
}

// blockedNativeDependency reports whether `name` has a registered `after`
// dependency present in `blocked` (already failed, or itself blocked
// transitively earlier in this same pass), and if so, which one -- naming
// ONE culprit is enough for an operator to start looking, and
// nativeFamilyDependencies's declaration order makes the choice
// deterministic run to run.
func (handler *PartitionHandler) blockedNativeDependency(name string, blocked map[string]struct{}) (string, bool) {
	for _, dependency := range handler.nativeFamilyDependencies[name] {
		if _, ok := blocked[dependency]; ok {
			return dependency, true
		}
	}
	return "", false
}

// computePostBridgeNativeFamilies runs every registered POST_BRIDGE native
// family executor for one partition, AFTER every pre_bridge family of that
// same partition has run (see Work). CHAOS-3092 (PR-A): the boundary used
// to be the compatibility bridge call that sat between the two phases; that
// call is deleted, and the phase names are kept only because families.json
// declares them and the ORDERING they encode is unchanged.
//
// # Why a post_bridge phase exists at all (CHAOS-4278)
//
// families.json's `"phase"` field is additive and defaults to `pre_bridge`
// (computeNativeFamilies above) for every family that does not declare it.
// `post_bridge` is for the narrow case of a native family whose OWN
// correctness depends on rows a DIFFERENT family writes during the SAME
// partition run, where the sorted pre-phase walk would read the input first.
// Today that is compounding_risk: it reads repo_metrics_daily, which
// repo_user_commit writes in the same partition, and "compounding_risk" sorts
// before "repo_user_commit". work_item_state was the first user (it read
// attributions a still-Python family wrote); every work-item family is now
// native and pre_bridge with `after` edges (CHAOS-5078), so it no longer needs
// the phase. No bridge call exists: the phase is an ORDERING label only.
//
// Fail-open PER FAMILY, like computeNativeFamilies, for the SAME reason (a
// transient ClickHouse hiccup on one family must never sink every other
// family in the loop) -- but the PARTITION is not fail-open: this executor is
// the only writer of the family, so a failure here means NO rows for this
// family in this partition, exactly as for a pre_bridge family (there is no
// fallback writer for either). A failure increments the SAME
// DailyMetricsNativeFamilyOutcomeRefused telemetry pre_bridge failures use
// (the operator-visible signal for "this partition produced zero rows for
// this family, check why") and, since CHAOS-5139, is also logged via
// nativeFamilyLogger with the wrapped error -- the counter alone could never
// say WHY a family was refused (CHAOS-5138's own root cause).
//
// CHAOS-5190 (astra scale review F1): this used to never return anything to
// Work regardless of outcome, so a partition whose ONLY writer for a family
// just refused (0 rows, no fallback possible) still completed 'succeeded' --
// the doc comment calling this "fail-open" was accurate about the per-family
// LOOP, but the missing return value made the whole PARTITION fail-open too,
// silently, which was never the intent (the comment describing "the
// partition is re-driven" for a partial write was simply false for this
// path -- nothing re-drives a partition marked succeeded). Now returns
// ErrPostBridgeFamilyIncomplete, naming every family that refused or only
// partially wrote, when at least one did -- Work uses this to hold the
// partition at 'failed' (re-dispatchable, see releasePartitionWithReason)
// instead of completing it. The loop itself is UNCHANGED: every family still
// runs regardless of an earlier one's outcome, and a partial write is still
// distinguished from a refusal in the per-family telemetry -- only the
// PARTITION-level disposition is new.
func (handler *PartitionHandler) computePostBridgeNativeFamilies(ctx context.Context, run Run, partition Partition) error {
	if handler == nil || len(handler.postBridgeFamilyNames) == 0 {
		return nil
	}
	var incomplete []string
	for _, name := range handler.postBridgeFamilyNames {
		if !familyInRunScope(run, name) {
			continue
		}
		executor := handler.postBridgeFamilies[name]
		if executor == nil {
			// A nil post_bridge executor means NO writer produces this family's
			// rows for this partition (no fallback writer exists for any
			// family), so it counts as incomplete, not as a silent no-op that
			// would fall straight through to CompletePartition (CHAOS-5190).
			incomplete = append(incomplete, name)
			if handler.nativeFamilyLogger != nil {
				handler.nativeFamilyLogger.Error(
					"native metrics.daily post_bridge family is registered "+
						"with a nil executor; no writer produces this "+
						"family's rows for this partition (CHAOS-5190)",
					"family", name,
					"organization_id", run.OrganizationID,
					"target_day", run.TargetDay,
					"partition_id", partition.ID,
					"repo_ids", partition.RepoIDs,
					"run_id", run.ID,
				)
			}
			if handler.nativeObserver != nil {
				_ = handler.nativeObserver.ObserveDailyMetricsNativeFamily(
					name, jobruntime.DailyMetricsNativeFamilyOutcomeRefused, 0, 0,
				)
			}
			continue
		}
		started := handler.nativeFamiliesNow()
		rows, err := executor.ComputeFamily(ctx, run, partition)
		duration := handler.nativeFamiliesNow().Sub(started)
		outcome := jobruntime.DailyMetricsNativeFamilyOutcomeComputed
		if err != nil {
			// The outcome and the row count must be truthful: reporting
			// "refused, 0 rows" for a family that wrote several thousand before
			// failing tells an operator the opposite of what happened, and the
			// re-drive decision depends on knowing rows landed. So a partial
			// write is distinguished from a refusal in the telemetry.
			if errors.Is(err, ErrPartialWrite) {
				outcome = jobruntime.DailyMetricsNativeFamilyOutcomePartialWrite
				// #2280 r3 (sweep item, same class as computeNativeFamilies'
				// pre_bridge sibling above): the outcome was distinguished
				// correctly, but nothing here ever logged the rich error --
				// which table/step failed, how many rows landed -- leaving an
				// operator with only a counter increment.
				if handler.nativeFamilyLogger != nil {
					handler.nativeFamilyLogger.Error(
						"native metrics.daily post_bridge family partially wrote "+
							"rows before failing for this partition; no fallback "+
							"writer exists for a post_bridge family (CHAOS-5190)",
						"family", name,
						"organization_id", run.OrganizationID,
						"target_day", run.TargetDay,
						"partition_id", partition.ID,
						"repo_ids", partition.RepoIDs,
						"run_id", run.ID,
						"rows", rows,
						"error", err,
					)
				}
			} else {
				rows = 0
				outcome = jobruntime.DailyMetricsNativeFamilyOutcomeRefused
				if handler.nativeFamilyLogger != nil {
					handler.nativeFamilyLogger.Error(
						"native metrics.daily post_bridge family refused for "+
							"this partition; no writer produces this family's "+
							"rows for this partition (CHAOS-5139)",
						"family", name,
						"organization_id", run.OrganizationID,
						"target_day", run.TargetDay,
						"partition_id", partition.ID,
						"repo_ids", partition.RepoIDs,
						"run_id", run.ID,
						"error", err,
					)
				}
			}
			// CHAOS-5190: named regardless of which branch above -- a
			// partial write is still incomplete for THIS partition's
			// purposes (Python was told to skip it; nothing else writes
			// the rest), it is only distinguished from a full refusal in
			// the per-family telemetry above, not in whether the
			// partition may complete.
			incomplete = append(incomplete, name)
		}
		if handler.nativeObserver != nil {
			_ = handler.nativeObserver.ObserveDailyMetricsNativeFamily(name, outcome, rows, duration)
		}
	}
	if len(incomplete) > 0 {
		return fmt.Errorf("%w: %s", ErrPostBridgeFamilyIncomplete, strings.Join(incomplete, ","))
	}
	return nil
}

func (handler *PartitionHandler) Work(ctx context.Context, execution *jobruntime.Execution[jobruntime.DailyMetricsPartitionArgs]) error {
	if handler == nil || handler.store == nil || handler.publisher == nil || execution == nil {
		return jobruntime.Permanent(ErrUnavailable)
	}
	partitionID := execution.Args.Payload.PartitionID
	if execution.Envelope.Domain.ID != partitionID {
		return permanentWithCause(ErrInvalidState, jobruntime.ReasonInvalidState, "step=partition_domain_mismatch")
	}
	claim, err := handler.store.ClaimPartition(ctx, partitionID)
	if err != nil {
		return retryClaim(err)
	}
	if claim == nil {
		return nil
	}
	run, err := handler.store.LoadRun(ctx, claim.Partition.RunID)
	if err != nil {
		if errors.Is(err, ErrInvalidState) {
			failPartitionTerminally(ctx, execution, handler.store, *claim, jobruntime.ReasonInvalidState.String())
			return permanentWithCause(err, jobruntime.ReasonInvalidState, "step=partition_load_run")
		}
		releaseOrExhaust(ctx, execution, handler.store, *claim)
		return jobruntime.Retryable(err)
	}
	if claim.Partition.ID != partitionID || run.Status != "running" || execution.OrganizationID == nil || run.OrganizationID != *execution.OrganizationID {
		if run.Status == "running" {
			failPartitionTerminally(ctx, execution, handler.store, *claim, jobruntime.ReasonInvalidState.String())
		} else {
			// The run already ended: nothing blocks on this partition and the
			// blocked-run marker only reads running runs.
			releasePartition(handler.store, ctx, *claim)
		}
		condition := scopeMismatchCondition(claim.Partition.ID == partitionID, "partition_id_mismatch", run.Status, execution.OrganizationID, run.OrganizationID)
		return permanentWithCause(ErrInvalidState, jobruntime.ReasonInvalidState, "step=partition_scope condition="+condition)
	}
	// The source half of the zero-row check runs BEFORE the families read
	// their source: rows that land later cannot flag a family that never saw
	// them. The incident family reads mapping validity at the same instant.
	asOf := handler.nativeFamiliesNow()
	ctx = withSourceAsOf(ctx, asOf)
	var sourceSnapshot SourceSnapshot
	if handler.sourceChecker != nil {
		snapshot, checkErr := handler.sourceChecker.SourceSnapshot(ctx, partitionID, asOf)
		if checkErr != nil {
			return sourceCheckFailure(ctx, execution, handler.store, *claim, checkErr)
		}
		sourceSnapshot = snapshot
	}
	if err := runWithLeaseRenewal(
		ctx,
		claim.LeaseDuration,
		func(renewCtx context.Context) error {
			return handler.store.RenewPartition(renewCtx, *claim)
		},
		func(workCtx context.Context) error {
			// CHAOS-5078 codex round 3: preBridgeErr is deliberately NOT
			// returned here. A pre_bridge family's failure must not stop the
			// post_bridge phase from having its own normal chance to run --
			// the two phases are independent except for their ordering. It
			// is returned at the end of this closure instead, mirroring how
			// a post_bridge failure is only ever discovered after its own
			// full loop completes.
			preBridgeErr := handler.computeNativeFamilies(workCtx, run, claim.Partition)
			// CHAOS-4278: post_bridge families run only after every
			// pre_bridge family of this partition -- see
			// computePostBridgeNativeFamilies's doc comment for why that
			// ordering is the whole point of the phase. CHAOS-5190: its
			// return value DOES reach Work (it used to be discarded,
			// fail-open at the partition level) -- see the
			// ErrPostBridgeFamilyIncomplete branch below. Checked BEFORE
			// returning preBridgeErr (CHAOS-5078's pre_bridge sibling,
			// merged in from #2246): if a partition somehow hits both a
			// pre_bridge failure AND a post_bridge one in the same run, the
			// post_bridge failure wins arbitrarily -- either order is
			// defensible (downstream only ever branches on ONE of the two
			// mutually-exclusive errors.Is checks below), and there is no
			// shared code path where both are expected to fire together in
			// practice.
			if err := handler.computePostBridgeNativeFamilies(workCtx, run, claim.Partition); err != nil {
				// team-lead ruling (#2276 pre-pass items): the post_bridge
				// error wins arbitrarily below, but a genuinely concurrent
				// pre_bridge failure must not be SILENTLY swallowed just
				// because it lost that precedence -- log it here, before
				// discarding it, so an operator sees BOTH failures rather
				// than only whichever one happened to win the return value.
				if preBridgeErr != nil && handler.nativeFamilyLogger != nil {
					handler.nativeFamilyLogger.Error(
						"daily metrics partition hit BOTH a pre_bridge and a "+
							"post_bridge native family failure in the same run; "+
							"the post_bridge failure is returned (wins arbitrarily, "+
							"see the comment above) and this pre_bridge failure "+
							"would otherwise be swallowed entirely (CHAOS-5190/CHAOS-5078)",
						"organization_id", run.OrganizationID,
						"target_day", run.TargetDay,
						"partition_id", claim.Partition.ID,
						"repo_ids", claim.Partition.RepoIDs,
						"run_id", claim.Partition.RunID,
						"pre_bridge_error", preBridgeErr,
						"post_bridge_error", err,
					)
				}
				return err
			}
			return preBridgeErr
		},
	); err != nil {
		if errors.Is(err, ErrPostBridgeFamilyIncomplete) {
			// CHAOS-5190 (astra scale review F1): a post_bridge family has
			// no fallback writer for this partition -- CHAOS-3092 (PR-A)
			// deleted the Python compatibility bridge, so neither phase has
			// a safety net now. Released 'failed' (re-dispatchable, same
			// safe-replay shape as every other released branch) rather
			// than completed, so a retry can still fill the gap instead of
			// a silently-incomplete partition reading as succeeded. It
			// shares observeCompatRetry's counter (team-lead ruling on codex r2's
			// F1) via its own DailyMetricsCompatRetryDecision value
			// (ReleasedPostBridgeFamilyIncomplete) -- see that constant's
			// doc comment. The durable
			// failure_reason column (written by releasePartitionWithReason
			// below) is this branch's own record; per-family detail already
			// landed via nativeObserver inside computePostBridgeNativeFamilies.
			//
			// codex r2 F1 / shared with #2246's pre_bridge sibling: the
			// release call's own success MUST be checked, not discarded --
			// `_ = releasePartitionWithReason(...)` meant a failed durable
			// write (lease already expired, a transient Postgres error)
			// left this partition stuck 'running' under its old lease,
			// indistinguishable here from the release having actually
			// landed, the exact CHAOS-4319 class of silent loss. The
			// classification stays Retryable either way -- but a
			// failed release is now named explicitly in the returned
			// error's wrapped cause, since nothing else durable records it
			// when the write itself is what failed. Sibling idiom: mirrors
			// the pre_bridge branch's `if releasePartitionWithReason(...)
			// { observeCompatRetry(...) }` shape exactly.
			if terminalAttempt(execution) {
				failPartitionTerminally(ctx, execution, handler.store, *claim, jobruntime.ReasonPostBridgeFamilyIncomplete.String())
				return jobruntime.WithReason(jobruntime.Retryable(err), jobruntime.ReasonPostBridgeFamilyIncomplete)
			}
			if releasePartitionWithReason(handler.store, ctx, *claim, jobruntime.ReasonPostBridgeFamilyIncomplete.String(), handler.nativeFamilyLogger, run) {
				handler.observeCompatRetry(jobruntime.DailyMetricsCompatRetryDecisionReleasedPostBridgeFamilyIncomplete)
				return jobruntime.WithReason(jobruntime.Retryable(err), jobruntime.ReasonPostBridgeFamilyIncomplete)
			}
			return jobruntime.WithReason(
				jobruntime.Retryable(fmt.Errorf("%w (and releasing the partition durably also failed)", err)),
				jobruntime.ReasonPostBridgeFamilyIncomplete,
			)
		}
		if errors.Is(err, ErrPreBridgeFamilyIncomplete) {
			// CHAOS-5078 codex round 3 (astra scale review F1's pre_bridge
			// twin -- see lane-ci-required-to-arc's CHAOS-5190/#2276 for the
			// post_bridge sibling, same shape, no code dependency): a
			// pre_bridge family did not complete this partition. Nothing
			// else produces that family's rows -- CHAOS-3092 (PR-A) deleted
			// the Python compatibility bridge that was once the fallback --
			// so the partition is released 'failed' (re-dispatchable)
			// instead of completed: a retry can still fill the gap rather
			// than a silently-incomplete partition reading as succeeded.
			// Per-family detail (which family, how many rows) already
			// landed via nativeObserver inside computeNativeFamilies.
			//
			// CHAOS-5078 codex confirmation pass (P2): the durable release
			// itself can fail (a transient DB error, or the lease already
			// expired by the time this 5s-detached call runs) -- discarding
			// that outcome with `_ =` left no trace of whether the
			// 'failed'/pre_bridge_family_incomplete row was ever actually
			// persisted, the same class of silent-loss gap CHAOS-4319/
			// CHAOS-4543 closed for the (now deleted) compat-bridge
			// branches. observeCompatRetry fires ONLY when the
			// write is confirmed to have landed, and a failed write wraps
			// the returned error with an explicit note rather than looking
			// identical to a successful release.
			if terminalAttempt(execution) {
				failPartitionTerminally(ctx, execution, handler.store, *claim, jobruntime.ReasonPreBridgeFamilyIncomplete.String())
				return jobruntime.WithReason(jobruntime.Retryable(err), jobruntime.ReasonPreBridgeFamilyIncomplete)
			}
			if releasePartitionWithReason(handler.store, ctx, *claim, jobruntime.ReasonPreBridgeFamilyIncomplete.String(), handler.nativeFamilyLogger, run) {
				handler.observeCompatRetry(jobruntime.DailyMetricsCompatRetryDecisionReleasedPreBridgeFamilyIncomplete)
				return jobruntime.WithReason(jobruntime.Retryable(err), jobruntime.ReasonPreBridgeFamilyIncomplete)
			}
			return jobruntime.WithReason(
				jobruntime.Retryable(fmt.Errorf("%w (durable release-with-reason also failed to persist)", err)),
				jobruntime.ReasonPreBridgeFamilyIncomplete,
			)
		}
		releaseOrExhaust(ctx, execution, handler.store, *claim)
		return jobruntime.Retryable(err)
	}
	if handler.sourceChecker != nil {
		families, checkErr := handler.sourceChecker.ZeroRowFamilies(ctx, sourceSnapshot)
		if checkErr != nil {
			return sourceCheckFailure(ctx, execution, handler.store, *claim, checkErr)
		}
		// A family the run did not compute has no output of this run to judge.
		families = familiesInRunScope(run, families)
		if len(families) > 0 {
			if handler.zeroRowsObserver != nil {
				for _, family := range families {
					_ = handler.zeroRowsObserver.ObserveDailyMetricsFamilyZeroRowsWithSource(family)
				}
			}
			failPartitionTerminally(ctx, execution, handler.store, *claim, jobruntime.ReasonZeroRowsWithSourceData.String())
			return permanentWithCause(ErrZeroRowsWithSourceData, jobruntime.ReasonZeroRowsWithSourceData, zeroRowsCause(families))
		}
	}
	if err := handler.store.CompletePartition(ctx, *claim, handler.publisher); err != nil {
		// The one post-claim exit that used to return without releasing. If the
		// completion failed while the lease was still ours, releasing makes the
		// partition immediately re-claimable instead of parking the retry for the
		// rest of the lease; if the lease was already lost the release is a
		// no-op, and the store records that rather than dropping it.
		releaseOrExhaust(ctx, execution, handler.store, *claim)
		return jobruntime.Retryable(err)
	}
	return nil
}

func sourceCheckFailure(
	ctx context.Context, execution *jobruntime.Execution[jobruntime.DailyMetricsPartitionArgs],
	store Store, claim PartitionClaim, checkErr error,
) error {
	if errors.Is(checkErr, ErrInvalidState) {
		failPartitionTerminally(ctx, execution, store, claim, jobruntime.ReasonInvalidState.String())
		return permanentWithCause(checkErr, jobruntime.ReasonInvalidState, "step=partition_source_check")
	}
	releaseOrExhaust(ctx, execution, store, claim)
	return jobruntime.Retryable(checkErr)
}

type sourceAsOfContextKey struct{}

func withSourceAsOf(ctx context.Context, asOf time.Time) context.Context {
	return context.WithValue(ctx, sourceAsOfContextKey{}, asOf)
}

// sourceAsOf is the instant the partition's source check read at, or fallback
// outside a partition's Work.
func sourceAsOf(ctx context.Context, fallback time.Time) time.Time {
	if asOf, ok := ctx.Value(sourceAsOfContextKey{}).(time.Time); ok {
		return asOf
	}
	return fallback
}

type FinalizeHandler struct {
	store Store
	// nativeFinalizeFamilies mirrors PartitionHandler.nativeFamilies. CHAOS-3092
	// PR-A': there is no more compatibility bridge to fall open to -- every
	// name in pythonRecognisedFinalizeFamilies MUST have a registered,
	// non-nil executor here by the time Work runs, or
	// computeNativeFinalizeFamilies fails the attempt loudly
	// (ErrFinalizeFamilyIncomplete) instead of silently leaving it
	// unwritten.
	nativeFinalizeFamilies map[string]NativeFinalizeFamilyExecutor
	// staleKeyRetractor runs once per run, before the families (see
	// retractStaleKeys).
	staleKeyRetractor         StaleKeyRetractor
	nativeFinalizeFamilyNames []string
	// nativeFinalizeObserver reports each family's outcome. Reuses the
	// PartitionHandler observer rather than declaring a parallel interface:
	// the shape is identical and a second interface would mean two dashboards
	// answering one question.
	nativeFinalizeObserver jobruntime.DailyMetricsNativeFamilyObserver
	// nativeFinalizeNow is injected so the duration a test observes is the one
	// the test controls; nil means time.Now.
	nativeFinalizeNow func() time.Time
	// touchedDrainer starts runs for the pending touched days when a run
	// ends (CHAOS-8846). Optional: nil is no pass.
	touchedDrainer TouchedDaysDrainer
	// orgActivity refreshes the organization's activity projection when a
	// run ends. Optional: nil is no refresh.
	orgActivity OrgActivityRefresher
	// orgActivityTimeoutOverride replaces orgActivityRefreshTimeout in tests.
	orgActivityTimeoutOverride time.Duration
	// refreshFailed counts failed refreshes. It is created, and seeded at 0, when a refresher is attached, so the series
	// exists before the first failure (a series created by its first Add loses that sample in an increase() query).
	refreshFailed metric.Int64Counter
	// coverageCache bumps the organization's cache epoch after a finalize
	// committed (CHAOS-4238). Optional: nil is no bump.
	coverageCache CoverageCacheInvalidator
	// coverageCacheFailed counts failed bumps, seeded at 0 when an invalidator is attached (see refreshFailed).
	coverageCacheFailed metric.Int64Counter
}

// CoverageCacheInvalidator makes every cached filter-scoped view of an
// organization unreachable (internal/cacheinvalidation.OrgCacheInvalidator).
type CoverageCacheInvalidator interface {
	InvalidateOrg(ctx context.Context, orgID string) error
}

// coverageCacheInvalidationTimeout bounds the post-commit Valkey hop: the
// finalize is already committed, so a slow Valkey only frees the worker slot.
const coverageCacheInvalidationTimeout = 5 * time.Second

// CoverageCacheInvalidationFailedLogMessage is the line of a finalize whose epoch bump failed.
const CoverageCacheInvalidationFailedLogMessage = "daily finalize: coverage cache epoch bump failed after commit"

// CoverageCacheInvalidationFailedCounter counts epoch bumps that failed after a finalize committed, the Valkey open
// included. A failure never fails or retries the finalize.
const CoverageCacheInvalidationFailedCounter = "daily_finalize_coverage_cache_bump_failed_total"

// SetCoverageCacheInvalidator attaches the epoch bump that runs after a finalize commits.
func (handler *FinalizeHandler) SetCoverageCacheInvalidator(invalidator CoverageCacheInvalidator) {
	if handler == nil {
		return
	}
	handler.coverageCache = invalidator
	if invalidator == nil {
		return
	}
	meter := otel.GetMeterProvider().Meter("github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily")
	if counter, err := meter.Int64Counter(CoverageCacheInvalidationFailedCounter, metric.WithUnit("{bump}"),
		metric.WithDescription("coverage cache epoch bumps that failed after a daily finalize committed")); err == nil {
		counter.Add(context.Background(), 0)
		handler.coverageCacheFailed = counter
	}
}

// invalidateCoverageCache runs after CompleteFinalize committed. A failure is
// logged and never fails the committed finalize: a retry would find the run
// complete and skip this step anyway.
func (handler *FinalizeHandler) invalidateCoverageCache(ctx context.Context, logger *slog.Logger, run Run) {
	if handler.coverageCache == nil {
		return
	}
	hopCtx, cancel := context.WithTimeout(ctx, coverageCacheInvalidationTimeout)
	defer cancel()
	if err := handler.coverageCache.InvalidateOrg(hopCtx, run.OrganizationID); err != nil {
		if handler.coverageCacheFailed != nil {
			handler.coverageCacheFailed.Add(context.WithoutCancel(ctx), 1)
		}
		logger.Warn(CoverageCacheInvalidationFailedLogMessage,
			"dependency", "valkey",
			"error", err,
			"run_id", run.ID,
			"organization_id", run.OrganizationID,
			"target_day", run.TargetDay.Format("2006-01-02"),
		)
	}
}

// OrgActivityRefresher upserts the row of public.org_activity for one
// organization (internal/orgactivity.Refresher): the projection the auth plane
// reads to choose a login organization. It is the one writer of that table.
type OrgActivityRefresher interface {
	Refresh(ctx context.Context, orgID uuid.UUID) error
	// RefreshMissing writes the rows of up to limit organizations that have none (the first fill, and new organizations).
	RefreshMissing(ctx context.Context, limit int) (written, skipped int, err error)
}

// orgActivityFillBatch bounds the organizations one finalize fills.
const orgActivityFillBatch = 25

// SetOrgActivityRefresher attaches the refresh of the activity projection that
// runs after a finalize completes. A failed refresh never fails the finalize:
// the row keeps its last value and the next finalize writes it again.
func (handler *FinalizeHandler) SetOrgActivityRefresher(refresher OrgActivityRefresher) {
	if handler == nil {
		return
	}
	handler.orgActivity = refresher
	if refresher == nil {
		return
	}
	meter := otel.GetMeterProvider().Meter("github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily")
	if counter, err := meter.Int64Counter(OrgActivityRefreshFailedCounter, metric.WithUnit("{refresh}"),
		metric.WithDescription("org activity projection refreshes that failed, timed out or were skipped after a finalize completed")); err == nil {
		counter.Add(context.Background(), 0)
		handler.refreshFailed = counter
	}
}

// OrgActivityRefreshFailedCounter counts refreshes of the org activity projection that failed, timed out or were
// skipped after a finalize completed. A failure never fails or delays the finalize.
const OrgActivityRefreshFailedCounter = "daily_finalize_org_activity_refresh_failed_total"

// orgActivityRefreshTimeout bounds the whole refresh (the run's organization and the fill of the organizations without
// a row): the finalize is already complete and the drain has started, so the bound only frees the worker slot.
const orgActivityRefreshTimeout = 30 * time.Second

func (handler *FinalizeHandler) orgActivityTimeout() time.Duration {
	if handler.orgActivityTimeoutOverride > 0 {
		return handler.orgActivityTimeoutOverride
	}
	return orgActivityRefreshTimeout
}

func (handler *FinalizeHandler) countOrgActivityRefreshFailed(ctx context.Context) {
	if handler.refreshFailed != nil {
		handler.refreshFailed.Add(context.WithoutCancel(ctx), 1)
	}
}

// refreshOrgActivity refreshes the projection of the run's organization once the run has ended, then fills up to
// orgActivityFillBatch organizations that have no row. It runs after CompleteFinalize and the drain pass, under its
// own timeout, and logs and counts every failure: it cannot fail or delay the finalize.
func (handler *FinalizeHandler) refreshOrgActivity(ctx context.Context, run Run) {
	if handler.orgActivity == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), handler.orgActivityTimeout())
	defer cancel()
	defer func() {
		if recovered := recover(); recovered != nil {
			handler.countOrgActivityRefreshFailed(ctx)
			slog.Default().ErrorContext(ctx, "daily finalize: the org activity refresh panicked",
				"run_id", run.ID, "organization_id", run.OrganizationID)
		}
	}()
	if orgID, err := uuid.Parse(run.OrganizationID); err == nil {
		if err := handler.orgActivity.Refresh(ctx, orgID); err != nil {
			handler.countOrgActivityRefreshFailed(ctx)
			slog.Default().WarnContext(ctx, "daily finalize: the org activity projection was not refreshed",
				"run_id", run.ID, "organization_id", run.OrganizationID, "error", err)
		}
	}
	if _, skipped, err := handler.orgActivity.RefreshMissing(ctx, orgActivityFillBatch); err != nil || skipped > 0 {
		handler.countOrgActivityRefreshFailed(ctx)
		slog.Default().WarnContext(ctx, "daily finalize: organizations without an activity row were not all filled",
			"run_id", run.ID, "skipped", skipped, "error", err)
	}
}

// SetStaleKeyRetractor attaches the run-level retraction of stale team keys
// (RunStaleKeyRetractor). A handler with none skips the step and says so in
// the log of each run: the production worker must attach one.
func (handler *FinalizeHandler) SetStaleKeyRetractor(retractor StaleKeyRetractor) {
	if handler != nil {
		handler.staleKeyRetractor = retractor
	}
}

// HasStaleKeyRetractor reports whether the run-level retraction is attached.
func (handler *FinalizeHandler) HasStaleKeyRetractor() bool {
	return handler != nil && handler.staleKeyRetractor != nil
}

// StaleKeyRetractionSkippedLogMessage is the line of a finalize run that has
// no retractor.
const StaleKeyRetractionSkippedLogMessage = "daily stale team keys retraction skipped: no retractor is attached"

// retractStaleKeys runs the retraction for the run. The claim of a finalize
// carries no repository list, so the union of the run's partitions is read
// from the store. Any failure fails the finalize, which is tried again: a run
// that ended with its stale keys in place would read as a complete day.
func (handler *FinalizeHandler) retractStaleKeys(ctx context.Context, run Run) error {
	if handler.staleKeyRetractor == nil {
		slog.Default().Warn(StaleKeyRetractionSkippedLogMessage,
			"run_id", run.ID, "organization_id", run.OrganizationID,
			"target_day", run.TargetDay.Format("2006-01-02"),
		)
		return nil
	}
	// The scope of the run is read from the store, not taken from the claim:
	// whether the run is of the whole organization decides how far the
	// retraction goes, and a claim does not carry it.
	stored, err := handler.store.LoadRun(ctx, run.ID)
	if err != nil {
		return fmt.Errorf("%w: stale team keys: load the scope of the run: %w", ErrNativeFinalizeFamilyFailed, err)
	}
	run.FullOrg = stored.FullOrg
	if len(run.DiscoveredRepoIDs) == 0 {
		run.DiscoveredRepoIDs = stored.DiscoveredRepoIDs
	}
	if _, err := handler.staleKeyRetractor.RetractStaleKeys(ctx, run); err != nil {
		return fmt.Errorf("%w: stale team keys: %w", ErrNativeFinalizeFamilyFailed, err)
	}
	return nil
}

// zeroPartitionRun reports whether the run has no partition. Only a run of the
// whole organization whose discovery found no repository may reach its finalize
// with none; for any other run it is ErrInvalidState.
func (handler *FinalizeHandler) zeroPartitionRun(ctx context.Context, run Run) (bool, error) {
	total, _, err := handler.store.PartitionCompletionCounts(ctx, run.ID)
	if err != nil {
		return false, fmt.Errorf("%w: count the partitions of the run: %w", ErrNativeFinalizeFamilyFailed, err)
	}
	if total > 0 {
		return false, nil
	}
	stored, err := handler.store.LoadRun(ctx, run.ID)
	if err != nil {
		return false, fmt.Errorf("%w: load the scope of the run: %w", ErrNativeFinalizeFamilyFailed, err)
	}
	if !stored.FullOrg {
		return false, fmt.Errorf("%w: %w", ErrInvalidState, errZeroPartitionRunNotFullOrg)
	}
	return true, nil
}

// emptyRunSkip is the ErrEmptyRunFamilySkipped of one family, with its reason.
type emptyRunSkip struct{ reason string }

func (skip *emptyRunSkip) Error() string {
	return ErrEmptyRunFamilySkipped.Error() + ": " + skip.reason
}
func (skip *emptyRunSkip) Unwrap() error { return ErrEmptyRunFamilySkipped }

func NewFinalizeHandler(store Store) (*FinalizeHandler, error) {
	if store == nil {
		return nil, ErrUnavailable
	}
	return &FinalizeHandler{store: store}, nil
}

// pythonRecognisedFinalizeFamilies is the set of ALL registerable
// finalize-family names. It used to also be duplicated against a live gate
// line in src/dev_health_ops/metrics/job_daily.py's run_daily_metrics_finalize
// (the STRICT SUBSET tracked by the now-deleted pythonGatedFinalizeFamilies) --
// that Python side is gone entirely (CHAOS-3092 PR-A': the compatibility
// bridge's Finalize call, the HTTP executor's Finalize method, and the Python
// finalize half of /internal/worker/daily-metrics/v1/execute are all deleted;
// see this package's own removal history for team_cognitive_load (CHAOS-5141),
// team_complexity (CHAOS-5051), compounding_risk_team (CHAOS-5084),
// benchmarking (CHAOS-4288), and ic_finalize (CHAOS-4290 PR3) -- each deleted
// its Python compute entirely before this bridge-removal PR, so the strict
// subset had already shrunk to empty).
//
// This slice now stays the SOLE authority for two things, both unchanged in
// mechanism: (1) SetNativeFinalizeFamilies validates every registered name
// against it (ErrUnknownFinalizeFamily on a name outside it); (2)
// computeNativeFinalizeFamilies iterates it in this DECLARED order (not a
// lexical sort -- see SetNativeFinalizeFamilies's own doc comment) to decide
// which families get computed before a mid-loop cancellation and which get
// marked refused without running, AND -- CHAOS-3092 PR-A', the new part --
// to detect a recognised family with NO registered executor at all: with no
// bridge left to fall open to, that is now ErrFinalizeFamilyIncomplete, not a
// silent no-op.
var pythonRecognisedFinalizeFamilies = []string{"ic_finalize", TeamCognitiveLoadFamilyName, TeamComplexityFamilyName, BenchmarkingFamilyName, CompoundingRiskTeamFamilyName, WorkItemMeasureCapabilityFamilyName}

// ErrEmptyRunFamilySkipped is what a finalize family returns, with no row
// written, when it keeps its rows of the day on a run of the whole
// organization with no partition. The handler counts it as skipped_empty_run
// and runs the next family. Its message after the colon is the reason.
var ErrEmptyRunFamilySkipped = errors.New("daily: finalize family kept its rows on a run with no repositories")

// ZeroPartitionFamilySkippedLogMessage is the line of a finalize family that
// kept its rows on a run with no partition.
const ZeroPartitionFamilySkippedLogMessage = "daily finalize: family skipped on a run with no repositories"

// errZeroPartitionRunNotFullOrg: a run of some repositories gets its partitions
// in the transaction that creates it, so a finalize of such a run with no
// partition is a defect of the caller.
var errZeroPartitionRunNotFullOrg = errors.New("daily finalize: a run of some repositories has no partition")

// ErrUnknownFinalizeFamily is returned when SetNativeFinalizeFamilies is
// asked to register a name outside pythonRecognisedFinalizeFamilies.
//
// CHAOS-3092 (PR-A'): pythonGatedFinalizeFamilies and the Python
// compatibility bridge it gated are deleted entirely in this change -- by
// the time this PR landed, #2311 (CHAOS-4288) had already emptied that list
// (every recognised family, including benchmarking, had deleted its Python
// compute), so there is no longer any live Python gate line for this file to
// track, and no bridge left for a missing native executor to fall open to.
var ErrUnknownFinalizeFamily = errors.New("daily: finalize family is not a recognised finalize-scope family")

// ErrNativeFinalizeFamilyFailed wraps a native finalize-family executor that
// ran and failed (or partially wrote before failing). FinalizeHandler.Work
// returns it Retryable, which is the whole policy: the run is redriven
// rather than completed.
var ErrNativeFinalizeFamilyFailed = errors.New("daily: native finalize family failed")

// ErrFinalizeFamilyIncomplete (CHAOS-3092 PR-A', ports ErrPostBridgeFamilyIncomplete's
// pattern) means computeNativeFinalizeFamilies found a recognised finalize
// family with no registered executor at all -- distinct from
// ErrNativeFinalizeFamilyFailed, which means an executor ran and failed.
// Before this PR a missing executor silently fell open to the Python
// compatibility bridge; with that bridge deleted, nothing else would ever
// produce this family's rows for this run, so it must fail the attempt
// loudly instead of completing with a family unwritten.
var ErrFinalizeFamilyIncomplete = errors.New("daily metrics finalize family has no registered executor")

// SetNativeFinalizeFamilies registers the finalize-scope families computed
// natively in Go instead of by the Python compatibility bridge. Mirrors
// PartitionHandler.SetNativeFamilies in INTENT (deterministic iteration,
// nothing depending on Go map order) but NOT in mechanism: that one sorts by
// name because its families are independent and order-blind. Finalize
// families are not -- computeNativeFinalizeFamilies below walks
// nativeFinalizeFamilyNames and, on a mid-loop cancellation, marks every name
// from the current loop INDEX onward as refused
// (nativeFinalizeFamilyNames[index:]), so which family comes first decides
// which families get computed before a cancellation and which get marked
// refused without ever running. That is part of the contract, not an
// implementation detail a lexical sort should get to decide, so iteration
// order here is pythonRecognisedFinalizeFamilies' own DECLARED order instead
// -- see TestFinalizeFamiliesIterateInDeclaredOrderNotSortedName, which pins
// it with two families whose sorted and declared orders differ.
//
// IT VALIDATES THE NAMES (CHAOS-4290, #2241 r1 Finding 2). CHAOS-3092 PR-A'
// deleted the Python compatibility bridge these names used to travel to as
// SkipFamilies, so a typo here can no longer produce the old two-writer
// race (native family runs AND the bridge runs, both succeeding, the later
// one winning silently) -- there is no bridge left to run. The validation
// itself stays: pythonRecognisedFinalizeFamilies remains the SOLE authority
// on which names are registerable at all (see its own doc comment above),
// so a name outside it is still a real bug -- now it means a caller is
// registering a family this handler was never told about, which
// computeNativeFinalizeFamilies would otherwise silently accept and
// iterate in an undeclared, unvalidated order.
//
// Registration is the last place a bad name can be caught while a human is
// still watching, so it fails LOUDLY here rather than degrading. It is also
// all-or-nothing: a partial registration would leave the caller believing a
// family is native when it is not.
func (handler *FinalizeHandler) SetNativeFinalizeFamilies(families map[string]NativeFinalizeFamilyExecutor) error {
	if handler == nil {
		return nil
	}
	for name, executor := range families {
		if !slices.Contains(pythonRecognisedFinalizeFamilies, name) {
			return fmt.Errorf("%w: %q (recognised finalize families: %v)",
				ErrUnknownFinalizeFamily, name, pythonRecognisedFinalizeFamilies)
		}
		// A nil executor passed the name check above but would silently vanish
		// in computeNativeFinalizeFamilies (`if executor == nil { continue }`,
		// WITHOUT adding the name to skipFamilies) -- Python's bridge would then
		// compute this family too, exactly the two-writer hazard this function's
		// own name-validation exists to prevent, just reached through a nil
		// value instead of an unrecognised string. Reject it here, at the same
		// "fail loudly, all-or-nothing" boundary as the name check, rather than
		// let it degrade silently three calls later.
		if executor == nil {
			return fmt.Errorf("%w: %q registered with a nil executor", ErrUnknownFinalizeFamily, name)
		}
	}
	names := make([]string, 0, len(families))
	for _, name := range pythonRecognisedFinalizeFamilies {
		if _, registered := families[name]; registered {
			names = append(names, name)
		}
	}
	handler.nativeFinalizeFamilies = families
	handler.nativeFinalizeFamilyNames = names
	return nil
}

// SetNativeFinalizeFamilyObserver attaches the per-family outcome counters.
// Nil is a silent no-op, matching every other observer in this package: a
// handler with no observer still behaves identically.
func (handler *FinalizeHandler) SetNativeFinalizeFamilyObserver(
	observer jobruntime.DailyMetricsNativeFamilyObserver,
) {
	if handler == nil {
		return
	}
	handler.nativeFinalizeObserver = observer
}

func (handler *FinalizeHandler) finalizeNow() time.Time {
	if handler.nativeFinalizeNow != nil {
		return handler.nativeFinalizeNow()
	}
	return time.Now()
}

// observeFinalizeFamily reports one attempt. The observer's own error is
// swallowed deliberately: telemetry that can fail a job is worse than no
// telemetry, and this is the rule every observer in this package follows.
// CHAOS-5151. The observer error used to be discarded outright (`_ =
// ...ObserveDailyMetricsNativeFamily(...)`) -- exercised directly by
// TestFailingNativeFinalizeFamilyIsReportedRefused's telemetry-down fixture,
// which proved Work still succeeds when the observer errors but never checked
// whether that failure left any trace. A family whose outcome telemetry
// silently fails to record is invisible in exactly the same way an
// unregistered family is (see dailyMetricsNativeFamilies' doc comment in
// telemetry_daily_metrics.go): the counter this call was supposed to move never moves, and
// nothing says why. run carries the identifiers (run_id, org_id, target_day)
// this call site has and the observer interface itself does not -- logged
// here, not inside the observer, because only the caller knows which run and
// family this failure belongs to.
func (handler *FinalizeHandler) observeFinalizeFamily(
	run Run, family string, outcome jobruntime.DailyMetricsNativeFamilyOutcome,
	rowsWritten int, started time.Time,
) {
	if handler.nativeFinalizeObserver == nil {
		return
	}
	if err := handler.nativeFinalizeObserver.ObserveDailyMetricsNativeFamily(
		family, outcome, rowsWritten, handler.finalizeNow().Sub(started),
	); err != nil {
		slog.Default().Error("daily finalize telemetry failed",
			"error", err,
			"run_id", run.ID,
			"organization_id", run.OrganizationID,
			"target_day", run.TargetDay.Format("2006-01-02"),
			"family", family,
			"outcome", outcome,
		)
	}
}

// computeNativeFinalizeFamilies runs every RECOGNISED finalize-scope family
// (pythonRecognisedFinalizeFamilies, not merely the registered ones -- see
// below) and returns an error the moment any one of them is incomplete.
//
// NO FAIL-OPEN, AT ALL (CHAOS-4290, #2241 r2 Findings 1 and 2; team-lead's
// ruling). CHAOS-4276's fail-open is correct for partition scope and wrong
// here, and the r1 attempt to make it conditional on rowsWritten was wrong too
// -- for two reasons that only showed up under retry:
//
//  1. rowsWritten answers a per-ATTEMPT question. After a native write and a
//     bridge failure the whole finalize retries; if the next native attempt
//     fails before writing it reports (0, err), and a fail-open predicate reads
//     that as "nothing was written" -- when the PREVIOUS attempt already wrote.
//     Python then overwrites the native generation and the retry succeeds, so
//     nothing surfaces the duplicate writer.
//  2. Keeping a partially-written family skipped but letting the run COMPLETE
//     records success over incomplete output, with nothing to repair it.
//
// So any native error -- before, during or after a write -- fails the attempt.
// The run does not complete, and River's existing attempt machinery redrives
// it; after max attempts the CHAOS-5040 blocked-run marker records it under
// BlockedReasonFinalizeFailed.
//
// CHAOS-3092 (PR-A'): there is no more compatibility bridge for a family to
// fall open to at all, which closes a SECOND, previously-silent gap the ruling
// above did not have to consider: a recognised family with no registered
// executor (handler.nativeFinalizeFamilies[name] == nil) used to be skipped
// by this loop entirely -- it iterated ONLY handler.nativeFinalizeFamilyNames,
// the already-registered subset, so a family missing from registration was
// invisible here and the Python bridge silently covered it. This now iterates
// pythonRecognisedFinalizeFamilies (the FULL set) instead, and a nil executor
// is ErrFinalizeFamilyIncomplete -- the same "fail the attempt, let River
// redrive" treatment as ErrNativeFinalizeFamilyFailed below, just for a
// different root cause (never wired, vs. wired and failed). Ports
// computePostBridgeNativeFamilies' nil-executor-is-incomplete rule
// (CHAOS-5190) to finalize scope, but keeps THIS function's own established
// fail-FAST shape (return on the first incomplete family) rather than that
// function's fail-SLOW "collect every incomplete name, report at the end"
// shape -- deliberately: CHAOS-4290's ruling above already established that a
// finalize attempt stops at the first failure and lets the retry redrive
// everything from scratch, and a missing executor is exactly one more
// reason a family can be incomplete, not a new policy for how failures are
// collected.
//
// THIS REQUIRES THE NATIVE WRITER TO BE IDEMPOTENT: a redrive must land on the
// same keys with a later computed_at so the dedup read supersedes rather than
// accumulates. That is a contract on the executor, pinned by test, not an
// assumption.
//
// The outcome vocabulary still distinguishes the two failure shapes, because
// they mean different things to an operator even though both now redrive:
// partial_write (rows already landed, a redrive may duplicate if the writer is
// not idempotent) versus refused (nothing landed, including a missing
// executor -- there was never anything to write with).
func (handler *FinalizeHandler) computeNativeFinalizeFamilies(ctx context.Context, run Run, noPartitions bool) error {
	if handler == nil {
		return nil
	}
	for index, name := range pythonRecognisedFinalizeFamilies {
		executor := handler.nativeFinalizeFamilies[name]
		if executor == nil {
			handler.observeFinalizeFamily(
				run, name, jobruntime.DailyMetricsNativeFamilyOutcomeRefused, 0, handler.finalizeNow(),
			)
			return fmt.Errorf("%w: %s", ErrFinalizeFamilyIncomplete, name)
		}
		// Between-family cancellation check. Once the lease is lost another
		// worker may already own this run, so continuing to write is the
		// two-writer hazard with extra steps.
		if err := ctx.Err(); err != nil {
			for _, remaining := range pythonRecognisedFinalizeFamilies[index:] {
				handler.observeFinalizeFamily(
					run, remaining, jobruntime.DailyMetricsNativeFamilyOutcomeRefused, 0, handler.finalizeNow(),
				)
			}
			return fmt.Errorf("%w: %s: %w", ErrNativeFinalizeFamilyFailed, name, err)
		}
		started := handler.finalizeNow()
		rowsWritten, err := executor.ComputeFinalizeFamily(ctx, run)
		var skipped *emptyRunSkip
		switch {
		case err == nil:
			handler.observeFinalizeFamily(
				run, name, jobruntime.DailyMetricsNativeFamilyOutcomeComputed, rowsWritten, started,
			)
		case noPartitions && rowsWritten == 0 && errors.As(err, &skipped):
			slog.Default().InfoContext(ctx, ZeroPartitionFamilySkippedLogMessage,
				"run_id", run.ID, "organization_id", run.OrganizationID,
				"target_day", run.TargetDay.Format("2006-01-02"), "family", name, "reason", skipped.reason,
			)
			handler.observeFinalizeFamily(
				run, name, jobruntime.DailyMetricsNativeFamilyOutcomeSkippedEmptyRun, 0, started,
			)
		case rowsWritten > 0:
			handler.observeFinalizeFamily(
				run, name, jobruntime.DailyMetricsNativeFamilyOutcomePartialWrite, rowsWritten, started,
			)
			return fmt.Errorf("%w: %s: %w", ErrNativeFinalizeFamilyFailed, name, err)
		default:
			handler.observeFinalizeFamily(
				run, name, jobruntime.DailyMetricsNativeFamilyOutcomeRefused, 0, started,
			)
			return fmt.Errorf("%w: %s: %w", ErrNativeFinalizeFamilyFailed, name, err)
		}
	}
	return nil
}

func (handler *FinalizeHandler) Work(ctx context.Context, execution *jobruntime.Execution[jobruntime.DailyMetricsFinalizeArgs]) error {
	if handler == nil || handler.store == nil || execution == nil {
		return jobruntime.Permanent(ErrUnavailable)
	}
	runID := execution.Args.Payload.RunID
	if execution.Envelope.Domain.ID != runID {
		return permanentWithCause(ErrInvalidState, jobruntime.ReasonInvalidState, "step=finalize_domain_mismatch")
	}
	claim, err := handler.store.ClaimFinalize(ctx, runID)
	if err != nil {
		return retryClaim(err)
	}
	if claim == nil {
		return nil
	}
	if execution.OrganizationID == nil || claim.Run.ID != runID || claim.Run.Status != "running" || claim.Run.OrganizationID != *execution.OrganizationID {
		// Class-sweep on r2 finding #1 (CHAOS-4290): logged, not discarded --
		// a release failure here leaves the claim's lease live under a run
		// this handler has already decided never to work, which is exactly
		// the kind of silent stranding the blocked-marker sweep exists to
		// catch, just with nothing here to tell it something went wrong.
		if releaseErr := handler.store.ReleaseFinalize(ctx, *claim); releaseErr != nil {
			finalizeExecutionLogger(execution).Error("daily finalize release failed",
				"error", releaseErr,
				"run_id", runID,
				"organization_id", claim.Run.OrganizationID,
				"target_day", claim.Run.TargetDay.Format("2006-01-02"),
			)
		}
		condition := scopeMismatchCondition(claim.Run.ID == runID, "run_id_mismatch", claim.Run.Status, execution.OrganizationID, claim.Run.OrganizationID)
		return permanentWithCause(ErrInvalidState, jobruntime.ReasonInvalidState, "step=finalize_scope condition="+condition)
	}
	if err := runWithLeaseRenewal(
		ctx,
		claim.LeaseDuration,
		func(renewCtx context.Context) error {
			return handler.store.RenewFinalize(renewCtx, *claim)
		},
		func(workCtx context.Context) error {
			// CHAOS-3092 (PR-A'): there is no more compatibility bridge call
			// after this -- every recognised finalize family must be
			// computed here, natively, or computeNativeFinalizeFamilies
			// itself fails the attempt (ErrFinalizeFamilyIncomplete for a
			// family with no registered executor, ErrNativeFinalizeFamilyFailed
			// for one that ran and failed). Inside the lease-renewal
			// callback deliberately: a native family's compute is real work
			// and must hold the lease for its own duration, same as the
			// deleted bridge call used to.
			//
			// The stale team keys of the tables that the partitions of a run
			// share are superseded first, once for the run: every partition
			// is done (ClaimFinalize), and the finalize families read those
			// tables.
			noPartitions, err := handler.zeroPartitionRun(workCtx, claim.Run)
			if err != nil {
				return err
			}
			// A run of the testops window lane owns no finalize measure: the retraction recomputes the work-item tables and
			// the finalize families read the whole organization-day.
			if IsTestopsWindowGeneration(claim.Run.Generation) {
				return nil
			}
			if err := handler.retractStaleKeys(workCtx, claim.Run); err != nil {
				return err
			}
			return handler.computeNativeFinalizeFamilies(workCtx, claim.Run, noPartitions)
		},
	); err != nil {
		// LOG THE UNDERLYING ERROR BEFORE RETURNING (CHAOS-4290, #2243's
		// metrics-executed-proof failure).
		//
		// The retryable error the caller returns is wrapped by the adapter into
		// the fixed string "dev-health job failed [retryable]", and the cause is
		// serialised NOWHERE. On #2243's E2E every finalize job on every run
		// exhausted its four attempts -- 96 starts, 96 discards -- and the only
		// evidence of WHY was 96 identical wrapper strings. A family that fails
		// every attempt on every run must not be that quiet.
		//
		// Logged here rather than left to the adapter because this is the only
		// frame that still has the family scope: which run, which org, which
		// attempt of how many.
		// slog.Default() rather than skipping on a nil logger, following
		// providerunit.go's pattern. `if logger != nil { log }` would make a nil
		// logger produce SILENCE -- reintroducing, in a different place, exactly
		// the defect this block exists to remove.
		finalizeLogger := execution.Logger
		if finalizeLogger == nil {
			finalizeLogger = slog.Default()
		}
		if errors.Is(err, errZeroPartitionRunNotFullOrg) {
			finalizeLogger.Error("daily finalize refused: a run of some repositories has no partition",
				"error", err,
				"run_id", runID,
				"organization_id", claim.Run.OrganizationID,
				"target_day", claim.Run.TargetDay.Format("2006-01-02"),
				"step", "finalize_zero_partitions_not_full_org",
			)
			if releaseErr := releaseFinalize(handler.store, ctx, *claim); releaseErr != nil {
				finalizeLogger.Error("daily finalize release failed",
					"error", releaseErr,
					"run_id", runID,
					"organization_id", claim.Run.OrganizationID,
					"target_day", claim.Run.TargetDay.Format("2006-01-02"),
				)
			}
			return permanentWithCause(err, jobruntime.ReasonInvalidState, "step=finalize_zero_partitions_not_full_org")
		}
		{
			finalizeLogger.Error("daily finalize failed",
				"error", err,
				"run_id", runID,
				"organization_id", claim.Run.OrganizationID,
				"target_day", claim.Run.TargetDay.Format("2006-01-02"),
				"attempt", execution.Attempt,
				"max_attempts", execution.Definition.MaxAttempts,
				"native_families", handler.nativeFinalizeFamilyNames,
				"terminal", execution.Attempt >= execution.Definition.MaxAttempts,
			)
		}
		// FINAL ATTEMPT: write the terminal state rather than releasing for a
		// retry that will never come. River discards after this, and without a
		// terminal write the run sits at status='running',
		// finalization_status='failed' -- byte-identical to attempt 1 -- so
		// nothing downstream can tell a stranded run from a retrying one.
		//
		// Attempt and MaxAttempts come from the adapter's own pair, the same
		// values River acts on, so "final" here means what River means by it
		// rather than a parallel notion maintained beside it.
		if execution.Attempt >= execution.Definition.MaxAttempts {
			// The terminal write's OWN error is logged, not discarded (r2
			// finding #1, CHAOS-4290): a failure here means the run is left at
			// status='running' -- byte-identical to attempt 1, invisible to the
			// blocked-marker sweep -- and silently swallowing it would have made
			// this exactly the "the fix reports success while doing nothing"
			// shape FailFinalizePermanently's own RowsAffected check exists to
			// catch on the write side, just moved one frame up to the caller
			// that never looked.
			if failErr := failFinalizePermanently(handler.store, ctx, *claim); failErr != nil {
				finalizeLogger.Error("daily finalize terminal write failed",
					"error", failErr,
					"run_id", runID,
					"organization_id", claim.Run.OrganizationID,
					"target_day", claim.Run.TargetDay.Format("2006-01-02"),
				)
			} else {
				// The run is failed for good. The pass returns its day to the
				// pending touched days and goes on with the other days.
				handler.drainTouchedDaysAfterEnd(ctx, claim.Run)
			}
			return jobruntime.Retryable(err)
		}
		// Class-sweep on r2 finding #1 (CHAOS-4290): logged, not discarded --
		// same reasoning as the terminal write above, one severity notch down
		// (a lease this fails to release still expires and becomes
		// reclaimable, where a failed terminal write has no other recovery
		// path at all).
		if releaseErr := releaseFinalize(handler.store, ctx, *claim); releaseErr != nil {
			finalizeLogger.Error("daily finalize release failed",
				"error", releaseErr,
				"run_id", runID,
				"organization_id", claim.Run.OrganizationID,
				"target_day", claim.Run.TargetDay.Format("2006-01-02"),
			)
		}
		return jobruntime.Retryable(err)
	}
	if err := handler.store.CompleteFinalize(ctx, *claim); err != nil {
		// Symmetric with the partition layer: this exit claimed and returned
		// retryable without releasing, which is the most likely way the lease
		// behind CHAOS-3991 was orphaned in the first place.
		//
		// err itself is logged here too (r3 finding), not only a subsequent
		// release failure: before this, a CompleteFinalize failure whose
		// release succeeded left NO log at all naming why completion failed --
		// exactly the swallowed-error shape the standing telemetry rule exists
		// to catch, just one call deeper than the release path r2/the
		// class-sweep already covered.
		logger := finalizeExecutionLogger(execution)
		logger.Error("daily finalize completion failed",
			"error", err,
			"run_id", runID,
			"organization_id", claim.Run.OrganizationID,
			"target_day", claim.Run.TargetDay.Format("2006-01-02"),
		)
		// The last attempt has no retry to release for: end the run as the
		// failed-compute arm above does, or it stays 'running' with no job.
		if terminalAttempt(execution) {
			if failErr := failFinalizePermanently(handler.store, ctx, *claim); failErr != nil {
				logger.Error("daily finalize terminal write failed",
					"error", failErr,
					"run_id", runID,
					"organization_id", claim.Run.OrganizationID,
					"target_day", claim.Run.TargetDay.Format("2006-01-02"),
				)
			} else {
				handler.drainTouchedDaysAfterEnd(ctx, claim.Run)
			}
			return jobruntime.Retryable(err)
		}
		if releaseErr := releaseFinalize(handler.store, ctx, *claim); releaseErr != nil {
			logger.Error("daily finalize release failed",
				"error", releaseErr,
				"run_id", runID,
				"organization_id", claim.Run.OrganizationID,
				"target_day", claim.Run.TargetDay.Format("2006-01-02"),
			)
		}
		return jobruntime.Retryable(err)
	}
	handler.invalidateCoverageCache(ctx, finalizeExecutionLogger(execution), claim.Run)
	// The run ended. One more pass of the touched-day drain (CHAOS-8846): the
	// end of a run is what frees the slots of the pass before it, so a backlog
	// drains batch after batch and stops when a pass starts no run.
	handler.drainTouchedDaysAfterEnd(ctx, claim.Run)
	// The completion is written and the drain has started: the activity
	// projection is refreshed last, so it can neither fail nor delay either.
	if !IsTestopsWindowGeneration(claim.Run.Generation) {
		handler.refreshOrgActivity(ctx, claim.Run)
	}
	return nil
}

// finalizeExecutionLogger returns execution's own logger, or slog.Default()
// when none is set. `if logger != nil { log }` would turn a nil logger into
// silence, exactly the defect this file's finalize-failure logging exists to
// remove -- see finalizeLogger's identical fallback above.
func finalizeExecutionLogger(execution *jobruntime.Execution[jobruntime.DailyMetricsFinalizeArgs]) *slog.Logger {
	if execution != nil && execution.Logger != nil {
		return execution.Logger
	}
	return slog.Default()
}

func runWithLeaseRenewal(
	ctx context.Context,
	leaseDuration time.Duration,
	renew func(context.Context) error,
	work func(context.Context) error,
) error {
	if ctx == nil || leaseDuration < 3*time.Millisecond || renew == nil || work == nil {
		return ErrInvalidState
	}
	workCtx, cancelWork := context.WithCancel(ctx)
	defer cancelWork()
	stop := make(chan struct{})
	renewalResult := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(leaseDuration / 3)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				renewalResult <- nil
				return
			case <-ctx.Done():
				cancelWork()
				renewalResult <- ctx.Err()
				return
			case <-ticker.C:
				// BOUNDED (CHAOS-4290, #2241 r3 Finding 1). renew(ctx) used the
				// caller's context, which has no deadline of its own, so a
				// renewal stuck in a network black hole never returned and the
				// work context was never cancelled -- because cancellation
				// happens only on the RESULT of this call.
				//
				// The production lease is 10 minutes and the adapter timeout is
				// 15, so a stalled renewal left the native executor running for
				// up to five minutes past a reclaimable lease. Another worker
				// claims the run, computes the same family, appends another
				// generation, and the dedup read silently takes the later one:
				// the two-writer hazard reached through TIMING rather than
				// through the skip list.
				//
				// The deadline is DERIVED from the lease, never a fresh
				// constant, so the two cannot drift apart. It matches the tick
				// interval: a renewal that cannot finish within one tick has
				// already missed its slot, and waiting longer only shortens the
				// margin before expiry.
				renewCtx, cancelRenew := context.WithTimeout(ctx, leaseDuration/3)
				err := renew(renewCtx)
				cancelRenew()
				if err != nil {
					// A renewal TIMEOUT is a lease loss, not a transient to
					// retry: we no longer know we hold the lease, and continuing
					// to write while another worker may own the run is the exact
					// failure this bound exists to prevent.
					cancelWork()
					renewalResult <- err
					return
				}
			}
		}
	}()
	workErr := work(workCtx)
	close(stop)
	renewalErr := <-renewalResult
	if renewalErr != nil {
		return renewalErr
	}
	return workErr
}

func releasePartition(store Store, ctx context.Context, claim PartitionClaim) {
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = store.ReleasePartition(releaseCtx, claim)
}

// terminalAttempt reports whether River will not run this job again: the same
// attempt pair the adapter acts on (finalize's own final-attempt arm). An unset
// MaxAttempts is never the last attempt.
func terminalAttempt[Args jobruntime.ContractArgs](execution *jobruntime.Execution[Args]) bool {
	return execution.Definition.MaxAttempts > 0 && execution.Attempt >= execution.Definition.MaxAttempts
}

// releaseOrExhaust ends a claimed partition after a retryable error. Before the
// last attempt the row is released 'failed' for the retry to claim. On the last
// attempt there is no retry: only a live River job of the partition ever claims
// a 'failed' row (the dispatch key is per run, the partition key is permanent),
// so the row is written failed_permanent, where the blocked-run marker sees it.
func releaseOrExhaust(
	ctx context.Context, execution *jobruntime.Execution[jobruntime.DailyMetricsPartitionArgs],
	store Store, claim PartitionClaim,
) {
	if terminalAttempt(execution) {
		failPartitionTerminally(ctx, execution, store, claim, reasonAttemptsExhausted)
		return
	}
	releasePartition(store, ctx, claim)
}

// reasonAttemptsExhausted and reasonTerminalUnclassified are the partition
// failure reasons that are not a jobruntime.Reason: a retryable error that spent
// its last attempt, and a terminal exit that named no reason.
const (
	reasonAttemptsExhausted    = "attempts_exhausted"
	reasonTerminalUnclassified = "terminal_unclassified"
)

// failPartitionTerminally writes a claimed partition failed_permanent with a
// bounded reason ("" becomes terminal_unclassified, never an unbounded or empty
// value). If the write finds the lease gone, another holder owns the row: the
// attempt neither releases it nor retries the write, it logs one WARN.
func failPartitionTerminally(
	ctx context.Context, execution *jobruntime.Execution[jobruntime.DailyMetricsPartitionArgs],
	store Store, claim PartitionClaim, reason string,
) {
	if reason == "" {
		reason = reasonTerminalUnclassified
	}
	terminalCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	err := store.FailPartitionPermanently(terminalCtx, claim, reason)
	if err == nil {
		return
	}
	logger := execution.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.Warn("daily partition terminal write did not land",
		"error", err,
		"partition_id", claim.Partition.ID,
		"run_id", claim.Partition.RunID,
		"reason", reason,
		"attempt", execution.Attempt,
		"max_attempts", execution.Definition.MaxAttempts,
	)
}

// releasePartitionWithReason mirrors releasePartition's own-context
// detachment, additionally persisting the bounded failure_reason (CHAOS-4316)
// in the SAME atomic write as the status transition -- a failed call here
// means the row was not transitioned at all (e.g. the lease already expired
// out from under this attempt), exactly releasePartition's existing
// best-effort failure semantics, not a partial write missing only the reason.
//
// Returns whether the durable write actually landed (codex review,
// CHAOS-4543): callers that also observe a released_* telemetry decision
// must gate that observation on this -- an unconditional observe would
// report a durable disposition ("this reason was persisted") even when the
// row was never transitioned at all, exactly the kind of telemetry/reality
// mismatch this ticket's own diagnosis had to work around (failure_reason
// silently NULL despite a classified failure).
//
// CHAOS-5078 codex confirmation pass: logs the underlying store error
// before returning false, covering every call site below in one place.
// Before this, a durable release-with-reason failure was invisible at this
// function's own boundary -- every caller only ever saw a bare bool, so
// none of them (including the five call sites that predate this fix) could
// distinguish "release failed, here is why" from "release failed" with no
// further trace beyond the eventual, silent lease-reclaim path. logger is
// optional (nil is a no-op, same discipline as nativeFamilyLogger
// elsewhere) -- absence of a logger must never change return behavior.
func releasePartitionWithReason(
	store Store, ctx context.Context, claim PartitionClaim, reason string,
	logger NativeFamilyRefusalLogger, run Run,
) bool {
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := store.ReleasePartitionWithReason(releaseCtx, claim, reason); err != nil {
		if logger != nil {
			logger.Error(
				"daily metrics partition release-with-reason failed; the durable "+
					"failure_reason may not have been persisted",
				"organization_id", run.OrganizationID,
				"target_day", run.TargetDay,
				"partition_id", claim.Partition.ID,
				"repo_ids", claim.Partition.RepoIDs,
				"run_id", claim.Partition.RunID,
				"reason", reason,
				"error", err,
			)
		}
		return false
	}
	return true
}

// releaseFinalize returns the store's own error (r2 finding #1's class,
// CHAOS-4290) instead of discarding it, matching failFinalizePermanently
// below: a caller that already decided this claim's work is over is the last
// frame with the identifiers to explain why a release failed, if it does.
func releaseFinalize(store Store, ctx context.Context, claim FinalizeClaim) error {
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return store.ReleaseFinalize(releaseCtx, claim)
}

// failFinalizePermanently writes the terminal state on a context detached from
// the failing one, exactly as releaseFinalize does: the work context may already
// be cancelled, and a terminal write that silently did not happen is the whole
// defect this fixes.
//
// Returns the store's own error (r2 finding #1, CHAOS-4290) instead of
// discarding it: this is the LAST write in the finalize failure path -- unlike
// releaseFinalize, whose failure a River-driven redrive or lease expiry can
// still recover from, a terminal write that fails here has no other
// mechanism behind it. The caller logs it with the run's own identifiers.
func failFinalizePermanently(store Store, ctx context.Context, claim FinalizeClaim) error {
	terminalCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return store.FailFinalizePermanently(terminalCtx, claim)
}
