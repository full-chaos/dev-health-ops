package jobruntime

import (
	"errors"
	"slices"
	"sort"
	"strings"
	"time"
)

// DailyMetricsLeaseStage names which daily-metrics claim reported a lease it
// could not take. The set is closed: partition and finalize are the only two
// daily-metrics claims that hold a bounded lease a dead claimant can orphan.
type DailyMetricsLeaseStage string

const (
	DailyMetricsLeaseStagePartition DailyMetricsLeaseStage = "partition"
	DailyMetricsLeaseStageFinalize  DailyMetricsLeaseStage = "finalize"
)

// DailyMetricsLeaseResult is the bounded durable outcome of one daily-metrics
// claim that met an existing lease. Snoozed means the lease was still live and
// the claimant parked until it expires instead of reporting "nothing to do";
// reclaimed means an expired lease was durably taken over; release_lost means a
// claimant could no longer stand its own row down. Each one is a durable fact
// about a lease that a stalled run depends on, so each is counted.
type DailyMetricsLeaseResult string

const (
	DailyMetricsLeaseResultSnoozed   DailyMetricsLeaseResult = "snoozed"
	DailyMetricsLeaseResultReclaimed DailyMetricsLeaseResult = "reclaimed"
	// DailyMetricsLeaseResultReleaseLost counts a claimant that tried to hand
	// back a lease it no longer held. Release is fenced on a live lease, so a
	// claimant that outlives its own lease cannot stand its row down; that used
	// to vanish into a discarded error, and it is the leading indicator of the
	// orphaned leases behind CHAOS-3991.
	DailyMetricsLeaseResultReleaseLost DailyMetricsLeaseResult = "release_lost"
)

type dailyMetricsLeaseLabels struct {
	Stage  DailyMetricsLeaseStage
	Result DailyMetricsLeaseResult
}

// DailyMetricsRunTrigger identifies which entry point created a
// daily-metrics run: the nightly all-org fixed schedule, a post-sync
// re-drive for one completed sync (CHAOS-4263), an operator-triggered
// `metrics daily-start` dispatch with deferred repository discovery
// (CHAOS-5055), or the native external-ingest recompute drain (CHAOS-5296).
// The set is closed to these four -- the only callers that ever leave
// RepositoryDiscoveryRequired true for daily.PostgresStore's
// Start*RunTx/StartManualDailyRun methods.
type DailyMetricsRunTrigger string

const (
	DailyMetricsRunTriggerScheduledFanout DailyMetricsRunTrigger = "scheduled_fanout"
	DailyMetricsRunTriggerPostSync        DailyMetricsRunTrigger = "post_sync"
	DailyMetricsRunTriggerManual          DailyMetricsRunTrigger = "manual"
	// DailyMetricsRunTriggerExternalRecompute is the D8 org-wide fallback:
	// a customer-push batch whose work items carry no repository linkage
	// recomputes the whole org for the day, so its run necessarily defers
	// repository discovery. It needs its own label rather than borrowing
	// post_sync's, because "the customer pushed work items with no repos"
	// and "a provider sync finished" are different operational events and a
	// dashboard that cannot tell them apart cannot attribute a discovery
	// spike to either.
	DailyMetricsRunTriggerExternalRecompute DailyMetricsRunTrigger = "external_recompute"
)

// DailyMetricsDiscoveryOutcome is the bounded result of resolving live
// ClickHouse repository identity for one daily-metrics run (CHAOS-4263).
// NoRepositories must be counted, not just logged: before this, a run that
// discovered zero repositories terminalized as an ordinary success, and a
// dashboard reading zero on this series could not tell "no stale orgs today"
// apart from "the discovery step never runs".
type DailyMetricsDiscoveryOutcome string

const (
	DailyMetricsDiscoveryOutcomeMaterialized   DailyMetricsDiscoveryOutcome = "materialized"
	DailyMetricsDiscoveryOutcomeNoRepositories DailyMetricsDiscoveryOutcome = "no_repositories"
	// DailyMetricsDiscoveryOutcomeRepositoryCapExceeded records a discovery
	// that resolved more repositories than the run is allowed to partition
	// (CHAOS-4263, codex adversarial review round 3) -- a fail-loud outcome,
	// never a silent truncation to the cap.
	DailyMetricsDiscoveryOutcomeRepositoryCapExceeded DailyMetricsDiscoveryOutcome = "repository_cap_exceeded"
)

type dailyMetricsDiscoveryLabels struct {
	Trigger DailyMetricsRunTrigger
	Outcome DailyMetricsDiscoveryOutcome
}

// DailyMetricsNativeFamilyOutcome is the bounded durable outcome of one
// native family compute attempt inside a metrics.daily partition (CHAOS-4276).
// Computed means the executor wrote rows (possibly zero, a legitimate quiet
// day -- see rowsWritten, not this label, for that) and the compatibility
// bridge skipped it; Refused means the executor failed and the compatibility
// bridge computed it instead (the fail-open policy -- see
// PartitionHandler.computeNativeFamilies).
type DailyMetricsNativeFamilyOutcome string

const (
	DailyMetricsNativeFamilyOutcomeComputed DailyMetricsNativeFamilyOutcome = "computed"
	DailyMetricsNativeFamilyOutcomeRefused  DailyMetricsNativeFamilyOutcome = "refused"
	// DailyMetricsNativeFamilyOutcomePartialWrite is a family that FAILED after
	// already writing at least one row (CHAOS-4288, codex r1 on #2235).
	//
	// It is a third outcome rather than a flavour of "refused" because the two
	// demand opposite responses. "refused" means nothing was written, so the
	// compatibility bridge can safely compute the family and fail-open is
	// correct. A partial write means rows are ALREADY in append-only tables, so
	// letting the bridge run would DUPLICATE them -- the family is added to the
	// skip list instead and the partition is re-driven.
	//
	// It also carries the TRUE rows-written count, not zero: a partial write
	// that reports zero understates what landed, which is precisely the number
	// an operator needs to reason about duplication.
	DailyMetricsNativeFamilyOutcomePartialWrite DailyMetricsNativeFamilyOutcome = "partial_write"
	// DailyMetricsNativeFamilyOutcomeSkippedEmptyRun is a finalize family that
	// kept its rows of the day on a run with no partition (a run of the whole
	// organization whose discovery found no repository), for the reason in its
	// log line: benchmarking finds a repository back at the finalize. Its rows
	// of the day are left as they are, so the skip is counted rather than only
	// logged.
	DailyMetricsNativeFamilyOutcomeSkippedEmptyRun DailyMetricsNativeFamilyOutcome = "skipped_empty_run"
)

func dailyMetricsNativeFamilyOutcomes() []DailyMetricsNativeFamilyOutcome {
	return []DailyMetricsNativeFamilyOutcome{
		DailyMetricsNativeFamilyOutcomeComputed, DailyMetricsNativeFamilyOutcomeRefused,
		DailyMetricsNativeFamilyOutcomePartialWrite, DailyMetricsNativeFamilyOutcomeSkippedEmptyRun,
	}
}

type dailyMetricsNativeFamilyOutcomeLabels struct {
	Family  string
	Outcome DailyMetricsNativeFamilyOutcome
}

// DailyMetricsCompatRetryDecision is the bounded durable outcome of one
// ambiguous metrics.daily compatibility-bridge execution (CHAOS-4319), WIDENED
// (CHAOS-5078 codex confirmation pass) to also cover a pre_bridge NATIVE
// family's own durable release-with-reason decision
// (DailyMetricsCompatRetryDecisionReleasedPreBridgeFamilyIncomplete) --
// nothing about the compatibility bridge is involved in that one trigger,
// but "durably released with a bounded reason matching the SQL-visible
// failure_reason column" is this type's whole shape regardless of what
// triggered it, so a second, parallel counter would only fragment the same
// signal an operator already knows how to read here. The Go side only ever
// observes "persisted_failed" -- the point PartitionHandler
// gives up retrying a ledger row stuck at "ambiguous" and durably records a
// failed_permanent partition instead of letting River discard the job with
// no trace. "retry_authorized" is the Python bridge's mirror label for the
// companion decision (a classified runner failure that safely re-authorizes
// another attempt); it shares this metric name and label set on the Python
// side (dev_health_metric_compat_retry_total) but is never emitted here,
// since Go never observes that a retry was authorized -- only that one
// eventually wasn't and had to be persisted as terminal.
//
// CHAOS-4543: the four "released_*" decisions below are the non-terminal
// sibling of "persisted_failed" -- PartitionHandler.Work's
// releasePartitionWithReason branches (progress_stalled, capacity_exhausted,
// resource_exhausted, process_signaled) release the partition back to the
// ordinarily re-dispatchable 'failed' status WITH a bounded failure_reason
// attached, rather than terminalizing it. Before CHAOS-4543,
// resource_exhausted and process_signaled had no branch at all here (see
// PartitionHandler.Work) and were invisible on this counter exactly as they
// were invisible in daily_metrics_partitions.failure_reason; progress_stalled
// and capacity_exhausted had a durable failure_reason but never incremented
// this counter either. All four now emit here, one bounded decision value
// per reason, matching the SQL-visible failure_reason column's own
// vocabulary -- an operator can go from a rate/volume signal on this counter
// straight to the affected partitions via `SELECT * FROM
// daily_metrics_partitions WHERE failure_reason = '<reason>'` (the ordinal
// and repo_ids columns already carry the rest of the detail CHAOS-4543's own
// diagnostic needed).
type DailyMetricsCompatRetryDecision string

const (
	DailyMetricsCompatRetryDecisionPersistedFailed           DailyMetricsCompatRetryDecision = "persisted_failed"
	DailyMetricsCompatRetryDecisionReleasedProgressStalled   DailyMetricsCompatRetryDecision = "released_progress_stalled"
	DailyMetricsCompatRetryDecisionReleasedCapacityExhausted DailyMetricsCompatRetryDecision = "released_capacity_exhausted"
	DailyMetricsCompatRetryDecisionReleasedResourceExhausted DailyMetricsCompatRetryDecision = "released_resource_exhausted"
	DailyMetricsCompatRetryDecisionReleasedProcessSignaled   DailyMetricsCompatRetryDecision = "released_process_signaled"
	// DailyMetricsCompatRetryDecisionReleasedResourceExhaustedDeterministic
	// (CHAOS-4543) is the subset of "released_resource_exhausted" the Go
	// side ALSO knows is a known-deterministic guard (never the RSS
	// watchdog) -- see ErrCompatibilityResourceExhaustedDeterministic's doc
	// comment. Counted separately so the rate of wasted-attempt-budget
	// discards (a deterministic guard that will keep refusing until an
	// operator changes something) is distinguishable from ordinary
	// transient resource pressure on this same shared counter.
	DailyMetricsCompatRetryDecisionReleasedResourceExhaustedDeterministic DailyMetricsCompatRetryDecision = "released_resource_exhausted_deterministic"
	// DailyMetricsCompatRetryDecisionReleasedPostBridgeFamilyIncomplete
	// (CHAOS-5190, astra scale review F1; team-lead ruling on codex r2's F1)
	// is the one decision on this counter that is NOT a compatibility-
	// bridge execution at all -- the bridge call already returned
	// successfully; this fires when a post_bridge native family refused or
	// only partially wrote afterward, and the partition is released
	// 'failed' with ReasonPostBridgeFamilyIncomplete. Sharing this counter
	// (rather than inventing a separate one) keeps every "released the
	// partition with a durable reason" disposition visible to an operator
	// on one dashboard, at the cost of this type's doc comment no longer
	// being strictly compat-bridge-scoped -- see PartitionHandler.Work's
	// ErrPostBridgeFamilyIncomplete branch for where this fires.
	DailyMetricsCompatRetryDecisionReleasedPostBridgeFamilyIncomplete DailyMetricsCompatRetryDecision = "released_post_bridge_family_incomplete"
	// DailyMetricsCompatRetryDecisionReleasedPreBridgeFamilyIncomplete
	// (CHAOS-5078 codex confirmation pass) is NOT a compatibility-bridge-
	// triggered release like its siblings above -- a pre_bridge native
	// family failed AFTER already writing rows (ErrPartialWrite) this
	// partition, and PartitionHandler.Work released it 'failed' with
	// jobruntime.ReasonPreBridgeFamilyIncomplete. Reusing this SAME counter
	// rather than inventing a parallel one: "durably released with a bounded
	// reason, matching the SQL-visible failure_reason column" is exactly
	// this decision type's whole purpose (see the type's own doc comment,
	// widened by this entry to cover non-compat-bridge triggers too) --
	// only the TRIGGER differs, not what an operator needs from the signal.
	DailyMetricsCompatRetryDecisionReleasedPreBridgeFamilyIncomplete DailyMetricsCompatRetryDecision = "released_pre_bridge_family_incomplete"
)

func dailyMetricsCompatRetryDecisions() []DailyMetricsCompatRetryDecision {
	return []DailyMetricsCompatRetryDecision{
		DailyMetricsCompatRetryDecisionPersistedFailed,
		DailyMetricsCompatRetryDecisionReleasedProgressStalled,
		DailyMetricsCompatRetryDecisionReleasedCapacityExhausted,
		DailyMetricsCompatRetryDecisionReleasedResourceExhausted,
		DailyMetricsCompatRetryDecisionReleasedProcessSignaled,
		DailyMetricsCompatRetryDecisionReleasedResourceExhaustedDeterministic,
		DailyMetricsCompatRetryDecisionReleasedPostBridgeFamilyIncomplete,
		DailyMetricsCompatRetryDecisionReleasedPreBridgeFamilyIncomplete,
	}
}

// dailyMetricsNativeFamilies is the closed, compile-time set of
// metrics.daily families a native Go executor MAY exist for (CHAOS-4276),
// mirrored the same way dailyMetricsZeroRowsWithSourceFamilies is: a fixed
// list, not a runtime-registered MetricDimensions field. A runtime
// dimension would need the collector built AFTER every native executor's
// construction outcome is known, but a construction failure (chris's ruling:
// fail-open -- the family just stays on the compatibility bridge) must not
// block worker startup or leave the collector unable to report the refusal
// it is trying to observe. Every series below is emitted at zero from
// process start, exactly like the zero-rows-with-source series, so a
// construction refusal is visible on the SAME counter a healthy deploy
// would move, not absent from it.
// "incident" (CHAOS-4295) is included here even though that PR did not add
// it -- CHAOS-4295 registers IncidentExecutor into PartitionHandler's
// nativeFamilies map (internal/workerservice/daily.go) and its
// ComputeFamily runs through computeNativeFamilies exactly like every other
// native family, but CHAOS-4295 gave incident its own SEPARATE telemetry
// (incidentValidFromGuardRows) instead of also registering it here --
// discovered independently while resolving this file's merge conflict
// against CHAOS-4295, first by CHAOS-4292 (this PR, which also added the
// registration-drift tests in internal/workerservice), then again by
// CHAOS-4277 (file_hotspots/file_risk_hotspots) resolving the same merge --
// the same silent-telemetry-loss class either PR's own codex rounds found
// and fixed for their own new family (a family absent from this closed
// list gets ZERO generic outcome/rows/duration telemetry, forever, since
// ObserveDailyMetricsNativeFamily's error is discarded at its call site).
// CHAOS-4284 adds testops_pipeline/testops_test/testops_coverage. That PR did
// not have to remember to: TestDailyMetricsNativeFamiliesCoverEveryPortedFamily
// (daily_native_family_telemetry_test.go) reddened on the families.json
// port="go" flip alone, which is the drift guard this comment's own history
// asked for after three separate PRs rediscovered the class by hand.
// "deploy" (CHAOS-4293) and "work_item_state" (CHAOS-4278) added themselves
// correctly -- included here from those merges.
// "work_item" and "work_item_estimate" (CHAOS-4283) matter here MORE than a
// pre_bridge family does, not less: both run post_bridge, and Python is told
// to skip a post_bridge family unconditionally, so a refusal means NOTHING
// writes work_item_metrics_daily / work_item_user_metrics_daily /
// work_item_cycle_times / estimate_coverage_metrics_daily for that partition.
// This counter is the only operator-visible signal that happened -- an
// unregistered family would have every ObserveDailyMetricsNativeFamily call
// silently refused, turning a total write outage into silence.
//
// "compounding_risk" (CHAOS-4287) is post_bridge for its own reason and
// carries the same consequence: unregistered means every observation for it is
// refused, and the family's absence becomes invisible rather than counted.
//
// "ic_finalize" (CHAOS-4290) is the first FINALIZE-scope family here, and the
// argument above applies to it with one more turn of the screw: since #2241's
// r2 ruling a native finalize failure redrives the run instead of degrading to
// Python, so an unregistered family would make a redrive loop invisible rather
// than merely a silent degradation.
//
// "ai_governance" (CHAOS-4285), "review_edges" (CHAOS-4279), "benchmarking"
// (CHAOS-4288), "ai_impact" (CHAOS-4280), "work_graph_edges" (CHAOS-4286 part
// A), and "ai_workflow" (CHAOS-4286 part B) all added themselves the same
// way as the families listed above.
//
// "work_item_attribution" (CHAOS-5078) moved to pre_bridge and added itself
// the same way, included here from merging main forward.
//
// "team_cognitive_load" (CHAOS-5141) is finalize-scope like ic_finalize
// (co-registered with it at construction) and carries the same redrive-
// visibility argument ic_finalize's own paragraph above makes.
//
// "team_complexity" (CHAOS-5051) is finalize-scope like team_cognitive_load
// and ic_finalize, but with no co-registration dependency on either --
// added itself the same way as every other native family in this list.
//
// "compounding_risk_team" (CHAOS-5084) is compounding_risk's own
// FINALIZE-scope sibling to "compounding_risk" above -- a DIFFERENT family
// name for the SAME underlying table (compounding_risk_daily), because it
// runs once per org/day from the finalize step rather than once per
// partition, and carries the same "ic_finalize"-class consequence: a native
// finalize failure redrives the run, so an unregistered name would make that
// redrive loop invisible.
//
// "work_item_measure_capability" (CHAOS-8895) is finalize-scope like
// team_complexity, with no co-registration dependency: a native finalize
// failure redrives the run, so an unregistered name would hide that loop.
//
// "work_item_issue_type" and "work_item_investment" (CHAOS-8810) are the daily
// families of issue_type_metrics_daily and of the two investment daily tables.
// Since they exist the daily job is the writer that makes those tables right
// after a partial sync unit, so a refusal that nobody counted would leave the
// partial rows in place with no signal.
var dailyMetricsNativeFamilies = []string{"team_wellbeing", "repo_user_commit", "incident", "deploy", "work_item_attribution", "work_item_state", "work_item", "work_item_estimate", "work_item_issue_type", "work_item_investment", "cicd", "file_hotspots", "file_risk_hotspots", "testops_risk", "testops_pipeline", "testops_test", "testops_coverage", "compounding_risk", "ai_governance", "review_edges", "benchmarking", "ai_impact", "work_graph_edges", "ai_workflow", "ic_finalize", "team_cognitive_load", "team_complexity", "compounding_risk_team", "work_item_measure_capability"}

// dailyMetricsZeroRowsWithSourceFamilies is the closed set of metrics.daily
// families CHAOS-4263 scoped this check to (chris's ruling 2026-08-25): the
// four the RCA found stale despite fresh source data. The other 19 families in
// families.json are out of this ticket.
var dailyMetricsZeroRowsWithSourceFamilies = []string{"cicd", "deploy", "incident", "testops_risk"}

// dailyMetricsRedriveReasons is the closed set of bounded reasons an
// operator-invoked stranded-partition redrive (CHAOS-4358) can report.
// "failed_permanent_reset" counts partitions whose terminal failed_permanent
// state (CHAOS-4319) the operator explicitly overrode back to the ordinary
// re-dispatchable 'failed'; "dispatch_redriven" counts partitions that became
// reachable because a fresh metrics.daily_dispatch job was enqueued for their
// run outside the outbox's normal per-run dedupe (the CHAOS-4358 gap: once
// River discards every daily_partition job for a run, nothing else ever
// re-publishes that dispatch). Both are counted in partitions, not runs, so
// the series answers "how much stranded work moved", not "how many API
// calls happened".
var dailyMetricsRedriveReasons = []string{"failed_permanent_reset", "dispatch_redriven"}

// dailyMetricsFinalizeSweepOutcomes is the closed set of bounded outcomes a
// CHAOS-4389 stranded-finalize sweep can report. "detected" counts runs
// found status='running' with every partition succeeded but finalization
// never reaching a terminal state; "finalized" counts runs a fresh
// metrics.daily_finalize job was actually enqueued for (a subset of
// detected -- a run whose finalize lease is still live is left alone this
// pass and only becomes eligible on a later one).
var dailyMetricsFinalizeSweepOutcomes = []string{"detected", "finalized"}

// dailyMetricsRunMarkerStates and dailyMetricsRunMarkerOutcomes are the closed
// vocabularies of the CHAOS-8710 ClickHouse run-marker write: the state
// appended ('succeeded' or 'reopened') and whether the append landed ('ok')
// or failed ('failed'). A failed append leaves the day unknown to readers.
var dailyMetricsRunMarkerStates = []string{"succeeded", "reopened"}
var dailyMetricsRunMarkerOutcomes = []string{"ok", "failed"}

// dailyMetricsBlockedRunOutcomes is the closed set of bounded outcomes a
// CHAOS-5040 blocked-run reconcile pass can report. "marked" and "cleared"
// are TRANSITIONS, deliberately not a level: a pass is per-organization, so a
// "currently blocked" gauge set from one organization's pass would clobber
// every other organization's contribution. Transitions compose; a level would
// not.
//
// "failed" exists so the reconcile is silent to the JOB but never silent to
// METRICS. The pass is fail-open by design -- a visibility mechanism must not
// be able to fail the fan-out that computes the day's metrics -- and a
// fail-open path with no counter is indistinguishable from one that is
// working, which is the exact shape this marker was added to eliminate
// elsewhere. Without it, a reconcile erroring on every pass would leave
// "marked" and "cleared" both sitting at zero, which reads identically to a
// healthy fleet with nothing wedged.
var dailyMetricsBlockedRunOutcomes = []string{"marked", "cleared", "failed"}

// dailyMetricsFinalizeLedgerRepairOutcomes is the closed set of bounded
// outcomes CHAOS-4409's finalize-ledger bulk repair can report per execution
// row it considered. "repaired" counts a daily/finalize
// metric_compatibility_executions row (stuck 'ambiguous' or stuck-
// 'executing') this pass moved to 'retry_authorized', unblocking
// `daily-finalize --run`/`--all-complete` for the run it belongs to;
// "skipped_claim_active" counts a row left untouched because its original
// claim still read as live at repair time -- exactly what a single
// `metrics execution-repair` against it would refuse with 409 today. The bulk
// repair's earlier operation='partition'-only filter is what let a stuck
// finalize row answer ambiguous_refused forever.
var dailyMetricsFinalizeLedgerRepairOutcomes = []string{"repaired", "skipped_claim_active"}

// dailyMetricsFinalizeRedriveOutcomes is the closed set of bounded outcomes
// a CHAOS-4405 historical finalize-redrive pass can report. "redriven"
// counts days a fresh metrics.daily_finalize job was actually enqueued for a
// run that was already eligible (never attempted, or failed/expired-lease);
// "redriven_reset_from_succeeded" counts days that additionally required
// resetting an already-'succeeded' run back to a claimable state (team-lead's
// approval condition (5), so a dashboard can tell "an ordinary redrive" apart
// from "we mutated a terminal row" at a glance); "skipped_ineligible" counts
// days in the requested range with no eligible run (none exists for that day,
// or its partitions are not 100% succeeded). A dry run (RedriveFinalizeForRange's
// dryRun=true) never calls this observer for the three outcomes above -- it
// makes no durable state change, so it must never move a counter meant to
// describe real work.
//
// "redriven_failed" (team-lead escalation on conditions (2)/(3),
// 2026-08-28) is different: it is observed by
// PostgresStore.transitionFinalize (postgres.go), not
// RedriveFinalizeForRange, the moment a redriven finalize's own claim
// resolves as a failure and this run's finalize-redrive event closes
// 'closed_failed' -- an indefinite time after the original redrive call
// returned. Counted in runs, not calendar days (transitionFinalize has no
// day-range concept), unlike the other three outcomes here.
//
// "redriven_orphaned" (team-lead escalation, same day, closing the
// remaining residual gap) is observed by
// PostgresStore.ReconcileOrphanedFinalizeRedriveRuns (redrive.go), called
// from `daily-finalize --all-complete` right before FindStrandedFinalizeRuns
// itself. It closes an 'open' event whose redriven River job was
// discarded/cancelled, or never reached River at all, before ClaimFinalize
// was ever called for it -- the one shape neither "redriven_failed" (a claim
// that DID resolve) nor CompleteFinalize/ReleaseFinalize (which only ever
// fire for a claim that happens) can ever observe, since no claim happens
// here at all. Counted in runs, like "redriven_failed".
var dailyMetricsFinalizeRedriveOutcomes = []string{
	"redriven", "redriven_reset_from_succeeded", "skipped_ineligible", "redriven_failed", "redriven_orphaned",
}

// dailyMetricsPartitionRecomputeFamilies mirrors
// daily.SupportedPartitionRecomputeFamilies (kept as a duplicated closed
// list rather than an import: internal/jobruntime cannot import
// internal/jobs/metrics/daily, the same layering reason
// remainingMetricsManualBackfillFamilies duplicates
// remaining.ManualBackfillDayScopedFamilies above).
var dailyMetricsPartitionRecomputeFamilies = []string{"repo_user_commit"}

// dailyMetricsPartitionRecomputeOutcomes is the closed set of bounded
// outcomes a CHAOS-4459 historical partition-recompute pass can report.
// "redriven" counts calendar days a fresh metrics.daily_partition job was
// actually enqueued for a run that was reset from 'succeeded';
// "skipped_ineligible" counts days in the requested range with no eligible
// run. A dry run never calls this observer -- it makes no durable state
// change, so it must never move a counter meant to describe real work.
var dailyMetricsPartitionRecomputeOutcomes = []string{"redriven", "skipped_ineligible"}

type dailyMetricsPartitionRecomputeLabels struct {
	Family  string
	Outcome string
}

// ObserveDailyMetricsLease records a daily-metrics claim that met an existing
// lease and resolved it durably: either it parked for a live lease instead of
// reporting success, or it took over an expired one. Callers must not record a
// claim that simply found nothing to do -- that outcome is indistinguishable
// from a healthy no-op and would make the counter useless as a stall signal.
func (collector *MetricsCollector) ObserveDailyMetricsLease(
	stage DailyMetricsLeaseStage,
	result DailyMetricsLeaseResult,
) error {
	labels := dailyMetricsLeaseLabels{Stage: stage, Result: result}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.dailyMetricsLease[labels]; !ok {
		return errors.New("daily metrics lease dimensions are not registered")
	}
	collector.dailyMetricsLease[labels]++
	return nil
}

// ObserveDailyMetricsDiscovery records the outcome of resolving live
// ClickHouse repository identity for one daily-metrics run, whichever of the
// two triggers created it (CHAOS-4263).
func (collector *MetricsCollector) ObserveDailyMetricsDiscovery(
	trigger DailyMetricsRunTrigger,
	outcome DailyMetricsDiscoveryOutcome,
) error {
	labels := dailyMetricsDiscoveryLabels{Trigger: trigger, Outcome: outcome}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.dailyMetricsDiscovery[labels]; !ok {
		return errors.New("daily metrics discovery dimensions are not registered")
	}
	collector.dailyMetricsDiscovery[labels]++
	return nil
}

// ObserveDailyMetricsFamilyZeroRowsWithSource records that a metrics.daily
// family's source data existed for a partition's repositories and day, but
// its output table had zero rows for that scope (CHAOS-4263, chris's ruling
// 2026-08-25). The metric name intentionally breaks from this file's worker_
// prefix convention: it is a cross-repo/cross-PR contract with CHAOS-4266
// (the live-e2e gate), which consumes it by this exact name.
func (collector *MetricsCollector) ObserveDailyMetricsFamilyZeroRowsWithSource(family string) error {
	if !slices.Contains(dailyMetricsZeroRowsWithSourceFamilies, family) {
		return errors.New("daily metrics zero-rows-with-source family is not registered")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.dailyMetricsFamilyZeroRowsWithSource[family]++
	return nil
}

// ObserveDailyMetricsRedrive records count partitions moved by one bounded
// reason during an operator-invoked stranded-partition redrive (CHAOS-4358).
// count must be >= 0: a redrive pass that touched nothing still calls this
// with 0 rather than skipping the call, so "no stranding today" and "the
// redrive path never ran" both read as a present, zero-valued series.
func (collector *MetricsCollector) ObserveDailyMetricsRedrive(reason string, count int) error {
	if !slices.Contains(dailyMetricsRedriveReasons, reason) {
		return errors.New("daily metrics redrive reason is not registered")
	}
	if count < 0 {
		return errors.New("daily metrics redrive count cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.dailyMetricsRedrive[reason] += uint64(count)
	return nil
}

// ObserveDailyMetricsFinalizeSweep records count runs for one bounded
// outcome during a CHAOS-4389 stranded-finalize sweep. count must be >= 0,
// matching ObserveDailyMetricsRedrive's discipline: a sweep pass that found
// nothing still calls this with 0 so the series stays present, not absent.
func (collector *MetricsCollector) ObserveDailyMetricsFinalizeSweep(outcome string, count int) error {
	if !slices.Contains(dailyMetricsFinalizeSweepOutcomes, outcome) {
		return errors.New("daily metrics finalize sweep outcome is not registered")
	}
	if count < 0 {
		return errors.New("daily metrics finalize sweep count cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.dailyMetricsFinalizeSweep[outcome] += uint64(count)
	return nil
}

// ObserveDailyMetricsRunMarker counts one CHAOS-8710 run-marker append by
// bounded state and outcome.
func (collector *MetricsCollector) ObserveDailyMetricsRunMarker(state, outcome string) error {
	if !slices.Contains(dailyMetricsRunMarkerStates, state) {
		return errors.New("daily metrics run marker state is not registered")
	}
	if !slices.Contains(dailyMetricsRunMarkerOutcomes, outcome) {
		return errors.New("daily metrics run marker outcome is not registered")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.dailyMetricsRunMarker[state+"/"+outcome]++
	return nil
}

// ObserveDailyMetricsBlockedRun records count runs for one bounded outcome
// during a CHAOS-5040 blocked-run reconcile pass. count must be >= 0,
// matching ObserveDailyMetricsFinalizeSweep's discipline: a pass that
// changed nothing still calls this with 0 so the series stays present rather
// than disappearing, which is what lets an alert distinguish "no wedged runs"
// from "the reconcile stopped running".
func (collector *MetricsCollector) ObserveDailyMetricsBlockedRun(outcome string, count int) error {
	if !slices.Contains(dailyMetricsBlockedRunOutcomes, outcome) {
		return errors.New("daily metrics blocked run outcome is not registered")
	}
	if count < 0 {
		return errors.New("daily metrics blocked run count cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.dailyMetricsBlockedRun[outcome] += uint64(count)
	return nil
}

// ObserveDailyMetricsFinalizeLedgerRepair records count finalize-ledger
// execution rows moved (or left alone) by one bounded outcome during a
// CHAOS-4409 finalize-ledger bulk repair. count must be >= 0, matching
// ObserveDailyMetricsFinalizeSweep's discipline: a repair pass that touched
// nothing still calls this with 0 so the series stays present, not absent.
//
// No production caller wires this today: the only place that invokes the
// bulk-repair endpoint for finalize rows is `dho workers metrics
// daily-finalize`, a one-shot CLI process with no /metrics endpoint to
// scrape -- a counter incremented here before that process exits is never
// observed by anything. This mirrors dispatchMetricsRemaining's own
// documented reasoning for never wiring
// RemainingMetricsManualBackfillObserver from workerctl (see that function's
// doc comment): the method/series exists so a future long-running caller
// (or a test asserting the contract) has a real observer to call, not so
// the CLI can call it today. The CLI's own JSON result (`ledger_repair`)
// is the actual audit trail for a manual invocation.
func (collector *MetricsCollector) ObserveDailyMetricsFinalizeLedgerRepair(outcome string, count int) error {
	if !slices.Contains(dailyMetricsFinalizeLedgerRepairOutcomes, outcome) {
		return errors.New("daily metrics finalize ledger repair outcome is not registered")
	}
	if count < 0 {
		return errors.New("daily metrics finalize ledger repair count cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.dailyMetricsFinalizeLedgerRepair[outcome] += uint64(count)
	return nil
}

// ObserveDailyMetricsFinalizeRedrive records count calendar days for one
// bounded outcome during a CHAOS-4405 historical finalize-redrive pass.
// count must be >= 0, matching every other bounded-vocabulary observer in
// this package: a pass that touched nothing still calls this with 0 so the
// series stays present, not absent.
func (collector *MetricsCollector) ObserveDailyMetricsFinalizeRedrive(outcome string, count int) error {
	if !slices.Contains(dailyMetricsFinalizeRedriveOutcomes, outcome) {
		return errors.New("daily metrics finalize redrive outcome is not registered")
	}
	if count < 0 {
		return errors.New("daily metrics finalize redrive count cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.dailyMetricsFinalizeRedrive[outcome] += uint64(count)
	return nil
}

// ObserveDailyMetricsPartitionRecompute records count calendar days for one
// CHAOS-4459 operator-invoked historical partition-recompute pass, keyed by
// family and bounded outcome (dailyMetricsPartitionRecomputeOutcomes). See
// DailyMetricsPartitionRecomputeObserver's doc comment for the vocabulary.
func (collector *MetricsCollector) ObserveDailyMetricsPartitionRecompute(family, outcome string, count int) error {
	if !slices.Contains(dailyMetricsPartitionRecomputeFamilies, family) {
		return errors.New("daily metrics partition recompute family is not registered")
	}
	if !slices.Contains(dailyMetricsPartitionRecomputeOutcomes, outcome) {
		return errors.New("daily metrics partition recompute outcome is not registered")
	}
	if count < 0 {
		return errors.New("daily metrics partition recompute count cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.dailyMetricsPartitionRecompute[dailyMetricsPartitionRecomputeLabels{Family: family, Outcome: outcome}] += uint64(count)
	return nil
}

func (collector *MetricsCollector) ObserveDailyMetricsNativeFamily(
	family string, outcome DailyMetricsNativeFamilyOutcome, rowsWritten int, duration time.Duration,
) error {
	if !slices.Contains(dailyMetricsNativeFamilyOutcomes(), outcome) {
		return errors.New("daily metrics native family outcome is not registered")
	}
	if !slices.Contains(dailyMetricsNativeFamilies, family) {
		return errors.New("daily metrics native family is not registered")
	}
	if rowsWritten < 0 || duration < 0 {
		return errors.New("daily metrics native family counts cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.dailyMetricsNativeFamilyOutcome[dailyMetricsNativeFamilyOutcomeLabels{Family: family, Outcome: outcome}]++
	// Rows and duration are recorded for PartialWrite as well as Computed
	// (CHAOS-4290, #2241 r2 Finding 4; identical fix independently required by
	// #2235/CHAOS-4288 -- see that PR for the full reasoning, kept in one
	// place rather than duplicated). Counting the partial_write event while
	// dropping its row count contradicted this type's own doc, which promises
	// the outcome "carries the TRUE rows-written count, not zero ... precisely
	// the number an operator needs to reason about duplication" -- and the rows
	// a partial write landed are the only number that says how much duplication
	// a redrive could cause.
	//
	// Refused stays excluded: it wrote nothing by definition, and folding a
	// guaranteed zero into the total would dilute the rate without adding
	// information.
	if outcome == DailyMetricsNativeFamilyOutcomeComputed ||
		outcome == DailyMetricsNativeFamilyOutcomePartialWrite {
		collector.dailyMetricsNativeFamilyRowsWritten[family] += uint64(rowsWritten)
		collector.dailyMetricsNativeFamilyDuration[family].observe(duration.Seconds())
	}
	return nil
}

// ObserveDailyMetricsCompatRetry records one durable release-with-reason
// decision for a metrics.daily partition -- originally scoped to the
// compatibility-bridge's ambiguous_refused terminal disposition (CHAOS-4319)
// and its CHAOS-4543 non-terminal released_* siblings, widened (CHAOS-5078
// codex confirmation pass) to also accept
// DailyMetricsCompatRetryDecisionReleasedPreBridgeFamilyIncomplete, whose
// trigger is a pre_bridge NATIVE family, not the compatibility bridge. See
// DailyMetricsCompatRetryDecision's own doc comment for the full bounded
// vocabulary this accepts and why Go never reports "retry_authorized".
func (collector *MetricsCollector) ObserveDailyMetricsCompatRetry(decision DailyMetricsCompatRetryDecision) error {
	if !slices.Contains(dailyMetricsCompatRetryDecisions(), decision) {
		return errors.New("daily metrics compat retry decision is not registered")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.dailyMetricsCompatRetry[decision]++
	return nil
}

// ObserveTeamMetricsDailyRepoCount records the distinct repo_id count for
// ONE team_id in one team_metrics_daily write (CHAOS-4329). Callers must
// call this once per team per write, AFTER the write durably lands (mirrors
// ObserveZeroUnitFinalization's post-commit rule), never once per row --
// TeamWellbeingExecutor's ComputeFamily computes this by grouping the exact
// rows it just wrote by team_id and counting each team's distinct repo_id,
// exactly like Python's record_team_metrics_daily_repo_rows.
func (collector *MetricsCollector) ObserveTeamMetricsDailyRepoCount(repoCount int) error {
	if repoCount <= 0 {
		return errors.New("team metrics daily repo count must be positive")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.teamMetricsDailyRepoCount.observe(float64(repoCount))
	return nil
}

// ObserveWorkItemStateMissingAttribution records how many work items ONE
// work_item_state ComputeFamily call processed (they had status transitions)
// with no primary row in work_item_team_attributions (CHAOS-4278). count=0
// is a valid, expected observation -- it is the healthy steady state this
// counter exists to keep visible, not skipped as a no-op the way a
// zero-repo-count call would be for ObserveTeamMetricsDailyRepoCount above.
func (collector *MetricsCollector) ObserveWorkItemStateMissingAttribution(count int) error {
	if count < 0 {
		return errors.New("work item state missing attribution count cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.workItemStateMissingAttribution += uint64(count)
	return nil
}

func (collector *MetricsCollector) writeDailyMetricsLeases(output *strings.Builder) {
	writeMetadata(output, "worker_daily_metrics_lease_total", "Daily-metrics lease encounters by stage and bounded durable outcome.", "counter")
	for _, labels := range dailyMetricsLeaseSeries() {
		writeUintSample(output, "worker_daily_metrics_lease_total", []metricLabel{
			{"stage", string(labels.Stage)}, {"result", string(labels.Result)},
		}, collector.dailyMetricsLease[labels])
	}
}

func (collector *MetricsCollector) writeDailyMetricsDiscovery(output *strings.Builder) {
	writeMetadata(output, "worker_daily_metrics_discovery_total", "Repository-discovery outcomes for daily-metrics runs, by trigger and bounded outcome (CHAOS-4263).", "counter")
	for _, labels := range dailyMetricsDiscoverySeries() {
		writeUintSample(output, "worker_daily_metrics_discovery_total", []metricLabel{
			{"trigger", string(labels.Trigger)}, {"outcome", string(labels.Outcome)},
		}, collector.dailyMetricsDiscovery[labels])
	}
}

func (collector *MetricsCollector) writeDailyMetricsFamilyZeroRowsWithSource(output *strings.Builder) {
	writeMetadata(output, "dev_health_daily_metrics_families_zero_rows_with_source_total", "Metrics.daily families whose source data existed for a partition's repos+day but whose output table had zero rows for that scope (CHAOS-4263).", "counter")
	for _, family := range dailyMetricsZeroRowsWithSourceFamilies {
		writeUintSample(output, "dev_health_daily_metrics_families_zero_rows_with_source_total",
			[]metricLabel{{"family", family}}, collector.dailyMetricsFamilyZeroRowsWithSource[family])
	}
}

func (collector *MetricsCollector) writeDailyMetricsRedrive(output *strings.Builder) {
	writeMetadata(output, "dev_health_daily_metrics_redrive_partitions_total", "Daily-metrics partitions moved by an operator-invoked stranded-run redrive, by bounded reason (CHAOS-4358).", "counter")
	for _, reason := range dailyMetricsRedriveReasons {
		writeUintSample(output, "dev_health_daily_metrics_redrive_partitions_total",
			[]metricLabel{{"reason", reason}}, collector.dailyMetricsRedrive[reason])
	}
}

// writeDailyMetricsRunMarker exposes the CHAOS-8710 run-marker append counter.
// A nonzero failed series means days are unknown to marker readers until the
// Postgres backfill runs.
func (collector *MetricsCollector) writeDailyMetricsRunMarker(output *strings.Builder) {
	const name = "dev_health_daily_metrics_run_marker_appends_total"
	writeMetadata(output, name, "ClickHouse daily_metrics_run_marker appends by state (succeeded, reopened) and outcome (ok, failed). A failed append leaves that org-day unknown to readers until the Postgres backfill runs.", "counter")
	for _, state := range dailyMetricsRunMarkerStates {
		for _, outcome := range dailyMetricsRunMarkerOutcomes {
			writeUintSample(output, name, []metricLabel{{name: "state", value: state}, {name: "outcome", value: outcome}}, collector.dailyMetricsRunMarker[state+"/"+outcome])
		}
	}
}

// writeDailyMetricsFinalizeSweep exposes the CHAOS-4389 stranded-finalize
// sweep counters as two distinct series (rather than one metric split by
// label) so "how many runs are stuck" and "how many did we actually move"
// each have their own unambiguous name for an alert to key off.
func (collector *MetricsCollector) writeDailyMetricsFinalizeSweep(output *strings.Builder) {
	writeMetadata(output, "dev_health_daily_metrics_stranded_finalize_runs_detected_total", "Daily-metrics runs found status='running' with every partition succeeded but finalization never reaching a terminal state, detected by a CHAOS-4389 stranded-finalize sweep.", "counter")
	writeUintSample(output, "dev_health_daily_metrics_stranded_finalize_runs_detected_total", nil, collector.dailyMetricsFinalizeSweep["detected"])
	writeMetadata(output, "dev_health_daily_metrics_runs_finalized_by_sweep_total", "Daily-metrics runs whose metrics.daily_finalize job was freshly (re-)enqueued by a CHAOS-4389 stranded-finalize sweep, outside the outbox's normal per-run dedupe.", "counter")
	writeUintSample(output, "dev_health_daily_metrics_runs_finalized_by_sweep_total", nil, collector.dailyMetricsFinalizeSweep["finalized"])
	writeMetadata(output, "dev_health_daily_metrics_runs_blocked_marked_total", "Daily metrics runs newly marked blocked (a failed_permanent partition with nothing dispatchable left, so the completion fence can never be written).", "counter")
	writeUintSample(output, "dev_health_daily_metrics_runs_blocked_marked_total", nil, collector.dailyMetricsBlockedRun["marked"])
	writeMetadata(output, "dev_health_daily_metrics_runs_blocked_cleared_total", "Daily metrics runs whose blocked marker was cleared because the predicate stopped holding.", "counter")
	writeUintSample(output, "dev_health_daily_metrics_runs_blocked_cleared_total", nil, collector.dailyMetricsBlockedRun["cleared"])
	writeMetadata(output, "dev_health_daily_metrics_runs_blocked_reconcile_failed_total", "Blocked-run reconcile passes that failed. The pass is fail-open, so this is the only signal that the marker is not being maintained; marked/cleared sitting at zero cannot distinguish a healthy fleet from a broken reconcile.", "counter")
	writeUintSample(output, "dev_health_daily_metrics_runs_blocked_reconcile_failed_total", nil, collector.dailyMetricsBlockedRun["failed"])
}

// writeDailyMetricsFinalizeLedgerRepair exposes the CHAOS-4409 finalize-
// ledger bulk-repair counters, by bounded outcome. See
// ObserveDailyMetricsFinalizeLedgerRepair's own doc comment for why no
// production caller increments this today.
func (collector *MetricsCollector) writeDailyMetricsFinalizeLedgerRepair(output *strings.Builder) {
	writeMetadata(output, "dev_health_daily_metrics_finalize_ledger_repair_rows_total", "Daily/finalize metric_compatibility_executions rows a CHAOS-4409 finalize-ledger bulk repair moved to retry_authorized (\"repaired\") or left alone because the original claim still read as live (\"skipped_claim_active\"), by bounded outcome.", "counter")
	for _, outcome := range dailyMetricsFinalizeLedgerRepairOutcomes {
		writeUintSample(output, "dev_health_daily_metrics_finalize_ledger_repair_rows_total",
			[]metricLabel{{"outcome", outcome}}, collector.dailyMetricsFinalizeLedgerRepair[outcome])
	}
}

// writeDailyMetricsFinalizeRedrive exposes the CHAOS-4405 historical
// finalize-redrive counter, by bounded outcome (redriven vs
// skipped_ineligible) -- one metric, label-split, since both outcomes
// describe the SAME unit of work (a calendar day considered), unlike
// writeDailyMetricsFinalizeSweep's two independently-alertable metrics
// above.
func (collector *MetricsCollector) writeDailyMetricsFinalizeRedrive(output *strings.Builder) {
	writeMetadata(output, "dev_health_daily_metrics_finalize_redrive_days_total", "Calendar days considered by an operator-invoked CHAOS-4405 historical finalize-redrive pass, by bounded outcome.", "counter")
	for _, outcome := range dailyMetricsFinalizeRedriveOutcomes {
		writeUintSample(output, "dev_health_daily_metrics_finalize_redrive_days_total",
			[]metricLabel{{"outcome", outcome}}, collector.dailyMetricsFinalizeRedrive[outcome])
	}
}

// writeDailyMetricsPartitionRecompute exposes the CHAOS-4459 historical
// partition-recompute counter, by family and bounded outcome (redriven vs
// skipped_ineligible) -- the partition-level counterpart to
// writeDailyMetricsFinalizeRedrive above.
func (collector *MetricsCollector) writeDailyMetricsPartitionRecompute(output *strings.Builder) {
	writeMetadata(output, "dev_health_daily_metrics_partition_recompute_days_total", "Calendar days considered by an operator-invoked CHAOS-4459 historical partition-recompute pass, by family and bounded outcome.", "counter")
	for _, family := range dailyMetricsPartitionRecomputeFamilies {
		for _, outcome := range dailyMetricsPartitionRecomputeOutcomes {
			writeUintSample(output, "dev_health_daily_metrics_partition_recompute_days_total",
				[]metricLabel{{"family", family}, {"outcome", outcome}},
				collector.dailyMetricsPartitionRecompute[dailyMetricsPartitionRecomputeLabels{Family: family, Outcome: outcome}])
		}
	}
}

func (collector *MetricsCollector) writeDailyMetricsNativeFamily(output *strings.Builder) {
	families := append([]string(nil), dailyMetricsNativeFamilies...)
	sort.Strings(families)

	writeMetadata(output, "worker_daily_metrics_native_family_outcome_total", "Native metrics.daily family compute attempts, by family and bounded outcome (CHAOS-4276).", "counter")
	for _, family := range families {
		for _, outcome := range dailyMetricsNativeFamilyOutcomes() {
			labels := dailyMetricsNativeFamilyOutcomeLabels{Family: family, Outcome: outcome}
			writeUintSample(output, "worker_daily_metrics_native_family_outcome_total",
				[]metricLabel{{"family", family}, {"outcome", string(outcome)}}, collector.dailyMetricsNativeFamilyOutcome[labels])
		}
	}

	writeMetadata(output, "worker_daily_metrics_native_family_rows_written_total", "Rows written by native metrics.daily family executors, by family. Includes rows that landed before a partial_write failure, which is exactly the count that sizes a re-drive's duplication risk.", "counter")
	for _, family := range families {
		writeUintSample(output, "worker_daily_metrics_native_family_rows_written_total",
			[]metricLabel{{"family", family}}, collector.dailyMetricsNativeFamilyRowsWritten[family])
	}

	writeMetadata(output, "worker_daily_metrics_native_family_duration_seconds", "Native metrics.daily family compute duration, by family. Computed and partial_write attempts are observed; refused is not, because it did no work to time.", "histogram")
	for _, family := range families {
		writeHistogram(output, "worker_daily_metrics_native_family_duration_seconds",
			[]metricLabel{{"family", family}}, collector.dailyMetricsNativeFamilyDuration[family])
	}
}

// writeDailyMetricsCompatRetry exposes the terminal ambiguous_refused
// disposition counter (CHAOS-4319) plus the CHAOS-4543 non-terminal
// released-with-reason decisions -- widened (CHAOS-5078 codex confirmation
// pass) to also include DailyMetricsCompatRetryDecisionReleasedPreBridge
// FamilyIncomplete, whose trigger is a pre_bridge native family, not the
// compatibility bridge; it is emitted here (including at zero) via the
// SAME generic loop over dailyMetricsCompatRetryDecisions() as every other
// decision, no separate code path. The metric name and "decision" label are
// a deliberate cross-language contract with the Python bridge's
// dev_health_metric_compat_retry_total (worker_metrics.py) -- see
// DailyMetricsCompatRetryDecision for the full bounded vocabulary this side
// emits.
func (collector *MetricsCollector) writeDailyMetricsCompatRetry(output *strings.Builder) {
	writeMetadata(output, "dev_health_metric_compat_retry_total", "Terminal or released-with-reason disposition of a metrics.daily compatibility-bridge execution, by worker_kind and bounded decision (CHAOS-4319, CHAOS-4543).", "counter")
	for _, decision := range dailyMetricsCompatRetryDecisions() {
		writeUintSample(output, "dev_health_metric_compat_retry_total",
			[]metricLabel{{"worker_kind", "daily"}, {"decision", string(decision)}}, collector.dailyMetricsCompatRetry[decision])
	}
}

// writeTeamMetricsDailyRepoCount exposes team_metrics_daily's per-team repo
// fan-out (CHAOS-4329) under the SAME metric name Python's identical
// histogram uses (dev_health_team_metrics_daily_repo_count,
// metrics/prometheus.py) -- deliberately breaking this file's worker_
// prefix convention so one Grafana query covers rows written by either
// language, the same reasoning writeDailyMetricsFamilyZeroRowsWithSource
// already documents for its own cross-language metric name.
func (collector *MetricsCollector) writeTeamMetricsDailyRepoCount(output *strings.Builder) {
	writeMetadata(output, "dev_health_team_metrics_daily_repo_count", "Distinct repo_id rows written to team_metrics_daily per (team_id, day) in one write. A value of 1 is an ordinary single-repo team, not a defect (CHAOS-4329).", "histogram")
	writeHistogram(output, "dev_health_team_metrics_daily_repo_count", nil, collector.teamMetricsDailyRepoCount)
}

// writeWorkItemStateMissingAttribution exposes the CHAOS-4278
// team-attribution-READ guard: work items work_item_state processed with no
// primary row in work_item_team_attributions. Should read 0 -- see
// WorkItemStateMissingAttributionObserver's doc comment for why this counter
// exists even though it is expected to never move.
func (collector *MetricsCollector) writeWorkItemStateMissingAttribution(output *strings.Builder) {
	writeMetadata(output, "worker_daily_metrics_work_item_state_missing_attribution_total", "Work items the work_item_state native family processed (they had status transitions) with no primary row in work_item_team_attributions, defaulting to \"unassigned\" (CHAOS-4278). Expected to stay 0.", "counter")
	writeUintSample(output, "worker_daily_metrics_work_item_state_missing_attribution_total", nil, collector.workItemStateMissingAttribution)
}

// dailyMetricsLeaseSeries is the closed cross product of stages and results.
// Every series is pre-seeded so a scrape distinguishes "no stalls" from "the
// worker never reached this code".
func dailyMetricsLeaseSeries() []dailyMetricsLeaseLabels {
	series := make([]dailyMetricsLeaseLabels, 0, 6)
	for _, stage := range []DailyMetricsLeaseStage{DailyMetricsLeaseStageFinalize, DailyMetricsLeaseStagePartition} {
		for _, result := range []DailyMetricsLeaseResult{
			DailyMetricsLeaseResultReclaimed, DailyMetricsLeaseResultReleaseLost, DailyMetricsLeaseResultSnoozed,
		} {
			series = append(series, dailyMetricsLeaseLabels{Stage: stage, Result: result})
		}
	}
	return series
}

// dailyMetricsDiscoverySeries is the closed cross product of triggers and
// outcomes. Every series is pre-seeded so a scrape distinguishes "materialized
// non-empty every time" from "discovery never runs for this trigger".
func dailyMetricsDiscoverySeries() []dailyMetricsDiscoveryLabels {
	series := make([]dailyMetricsDiscoveryLabels, 0, 12)
	for _, trigger := range []DailyMetricsRunTrigger{
		DailyMetricsRunTriggerScheduledFanout, DailyMetricsRunTriggerPostSync,
		DailyMetricsRunTriggerManual, DailyMetricsRunTriggerExternalRecompute,
	} {
		for _, outcome := range []DailyMetricsDiscoveryOutcome{
			DailyMetricsDiscoveryOutcomeMaterialized, DailyMetricsDiscoveryOutcomeNoRepositories,
			DailyMetricsDiscoveryOutcomeRepositoryCapExceeded,
		} {
			series = append(series, dailyMetricsDiscoveryLabels{Trigger: trigger, Outcome: outcome})
		}
	}
	return series
}
