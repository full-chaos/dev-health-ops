package jobruntime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	maxMetricJobs               = 512
	maxMetricQueues             = 32
	maxMetricDomains            = 128
	maxMetricSyncLeases         = 128
	maxMetricStreams            = 64
	maxMetricBudgets            = 128
	maxMetricConcurrencyBudgets = 128
	poolDomain                  = "domain"
	poolQueueControl            = "queue_control"
	poolResultAcquired          = "acquired"
	poolResultTimeout           = "timeout"
	poolResultCancelled         = "cancelled"
	poolResultError             = "error"
)

var durationBuckets = []float64{
	0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900, 3600,
}

// repoCountBuckets (CHAOS-4329) matches Python's
// DEV_HEALTH_TEAM_METRICS_DAILY_REPO_COUNT buckets exactly
// (metrics/prometheus.py) -- small-integer repo fan-out counts, not
// durations.
var repoCountBuckets = []float64{1, 2, 3, 5, 8, 13, 21, 34, 55}

// StreamLabels are pre-registered so stream telemetry cannot create an
// unbounded consumer-group label set.
type StreamLabels struct {
	Stream        string
	ConsumerGroup string
}

// BudgetLabels are pre-registered provider/cost-class dimensions. They never
// contain an organization, repository, or credential identity.
type BudgetLabels struct {
	Provider  string
	CostClass string
}

// ConcurrencyBudgetLabels identify one registry-owned durable budget without
// including organization identity. Tenant identity is a lease-key concern,
// never a metric label.
type ConcurrencyBudgetLabels struct {
	Kind  string
	Scope string
}

// SyncLeaseLabels are pre-registered provider/dataset-family dimensions for
// expired sync-lease recovery. They never contain tenant or repository data.
type SyncLeaseLabels struct {
	Provider      string
	DatasetFamily string
}

// MetricDimensions is the complete low-cardinality vocabulary accepted by a
// MetricsCollector. Jobs normally come from registry-selected queues;
// sync-lease, stream, and budget pairs come from static deployment
// configuration.
type MetricDimensions struct {
	Jobs               []JobLabels
	DomainTypes        []string
	SyncLeases         []SyncLeaseLabels
	Streams            []StreamLabels
	Budgets            []BudgetLabels
	ConcurrencyBudgets []ConcurrencyBudgetLabels
}

type queueLabels struct {
	Queue string
}

type jobResultLabels struct {
	Job    JobLabels
	Result Result
}

type attemptLabels struct {
	Kind     string
	Result   Result
	Category ErrorCategory
}

type cancellationLabels struct {
	Kind   string
	Reason ErrorCategory
}

type deterministicFailureLabels struct {
	Kind   string
	Reason Reason
}

type syncLeaseResultLabels struct {
	Lease  SyncLeaseLabels
	Result SyncLeaseResult
}

type concurrencyBudgetResultLabels struct {
	Budget ConcurrencyBudgetLabels
	Result string
}

type poolAcquireLabels struct {
	Pool   string
	Result string
}

type histogram struct {
	bounds  []float64
	buckets []uint64
	count   uint64
	sum     float64
}

func newHistogram() *histogram {
	return newHistogramWithBounds(durationBuckets)
}

// newHistogramWithBounds builds a histogram over a caller-supplied bucket
// boundary set instead of the package-default duration buckets (CHAOS-4329:
// teamMetricsDailyRepoCount is a small-integer repo-fan-out count, not a
// duration, so the 0.01s..3600s duration buckets would put every real
// observation in the same bucket).
func newHistogramWithBounds(bounds []float64) *histogram {
	return &histogram{bounds: bounds, buckets: make([]uint64, len(bounds)+1)}
}

func (histogram *histogram) observe(value float64) {
	index := len(histogram.bounds)
	for candidate, upperBound := range histogram.bounds {
		if value <= upperBound {
			index = candidate
			break
		}
	}
	histogram.buckets[index]++
	histogram.count++
	histogram.sum += value
}

// MetricsCollector is a dependency-free Prometheus collector and implements
// Observer. All mutable state is protected by one mutex so related running and
// attempt updates are observed consistently during exposition.
type MetricsCollector struct {
	mu sync.RWMutex

	allowedJobs               map[JobLabels]struct{}
	allowedQueues             map[queueLabels]struct{}
	allowedKinds              map[string]struct{}
	allowedDomains            map[string]struct{}
	allowedSyncLeases         map[SyncLeaseLabels]struct{}
	allowedStreams            map[StreamLabels]struct{}
	allowedBudgets            map[BudgetLabels]struct{}
	allowedConcurrencyBudgets map[ConcurrencyBudgetLabels]struct{}

	runtimeInfo *RuntimeInfo

	jobsAvailable                        map[JobLabels]int64
	jobOldestAge                         map[queueLabels]float64
	jobsScheduled                        map[queueLabels]int64
	jobsRetryable                        map[queueLabels]int64
	jobsRunning                          map[JobLabels]int64
	executionSaturation                  map[queueLabels]float64
	jobWait                              map[JobLabels]*histogram
	jobDuration                          map[jobResultLabels]*histogram
	jobAttempts                          map[attemptLabels]uint64
	jobPanics                            map[string]uint64
	cancellations                        map[cancellationLabels]uint64
	deterministicFailures                map[deterministicFailureLabels]uint64
	domainMismatch                       map[string]uint64
	syncLeaseExpired                     map[syncLeaseResultLabels]uint64
	reportRunLeaseExpired                map[ReportRunLeaseResult]uint64
	idempotencyRenewalRetired            map[IdempotencyRenewalRetiredReason]uint64
	dailyMetricsLease                    map[dailyMetricsLeaseLabels]uint64
	dailyMetricsDiscovery                map[dailyMetricsDiscoveryLabels]uint64
	dailyMetricsFamilyZeroRowsWithSource map[string]uint64
	// dailyMetricsRedrive (CHAOS-4358) counts operator-invoked stranded-
	// partition redrive activity by bounded reason. See
	// dailyMetricsRedriveReasons for the vocabulary.
	dailyMetricsRedrive map[string]uint64
	// dailyMetricsFinalizeSweep (CHAOS-4389) counts stranded-finalize sweep
	// activity by bounded outcome. See dailyMetricsFinalizeSweepOutcomes for
	// the vocabulary.
	dailyMetricsFinalizeSweep map[string]uint64
	// dailyMetricsRunMarker (CHAOS-8710) counts run-marker appends keyed
	// "<state>/<outcome>". See dailyMetricsRunMarkerStates/Outcomes.
	dailyMetricsRunMarker map[string]uint64
	// dailyMetricsBlockedRun (CHAOS-5040) counts blocked-run reconcile
	// transitions by bounded outcome. See dailyMetricsBlockedRunOutcomes.
	dailyMetricsBlockedRun map[string]uint64
	// dailyMetricsFinalizeLedgerRepair (CHAOS-4409) counts finalize-ledger
	// bulk-repair activity by bounded outcome. See
	// dailyMetricsFinalizeLedgerRepairOutcomes for the vocabulary. No
	// production caller wires this today -- see
	// ObserveDailyMetricsFinalizeLedgerRepair's own doc comment -- it exists
	// so a future long-running caller (or a test asserting the contract) has
	// a real series to observe, matching
	// ObserveRemainingMetricsManualBackfill's precedent for the identical
	// one-shot-CLI-cannot-be-scraped constraint.
	dailyMetricsFinalizeLedgerRepair map[string]uint64
	// dailyMetricsFinalizeRedrive (CHAOS-4405) counts operator-invoked
	// historical finalize-redrive activity by bounded outcome, per calendar
	// day considered. See dailyMetricsFinalizeRedriveOutcomes for the
	// vocabulary.
	dailyMetricsFinalizeRedrive map[string]uint64
	// dailyMetricsPartitionRecompute (CHAOS-4459) counts operator-invoked
	// historical partition-recompute activity by family and bounded
	// outcome, per calendar day considered. See
	// dailyMetricsPartitionRecomputeOutcomes for the vocabulary.
	dailyMetricsPartitionRecompute map[dailyMetricsPartitionRecomputeLabels]uint64
	// Native family compute (CHAOS-4276, the daily bridge's per-partition
	// counterpart to the DORA/capacity counters above). Duration is tracked
	// per family since native families are cut over independently and one
	// family's compute cost tells nothing about another's.
	dailyMetricsNativeFamilyOutcome     map[dailyMetricsNativeFamilyOutcomeLabels]uint64
	dailyMetricsNativeFamilyRowsWritten map[string]uint64
	dailyMetricsNativeFamilyDuration    map[string]*histogram
	// Native issue<->issue edge builder (CHAOS-4766). Rows are counted by
	// bounded per-row disposition; runs and duration are separate because a
	// build that reads zero rows is a legitimate quiet org, not a failure,
	// and only the run counter separates that from a step that stopped
	// running at all.
	workGraphIssueEdgeRows     map[WorkGraphIssueEdgeOutcome]uint64
	workGraphIssueEdgeRuns     uint64
	workGraphIssueEdgeDuration *histogram
	// Ambiguous-refused terminal persistence (CHAOS-4319). See
	// DailyMetricsCompatRetryDecision's doc comment for why Go only ever
	// records the "persisted_failed" half of this decision axis.
	dailyMetricsCompatRetry map[DailyMetricsCompatRetryDecision]uint64
	// teamMetricsDailyRepoCount (CHAOS-4329): distinct repo_id rows written
	// per (team_id, day) in one team_metrics_daily write. Unlabeled --
	// deliberately no team_id label, same cardinality discipline as every
	// other per-tenant-identity signal in this file.
	teamMetricsDailyRepoCount *histogram
	// workItemStateMissingAttribution (CHAOS-4278): count of work items this
	// family processed (they have status transitions) with NO primary row in
	// work_item_team_attributions -- see
	// WorkItemStateMissingAttributionObserver's doc comment. A plain scalar
	// counter, not a histogram: this is a defect-visibility guard on the
	// team-attribution READ contract, not a distribution anyone needs
	// percentiles of.
	workItemStateMissingAttribution uint64
	postSyncFanout                  map[PostSyncFanoutOutcome]uint64
	postSyncTouchedDays             map[PostSyncTouchedDaysEvent]uint64
	touchedDaysDrain                map[TouchedDaysDrainEvent]uint64
	// touchedDaysOldestPendingAge is the age each organization's last drain
	// pass in this process reported, with the time of the report. An
	// organization with nothing pending has no entry.
	touchedDaysOldestPendingAge map[string]touchedDaysPendingAge
	// touchedDaysPendingAgeNow is the clock of the staleness bound of those
	// entries; nil means time.Now.
	touchedDaysPendingAgeNow func() time.Time
	// teamRepoOwnershipDerivation (CHAOS-4365 item 1b): per-outcome counter for
	// sync.team_repo_ownership_derivation's worker; teamRepoOwnershipDerivationRowCount
	// is the paired rows-written histogram, observed only on the
	// rows_written outcome -- same pairing convention as
	// teamMetricsDailyRepoCount above.
	teamRepoOwnershipDerivation         map[TeamRepoOwnershipDerivationOutcome]uint64
	teamRepoOwnershipDerivationRowCount *histogram
	// teamRepoOwnershipResolutionArm (CHAOS-4458 part (b)): per-arm counter
	// of rows produced by each identity resolution -- see
	// TeamRepoOwnershipResolutionArm's doc comment.
	teamRepoOwnershipResolutionArm map[TeamRepoOwnershipResolutionArm]uint64
	// investmentRepoAttribution (CHAOS-5458): per-source counter of the
	// components investment.materialize's native executor resolved a
	// repository for in one run -- see InvestmentRepoAttributionSource's doc
	// comment.
	investmentRepoAttribution map[InvestmentRepoAttributionSource]uint64
	// investmentShadow* (CHAOS-8869): the counters of the shadow
	// categorization phase -- see InvestmentShadowPhase.
	investmentShadowAttempts           map[investmentShadowAttemptLabels]uint64
	investmentShadowAttemptLatency     *histogram
	investmentShadowStops              map[string]uint64
	investmentShadowCancelledRuns      uint64
	investmentShadowPanicsRecovered    uint64
	investmentShadowAttemptWriteErrors uint64
	investmentShadowAttemptRowsDropped uint64
	// investmentServedOutcomes (CHAOS-8914): the outcomes of the served
	// decision mode -- see InvestmentServedRun.
	investmentServedOutcomes map[investmentServedOutcomeLabels]uint64
	// investmentLLMState (CHAOS-8722): the investment LLM request, validation
	// and outcome series; nil until the first observation.
	investmentLLMState *investmentLLMState
	// incidentValidFromGuardRows (CHAOS-4269/CHAOS-4295): per-reason counter
	// of operational_service_repository_mappings rows IncidentExecutor's
	// loader matched, split by whether the NULL-OK valid_from guard was
	// load-bearing for that row -- see IncidentValidFromGuardObserver.
	incidentValidFromGuardRows map[IncidentValidFromGuardReason]uint64
	// teamCatalogDispatch/teamCatalogRowsWritten (CHAOS-4431): per-call
	// dispatch outcome for the native/bridge team-catalog split, and rows a
	// native collector actually wrote per destination table.
	teamCatalogDispatch    map[teamCatalogDispatchLabels]uint64
	teamCatalogRowsWritten map[teamCatalogRowsLabels]uint64
	workGraphReleaseLost   uint64
	remainingReleaseLost   uint64
	// remainingOpenDayZeroRow (CHAOS-4384), keyed by family (only "dora"
	// today -- remainingMetricsOpenDayZeroRowFamilies). Counts a dora
	// cross-trigger coverage check finding a 0-row succeeded partition for a
	// day that has not closed yet, and therefore refusing to treat it as
	// terminal coverage.
	remainingOpenDayZeroRow map[string]uint64
	// remainingManualOverlap (CHAOS-9692), keyed by family (only "dora" --
	// remainingMetricsManualOverlapFamilies). Counts an automatic start whose
	// window shares a day with a pending or running manual run, per overlapped
	// manual run.
	remainingManualOverlap map[string]uint64
	// remainingManualBackfill (CHAOS-4254), keyed by family and outcome. See
	// RemainingMetricsManualBackfillOutcome for the outcome vocabulary.
	remainingManualBackfill map[remainingMetricsManualBackfillLabels]uint64
	// remainingScopeRefusal (CHAOS-5395), keyed by family and reason. See
	// remainingMetricsScopeRefusalReasons for the reason vocabulary.
	remainingScopeRefusal map[remainingMetricsScopeRefusalLabels]uint64
	zeroUnitFinalizations map[zeroUnitFinalizationLabels]uint64

	// Coverage-cache invalidation pair (CHAOS-4226), keyed by clamped
	// provider. Both maps gain the key on the first emit so the consumed
	// series is present (at 0) whenever the emitted series is.
	coverageCacheInvalidationsEmitted  map[string]uint64
	coverageCacheInvalidationsConsumed map[string]uint64

	// External ingest, work_item -> project reassignment (CHAOS-4194).
	//
	// These two are a PAIR and only mean something together. The sunk counter
	// alone cannot distinguish "no provider reassigned anything today" from
	// "every event was refused at the registry", which are the same flat line
	// and opposite operational situations. Before this, a producer shipping
	// against an unregistered kind saw a clean successful sync and no rows,
	// with nothing outward to look at.
	externalProjectMembershipsSunk map[string]uint64
	externalRecordRefusals         map[externalRefusalLabels]uint64

	// Native DORA compute (CHAOS-3092 R1). The HTTP compatibility bridge could
	// only ever report a status code, so a partition that computed nothing and
	// a partition that computed everything were indistinguishable from the
	// outside. Going native is the moment the work itself becomes observable.
	doraPartitions    uint64
	doraDays          uint64
	doraRowsWritten   uint64
	doraSkippedRows   uint64
	doraEmptyOutcomes uint64
	// doraRefusals counts native DORA construction refusals BY REASON.
	//
	// It exists because absence is not a signal: worker_dora_native_partitions
	// _total sitting at zero means "unproven", not "healthy", and an alert
	// cannot distinguish a refused executor from a quiet day. This is the
	// positive statement an alert can bind to.
	doraRefusals map[string]uint64

	// Native release_impact compute (CHAOS-4296/CHAOS-4258). Same rationale as
	// the DORA counters above: the HTTP compatibility bridge could only report
	// a status code, so going native is what makes the work itself observable.
	//
	// releaseImpactDegradedMissingTelemetry is CHAOS-4258's whole point: before
	// it, a day with deployments but no telemetry and a genuinely quiet day
	// were BOTH rows_written=0, indistinguishable from the outside. It stays an
	// aggregate total rather than per-org -- org_id is an unbounded label in
	// this codebase's metrics (every other label here is a small closed set:
	// family, reason, outcome, pool, provider) and would turn one counter into
	// unbounded cardinality; per-org detail belongs to the structured log the
	// executor also emits, not this series.
	releaseImpactPartitions               uint64
	releaseImpactDays                     uint64
	releaseImpactRowsWritten              uint64
	releaseImpactEmptyOutcomes            uint64
	releaseImpactDegradedMissingTelemetry uint64

	// workItemAttributionRefusals counts native work item attribution
	// backstop construction refusals BY REASON, for the same reason
	// doraRefusals exists: absence is not a signal.
	workItemAttributionRefusals map[string]uint64
	// workItemAttributionRuns and its sub-counters track one completed
	// run each: orgWide/scoped/noop are mutually exclusive per run (see
	// ObserveWorkItemAttributionRun's doc comment); repo/project scopes and
	// items/rows are cumulative totals across every run.
	workItemAttributionRuns          uint64
	workItemAttributionOrgWideRuns   uint64
	workItemAttributionScopedRuns    uint64
	workItemAttributionNoopRuns      uint64
	workItemAttributionRepoScopes    uint64
	workItemAttributionProjectScopes uint64
	workItemAttributionItemsSeen     uint64
	workItemAttributionRowsWritten   uint64

	// recommendationsRefusals counts native recommendations construction
	// refusals BY REASON, for the same reason doraRefusals exists: absence is
	// not a signal. A recommendations kind that never registered writes no
	// rows, and no rows is indistinguishable from a period in which no team
	// tripped a rule -- which is a perfectly ordinary outcome for this family.
	recommendationsRefusals map[string]uint64

	// recommendationsReadinessFailOpen counts readiness-gate reads that FAILED
	// and were treated as ready anyway, by bounded error class.
	//
	// recommendationsReadinessSkipped counts org/days deliberately skipped
	// because the daily run was demonstrably unfinished. Both are silent by
	// default: a skipped org writes no rows, and no rows is indistinguishable
	// from a day on which no team tripped a rule -- an ordinary result for this
	// family. They are the positive statement an operator can bind to.
	recommendationsReadinessFailOpen map[string]uint64
	recommendationsReadinessSkipped  uint64

	// Report-domain dedup guard (CHAOS-4140). The weekly-report engine
	// (internal/jobs/report) reads several append-only daily rollup tables
	// through a latest-generation subquery (dedupFromSource) because a
	// legitimate re-drive -- a DORA partition retry, a cicd/deploy/incident
	// post-sync re-trigger -- writes a fresh computed_at generation without
	// deleting the prior one. Both maps are keyed by "<table>|<reason>" and
	// gain the key together on first emit, so observedRows and skippedRows
	// for the same key are always both present -- skipped==0 is itself an
	// informative reading (this query's key range currently carries no
	// duplicate generation), not an absent series.
	reportDedupObservedRows map[string]uint64
	reportDedupSkippedRows  map[string]uint64

	// budgetEstimateFailures counts dispatch_sync_run's BudgetGuard falling
	// open on a bridge estimate fetch, by reason (CHAOS-4175). Standing
	// order: new fail-open logic must carry a counter, so a fetch that
	// silently admits units with zero budget checked cannot go unnoticed --
	// zero here means "the estimate bridge stayed healthy," not "nothing to
	// measure."
	budgetEstimateFailures map[string]uint64

	// Native capacity compute (CUT-20 R2). capacitySkippedScopes is the one
	// that matters most: Python skips a scope with no history or no positive
	// item target by logging and continuing, so without a counter a run that
	// forecast nothing is indistinguishable from a run that had nothing to
	// forecast.
	capacityPartitions    uint64
	capacityScopes        uint64
	capacityRowsWritten   uint64
	capacitySkippedScopes uint64
	capacityRefusals      map[string]uint64

	// Native complexity compute (CHAOS-4291). complexityBlameUnusableRepos
	// matters most: a repo whose only source is git_blame with no usable line
	// text is a data-quality gap, not a partition failure, so without a
	// counter it is indistinguishable from a repo that simply had nothing
	// changed.
	complexityPartitions         uint64
	complexityReposScanned       uint64
	complexityReposWithData      uint64
	complexityBlameUnusableRepos uint64
	complexityRefusals           map[string]uint64

	// Native membership-backfill compute (CHAOS-4282, CHAOS-2439/2433).
	// membershipRuns counts ComputeOrg calls (one per org-wide or repo-scoped
	// run), not partitions -- a partition and a run are the same thing for
	// this kind, but the field is named for what it counts, not for the
	// caller's vocabulary. Skipped units and dropped edges/nodes both matter
	// for the same reason capacitySkippedScopes does: a run that projected
	// nothing is otherwise indistinguishable from one that had nothing to
	// project.
	membershipRuns                uint64
	membershipComponents          uint64
	membershipMatched             uint64
	membershipSkipped             uint64
	membershipRowsWritten         uint64
	membershipOversizedComponents uint64
	membershipDroppedEdges        uint64
	membershipDroppedNodes        uint64
	// membershipPruneFailures counts a retention prune (keep-latest-2) that
	// failed (codex round 1, #2177, P2). The partition still succeeds --
	// retention is best-effort by design -- so without this counter a
	// PERSISTENT prune failure was invisible: old generations would
	// accumulate with no signal anywhere.
	membershipPruneFailures uint64
	// membershipMarkerLagAlerts counts a freshly published completion
	// marker whose own lag behind the newest investment computation
	// exceeded the alert bound. membershipMarkerLagSecondsLast is the
	// most recent such lag, in seconds -- a gauge (last-observed value,
	// overwritten on every alert-worthy run), not an accumulating sum,
	// so an operator reads how far behind the marker currently is, not
	// a total that only ever grows.
	membershipMarkerLagAlerts      uint64
	membershipMarkerLagSecondsLast uint64
	membershipRefusals             map[string]uint64

	streamLag                 map[StreamLabels]int64
	streamPending             map[StreamLabels]int64
	streamOldestPending       map[StreamLabels]float64
	budgetWait                map[BudgetLabels]*histogram
	concurrencyBudgetCapacity map[ConcurrencyBudgetLabels]int64
	concurrencyBudgetLeased   map[ConcurrencyBudgetLabels]int64
	concurrencyBudgetWait     map[ConcurrencyBudgetLabels]*histogram
	concurrencyBudgetEvents   map[concurrencyBudgetResultLabels]uint64
	poolSaturation            map[string]float64
	poolAcquire               map[poolAcquireLabels]*histogram
}

var _ Observer = (*MetricsCollector)(nil)
var _ SyncLeaseObserver = (*MetricsCollector)(nil)
var _ ReportRunLeaseObserver = (*MetricsCollector)(nil)
var _ DailyMetricsLeaseObserver = (*MetricsCollector)(nil)
var _ DailyMetricsDiscoveryObserver = (*MetricsCollector)(nil)
var _ DailyMetricsZeroRowsObserver = (*MetricsCollector)(nil)
var _ DailyMetricsNativeFamilyObserver = (*MetricsCollector)(nil)
var _ IncidentValidFromGuardObserver = (*MetricsCollector)(nil)
var _ DailyMetricsCompatRetryObserver = (*MetricsCollector)(nil)
var _ PostSyncFanoutObserver = (*MetricsCollector)(nil)
var _ PostSyncTouchedDaysObserver = (*MetricsCollector)(nil)
var _ TouchedDaysDrainObserver = (*MetricsCollector)(nil)
var _ TeamRepoOwnershipDerivationObserver = (*MetricsCollector)(nil)
var _ InvestmentRepoAttributionObserver = (*MetricsCollector)(nil)
var _ InvestmentShadowPhaseObserver = (*MetricsCollector)(nil)
var _ InvestmentServedRunObserver = (*MetricsCollector)(nil)
var _ TeamCatalogObserver = (*MetricsCollector)(nil)
var _ WorkGraphLeaseObserver = (*MetricsCollector)(nil)
var _ RemainingMetricsLeaseObserver = (*MetricsCollector)(nil)
var _ RemainingMetricsOpenDayZeroRowObserver = (*MetricsCollector)(nil)
var _ RemainingMetricsManualOverlapObserver = (*MetricsCollector)(nil)
var _ RemainingMetricsManualBackfillObserver = (*MetricsCollector)(nil)
var _ ZeroUnitFinalizationObserver = (*MetricsCollector)(nil)
var _ CoverageCacheInvalidationObserver = (*MetricsCollector)(nil)
var _ TeamMetricsDailyRepoCountObserver = (*MetricsCollector)(nil)
var _ WorkItemStateMissingAttributionObserver = (*MetricsCollector)(nil)
var _ DailyMetricsRedriveObserver = (*MetricsCollector)(nil)
var _ DailyMetricsFinalizeSweepObserver = (*MetricsCollector)(nil)
var _ DailyMetricsRunMarkerObserver = (*MetricsCollector)(nil)
var _ DailyMetricsBlockedRunObserver = (*MetricsCollector)(nil)
var _ DailyMetricsFinalizeLedgerRepairObserver = (*MetricsCollector)(nil)
var _ DailyMetricsFinalizeRedriveObserver = (*MetricsCollector)(nil)
var _ DailyMetricsPartitionRecomputeObserver = (*MetricsCollector)(nil)

func NewMetricsCollector(dimensions MetricDimensions) (*MetricsCollector, error) {
	if len(dimensions.Jobs) > maxMetricJobs {
		return nil, errors.New("metric job dimensions exceed bounds")
	}
	if len(dimensions.DomainTypes) > maxMetricDomains ||
		len(dimensions.SyncLeases) > maxMetricSyncLeases || len(dimensions.Streams) > maxMetricStreams ||
		len(dimensions.Budgets) > maxMetricBudgets || len(dimensions.ConcurrencyBudgets) > maxMetricConcurrencyBudgets {
		return nil, errors.New("metric dimensions exceed cardinality bounds")
	}

	collector := &MetricsCollector{
		allowedJobs:                          make(map[JobLabels]struct{}, len(dimensions.Jobs)),
		allowedQueues:                        make(map[queueLabels]struct{}),
		allowedKinds:                         make(map[string]struct{}),
		allowedDomains:                       make(map[string]struct{}, len(dimensions.DomainTypes)),
		allowedSyncLeases:                    make(map[SyncLeaseLabels]struct{}, len(dimensions.SyncLeases)),
		allowedStreams:                       make(map[StreamLabels]struct{}, len(dimensions.Streams)),
		allowedBudgets:                       make(map[BudgetLabels]struct{}, len(dimensions.Budgets)),
		allowedConcurrencyBudgets:            make(map[ConcurrencyBudgetLabels]struct{}, len(dimensions.ConcurrencyBudgets)),
		dailyMetricsCompatRetry:              make(map[DailyMetricsCompatRetryDecision]uint64, len(dailyMetricsCompatRetryDecisions())),
		dailyMetricsNativeFamilyOutcome:      make(map[dailyMetricsNativeFamilyOutcomeLabels]uint64, len(dailyMetricsNativeFamilies)*len(dailyMetricsNativeFamilyOutcomes())),
		dailyMetricsNativeFamilyRowsWritten:  make(map[string]uint64, len(dailyMetricsNativeFamilies)),
		workGraphIssueEdgeRows:               make(map[WorkGraphIssueEdgeOutcome]uint64, len(workGraphIssueEdgeOutcomes())),
		dailyMetricsNativeFamilyDuration:     make(map[string]*histogram, len(dailyMetricsNativeFamilies)),
		teamMetricsDailyRepoCount:            newHistogramWithBounds(repoCountBuckets),
		jobsAvailable:                        make(map[JobLabels]int64, len(dimensions.Jobs)),
		jobOldestAge:                         make(map[queueLabels]float64),
		jobsScheduled:                        make(map[queueLabels]int64),
		jobsRetryable:                        make(map[queueLabels]int64),
		jobsRunning:                          make(map[JobLabels]int64, len(dimensions.Jobs)),
		executionSaturation:                  make(map[queueLabels]float64),
		jobWait:                              make(map[JobLabels]*histogram, len(dimensions.Jobs)),
		jobDuration:                          make(map[jobResultLabels]*histogram),
		jobAttempts:                          make(map[attemptLabels]uint64),
		jobPanics:                            make(map[string]uint64),
		cancellations:                        make(map[cancellationLabels]uint64),
		deterministicFailures:                make(map[deterministicFailureLabels]uint64),
		domainMismatch:                       make(map[string]uint64, len(dimensions.DomainTypes)),
		syncLeaseExpired:                     make(map[syncLeaseResultLabels]uint64, len(dimensions.SyncLeases)*len(syncLeaseResults())),
		reportRunLeaseExpired:                make(map[ReportRunLeaseResult]uint64, len(reportRunLeaseResults())),
		idempotencyRenewalRetired:            make(map[IdempotencyRenewalRetiredReason]uint64, len(idempotencyRenewalRetiredReasons())),
		dailyMetricsLease:                    make(map[dailyMetricsLeaseLabels]uint64, len(dailyMetricsLeaseSeries())),
		dailyMetricsDiscovery:                make(map[dailyMetricsDiscoveryLabels]uint64, len(dailyMetricsDiscoverySeries())),
		dailyMetricsFamilyZeroRowsWithSource: make(map[string]uint64, len(dailyMetricsZeroRowsWithSourceFamilies)),
		remainingOpenDayZeroRow:              make(map[string]uint64, len(remainingMetricsOpenDayZeroRowFamilies)),
		remainingManualOverlap:               make(map[string]uint64, len(remainingMetricsManualOverlapFamilies)),
		remainingManualBackfill:              make(map[remainingMetricsManualBackfillLabels]uint64, len(remainingMetricsManualBackfillFamilies)*len(remainingMetricsManualBackfillOutcomes())),
		remainingScopeRefusal:                make(map[remainingMetricsScopeRefusalLabels]uint64, len(remainingMetricsScopeRefusalFamilies)*len(remainingMetricsScopeRefusalReasons)),
		dailyMetricsRedrive:                  make(map[string]uint64, len(dailyMetricsRedriveReasons)),
		dailyMetricsFinalizeSweep:            make(map[string]uint64, len(dailyMetricsFinalizeSweepOutcomes)),
		dailyMetricsRunMarker:                make(map[string]uint64, len(dailyMetricsRunMarkerStates)*len(dailyMetricsRunMarkerOutcomes)),
		dailyMetricsBlockedRun:               make(map[string]uint64, len(dailyMetricsBlockedRunOutcomes)),
		dailyMetricsFinalizeLedgerRepair:     make(map[string]uint64, len(dailyMetricsFinalizeLedgerRepairOutcomes)),
		dailyMetricsFinalizeRedrive:          make(map[string]uint64, len(dailyMetricsFinalizeRedriveOutcomes)),
		dailyMetricsPartitionRecompute:       make(map[dailyMetricsPartitionRecomputeLabels]uint64, len(dailyMetricsPartitionRecomputeFamilies)*len(dailyMetricsPartitionRecomputeOutcomes)),
		postSyncFanout:                       make(map[PostSyncFanoutOutcome]uint64, len(postSyncFanoutOutcomes())),
		postSyncTouchedDays:                  make(map[PostSyncTouchedDaysEvent]uint64, len(postSyncTouchedDaysEvents())),
		touchedDaysDrain:                     make(map[TouchedDaysDrainEvent]uint64, len(touchedDaysDrainEvents())),
		touchedDaysOldestPendingAge:          make(map[string]touchedDaysPendingAge),
		teamRepoOwnershipDerivation:          make(map[TeamRepoOwnershipDerivationOutcome]uint64, len(teamRepoOwnershipDerivationOutcomes())),
		teamRepoOwnershipDerivationRowCount:  newHistogramWithBounds(repoCountBuckets),
		teamRepoOwnershipResolutionArm:       make(map[TeamRepoOwnershipResolutionArm]uint64, len(teamRepoOwnershipResolutionArms())),
		investmentRepoAttribution:            make(map[InvestmentRepoAttributionSource]uint64, len(investmentRepoAttributionSources())),
		investmentShadowAttempts:             make(map[investmentShadowAttemptLabels]uint64),
		investmentServedOutcomes:             make(map[investmentServedOutcomeLabels]uint64),
		investmentShadowAttemptLatency:       newHistogramWithBounds(investmentShadowLatencyBuckets),
		investmentShadowStops:                make(map[string]uint64, len(InvestmentShadowStopReasons())),
		incidentValidFromGuardRows:           make(map[IncidentValidFromGuardReason]uint64, len(incidentValidFromGuardReasons())),
		teamCatalogDispatch:                  make(map[teamCatalogDispatchLabels]uint64),
		teamCatalogRowsWritten:               make(map[teamCatalogRowsLabels]uint64),
		zeroUnitFinalizations:                make(map[zeroUnitFinalizationLabels]uint64),
		coverageCacheInvalidationsEmitted:    make(map[string]uint64),
		coverageCacheInvalidationsConsumed:   make(map[string]uint64),
		externalProjectMembershipsSunk:       make(map[string]uint64),
		externalRecordRefusals:               make(map[externalRefusalLabels]uint64),
		streamLag:                            make(map[StreamLabels]int64, len(dimensions.Streams)),
		streamPending:                        make(map[StreamLabels]int64, len(dimensions.Streams)),
		streamOldestPending:                  make(map[StreamLabels]float64, len(dimensions.Streams)),
		budgetWait:                           make(map[BudgetLabels]*histogram, len(dimensions.Budgets)),
		concurrencyBudgetCapacity:            make(map[ConcurrencyBudgetLabels]int64, len(dimensions.ConcurrencyBudgets)),
		concurrencyBudgetLeased:              make(map[ConcurrencyBudgetLabels]int64, len(dimensions.ConcurrencyBudgets)),
		concurrencyBudgetWait:                make(map[ConcurrencyBudgetLabels]*histogram, len(dimensions.ConcurrencyBudgets)),
		concurrencyBudgetEvents:              make(map[concurrencyBudgetResultLabels]uint64, len(dimensions.ConcurrencyBudgets)*2),
		poolSaturation:                       map[string]float64{poolDomain: 0, poolQueueControl: 0},
		poolAcquire:                          make(map[poolAcquireLabels]*histogram, 8),
	}
	for _, labels := range dimensions.Jobs {
		if err := validateJobLabels(labels); err != nil {
			return nil, err
		}
		if _, duplicate := collector.allowedJobs[labels]; duplicate {
			return nil, errors.New("duplicate metric job dimensions")
		}
		collector.allowedJobs[labels] = struct{}{}
		queue := queueLabels{Queue: labels.Queue}
		collector.allowedQueues[queue] = struct{}{}
		collector.allowedKinds[labels.Kind] = struct{}{}
		collector.executionSaturation[queue] = 0
		collector.jobsAvailable[labels] = 0
		collector.jobsRunning[labels] = 0
		collector.jobWait[labels] = newHistogram()
		collector.jobPanics[labels.Kind] = 0
	}
	for labels := range collector.allowedQueues {
		collector.jobOldestAge[labels] = 0
		collector.jobsScheduled[labels] = 0
		collector.jobsRetryable[labels] = 0
	}
	if len(collector.allowedQueues) > maxMetricQueues {
		return nil, errors.New("metric queue dimensions exceed bounds")
	}
	for _, domainType := range dimensions.DomainTypes {
		if !metricIdentifier(domainType, 64) {
			return nil, errors.New("invalid metric domain dimension")
		}
		if _, duplicate := collector.allowedDomains[domainType]; duplicate {
			return nil, errors.New("duplicate metric domain dimension")
		}
		collector.allowedDomains[domainType] = struct{}{}
		collector.domainMismatch[domainType] = 0
	}
	for _, labels := range dimensions.SyncLeases {
		if !metricIdentifier(labels.Provider, 64) || !metricIdentifier(labels.DatasetFamily, 96) {
			return nil, errors.New("invalid metric sync lease dimensions")
		}
		if _, duplicate := collector.allowedSyncLeases[labels]; duplicate {
			return nil, errors.New("duplicate metric sync lease dimensions")
		}
		collector.allowedSyncLeases[labels] = struct{}{}
		for _, result := range syncLeaseResults() {
			collector.syncLeaseExpired[syncLeaseResultLabels{Lease: labels, Result: result}] = 0
		}
	}
	for _, result := range reportRunLeaseResults() {
		collector.reportRunLeaseExpired[result] = 0
	}
	for _, reason := range idempotencyRenewalRetiredReasons() {
		collector.idempotencyRenewalRetired[reason] = 0
	}
	for _, labels := range dailyMetricsLeaseSeries() {
		collector.dailyMetricsLease[labels] = 0
	}
	for _, labels := range dailyMetricsDiscoverySeries() {
		collector.dailyMetricsDiscovery[labels] = 0
	}
	for _, family := range dailyMetricsZeroRowsWithSourceFamilies {
		collector.dailyMetricsFamilyZeroRowsWithSource[family] = 0
	}
	for _, family := range remainingMetricsOpenDayZeroRowFamilies {
		collector.remainingOpenDayZeroRow[family] = 0
	}
	for _, family := range remainingMetricsManualOverlapFamilies {
		collector.remainingManualOverlap[family] = 0
	}
	for _, family := range remainingMetricsManualBackfillFamilies {
		for _, outcome := range remainingMetricsManualBackfillOutcomes() {
			collector.remainingManualBackfill[remainingMetricsManualBackfillLabels{Family: family, Outcome: outcome}] = 0
		}
	}
	for _, family := range remainingMetricsScopeRefusalFamilies {
		for _, reason := range remainingMetricsScopeRefusalReasons {
			collector.remainingScopeRefusal[remainingMetricsScopeRefusalLabels{Family: family, Reason: reason}] = 0
		}
	}
	for _, reason := range dailyMetricsRedriveReasons {
		collector.dailyMetricsRedrive[reason] = 0
	}
	for _, outcome := range dailyMetricsFinalizeSweepOutcomes {
		collector.dailyMetricsFinalizeSweep[outcome] = 0
	}
	for _, state := range dailyMetricsRunMarkerStates {
		for _, outcome := range dailyMetricsRunMarkerOutcomes {
			collector.dailyMetricsRunMarker[state+"/"+outcome] = 0
		}
	}
	for _, outcome := range dailyMetricsBlockedRunOutcomes {
		collector.dailyMetricsBlockedRun[outcome] = 0
	}
	for _, outcome := range dailyMetricsFinalizeLedgerRepairOutcomes {
		collector.dailyMetricsFinalizeLedgerRepair[outcome] = 0
	}
	for _, outcome := range dailyMetricsFinalizeRedriveOutcomes {
		collector.dailyMetricsFinalizeRedrive[outcome] = 0
	}
	for _, family := range dailyMetricsPartitionRecomputeFamilies {
		for _, outcome := range dailyMetricsPartitionRecomputeOutcomes {
			collector.dailyMetricsPartitionRecompute[dailyMetricsPartitionRecomputeLabels{Family: family, Outcome: outcome}] = 0
		}
	}
	for _, decision := range dailyMetricsCompatRetryDecisions() {
		collector.dailyMetricsCompatRetry[decision] = 0
	}
	for _, family := range dailyMetricsNativeFamilies {
		collector.dailyMetricsNativeFamilyRowsWritten[family] = 0
		collector.dailyMetricsNativeFamilyDuration[family] = newHistogram()
		for _, outcome := range dailyMetricsNativeFamilyOutcomes() {
			collector.dailyMetricsNativeFamilyOutcome[dailyMetricsNativeFamilyOutcomeLabels{Family: family, Outcome: outcome}] = 0
		}
	}
	// Pre-registered at zero so an outcome that has never occurred renders as
	// 0 rather than vanishing. That distinction is the whole point for
	// malformed_pr_id: an absent series and a zero series look identical on a
	// dashboard, but only one of them proves the guard is being evaluated.
	collector.workGraphIssueEdgeDuration = newHistogram()
	for _, outcome := range workGraphIssueEdgeOutcomes() {
		collector.workGraphIssueEdgeRows[outcome] = 0
	}
	for _, labels := range dimensions.Streams {
		if !metricIdentifier(labels.Stream, 96) || !metricIdentifier(labels.ConsumerGroup, 96) {
			return nil, errors.New("invalid metric stream dimensions")
		}
		if _, duplicate := collector.allowedStreams[labels]; duplicate {
			return nil, errors.New("duplicate metric stream dimensions")
		}
		collector.allowedStreams[labels] = struct{}{}
		collector.streamLag[labels] = 0
		collector.streamPending[labels] = 0
		collector.streamOldestPending[labels] = 0
	}
	for _, labels := range dimensions.Budgets {
		if !metricIdentifier(labels.Provider, 64) || !metricIdentifier(labels.CostClass, 64) {
			return nil, errors.New("invalid metric budget dimensions")
		}
		if _, duplicate := collector.allowedBudgets[labels]; duplicate {
			return nil, errors.New("duplicate metric budget dimensions")
		}
		collector.allowedBudgets[labels] = struct{}{}
		collector.budgetWait[labels] = newHistogram()
	}
	for _, labels := range dimensions.ConcurrencyBudgets {
		if !metricIdentifier(labels.Kind, 96) ||
			(labels.Scope != "fleet" && labels.Scope != "organization") {
			return nil, errors.New("invalid concurrency budget dimensions")
		}
		if _, duplicate := collector.allowedConcurrencyBudgets[labels]; duplicate {
			return nil, errors.New("duplicate concurrency budget dimensions")
		}
		collector.allowedConcurrencyBudgets[labels] = struct{}{}
		collector.concurrencyBudgetCapacity[labels] = 0
		collector.concurrencyBudgetLeased[labels] = 0
		collector.concurrencyBudgetWait[labels] = newHistogram()
		for _, result := range []string{"expired", "recovered"} {
			collector.concurrencyBudgetEvents[concurrencyBudgetResultLabels{Budget: labels, Result: result}] = 0
		}
	}
	for _, pool := range []string{poolDomain, poolQueueControl} {
		for _, result := range poolAcquireResults() {
			collector.poolAcquire[poolAcquireLabels{Pool: pool, Result: result}] = newHistogram()
		}
	}
	return collector, nil
}

// DimensionsForQueues derives job and domain dimensions from the validated
// runtime registry. Sync-lease, stream, and budget pairs remain explicit
// inputs here since they come from static deployment configuration rather
// than the job registry.
func DimensionsForQueues(registry *Registry, queues []string, streams []StreamLabels, budgets []BudgetLabels, syncLeases []SyncLeaseLabels, concurrencyBudgets ...[]ConcurrencyBudgetLabels) (MetricDimensions, error) {
	if registry == nil {
		return MetricDimensions{}, errors.New("runtime registry is required")
	}
	descriptors, err := registry.SelectedQueues(queues)
	if err != nil {
		return MetricDimensions{}, err
	}
	if len(descriptors) == 0 {
		return MetricDimensions{}, errors.New("runtime queues have no registered jobs")
	}
	dimensions := MetricDimensions{
		Streams:    append([]StreamLabels(nil), streams...),
		Budgets:    append([]BudgetLabels(nil), budgets...),
		SyncLeases: append([]SyncLeaseLabels(nil), syncLeases...),
	}
	if len(concurrencyBudgets) > 0 {
		dimensions.ConcurrencyBudgets = append([]ConcurrencyBudgetLabels(nil), concurrencyBudgets[0]...)
	}
	domains := make(map[string]struct{})
	for _, descriptor := range descriptors {
		dimensions.Jobs = append(dimensions.Jobs, JobLabels{
			Queue: descriptor.Queue,
			Kind:  descriptor.Kind,
		})
		domains[descriptor.DomainLink] = struct{}{}
	}
	for domainType := range domains {
		dimensions.DomainTypes = append(dimensions.DomainTypes, domainType)
	}
	sort.Strings(dimensions.DomainTypes)
	return dimensions, nil
}

func (collector *MetricsCollector) RuntimeRegistered(_ context.Context, info RuntimeInfo) {
	if !boundedIdentity(info.Version, 128) || !boundedIdentity(info.Commit, 128) {
		return
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	copy := info
	collector.runtimeInfo = &copy
}

func (collector *MetricsCollector) JobStarted(_ context.Context, labels JobLabels) {
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.allowedJobs[labels]; !ok {
		return
	}
	collector.jobsRunning[labels]++
}

func (collector *MetricsCollector) JobFinished(_ context.Context, labels JobLabels, result Result, category ErrorCategory, duration time.Duration) {
	if !validOutcome(result, category) || duration < 0 {
		return
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.allowedJobs[labels]; !ok {
		return
	}
	if collector.jobsRunning[labels] > 0 {
		collector.jobsRunning[labels]--
	}
	durationLabels := jobResultLabels{Job: labels, Result: result}
	metric := collector.jobDuration[durationLabels]
	if metric == nil {
		metric = newHistogram()
		collector.jobDuration[durationLabels] = metric
	}
	metric.observe(duration.Seconds())
	collector.jobAttempts[attemptLabels{Kind: labels.Kind, Result: result, Category: category}]++
}

func (collector *MetricsCollector) JobPanicked(_ context.Context, labels JobLabels) {
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.allowedJobs[labels]; ok {
		collector.jobPanics[labels.Kind]++
	}
}

func (collector *MetricsCollector) JobCancelled(_ context.Context, labels JobLabels, reason ErrorCategory) {
	if !validErrorCategory(reason) || reason == CategoryNone {
		return
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.allowedJobs[labels]; ok {
		collector.cancellations[cancellationLabels{Kind: labels.Kind, Reason: reason}]++
	}
}

// ObserveDeterministicFailure satisfies Observer. Reason's zero value
// (isZero) is never bucketed: an unset Reason means no call site attached
// one, not that a genuine empty-string reason occurred (Reason's exported
// constructor space is a closed compile-time catalog -- see errors.go).
func (collector *MetricsCollector) ObserveDeterministicFailure(_ context.Context, labels JobLabels, reason Reason) {
	if reason.isZero() {
		return
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.allowedJobs[labels]; ok {
		collector.deterministicFailures[deterministicFailureLabels{Kind: labels.Kind, Reason: reason}]++
	}
}

func (collector *MetricsCollector) DomainMismatch(_ context.Context, domainType string) {
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.allowedDomains[domainType]; ok {
		collector.domainMismatch[domainType]++
	}
}

// BudgetWait satisfies Observer. Generic worker middleware has no safe
// provider/cost-class dimensions, so it cannot populate the provider-labelled
// metric. Concrete budget implementations call ObserveProviderBudgetWait.
func (*MetricsCollector) BudgetWait(context.Context, JobLabels, time.Duration, string) {}

func (collector *MetricsCollector) SetJobsAvailable(labels JobLabels, count int64) error {
	if count < 0 {
		return errors.New("available job count cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.allowedJobs[labels]; !ok {
		return errors.New("job metric dimensions are not registered")
	}
	collector.jobsAvailable[labels] = count
	return nil
}

func (collector *MetricsCollector) SetJobOldestAge(queue string, age time.Duration) error {
	if age < 0 {
		return errors.New("oldest job age cannot be negative")
	}
	labels := queueLabels{Queue: queue}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.allowedQueues[labels]; !ok {
		return errors.New("queue metric dimensions are not registered")
	}
	collector.jobOldestAge[labels] = age.Seconds()
	return nil
}

// SetJobsScheduled records the per-queue count of River jobs in state
// scheduled. Every replica samples the same table, so read the max across
// replicas, not the sum.
func (collector *MetricsCollector) SetJobsScheduled(queue string, count int64) error {
	if count < 0 {
		return errors.New("scheduled job count cannot be negative")
	}
	labels := queueLabels{Queue: queue}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.allowedQueues[labels]; !ok {
		return errors.New("queue metric dimensions are not registered")
	}
	collector.jobsScheduled[labels] = count
	return nil
}

// SetJobsRetryable records the per-queue count of River jobs in state
// retryable. Same replica semantics as SetJobsScheduled.
func (collector *MetricsCollector) SetJobsRetryable(queue string, count int64) error {
	if count < 0 {
		return errors.New("retryable job count cannot be negative")
	}
	labels := queueLabels{Queue: queue}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.allowedQueues[labels]; !ok {
		return errors.New("queue metric dimensions are not registered")
	}
	collector.jobsRetryable[labels] = count
	return nil
}

func (collector *MetricsCollector) ObserveJobWait(labels JobLabels, wait time.Duration) error {
	if wait < 0 {
		return errors.New("job wait cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	metric, ok := collector.jobWait[labels]
	if !ok {
		return errors.New("job metric dimensions are not registered")
	}
	metric.observe(wait.Seconds())
	return nil
}

// JobWait satisfies Observer. It is the generic middleware entry point the
// adapter calls on every execution; negative or unregistered observations are
// dropped rather than surfaced, exactly like the other Observer methods.
func (collector *MetricsCollector) JobWait(_ context.Context, labels JobLabels, wait time.Duration) {
	_ = collector.ObserveJobWait(labels, wait)
}

func (collector *MetricsCollector) SetExecutionSaturation(queue string, ratio float64) error {
	if math.IsNaN(ratio) || math.IsInf(ratio, 0) || ratio < 0 || ratio > 1 {
		return errors.New("execution saturation must be between zero and one")
	}
	labels := queueLabels{Queue: queue}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.allowedQueues[labels]; !ok {
		return errors.New("execution saturation queue is not registered")
	}
	collector.executionSaturation[labels] = ratio
	return nil
}

func (collector *MetricsCollector) SetStreamLag(labels StreamLabels, lag int64) error {
	if lag < 0 {
		return errors.New("stream lag cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.allowedStreams[labels]; !ok {
		return errors.New("stream metric dimensions are not registered")
	}
	collector.streamLag[labels] = lag
	return nil
}

func (collector *MetricsCollector) SetStreamPending(labels StreamLabels, pending int64) error {
	if pending < 0 {
		return errors.New("stream pending count cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.allowedStreams[labels]; !ok {
		return errors.New("stream metric dimensions are not registered")
	}
	collector.streamPending[labels] = pending
	return nil
}

func (collector *MetricsCollector) SetStreamOldestPending(labels StreamLabels, age time.Duration) error {
	if age < 0 {
		return errors.New("oldest pending age cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.allowedStreams[labels]; !ok {
		return errors.New("stream metric dimensions are not registered")
	}
	collector.streamOldestPending[labels] = age.Seconds()
	return nil
}

func (collector *MetricsCollector) ObserveProviderBudgetWait(labels BudgetLabels, wait time.Duration) error {
	if wait < 0 {
		return errors.New("budget wait cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	metric, ok := collector.budgetWait[labels]
	if !ok {
		return errors.New("budget metric dimensions are not registered")
	}
	metric.observe(wait.Seconds())
	return nil
}

func (collector *MetricsCollector) SetConcurrencyBudgetCapacity(labels ConcurrencyBudgetLabels, capacity int) error {
	if capacity < 1 {
		return errors.New("concurrency budget capacity must be positive")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.allowedConcurrencyBudgets[labels]; !ok {
		return errors.New("concurrency budget dimensions are not registered")
	}
	collector.concurrencyBudgetCapacity[labels] = int64(capacity)
	return nil
}

func (collector *MetricsCollector) SetConcurrencyBudgetLeased(labels ConcurrencyBudgetLabels, leased int) error {
	if leased < 0 {
		return errors.New("concurrency budget leased capacity cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.allowedConcurrencyBudgets[labels]; !ok {
		return errors.New("concurrency budget dimensions are not registered")
	}
	collector.concurrencyBudgetLeased[labels] = int64(leased)
	return nil
}

func (collector *MetricsCollector) ObserveConcurrencyBudgetWait(labels ConcurrencyBudgetLabels, wait time.Duration) error {
	if wait < 0 {
		return errors.New("concurrency budget wait cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	metric, ok := collector.concurrencyBudgetWait[labels]
	if !ok {
		return errors.New("concurrency budget dimensions are not registered")
	}
	metric.observe(wait.Seconds())
	return nil
}

func (collector *MetricsCollector) ObserveConcurrencyBudgetExpiry(labels ConcurrencyBudgetLabels, result string) error {
	if result != "expired" && result != "recovered" {
		return errors.New("invalid concurrency budget lease event")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	key := concurrencyBudgetResultLabels{Budget: labels, Result: result}
	if _, ok := collector.concurrencyBudgetEvents[key]; !ok {
		return errors.New("concurrency budget dimensions are not registered")
	}
	collector.concurrencyBudgetEvents[key]++
	return nil
}

func (collector *MetricsCollector) SetDatabasePoolSaturation(pool string, ratio float64) error {
	if math.IsNaN(ratio) || math.IsInf(ratio, 0) || ratio < 0 || ratio > 1 {
		return errors.New("database pool saturation must be between zero and one")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.poolSaturation[pool]; !ok {
		return errors.New("database pool metric dimension is not registered")
	}
	collector.poolSaturation[pool] = ratio
	return nil
}

func (collector *MetricsCollector) ObserveDatabasePoolAcquire(pool, result string, duration time.Duration) error {
	if duration < 0 {
		return errors.New("database pool acquisition duration cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	metric, ok := collector.poolAcquire[poolAcquireLabels{Pool: pool, Result: result}]
	if !ok {
		return errors.New("database pool metric dimensions are not registered")
	}
	metric.observe(duration.Seconds())
	return nil
}

// PrometheusText returns deterministic Prometheus text exposition. It never
// includes timestamps, job IDs, organizations, payloads, or error strings.
func (collector *MetricsCollector) PrometheusText() string {
	collector.mu.RLock()
	defer collector.mu.RUnlock()
	var output strings.Builder
	collector.writeRuntime(&output)
	collector.writeJobs(&output)
	collector.writeSyncLeases(&output)
	collector.writeReportRunLeases(&output)
	collector.writeIdempotencyRenewalRetired(&output)
	collector.writeDailyMetricsLeases(&output)
	collector.writeDailyMetricsDiscovery(&output)
	collector.writeDailyMetricsFamilyZeroRowsWithSource(&output)
	collector.writeDailyMetricsRedrive(&output)
	collector.writeDailyMetricsFinalizeSweep(&output)
	collector.writeDailyMetricsRunMarker(&output)
	collector.writeDailyMetricsFinalizeLedgerRepair(&output)
	collector.writeDailyMetricsFinalizeRedrive(&output)
	collector.writeDailyMetricsPartitionRecompute(&output)
	collector.writeDailyMetricsNativeFamily(&output)
	collector.writeWorkGraphIssueEdges(&output)
	collector.writeDailyMetricsCompatRetry(&output)
	collector.writeTeamMetricsDailyRepoCount(&output)
	collector.writeWorkItemStateMissingAttribution(&output)
	collector.writePostSyncFanout(&output)
	collector.writePostSyncTouchedDays(&output)
	collector.writeTouchedDaysDrain(&output)
	collector.writeTeamRepoOwnershipDerivation(&output)
	collector.writeInvestmentRepoAttribution(&output)
	collector.writeInvestmentShadowPhase(&output)
	collector.writeInvestmentServedRun(&output)
	collector.writeInvestmentLLM(&output)
	collector.writeIncidentValidFromGuard(&output)
	collector.writeTeamCatalogDispatch(&output)
	collector.writeTeamCatalogRowsWritten(&output)
	collector.writeWorkGraphLease(&output)
	collector.writeRemainingMetricsLease(&output)
	collector.writeReportDedupGuard(&output)
	collector.writeZeroUnitFinalizations(&output)
	collector.writeCoverageCacheInvalidations(&output)
	collector.writeExternalIngest(&output)
	collector.writeStreams(&output)
	collector.writeBudgets(&output)
	collector.writeConcurrencyBudgets(&output)
	collector.writePools(&output)
	return output.String()
}

// WritePrometheus writes one deterministic snapshot to output.
func (collector *MetricsCollector) WritePrometheus(output io.Writer) error {
	if output == nil {
		return errors.New("Prometheus output is required")
	}
	_, err := io.WriteString(output, collector.PrometheusText())
	return err
}

func (collector *MetricsCollector) writeRuntime(output *strings.Builder) {
	writeMetadata(output, "worker_runtime_info", "Build identity for this worker runtime.", "gauge")
	if collector.runtimeInfo != nil {
		writeFloatSample(output, "worker_runtime_info", []metricLabel{
			{"version", collector.runtimeInfo.Version},
			{"commit", collector.runtimeInfo.Commit},
		}, 1)
	}
}

func (collector *MetricsCollector) writeJobs(output *strings.Builder) {
	jobs := sortedJobs(collector.allowedJobs)
	writeMetadata(output, "worker_jobs_available", "Current jobs available to the worker by queue and kind.", "gauge")
	for _, labels := range jobs {
		writeIntSample(output, "worker_jobs_available", jobMetricLabels(labels), collector.jobsAvailable[labels])
	}

	queues := sortedQueues(collector.allowedQueues)
	writeMetadata(output, "worker_job_oldest_age_seconds", "Age of the oldest available job by queue.", "gauge")
	for _, labels := range queues {
		writeFloatSample(output, "worker_job_oldest_age_seconds", queueMetricLabels(labels), collector.jobOldestAge[labels])
	}

	writeMetadata(output, "worker_jobs_scheduled", "Per-queue count of River jobs in state scheduled. Each replica samples the same table: read the max across replicas, not the sum.", "gauge")
	for _, labels := range queues {
		writeIntSample(output, "worker_jobs_scheduled", queueMetricLabels(labels), collector.jobsScheduled[labels])
	}

	writeMetadata(output, "worker_jobs_retryable", "Per-queue count of River jobs in state retryable. Each replica samples the same table: read the max across replicas, not the sum.", "gauge")
	for _, labels := range queues {
		writeIntSample(output, "worker_jobs_retryable", queueMetricLabels(labels), collector.jobsRetryable[labels])
	}

	writeMetadata(output, "worker_jobs_running", "Current jobs executing by queue and kind.", "gauge")
	for _, labels := range jobs {
		writeIntSample(output, "worker_jobs_running", jobMetricLabels(labels), collector.jobsRunning[labels])
	}

	writeMetadata(output, "worker_execution_saturation_ratio", "Fraction of THIS process's configured worker execution capacity currently in use. Per-process, not fleet-wide: average across replicas for fleet utilization.", "gauge")
	for _, labels := range queues {
		writeFloatSample(output, "worker_execution_saturation_ratio", queueMetricLabels(labels), collector.executionSaturation[labels])
	}

	writeMetadata(output, "worker_job_wait_seconds", "Time from job availability to execution start.", "histogram")
	for _, labels := range jobs {
		writeHistogram(output, "worker_job_wait_seconds", jobMetricLabels(labels), collector.jobWait[labels])
	}

	writeMetadata(output, "worker_job_duration_seconds", "Job execution duration by safe result.", "histogram")
	durationKeys := make([]jobResultLabels, 0, len(collector.jobDuration))
	for labels := range collector.jobDuration {
		durationKeys = append(durationKeys, labels)
	}
	sort.Slice(durationKeys, func(left, right int) bool {
		if compareJobs(durationKeys[left].Job, durationKeys[right].Job) != 0 {
			return compareJobs(durationKeys[left].Job, durationKeys[right].Job) < 0
		}
		return durationKeys[left].Result < durationKeys[right].Result
	})
	for _, labels := range durationKeys {
		metricLabels := append(jobMetricLabels(labels.Job), metricLabel{"result", string(labels.Result)})
		writeHistogram(output, "worker_job_duration_seconds", metricLabels, collector.jobDuration[labels])
	}

	writeMetadata(output, "worker_job_attempts_total", "Completed worker execution attempts by kind and safe outcome.", "counter")
	attemptKeys := make([]attemptLabels, 0, len(collector.jobAttempts))
	for labels := range collector.jobAttempts {
		attemptKeys = append(attemptKeys, labels)
	}
	sort.Slice(attemptKeys, func(left, right int) bool {
		if attemptKeys[left].Kind != attemptKeys[right].Kind {
			return attemptKeys[left].Kind < attemptKeys[right].Kind
		}
		if attemptKeys[left].Result != attemptKeys[right].Result {
			return attemptKeys[left].Result < attemptKeys[right].Result
		}
		return attemptKeys[left].Category < attemptKeys[right].Category
	})
	for _, labels := range attemptKeys {
		writeUintSample(output, "worker_job_attempts_total", []metricLabel{
			{"kind", labels.Kind}, {"result", string(labels.Result)}, {"error_category", string(labels.Category)},
		}, collector.jobAttempts[labels])
	}

	writeMetadata(output, "worker_job_panics_total", "Recovered worker panics by kind.", "counter")
	for _, kind := range sortedStrings(collector.allowedKinds) {
		writeUintSample(output, "worker_job_panics_total", []metricLabel{{"kind", kind}}, collector.jobPanics[kind])
	}

	writeMetadata(output, "worker_job_cancellations_total", "Worker cancellations by kind and bounded reason.", "counter")
	cancellationKeys := make([]cancellationLabels, 0, len(collector.cancellations))
	for labels := range collector.cancellations {
		cancellationKeys = append(cancellationKeys, labels)
	}
	sort.Slice(cancellationKeys, func(left, right int) bool {
		if cancellationKeys[left].Kind != cancellationKeys[right].Kind {
			return cancellationKeys[left].Kind < cancellationKeys[right].Kind
		}
		return cancellationKeys[left].Reason < cancellationKeys[right].Reason
	})
	for _, labels := range cancellationKeys {
		writeUintSample(output, "worker_job_cancellations_total", []metricLabel{
			{"kind", labels.Kind}, {"reason", string(labels.Reason)},
		}, collector.cancellations[labels])
	}

	writeMetadata(output, "worker_job_deterministic_failures_total", "Permanent failures by kind and bounded reason (CHAOS-4242).", "counter")
	deterministicKeys := make([]deterministicFailureLabels, 0, len(collector.deterministicFailures))
	for labels := range collector.deterministicFailures {
		deterministicKeys = append(deterministicKeys, labels)
	}
	sort.Slice(deterministicKeys, func(left, right int) bool {
		if deterministicKeys[left].Kind != deterministicKeys[right].Kind {
			return deterministicKeys[left].Kind < deterministicKeys[right].Kind
		}
		return deterministicKeys[left].Reason.String() < deterministicKeys[right].Reason.String()
	})
	for _, labels := range deterministicKeys {
		writeUintSample(output, "worker_job_deterministic_failures_total", []metricLabel{
			{"kind", labels.Kind}, {"reason", labels.Reason.String()},
		}, collector.deterministicFailures[labels])
	}

	writeMetadata(output, "worker_domain_state_mismatch_total", "Domain precondition mismatches by bounded domain type.", "counter")
	for _, domainType := range sortedStrings(collector.allowedDomains) {
		writeUintSample(output, "worker_domain_state_mismatch_total", []metricLabel{{"domain_type", domainType}}, collector.domainMismatch[domainType])
	}
}

func (collector *MetricsCollector) writeStreams(output *strings.Builder) {
	streams := sortedStreams(collector.allowedStreams)
	writeMetadata(output, "worker_stream_lag", "Current stream consumer lag.", "gauge")
	for _, labels := range streams {
		writeIntSample(output, "worker_stream_lag", streamMetricLabels(labels), collector.streamLag[labels])
	}
	writeMetadata(output, "worker_stream_pending", "Current pending stream entries.", "gauge")
	for _, labels := range streams {
		writeIntSample(output, "worker_stream_pending", streamMetricLabels(labels), collector.streamPending[labels])
	}
	writeMetadata(output, "worker_stream_oldest_pending_seconds", "Age of the oldest pending stream entry.", "gauge")
	for _, labels := range streams {
		writeFloatSample(output, "worker_stream_oldest_pending_seconds", streamMetricLabels(labels), collector.streamOldestPending[labels])
	}
}

func (collector *MetricsCollector) writeBudgets(output *strings.Builder) {
	writeMetadata(output, "worker_budget_wait_seconds", "Time spent waiting for a provider cost budget.", "histogram")
	for _, labels := range sortedBudgets(collector.allowedBudgets) {
		writeHistogram(output, "worker_budget_wait_seconds", []metricLabel{
			{"provider", labels.Provider}, {"cost_class", labels.CostClass},
		}, collector.budgetWait[labels])
	}
}

func (collector *MetricsCollector) writeConcurrencyBudgets(output *strings.Builder) {
	labels := make([]ConcurrencyBudgetLabels, 0, len(collector.allowedConcurrencyBudgets))
	for value := range collector.allowedConcurrencyBudgets {
		labels = append(labels, value)
	}
	sort.Slice(labels, func(i, j int) bool {
		if labels[i].Kind == labels[j].Kind {
			return labels[i].Scope < labels[j].Scope
		}
		return labels[i].Kind < labels[j].Kind
	})
	writeMetadata(output, "worker_concurrency_budget_capacity", "Configured durable concurrency budget capacity.", "gauge")
	for _, labels := range labels {
		values := []metricLabel{{"kind", labels.Kind}, {"scope", labels.Scope}}
		writeIntSample(output, "worker_concurrency_budget_capacity", values, collector.concurrencyBudgetCapacity[labels])
	}
	writeMetadata(output, "worker_concurrency_budget_leased", "Currently leased durable concurrency capacity.", "gauge")
	for _, labels := range labels {
		values := []metricLabel{{"kind", labels.Kind}, {"scope", labels.Scope}}
		writeIntSample(output, "worker_concurrency_budget_leased", values, collector.concurrencyBudgetLeased[labels])
	}
	writeMetadata(output, "worker_concurrency_budget_wait_seconds", "Time spent waiting for durable concurrency capacity.", "histogram")
	for _, labels := range labels {
		writeHistogram(output, "worker_concurrency_budget_wait_seconds", []metricLabel{{"kind", labels.Kind}, {"scope", labels.Scope}}, collector.concurrencyBudgetWait[labels])
	}
	writeMetadata(output, "worker_concurrency_budget_lease_events_total", "Expired and recovered durable concurrency leases.", "counter")
	for _, labels := range labels {
		for _, result := range []string{"expired", "recovered"} {
			writeUintSample(output, "worker_concurrency_budget_lease_events_total", []metricLabel{{"kind", labels.Kind}, {"scope", labels.Scope}, {"result", result}}, collector.concurrencyBudgetEvents[concurrencyBudgetResultLabels{Budget: labels, Result: result}])
		}
	}
}

func (collector *MetricsCollector) writePools(output *strings.Builder) {
	writeMetadata(output, "worker_database_pool_saturation_ratio", "Fraction of configured database pool capacity currently acquired.", "gauge")
	for _, pool := range []string{poolDomain, poolQueueControl} {
		writeFloatSample(output, "worker_database_pool_saturation_ratio", []metricLabel{{"pool", pool}}, collector.poolSaturation[pool])
	}
	writeMetadata(output, "worker_database_pool_acquire_seconds", "Database pool acquisition latency by bounded result.", "histogram")
	for _, pool := range []string{poolDomain, poolQueueControl} {
		for _, result := range poolAcquireResults() {
			labels := poolAcquireLabels{Pool: pool, Result: result}
			writeHistogram(output, "worker_database_pool_acquire_seconds", []metricLabel{
				{"pool", pool}, {"result", result},
			}, collector.poolAcquire[labels])
		}
	}
}

type metricLabel struct {
	name  string
	value string
}

func writeMetadata(output *strings.Builder, name, help, metricType string) {
	fmt.Fprintf(output, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, metricType)
}

func writeIntSample(output *strings.Builder, name string, labels []metricLabel, value int64) {
	writeSamplePrefix(output, name, labels)
	output.WriteString(strconv.FormatInt(value, 10))
	output.WriteByte('\n')
}

func writeUintSample(output *strings.Builder, name string, labels []metricLabel, value uint64) {
	writeSamplePrefix(output, name, labels)
	output.WriteString(strconv.FormatUint(value, 10))
	output.WriteByte('\n')
}

func writeFloatSample(output *strings.Builder, name string, labels []metricLabel, value float64) {
	writeSamplePrefix(output, name, labels)
	output.WriteString(formatMetricFloat(value))
	output.WriteByte('\n')
}

func writeHistogram(output *strings.Builder, name string, labels []metricLabel, metric *histogram) {
	cumulative := uint64(0)
	for index, bound := range metric.bounds {
		cumulative += metric.buckets[index]
		bucketLabels := append(append([]metricLabel(nil), labels...), metricLabel{"le", formatMetricFloat(bound)})
		writeUintSample(output, name+"_bucket", bucketLabels, cumulative)
	}
	cumulative += metric.buckets[len(metric.bounds)]
	infLabels := append(append([]metricLabel(nil), labels...), metricLabel{"le", "+Inf"})
	writeUintSample(output, name+"_bucket", infLabels, cumulative)
	writeFloatSample(output, name+"_sum", labels, metric.sum)
	writeUintSample(output, name+"_count", labels, metric.count)
}

func writeSamplePrefix(output *strings.Builder, name string, labels []metricLabel) {
	output.WriteString(name)
	if len(labels) > 0 {
		output.WriteByte('{')
		for index, label := range labels {
			if index > 0 {
				output.WriteByte(',')
			}
			output.WriteString(label.name)
			output.WriteString("=\"")
			output.WriteString(escapeMetricLabel(label.value))
			output.WriteByte('"')
		}
		output.WriteByte('}')
	}
	output.WriteByte(' ')
}

func escapeMetricLabel(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, "\n", `\n`)
	return strings.ReplaceAll(value, `"`, `\"`)
}

func formatMetricFloat(value float64) string {
	if value == 0 {
		return "0"
	}
	return strconv.FormatFloat(value, 'g', -1, 64)
}

func jobMetricLabels(labels JobLabels) []metricLabel {
	return []metricLabel{{"queue", labels.Queue}, {"kind", labels.Kind}}
}

func queueMetricLabels(labels queueLabels) []metricLabel {
	return []metricLabel{{"queue", labels.Queue}}
}

func streamMetricLabels(labels StreamLabels) []metricLabel {
	return []metricLabel{{"stream", labels.Stream}, {"consumer_group", labels.ConsumerGroup}}
}

func validateJobLabels(labels JobLabels) error {
	if !metricIdentifier(labels.Queue, 96) || !metricIdentifier(labels.Kind, 96) {
		return errors.New("invalid metric job dimensions")
	}
	return nil
}

func metricIdentifier(value string, maximum int) bool {
	if len(value) == 0 || len(value) > maximum {
		return false
	}
	for _, character := range value {
		if (character < 'a' || character > 'z') &&
			(character < 'A' || character > 'Z') &&
			(character < '0' || character > '9') &&
			character != '.' && character != '_' && character != '-' && character != ':' {
			return false
		}
	}
	return true
}

func validResult(result Result) bool {
	return result == ResultSuccess || result == ResultDuplicate || result == ResultRetry || result == ResultDiscard || result == ResultCancel
}

func validOutcome(result Result, category ErrorCategory) bool {
	if !validResult(result) || !validErrorCategory(category) {
		return false
	}
	if result == ResultSuccess || result == ResultDuplicate {
		return category == CategoryNone
	}
	return category != CategoryNone
}

func validErrorCategory(category ErrorCategory) bool {
	switch category {
	case CategoryNone, CategoryValidation, CategoryPanic, CategoryTimeout, CategoryCancelled,
		CategoryRetryable, CategoryPermanent, CategoryTerminalDomain, CategoryTenant,
		CategoryBudget, CategoryRateLimited, CategoryIdempotency:
		return true
	default:
		return false
	}
}

func poolAcquireResults() []string {
	return []string{poolResultAcquired, poolResultCancelled, poolResultError, poolResultTimeout}
}

func sortedJobs(values map[JobLabels]struct{}) []JobLabels {
	result := make([]JobLabels, 0, len(values))
	for value := range values {
		result = append(result, value)
	}
	sort.Slice(result, func(left, right int) bool { return compareJobs(result[left], result[right]) < 0 })
	return result
}

func compareJobs(left, right JobLabels) int {
	if left.Queue != right.Queue {
		return strings.Compare(left.Queue, right.Queue)
	}
	return strings.Compare(left.Kind, right.Kind)
}

func sortedQueues(values map[queueLabels]struct{}) []queueLabels {
	result := make([]queueLabels, 0, len(values))
	for value := range values {
		result = append(result, value)
	}
	sort.Slice(result, func(left, right int) bool {
		return result[left].Queue < result[right].Queue
	})
	return result
}

func sortedStreams(values map[StreamLabels]struct{}) []StreamLabels {
	result := make([]StreamLabels, 0, len(values))
	for value := range values {
		result = append(result, value)
	}
	sort.Slice(result, func(left, right int) bool {
		if result[left].Stream != result[right].Stream {
			return result[left].Stream < result[right].Stream
		}
		return result[left].ConsumerGroup < result[right].ConsumerGroup
	})
	return result
}

func sortedSyncLeases(values map[SyncLeaseLabels]struct{}) []SyncLeaseLabels {
	result := make([]SyncLeaseLabels, 0, len(values))
	for value := range values {
		result = append(result, value)
	}
	sort.Slice(result, func(left, right int) bool {
		if result[left].Provider != result[right].Provider {
			return result[left].Provider < result[right].Provider
		}
		return result[left].DatasetFamily < result[right].DatasetFamily
	})
	return result
}

func sortedBudgets(values map[BudgetLabels]struct{}) []BudgetLabels {
	result := make([]BudgetLabels, 0, len(values))
	for value := range values {
		result = append(result, value)
	}
	sort.Slice(result, func(left, right int) bool {
		if result[left].Provider != result[right].Provider {
			return result[left].Provider < result[right].Provider
		}
		return result[left].CostClass < result[right].CostClass
	})
	return result
}

func sortedStrings(values map[string]struct{}) []string {
	result := make([]string, 0, len(values))
	for value := range values {
		result = append(result, value)
	}
	sort.Strings(result)
	return result
}

var _ WorkGraphIssueEdgesObserver = (*MetricsCollector)(nil)
