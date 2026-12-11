package jobruntime

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"
)

// SyncLeaseResult is the bounded result vocabulary for expired sync-lease
// recovery. A failed compare-and-swap is not a recovery result and must not be
// observed.
type SyncLeaseResult string

const (
	SyncLeaseResultRetrying SyncLeaseResult = "retrying"
	SyncLeaseResultFailed   SyncLeaseResult = "failed"
)

// ReportRunLeaseResult is the bounded durable outcome of one expired report
// execution lease. Retrying means a new holder was fenced in; failed means the
// persisted reclaim ceiling terminalized the ReportRun.
type ReportRunLeaseResult string

const (
	ReportRunLeaseResultRetrying ReportRunLeaseResult = "retrying"
	ReportRunLeaseResultFailed   ReportRunLeaseResult = "failed"
)

// IdempotencyRenewalRetiredReason names why a job claim's lease renewal gave
// up. The set is closed and mirrors the two non-transient arms of the renewal
// loop, because they mean opposite things operationally: fenced is a correct
// handover the fleet should barely notice, while transient_exhausted means the
// database was unreachable for longer than a whole lease and a handler was
// stopped mid-flight. Collapsing them into one number would hide a database
// incident behind ordinary takeover traffic.
type IdempotencyRenewalRetiredReason string

const (
	// IdempotencyRenewalFenced is the renewal UPDATE matching zero rows: the
	// run is provably no longer ours.
	IdempotencyRenewalFenced IdempotencyRenewalRetiredReason = "fenced"
	// IdempotencyRenewalTransientExhausted is consecutive renewal failures
	// outlasting the lease itself.
	IdempotencyRenewalTransientExhausted IdempotencyRenewalRetiredReason = "transient_exhausted"
)

// IncidentValidFromGuardReason labels one operational_service_repository_mappings
// row matched by IncidentExecutor's loader (CHAOS-4269/CHAOS-4295): whether
// it already had a non-NULL valid_from (would have matched the OLD Python
// `valid_from <= as_of` predicate too) or was only recovered by the NULL-OK
// guard the fix adds. See IncidentValidFromGuardObserver's doc comment.
type IncidentValidFromGuardReason string

const (
	IncidentValidFromGuardReasonSet           IncidentValidFromGuardReason = "valid_from_set"
	IncidentValidFromGuardReasonNullRecovered IncidentValidFromGuardReason = "valid_from_null_recovered"
)

func incidentValidFromGuardReasons() []IncidentValidFromGuardReason {
	return []IncidentValidFromGuardReason{
		IncidentValidFromGuardReasonSet,
		IncidentValidFromGuardReasonNullRecovered,
	}
}

// WorkGraphIssueEdgeOutcome is the bounded per-ROW disposition of one
// work_item_dependencies row read by the native issue<->issue edge builder
// (CHAOS-4766). Every input row lands in exactly one of these, so the five
// counters sum to rows read -- a conservation property the derivation test
// pins, and the reason this is a per-row vocabulary rather than a single
// "edges written" gauge.
//
// WHAT IS INVISIBLE WITHOUT IT. On the reference org, 2828 of 6531 rows
// (43%) are PR-shaped and correctly skipped by this builder because the
// issue<->PR pipeline owns them. If that detection drifted in either
// direction the edge table would simply have a different number of rows in
// it, which is indistinguishable from an org whose dependency graph changed
// -- and the two failures point opposite ways: over-skipping silently drops
// real dependency edges, under-skipping double-writes rows the other
// pipeline also owns.
//
// The dedupe count is merge-state dependent, not input dependent
// (CHAOS-4788): the same source table read twice can yield different
// numbers of duplicate identities depending on what ClickHouse has merged.
// A counter makes that drift observable instead of mysterious.
//
// MalformedPRID is the one place this port deliberately diverges from
// Python and therefore the one counter that must never be silently zero.
// Python's `isdigit()` guard accepts characters `int()` rejects, and the
// conversion is unguarded, so such a row raises ValueError and aborts the
// entire organisation's build (CHAOS-4811). This port rejects the single row
// and carries on. Every increment here is a row that used to take a whole
// build down, so the counter is the only way to learn that the Python path
// would now be failing -- a silent success is exactly what it should NOT
// look like.
type WorkGraphIssueEdgeOutcome string

const (
	// WorkGraphIssueEdgeEmitted is a row that produced an edge.
	WorkGraphIssueEdgeEmitted WorkGraphIssueEdgeOutcome = "emitted"
	// WorkGraphIssueEdgeDeduped is a row whose edge identity was already
	// emitted by an earlier row; last write wins, matching Python's dict.
	WorkGraphIssueEdgeDeduped WorkGraphIssueEdgeOutcome = "deduped"
	// WorkGraphIssueEdgeSkippedEmptyID is a row with an empty endpoint id.
	WorkGraphIssueEdgeSkippedEmptyID WorkGraphIssueEdgeOutcome = "skipped_empty_id"
	// WorkGraphIssueEdgeSkippedPRShaped is a row the issue<->PR pipeline owns.
	WorkGraphIssueEdgeSkippedPRShaped WorkGraphIssueEdgeOutcome = "skipped_pr_shaped"
	// WorkGraphIssueEdgeMalformedPRID is a PR-shaped id whose number passed
	// Python's isdigit() but is not convertible; Python raises here.
	WorkGraphIssueEdgeMalformedPRID WorkGraphIssueEdgeOutcome = "malformed_pr_id"
)

func workGraphIssueEdgeOutcomes() []WorkGraphIssueEdgeOutcome {
	return []WorkGraphIssueEdgeOutcome{
		WorkGraphIssueEdgeEmitted, WorkGraphIssueEdgeDeduped, WorkGraphIssueEdgeSkippedEmptyID,
		WorkGraphIssueEdgeSkippedPRShaped, WorkGraphIssueEdgeMalformedPRID,
	}
}

// ObserveSyncLeaseExpired records an expired-lease recovery that successfully
// changed durable state to RETRYING or FAILED. Callers must not record failed
// compare-and-swap attempts.
func (collector *MetricsCollector) ObserveSyncLeaseExpired(labels SyncLeaseLabels, result SyncLeaseResult) error {
	if !validSyncLeaseResult(result) {
		return errors.New("sync lease result is not registered")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if _, ok := collector.allowedSyncLeases[labels]; !ok {
		return errors.New("sync lease metric dimensions are not registered")
	}
	collector.syncLeaseExpired[syncLeaseResultLabels{Lease: labels, Result: result}]++
	return nil
}

// ObserveReportRunLeaseExpired records only durable expired-lease outcomes.
// A worker that loses the row-lock race must not call this method.
func (collector *MetricsCollector) ObserveReportRunLeaseExpired(result ReportRunLeaseResult) error {
	if !validReportRunLeaseResult(result) {
		return errors.New("report run lease result is not registered")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.reportRunLeaseExpired[result]++
	return nil
}

// ObserveIdempotencyRenewalRetired records a job claim whose lease renewal
// stopped for good. Before this counter existed the retirement was invisible:
// the goroutine returned, the handler carried on believing it held a lease,
// and a healthy run and an orphaned one looked identical from outside the
// process. Callers must not record an ordinary stop -- a claim that finished
// its work and stopped renewal deliberately has not retired, and counting it
// would bury the real signal under normal completions.
func (collector *MetricsCollector) ObserveIdempotencyRenewalRetired(
	reason IdempotencyRenewalRetiredReason,
) error {
	if !validIdempotencyRenewalRetiredReason(reason) {
		return errors.New("idempotency renewal retired reason is not registered")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.idempotencyRenewalRetired[reason]++
	return nil
}

// ObserveDailyMetricsNativeFamily records one native family compute attempt
// inside a metrics.daily partition (CHAOS-4276). rowsWritten and duration are
// only meaningful for a Computed outcome -- a Refused attempt did not
// complete, so both are recorded as zero rather than whatever partial value
// the caller happened to measure before giving up (mirrors
// ObserveDORAPartition's rowsWritten/skippedRows discipline: a caller must
// not report work that did not durably happen).
// ObserveWorkGraphIssueEdges records one native issue<->issue edge build:
// the per-row outcome tally, one run, and how long it took (CHAOS-4766).
//
// The whole tally is taken in one call rather than one call per row, because
// the counters are only meaningful together -- they are a partition of the
// rows read, and a caller that could report some outcomes and not others
// would be able to publish a tally that does not sum to its own input.
//
// An unregistered outcome is refused rather than dropped: a new disposition
// added to the deriver without a counter here would otherwise be silently
// unobservable, which is the exact failure this metric exists to prevent.
func (collector *MetricsCollector) ObserveWorkGraphIssueEdges(
	rowsByOutcome map[WorkGraphIssueEdgeOutcome]int, rowsRead int, duration time.Duration,
) error {
	if rowsRead < 0 || duration < 0 {
		return errors.New("work graph issue edge counts cannot be negative")
	}
	total := 0
	for outcome, count := range rowsByOutcome {
		if !slices.Contains(workGraphIssueEdgeOutcomes(), outcome) {
			return fmt.Errorf("work graph issue edge outcome %q is not registered", outcome)
		}
		if count < 0 {
			return errors.New("work graph issue edge counts cannot be negative")
		}
		total += count
	}
	// Every row read must land in exactly one outcome. A tally that does not
	// sum to its input is not a partition, and publishing it would let a
	// dropped row hide behind counters that still look individually sane.
	if total != rowsRead {
		return fmt.Errorf("work graph issue edge outcomes sum to %d, want %d rows read", total, rowsRead)
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	for outcome, count := range rowsByOutcome {
		collector.workGraphIssueEdgeRows[outcome] += uint64(count)
	}
	collector.workGraphIssueEdgeRuns++
	collector.workGraphIssueEdgeDuration.observe(duration.Seconds())
	return nil
}

// ObserveIncidentValidFromGuardRows records, per IncidentExecutor loader
// call (CHAOS-4269/CHAOS-4295), how many matched
// operational_service_repository_mappings rows fell into each
// IncidentValidFromGuardReason. count must be >= 0; called once per reason
// per loader call (even 0) so both series stay present regardless of which
// reason actually matched.
func (collector *MetricsCollector) ObserveIncidentValidFromGuardRows(reason IncidentValidFromGuardReason, count int) error {
	if !slices.Contains(incidentValidFromGuardReasons(), reason) {
		return errors.New("incident valid_from guard reason is not registered")
	}
	if count < 0 {
		return errors.New("incident valid_from guard row count cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.incidentValidFromGuardRows[reason] += uint64(count)
	return nil
}

// zeroUnitFinalizationLabels are (provider, reason) for
// ObserveZeroUnitFinalization. Provider is clamped to a closed, known set
// (zeroUnitFinalizationProvider); reason is NOT a closed enum -- unlike
// every other multi-dimension counter in this file, CHAOS-4159's whole
// premise is that new planner code paths keep adding new reason values over
// time, and the metric's job is to make an as-yet-unclassified one visible,
// not to reject it. maxZeroUnitFinalizationSeries bounds the resulting
// cardinality risk instead: once that many distinct (provider, reason) pairs
// have been observed, anything new collapses into a fixed overflow bucket
// rather than growing the label set without limit.
type zeroUnitFinalizationLabels struct {
	Provider string
	Reason   string
}

// zeroUnitFinalizationProviders mirrors the closed provider set
// providerfoundation/budget.go's cost-class switch and _run_provider's own
// "unknown" residual both use. Any other value is folded into "unknown" --
// the exact string Python's _run_provider itself falls back to when an
// Integration row has no usable provider.
var zeroUnitFinalizationProviders = map[string]struct{}{
	"github": {}, "gitlab": {}, "jira": {}, "linear": {},
	"launchdarkly": {}, "pagerduty": {},
}

const zeroUnitFinalizationUnknownProvider = "unknown"

const maxZeroUnitFinalizationSeries = 64

const zeroUnitFinalizationOverflowReason = "cardinality_capped"

func zeroUnitFinalizationProvider(provider string) string {
	if _, known := zeroUnitFinalizationProviders[provider]; known {
		return provider
	}
	return zeroUnitFinalizationUnknownProvider
}

// ObserveZeroUnitFinalization records one sync run that finalized with zero
// planned units, labeled by provider and by the cause finalize classified it
// under (CHAOS-4175, CHAOS-4159's Go counterpart). Callers must call this
// AFTER the finalizing transaction has durably committed: a counter bumped
// inside a transaction that later rolls back would overcount every retry of
// a finalization that eventually succeeds once (see
// zero_unit_telemetry.py's module docstring for the same rule in Python).
func (collector *MetricsCollector) ObserveZeroUnitFinalization(provider, reason string) error {
	if !metricIdentifier(reason, 128) {
		return errors.New("zero unit finalization reason is invalid")
	}
	provider = zeroUnitFinalizationProvider(provider)
	collector.mu.Lock()
	defer collector.mu.Unlock()
	key := zeroUnitFinalizationLabels{Provider: provider, Reason: reason}
	if _, seen := collector.zeroUnitFinalizations[key]; !seen &&
		len(collector.zeroUnitFinalizations) >= maxZeroUnitFinalizationSeries {
		// A SINGLE, provider-independent overflow key -- not
		// {provider, cardinality_capped} -- so the map can never grow past
		// maxZeroUnitFinalizationSeries+1 regardless of how many distinct
		// providers each independently trigger overflow. A per-provider
		// overflow bucket would still be an unbounded-in-provider-count
		// series set, just with a higher, less obviously-wrong ceiling
		// (codex adversarial review, CHAOS-4175).
		key = zeroUnitFinalizationLabels{
			Provider: zeroUnitFinalizationUnknownProvider,
			Reason:   zeroUnitFinalizationOverflowReason,
		}
	}
	collector.zeroUnitFinalizations[key]++
	return nil
}

// ObserveCoverageCacheInvalidation records one finalize that decided to
// invalidate the home-dashboard coverage cache (emitted) and whether Valkey
// acknowledged the epoch bump (consumed). Same post-commit rule as
// ObserveZeroUnitFinalization: the caller must only report after the
// finalizing transaction durably committed. Provider is clamped to the same
// closed set as the zero-unit counter.
func (collector *MetricsCollector) ObserveCoverageCacheInvalidation(provider string, consumed bool) error {
	provider = zeroUnitFinalizationProvider(provider)
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.coverageCacheInvalidationsEmitted[provider]++
	if consumed {
		collector.coverageCacheInvalidationsConsumed[provider]++
	} else {
		collector.coverageCacheInvalidationsConsumed[provider] += 0
	}
	return nil
}

// External-ingest label domains (CHAOS-4194). Both are CLOSED sets checked
// against, not free text, because both label values originate in a
// customer-pushed batch. `source_system` comes off the batch pointer and
// `reason` is a refusal code the ingest path chooses, but neither is worth
// trusting to stay bounded on the strength of "the caller only passes good
// values" -- an unbounded label here is a customer-controlled cardinality
// explosion in the exposition, not a cosmetic defect.
//
// The record KIND is deliberately not a label. It is the one value in a
// refusal that is genuinely attacker-controlled and unbounded -- the whole
// point of unsupported_kind_for_system is that the kind was not recognised --
// so labeling by it would let a malformed push mint a new series per record.
// The kind is already carried on the durable rejection row, which is where an
// operator should read it.
var externalTelemetrySystems = map[string]struct{}{
	"github": {}, "gitlab": {}, "jira": {}, "linear": {},
	"custom": {}, "pagerduty": {}, "atlassian": {},
}

// ExternalRefused* are the refusal codes normalizeExternalRecords emits.
const (
	ExternalRefusedUnsupportedKind       = "unsupported_kind_for_system"
	ExternalRefusedEntityFamilyMismatch  = "entity_family_mismatch"
	ExternalRefusedInvalidField          = "invalid_field"
	ExternalRefusedOutsideSourceInstance = "record_outside_source_instance"
	// ExternalRefusedUnresolvableProject and ExternalRefusedContradictoryEvent
	// are project_membership_transition.v1's own refusals (CHAOS-4194): a
	// from/to project id that cannot be a provider PROJECT entity, and two
	// records in one batch asserting the same event_id with different content.
	ExternalRefusedUnresolvableProject = "unresolvable_project_entity"
	ExternalRefusedContradictoryEvent  = "contradictory_event_id"
	// ExternalRefusedNamelessMembership is a membership event naming neither
	// the project joined nor the project left. Presence is keyed per
	// (subject, project), so such a row could not retire or create any
	// membership -- it would sit in the history looking like a removal that
	// silently did nothing.
	ExternalRefusedNamelessMembership = "membership_event_names_no_project"
)

var externalRefusalReasons = []string{
	ExternalRefusedUnsupportedKind,
	ExternalRefusedEntityFamilyMismatch,
	ExternalRefusedInvalidField,
	ExternalRefusedOutsideSourceInstance,
	ExternalRefusedUnresolvableProject,
	ExternalRefusedContradictoryEvent,
	ExternalRefusedNamelessMembership,
}

const externalTelemetryUnknownSystem = "unknown"

type externalRefusalLabels struct {
	SourceSystem string
	Reason       string
}

func externalTelemetrySystem(system string) string {
	if _, known := externalTelemetrySystems[system]; known {
		return system
	}
	return externalTelemetryUnknownSystem
}

// ObserveExternalProjectMembershipsSunk records project_membership_transition.v1
// rows that reached ClickHouse, by the provider that pushed them (CHAOS-4194).
//
// Callers must call this AFTER the sink write has returned successfully, for
// the same reason ObserveZeroUnitFinalization insists on a committed
// transaction: the external ingest handler RETRIES a transient sink failure,
// so counting at append time would count every attempt of a write that
// eventually succeeds once.
func (collector *MetricsCollector) ObserveExternalProjectMembershipsSunk(provider string, rows int) error {
	if rows < 0 {
		return errors.New("sunk project membership rows cannot be negative")
	}
	if rows == 0 {
		return nil
	}
	provider = externalTelemetrySystem(provider)
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if collector.externalProjectMembershipsSunk == nil {
		collector.externalProjectMembershipsSunk = map[string]uint64{}
	}
	collector.externalProjectMembershipsSunk[provider] += uint64(rows)
	return nil
}

// ObserveExternalKindRefused records one external-ingest record the registry
// refused, by source system and refusal code (CHAOS-4194).
//
// An unknown reason is an ERROR rather than a fold into an "other" bucket. The
// reason set is this repo's own closed vocabulary, so an unrecognised one means
// a refusal path was added without extending the exposition -- exactly the
// silent-new-failure-mode this counter exists to prevent -- and swallowing it
// would hide the omission behind a plausible-looking series.
func (collector *MetricsCollector) ObserveExternalKindRefused(sourceSystem, reason string) error {
	if !slices.Contains(externalRefusalReasons, reason) {
		return fmt.Errorf("unknown external refusal reason %q", reason)
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if collector.externalRecordRefusals == nil {
		collector.externalRecordRefusals = map[externalRefusalLabels]uint64{}
	}
	collector.externalRecordRefusals[externalRefusalLabels{
		SourceSystem: externalTelemetrySystem(sourceSystem), Reason: reason,
	}]++
	return nil
}

// ObserveWorkGraphLeaseReleaseLost records a work-graph claimant that could not
// stand its own row down because its lease had already expired (CHAOS-4002).
// Unlike the daily-metrics lease, work-graph has one lease-fenced release path
// shared by all five kinds, so there is no stage dimension to record.
// Budget-estimate fail-open reasons (CHAOS-4175). Closed set: the ONLY
// remaining fail-open trigger, after the contract-rejection split, is a
// genuine bridge/estimate-outage failure (transport, 5xx, decode) --
// budgetEnforceRun's own classification already refuses a batch that
// exceeds the endpoint's documented size limit instead of falling open on
// it, so that case never reaches this counter at all.
const BudgetEstimateFailureBridgeUnavailable = "bridge_unavailable"

var budgetEstimateFailureReasons = []string{BudgetEstimateFailureBridgeUnavailable}

// ObserveBudgetEstimateFailure records dispatch_sync_run's BudgetGuard
// falling open on an estimate-bridge chunk failure, by reason -- the
// positive signal an alert can bind to, since admission proceeding with
// zero estimates checked is otherwise indistinguishable from a quiet pass.
func (collector *MetricsCollector) ObserveBudgetEstimateFailure(reason string) error {
	if !slices.Contains(budgetEstimateFailureReasons, reason) {
		return fmt.Errorf("unknown budget estimate failure reason %q", reason)
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if collector.budgetEstimateFailures == nil {
		collector.budgetEstimateFailures = map[string]uint64{}
	}
	collector.budgetEstimateFailures[reason]++
	return nil
}

func (collector *MetricsCollector) writeSyncLeases(output *strings.Builder) {
	writeMetadata(output, "worker_sync_lease_expired_total", "Expired sync leases recovered by bounded provider, dataset family, and durable result.", "counter")
	for _, labels := range sortedSyncLeases(collector.allowedSyncLeases) {
		for _, result := range syncLeaseResults() {
			writeUintSample(output, "worker_sync_lease_expired_total", []metricLabel{
				{"provider", labels.Provider}, {"dataset_family", labels.DatasetFamily}, {"result", string(result)},
			}, collector.syncLeaseExpired[syncLeaseResultLabels{Lease: labels, Result: result}])
		}
	}
}

func (collector *MetricsCollector) writeReportRunLeases(output *strings.Builder) {
	writeMetadata(output, "worker_report_run_lease_expired_total", "Expired report execution leases by bounded durable result.", "counter")
	for _, result := range reportRunLeaseResults() {
		writeUintSample(output, "worker_report_run_lease_expired_total", []metricLabel{
			{"result", string(result)},
		}, collector.reportRunLeaseExpired[result])
	}
}

func (collector *MetricsCollector) writeIdempotencyRenewalRetired(output *strings.Builder) {
	writeMetadata(output, "worker_idempotency_renewal_retired_total", "Job claim lease renewals that gave up, by bounded reason.", "counter")
	for _, reason := range idempotencyRenewalRetiredReasons() {
		writeUintSample(output, "worker_idempotency_renewal_retired_total", []metricLabel{
			{"reason", string(reason)},
		}, collector.idempotencyRenewalRetired[reason])
	}
}

func (collector *MetricsCollector) writeZeroUnitFinalizations(output *strings.Builder) {
	writeMetadata(output, "devhealth_sync_run_zero_unit_finalizations_total",
		"Sync runs finalized with zero planned units, by provider and by the cause finalize classified them under.",
		"counter")
	keys := make([]zeroUnitFinalizationLabels, 0, len(collector.zeroUnitFinalizations))
	for key := range collector.zeroUnitFinalizations {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(left, right int) bool {
		if keys[left].Provider != keys[right].Provider {
			return keys[left].Provider < keys[right].Provider
		}
		return keys[left].Reason < keys[right].Reason
	})
	for _, key := range keys {
		writeUintSample(output, "devhealth_sync_run_zero_unit_finalizations_total", []metricLabel{
			{"provider", key.Provider}, {"reason", key.Reason},
		}, collector.zeroUnitFinalizations[key])
	}
}

func (collector *MetricsCollector) writeCoverageCacheInvalidations(output *strings.Builder) {
	providers := make([]string, 0, len(collector.coverageCacheInvalidationsEmitted))
	for provider := range collector.coverageCacheInvalidationsEmitted {
		providers = append(providers, provider)
	}
	sort.Strings(providers)
	writeMetadata(output, "devhealth_sync_coverage_cache_invalidations_emitted_total",
		"Sync-run finalizations that decided to invalidate the home-dashboard coverage cache, by provider.",
		"counter")
	for _, provider := range providers {
		writeUintSample(output, "devhealth_sync_coverage_cache_invalidations_emitted_total", []metricLabel{
			{"provider", provider},
		}, collector.coverageCacheInvalidationsEmitted[provider])
	}
	writeMetadata(output, "devhealth_sync_coverage_cache_invalidations_consumed_total",
		"Coverage-cache invalidations Valkey acknowledged (epoch bump applied), by provider; emitted minus consumed is the alertable gap.",
		"counter")
	for _, provider := range providers {
		writeUintSample(output, "devhealth_sync_coverage_cache_invalidations_consumed_total", []metricLabel{
			{"provider", provider},
		}, collector.coverageCacheInvalidationsConsumed[provider])
	}
}

func (collector *MetricsCollector) writeExternalIngest(output *strings.Builder) {
	writeMetadata(output, "worker_external_project_memberships_sunk_total",
		"project_membership_transition.v1 rows durably written to ClickHouse, by source system.", "counter")
	providers := make([]string, 0, len(collector.externalProjectMembershipsSunk))
	for provider := range collector.externalProjectMembershipsSunk {
		providers = append(providers, provider)
	}
	sort.Strings(providers)
	for _, provider := range providers {
		writeUintSample(output, "worker_external_project_memberships_sunk_total",
			[]metricLabel{{"provider", provider}}, collector.externalProjectMembershipsSunk[provider])
	}
	writeMetadata(output, "worker_external_record_refused_total",
		"External-ingest records refused by the kind registry, by source system and refusal reason.", "counter")
	keys := make([]externalRefusalLabels, 0, len(collector.externalRecordRefusals))
	for key := range collector.externalRecordRefusals {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(left, right int) bool {
		if keys[left].SourceSystem != keys[right].SourceSystem {
			return keys[left].SourceSystem < keys[right].SourceSystem
		}
		return keys[left].Reason < keys[right].Reason
	})
	for _, key := range keys {
		writeUintSample(output, "worker_external_record_refused_total", []metricLabel{
			{"source_system", key.SourceSystem}, {"reason", key.Reason},
		}, collector.externalRecordRefusals[key])
	}
}

// writeDailyMetricsNativeFamily exposes the daily bridge's per-family native
// compute counters (CHAOS-4276) -- the same three-metric shape as the DORA/
// capacity native counters above (partitions/rows/refused), except keyed by
// family name (this bridge computes many families per partition, not one
// per River kind) and with a per-family duration histogram, since native
// families are cut over independently and one family's compute cost tells
// nothing about another's.
func (collector *MetricsCollector) writeWorkGraphIssueEdges(output *strings.Builder) {
	writeMetadata(output, "worker_work_graph_issue_edge_rows_total",
		"work_item_dependencies rows read by the native issue<->issue edge builder, by bounded per-row disposition. The outcomes partition the rows read (CHAOS-4766).", "counter")
	for _, outcome := range workGraphIssueEdgeOutcomes() {
		writeUintSample(output, "worker_work_graph_issue_edge_rows_total",
			[]metricLabel{{"outcome", string(outcome)}}, collector.workGraphIssueEdgeRows[outcome])
	}

	writeMetadata(output, "worker_work_graph_issue_edge_runs_total",
		"Native issue<->issue edge builds completed. Separates a quiet org (runs rise, rows stay flat) from a step that stopped running (runs stay flat).", "counter")
	writeUintSample(output, "worker_work_graph_issue_edge_runs_total", nil, collector.workGraphIssueEdgeRuns)

	writeMetadata(output, "worker_work_graph_issue_edge_duration_seconds",
		"Native issue<->issue edge build duration.", "histogram")
	writeHistogram(output, "worker_work_graph_issue_edge_duration_seconds", nil, collector.workGraphIssueEdgeDuration)
}

// writeIncidentValidFromGuard renders CHAOS-4269/CHAOS-4295's per-reason
// counter: how many operational_service_repository_mappings rows
// IncidentExecutor's loader matched thanks to the NULL-OK valid_from guard
// versus how many already had valid_from set (would have matched the OLD,
// buggy Python predicate too). A sustained zero on "valid_from_null_recovered"
// after a deploy would mean the fix stopped mattering (every source now sets
// valid_from); a sustained zero on "valid_from_set" is expected today --
// map_issue_incidents, the only writer of mapping_kind="repository_derived",
// never sets it.
func (collector *MetricsCollector) writeIncidentValidFromGuard(output *strings.Builder) {
	writeMetadata(output, "dev_health_incident_valid_from_guard_rows_total", "operational_service_repository_mappings rows IncidentExecutor's loader matched, by whether valid_from was set (would have matched the pre-fix Python predicate) or NULL (recovered only by the NULL-OK guard, CHAOS-4269).", "counter")
	for _, reason := range incidentValidFromGuardReasons() {
		writeUintSample(output, "dev_health_incident_valid_from_guard_rows_total",
			[]metricLabel{{"reason", string(reason)}}, collector.incidentValidFromGuardRows[reason])
	}
}

func validSyncLeaseResult(result SyncLeaseResult) bool {
	return result == SyncLeaseResultRetrying || result == SyncLeaseResultFailed
}

func syncLeaseResults() []SyncLeaseResult {
	return []SyncLeaseResult{SyncLeaseResultFailed, SyncLeaseResultRetrying}
}

func validReportRunLeaseResult(result ReportRunLeaseResult) bool {
	return result == ReportRunLeaseResultRetrying || result == ReportRunLeaseResultFailed
}

func reportRunLeaseResults() []ReportRunLeaseResult {
	return []ReportRunLeaseResult{ReportRunLeaseResultFailed, ReportRunLeaseResultRetrying}
}

func validIdempotencyRenewalRetiredReason(reason IdempotencyRenewalRetiredReason) bool {
	return reason == IdempotencyRenewalFenced || reason == IdempotencyRenewalTransientExhausted
}

func idempotencyRenewalRetiredReasons() []IdempotencyRenewalRetiredReason {
	return []IdempotencyRenewalRetiredReason{
		IdempotencyRenewalFenced, IdempotencyRenewalTransientExhausted,
	}
}
