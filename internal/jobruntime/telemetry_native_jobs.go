package jobruntime

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"
)

// remainingMetricsOpenDayZeroRowFamilies is the closed set of remaining-
// metrics families CHAOS-4384 scoped this check to. Only dora's own
// StartRunTx cross-trigger coverage check (postgres.go) calls this today --
// the same "only dora needs it" scoping doraScopeDayAndBackfill already
// documents -- but the list stays open to extension the same way the
// CHAOS-4263 daily-family list above is.
var remainingMetricsOpenDayZeroRowFamilies = []string{"dora"}

// remainingMetricsManualOverlapFamilies is the closed set of remaining-metrics
// families CHAOS-9692's overlap counter covers: only dora's StartRunTx takes
// the cross-trigger lock and looks at the day's other runs.
var remainingMetricsManualOverlapFamilies = []string{"dora"}

// remainingMetricsManualBackfillFamilies is the closed set of remaining-
// metrics families the CHAOS-4254 `metrics remaining start` operator command
// accepts -- the same day-scoped set
// internal/jobs/metrics/remaining.ManualBackfillDayScopedFamilies pins, kept
// independently here (rather than imported) to avoid a jobruntime ->
// remaining import: remaining already imports jobruntime for its lease and
// coverage observers, and a reverse import would cycle.
var remainingMetricsManualBackfillFamilies = []string{"complexity", "dora", "release_impact"}

// remainingMetricsScopeRefusalFamilies is the closed set of remaining-
// metrics families CHAOS-5395's scope-refusal counter covers -- every family
// normalizeStartRunRequest validates a scope for, kept independently here
// (rather than imported) for the SAME reason
// remainingMetricsManualBackfillFamilies is: avoiding a jobruntime <->
// remaining import cycle. Mirrors internal/jobs/metrics/remaining's own
// expectedFamilies (families.go).
var remainingMetricsScopeRefusalFamilies = []string{
	"capacity", "complexity", "dora", "membership_backfill",
	"recommendations", "release_impact", "work_item_attribution",
}

// remainingMetricsScopeRefusalReasons is the closed set of reasons
// scopeRefusalReason (internal/jobs/metrics/remaining/postgres.go) can
// return -- kept in lockstep with that function's own bounded vocabulary.
var remainingMetricsScopeRefusalReasons = []string{"unknown_dora_metric", "invalid_scope"}

type remainingMetricsScopeRefusalLabels struct {
	Family string
	Reason string
}

// RemainingMetricsManualBackfillOutcome is the bounded durable outcome of one
// CHAOS-4254 operator-triggered manual backfill request for a historical
// (organization, family, day) no automatic trigger ever dispatched.
type RemainingMetricsManualBackfillOutcome string

const (
	// RemainingMetricsManualBackfillOutcomeStarted means a new run/partition
	// was inserted and (when a live publisher was wired) dispatched.
	RemainingMetricsManualBackfillOutcomeStarted RemainingMetricsManualBackfillOutcome = "started"
	// RemainingMetricsManualBackfillOutcomeAlreadyRan means this exact
	// (org, family, generation, day) request had already been started by a
	// prior call -- StartRunTx's ON CONFLICT DO NOTHING idempotency, not an
	// error.
	RemainingMetricsManualBackfillOutcomeAlreadyRan RemainingMetricsManualBackfillOutcome = "already_ran"
	// RemainingMetricsManualBackfillOutcomeAlreadyCovered means the command
	// refused: a succeeded partition already provides unambiguous non-zero
	// or ambiguous multi-day coverage for this day, and inserting another
	// would risk duplicating rows in an append-only table with no dedup on
	// replay (CHAOS-4242).
	RemainingMetricsManualBackfillOutcomeAlreadyCovered RemainingMetricsManualBackfillOutcome = "already_covered"
	// RemainingMetricsManualBackfillOutcomeInProgress means the command
	// refused: an automatic run for this day is still pending/running under
	// a different generation, and its eventual completion is invisible to
	// the succeeded-only coverage check (codex review round 2, P1).
	RemainingMetricsManualBackfillOutcomeInProgress RemainingMetricsManualBackfillOutcome = "in_progress"
	// RemainingMetricsManualBackfillOutcomeExhausted means every generation
	// the command tried (the base one plus its bounded numbered retries)
	// already existed in a terminal, not-usefully-covering state -- no new
	// work was dispatched (codex review round 3, P2).
	RemainingMetricsManualBackfillOutcomeExhausted RemainingMetricsManualBackfillOutcome = "exhausted"
)

func remainingMetricsManualBackfillOutcomes() []RemainingMetricsManualBackfillOutcome {
	return []RemainingMetricsManualBackfillOutcome{
		RemainingMetricsManualBackfillOutcomeStarted,
		RemainingMetricsManualBackfillOutcomeAlreadyRan,
		RemainingMetricsManualBackfillOutcomeAlreadyCovered,
		RemainingMetricsManualBackfillOutcomeInProgress,
		RemainingMetricsManualBackfillOutcomeExhausted,
	}
}

type remainingMetricsManualBackfillLabels struct {
	Family  string
	Outcome RemainingMetricsManualBackfillOutcome
}

func (collector *MetricsCollector) ObserveWorkGraphLeaseReleaseLost() error {
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.workGraphReleaseLost++
	return nil
}

// ObserveRemainingMetricsLeaseReleaseLost is ObserveWorkGraphLeaseReleaseLost's
// remaining-metrics equivalent (CHAOS-4002).
func (collector *MetricsCollector) ObserveRemainingMetricsLeaseReleaseLost() error {
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.remainingReleaseLost++
	return nil
}

// ObserveRemainingMetricsOpenDayZeroRow records one dora cross-trigger
// coverage check (CHAOS-4384) that found a 0-row succeeded partition for a
// day that has not closed yet, and refused to treat it as terminal coverage.
func (collector *MetricsCollector) ObserveRemainingMetricsOpenDayZeroRow(family string) error {
	if !slices.Contains(remainingMetricsOpenDayZeroRowFamilies, family) {
		return errors.New("remaining metrics open-day zero-row family is not registered")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.remainingOpenDayZeroRow[family]++
	return nil
}

// ObserveRemainingMetricsManualOverlap records one automatic dora start that
// overlaps a pending or running manual run (CHAOS-9692), by family.
func (collector *MetricsCollector) ObserveRemainingMetricsManualOverlap(family string) error {
	if !slices.Contains(remainingMetricsManualOverlapFamilies, family) {
		return errors.New("remaining metrics manual overlap family is not registered")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.remainingManualOverlap[family]++
	return nil
}

// ObserveRemainingMetricsManualBackfill records one CHAOS-4254 operator-
// triggered manual backfill request outcome. family and outcome are plain
// strings (not RemainingMetricsManualBackfillOutcome) so
// internal/jobs/metrics/remaining can implement this capability with a
// package-local interface and no dependency on jobruntime's exported types
// -- the same decoupling ObserveRemainingMetricsOpenDayZeroRow uses.
func (collector *MetricsCollector) ObserveRemainingMetricsManualBackfill(family, outcome string) error {
	if !slices.Contains(remainingMetricsManualBackfillFamilies, family) {
		return errors.New("remaining metrics manual backfill family is not registered")
	}
	typedOutcome := RemainingMetricsManualBackfillOutcome(outcome)
	if !slices.Contains(remainingMetricsManualBackfillOutcomes(), typedOutcome) {
		return errors.New("remaining metrics manual backfill outcome is not registered")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.remainingManualBackfill[remainingMetricsManualBackfillLabels{Family: family, Outcome: typedOutcome}]++
	return nil
}

// ObserveRemainingMetricsScopeRefused records one CHAOS-5395
// normalizeStartRunRequest scope refusal, by family and bounded reason.
// family/reason are plain strings for the same decoupling reason
// ObserveRemainingMetricsManualBackfill documents.
func (collector *MetricsCollector) ObserveRemainingMetricsScopeRefused(family, reason string) error {
	if !slices.Contains(remainingMetricsScopeRefusalFamilies, family) {
		return errors.New("remaining metrics scope refusal family is not registered")
	}
	if !slices.Contains(remainingMetricsScopeRefusalReasons, reason) {
		return errors.New("remaining metrics scope refusal reason is not registered")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.remainingScopeRefusal[remainingMetricsScopeRefusalLabels{Family: family, Reason: reason}]++
	return nil
}

// ObserveDORAPartition records one completed native DORA partition.
//
// skippedRows is the count of candidate rows the executor could not use --
// today, rows whose repo_id is not a parseable UUID. Python TOLERATES those
// (_has_valid_repo) and finalizes the partition anyway, and CHAOS-4130 ruled
// that the port must preserve that disposition rather than convert a tolerated
// partial into a retry or a failure. Telemetry is therefore the ONLY place the
// partiality becomes visible: without this counter a run that silently dropped
// most of its input is indistinguishable from a clean one, in both runtimes.
//
// doraEmptyOutcomes is tracked separately from doraPartitions because "ran and
// wrote nothing" is the shape a broken cutover takes. A rate that is normally
// near zero and jumps is a signal; a rows-written counter alone would just
// flatten, which reads the same as low traffic.
func (collector *MetricsCollector) ObserveDORAPartition(
	days int, rowsWritten int, skippedRows int,
) error {
	// Negative counts mean the caller miscounted. Clamping would fold a
	// reporting bug into a plausible-looking number; refusing keeps the
	// counters trustworthy, and the executor already ignores this error so a
	// telemetry fault cannot fail a partition whose work is durably written.
	if days < 0 || rowsWritten < 0 || skippedRows < 0 {
		return errors.New("dora partition counts cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.doraPartitions++
	collector.doraDays += uint64(days)
	collector.doraRowsWritten += uint64(rowsWritten)
	collector.doraSkippedRows += uint64(skippedRows)
	if rowsWritten == 0 {
		collector.doraEmptyOutcomes++
	}
	return nil
}

// ObserveReleaseImpactPartition records one completed native release_impact
// partition (CHAOS-4296): days it covered across every trigger day, and rows
// written. Mirrors ObserveDORAPartition's reasoning -- a rows-written counter
// alone flattens a broken cutover and a quiet day into the same line, so the
// empty-outcome counter below is tracked separately.
func (collector *MetricsCollector) ObserveReleaseImpactPartition(days int, rowsWritten int) error {
	if days < 0 || rowsWritten < 0 {
		return errors.New("release impact partition counts cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.releaseImpactPartitions++
	collector.releaseImpactDays += uint64(days)
	collector.releaseImpactRowsWritten += uint64(rowsWritten)
	if rowsWritten == 0 {
		collector.releaseImpactEmptyOutcomes++
	}
	return nil
}

// ObserveReleaseImpactDegradedMissingTelemetry records CHAOS-4258's degraded
// state: deployments existed for the (org, day) but telemetry produced no
// scope, so a zero-row result is a data gap rather than a quiet day. day and
// deployments are accepted for the structured-log call site's convenience but
// are NOT metric labels -- see the field comment on releaseImpactDegraded
// MissingTelemetry for why org_id/day stay out of the series.
func (collector *MetricsCollector) ObserveReleaseImpactDegradedMissingTelemetry(
	orgID string, day time.Time, deployments int,
) error {
	if deployments < 0 {
		return errors.New("release impact degraded deployment count cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.releaseImpactDegradedMissingTelemetry++
	return nil
}

// DORA refusal reasons. A closed set, because an unbounded reason string
// becomes an unbounded label cardinality.
const (
	DORARefusedOrderingContractMismatch = "ordering_contract_mismatch"
	DORARefusedContractUnparseable      = "unparseable"
	DORARefusedUnknownSchema            = "unknown_schema"
	DORARefusedInspectFailed            = "inspect_failed"
)

var doraRefusalReasons = []string{
	DORARefusedOrderingContractMismatch,
	DORARefusedContractUnparseable,
	DORARefusedUnknownSchema,
	DORARefusedInspectFailed,
}

// Recommendations refusal reasons. A CLOSED set, checked at record time, for
// the reason the dora set is closed: a typo'd reason would create a new series
// that no dashboard or alert selects, so the refusal would be recorded and
// still invisible.
const (
	// RecommendationsRefusedUnavailable is a nil ClickHouse connection.
	RecommendationsRefusedUnavailable = "clickhouse_unavailable"
	// RecommendationsRefusedSchemaIncompatible is a missing table or column
	// among the six the loader reads or the one it writes.
	RecommendationsRefusedSchemaIncompatible = "schema_incompatible"
	// RecommendationsRefusedInspectFailed is a failure to READ the schema --
	// distinct from finding it wrong, because the remedies differ: an
	// unreachable database is transient, an incompatible one is a migration.
	RecommendationsRefusedInspectFailed = "inspect_failed"
	// RecommendationsRefusedPostgresUnavailable is a nil Postgres pool --
	// distinct from the ClickHouse case because the remedy differs: this one
	// means the worker itself was wired without the store the readiness gate
	// reads (CHAOS-2373), never a transient metrics-store outage.
	RecommendationsRefusedPostgresUnavailable = "postgres_unavailable"
)

var recommendationsRefusalReasons = []string{
	RecommendationsRefusedUnavailable,
	RecommendationsRefusedSchemaIncompatible,
	RecommendationsRefusedInspectFailed,
	RecommendationsRefusedPostgresUnavailable,
}

// ObserveRecommendationsRefused records that the native recommendations
// executor refused to build.
//
// The kind is then not registered while its siblings are -- the per-KIND
// refusal the DORA precedent established, so one family's fault cannot take
// down five healthy ones. The cost of that scoping is that the only outward
// sign would otherwise be a metric that never moves, and for recommendations
// that is especially quiet: a family whose job is to say "nothing is wrong"
// looks identical, when refused, to one saying nothing is wrong.
func (collector *MetricsCollector) ObserveRecommendationsRefused(reason string) error {
	if !slices.Contains(recommendationsRefusalReasons, reason) {
		return fmt.Errorf("unknown recommendations refusal reason %q", reason)
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if collector.recommendationsRefusals == nil {
		collector.recommendationsRefusals = map[string]uint64{}
	}
	collector.recommendationsRefusals[reason]++
	return nil
}

// Readiness-gate fail-open error classes. A CLOSED set, and DELIBERATELY NOT a
// transliteration of the reference's label.
//
// Python labels by `type(exc).__name__`
// (workers/recommendations_tasks.py:265), which is safe there because Python
// exception CLASSES are a small closed set. Go's equivalent -- `%T` on an error
// value -- is not: every wrapped or driver-specific type is a fresh Prometheus
// series, so porting the label literally would import a cardinality bug the
// reference does not have, and would make the series unemittable at zero.
//
// The classes below are split by REMEDY, not by type name: a timeout is
// transient, a cancellation is usually an orderly shutdown, a connection fault
// is infrastructure, and a query fault is a migration. Anything unclassified
// lands in `other` rather than creating a series no dashboard selects.
const (
	// RecommendationsReadinessFailOpenTimeout is a context deadline exceeded.
	RecommendationsReadinessFailOpenTimeout = "timeout"
	// RecommendationsReadinessFailOpenCanceled is a cancelled context, which
	// is ordinarily worker shutdown rather than a fault.
	RecommendationsReadinessFailOpenCanceled = "canceled"
	// RecommendationsReadinessFailOpenConnection is a pool or dial failure.
	RecommendationsReadinessFailOpenConnection = "connection"
	// RecommendationsReadinessFailOpenQuery is a server-side error -- a
	// missing table or column, i.e. an unfinished migration.
	RecommendationsReadinessFailOpenQuery = "query"
	// RecommendationsReadinessFailOpenOther keeps the set closed.
	RecommendationsReadinessFailOpenOther = "other"
)

var recommendationsReadinessFailOpenClasses = []string{
	RecommendationsReadinessFailOpenTimeout,
	RecommendationsReadinessFailOpenCanceled,
	RecommendationsReadinessFailOpenConnection,
	RecommendationsReadinessFailOpenQuery,
	RecommendationsReadinessFailOpenOther,
}

// ObserveRecommendationsReadinessFailOpen records a gate read that failed and
// was treated as ready anyway.
//
// Fail-open is an owner ruling (CHAOS-4073 item 2), not a judgement that the
// error is benign: fail-closed would wire an unknown gate-error rate straight
// to an org-wide recommendations wedge with no tombstones, which is the
// CHAOS-2373 outcome the gate exists to prevent. So every occurrence must be
// countable here, not merely logged.
func (collector *MetricsCollector) ObserveRecommendationsReadinessFailOpen(class string) error {
	if !slices.Contains(recommendationsReadinessFailOpenClasses, class) {
		return fmt.Errorf("unknown recommendations readiness fail-open class %q", class)
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if collector.recommendationsReadinessFailOpen == nil {
		collector.recommendationsReadinessFailOpen = map[string]uint64{}
	}
	collector.recommendationsReadinessFailOpen[class]++
	return nil
}

// ObserveRecommendationsReadinessSkipped records an org/day the gate withheld
// because the daily-metrics run was demonstrably unfinished.
//
// NOT PRESENT IN THE REFERENCE -- Python logs the skip at INFO
// (workers/recommendations_tasks.py:365) and counts nothing. It is added here
// because a withheld org is otherwise indistinguishable from a healthy quiet
// one: both write zero rows. Recorded so a future parity reviewer does not
// hunt for a Python counterpart that does not exist.
func (collector *MetricsCollector) ObserveRecommendationsReadinessSkipped() {
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.recommendationsReadinessSkipped++
}

// ObserveDORARefused records that the native DORA executor refused to build.
//
// The dora kind is then not registered, while the other remaining kinds are.
// That is deliberate (CHAOS-3092 R1) -- a DORA-only fault must not take down
// six healthy siblings -- but it means the only outward sign would otherwise be
// a metric that never moves. This counter is the positive signal, and the
// reason label is what tells an operator whether to fix configuration, finish a
// migration, or look at ClickHouse.
func (collector *MetricsCollector) ObserveDORARefused(reason string) error {
	if !slices.Contains(doraRefusalReasons, reason) {
		return fmt.Errorf("unknown dora refusal reason %q", reason)
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if collector.doraRefusals == nil {
		collector.doraRefusals = map[string]uint64{}
	}
	collector.doraRefusals[reason]++
	return nil
}

// Work item attribution backstop refusal reasons (CHAOS-3092 PR-B). Closed
// set, bounded label cardinality, same discipline as
// doraRefusalReasons/membershipRefusalReasons. clickhouse_unavailable and
// writer_unavailable are reachable independently for the same reason
// membership_backfill's are: this kind's ClickHouse connection and its
// writer are separate wiring parameters (daily.go's construction block).
const (
	WorkItemAttributionRefusedUnavailable        = "clickhouse_unavailable"
	WorkItemAttributionRefusedWriterUnavailable  = "writer_unavailable"
	WorkItemAttributionRefusedSchemaIncompatible = "schema_incompatible"
	WorkItemAttributionRefusedInspectFailed      = "inspect_failed"
)

var workItemAttributionRefusalReasons = []string{
	WorkItemAttributionRefusedUnavailable,
	WorkItemAttributionRefusedWriterUnavailable,
	WorkItemAttributionRefusedSchemaIncompatible,
	WorkItemAttributionRefusedInspectFailed,
}

// ObserveWorkItemAttributionRefused records that the native work item
// attribution backstop refused to build, by reason -- the positive signal an
// alert can bind to, since a family whose job is a staleness-window
// safety-net can otherwise go quiet for a long time before anyone notices it
// stopped running at all (same reasoning as membership_backfill's identical
// counter).
func (collector *MetricsCollector) ObserveWorkItemAttributionRefused(reason string) error {
	if !slices.Contains(workItemAttributionRefusalReasons, reason) {
		return fmt.Errorf("unknown work item attribution refusal reason %q", reason)
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if collector.workItemAttributionRefusals == nil {
		collector.workItemAttributionRefusals = map[string]uint64{}
	}
	collector.workItemAttributionRefusals[reason]++
	return nil
}

// ObserveWorkItemAttributionRun records one completed native work item
// attribution backstop run (one org). orgWide and the two scope counts are
// mutually exclusive by construction (ComputeOrg's scoping rule): an
// org-wide run has zero repo/project scopes, a scoped run is never org-wide.
// noop is a genuine no-op run (nothing changed, nothing written, no marker
// published) -- counted separately so it never looks like a failure to a
// dashboard: a quiet backstop on a quiet org is the expected steady state.
func (collector *MetricsCollector) ObserveWorkItemAttributionRun(
	orgWide bool, repoScopes, projectScopes, itemsSeen, rowsWritten int, noop bool,
) error {
	if repoScopes < 0 || projectScopes < 0 || itemsSeen < 0 || rowsWritten < 0 {
		return errors.New("work item attribution run counts cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.workItemAttributionRuns++
	switch {
	case noop:
		collector.workItemAttributionNoopRuns++
	case orgWide:
		collector.workItemAttributionOrgWideRuns++
	default:
		collector.workItemAttributionScopedRuns++
	}
	collector.workItemAttributionRepoScopes += uint64(repoScopes)
	collector.workItemAttributionProjectScopes += uint64(projectScopes)
	collector.workItemAttributionItemsSeen += uint64(itemsSeen)
	collector.workItemAttributionRowsWritten += uint64(rowsWritten)
	return nil
}

// Report dedup-guard reasons (CHAOS-4140). A closed set of exactly one value
// today: the guard exists to protect a single shape (an append-only daily
// rollup carrying more than one compute generation for the same natural key
// after a partition retry). It is still a named, bounded reason -- not a bare
// counter -- so a second guard shape introduced later (e.g. a table merged
// mid-flight from two writers) adds a reason rather than overloading this
// one's meaning.
const ReportDedupReasonRetryGeneration = "retry_generation"

var reportDedupGuardReasons = []string{ReportDedupReasonRetryGeneration}

// ObserveReportDedupGuard records one dedup-guarded report chart read over an
// append-only daily rollup table (internal/jobs/report/dedup.go's
// tableReads). observedRows is the physical row count the guard's
// key range scanned; skippedRows is how many of those it discarded as a
// stale compute generation (a row sharing a natural key with another row
// carrying a later computed_at). CHAOS-4140 found dora_metrics_daily itself
// unguarded (a straight fall-through to the raw table, silently double- or
// triple-counting every retried partition into every DORA chart); this
// counter is the positive signal that the guard is both reachable and
// actually encountering the duplicate generations it exists to discard --
// skippedRows==0 across every table is exactly as informative as a nonzero
// reading, so it is recorded every call, not only when duplicates are found.
func (collector *MetricsCollector) ObserveReportDedupGuard(table, reason string, observedRows, skippedRows int) error {
	if observedRows < 0 || skippedRows < 0 {
		return errors.New("report dedup guard counts cannot be negative")
	}
	if skippedRows > observedRows {
		return fmt.Errorf(
			"report dedup guard skipped %d rows exceeds observed %d for table %q",
			skippedRows, observedRows, table,
		)
	}
	if table == "" {
		return errors.New("report dedup guard table must not be empty")
	}
	if !slices.Contains(reportDedupGuardReasons, reason) {
		return fmt.Errorf("unknown report dedup guard reason %q", reason)
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if collector.reportDedupObservedRows == nil {
		collector.reportDedupObservedRows = map[string]uint64{}
		collector.reportDedupSkippedRows = map[string]uint64{}
	}
	key := table + "|" + reason
	collector.reportDedupObservedRows[key] += uint64(observedRows)
	collector.reportDedupSkippedRows[key] += uint64(skippedRows)
	return nil
}

// Capacity refusal reasons. Closed set, bounded label cardinality.
const (
	// Both of these are REACHABLE, which was not true of the set they replace.
	// An earlier version declared a seed_missing reason that nothing ever
	// emitted -- the seed is enforced when the run row is created and again per
	// partition, neither of which is a refusal to BUILD -- so the exposition
	// carried a series that could never move. A counter that cannot fire is
	// worse than an absent one: it implies coverage that does not exist.
	CapacityRefusedSchemaIncompatible = "schema_incompatible"
	CapacityRefusedInspectFailed      = "inspect_failed"
)

var capacityRefusalReasons = []string{
	CapacityRefusedSchemaIncompatible,
	CapacityRefusedInspectFailed,
}

// ObserveCapacityPartition records one completed native capacity partition.
func (collector *MetricsCollector) ObserveCapacityPartition(
	scopes, rowsWritten, skipped int,
) error {
	if scopes < 0 || rowsWritten < 0 || skipped < 0 {
		return errors.New("capacity partition counts cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.capacityPartitions++
	collector.capacityScopes += uint64(scopes)
	collector.capacityRowsWritten += uint64(rowsWritten)
	collector.capacitySkippedScopes += uint64(skipped)
	return nil
}

// ObserveCapacityRefused records that the native capacity executor refused to
// build, by reason -- the positive signal an alert can bind to, since a flat
// partitions counter cannot be told apart from a quiet day.
func (collector *MetricsCollector) ObserveCapacityRefused(reason string) error {
	if !slices.Contains(capacityRefusalReasons, reason) {
		return fmt.Errorf("unknown capacity refusal reason %q", reason)
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if collector.capacityRefusals == nil {
		collector.capacityRefusals = map[string]uint64{}
	}
	collector.capacityRefusals[reason]++
	return nil
}

// Complexity refusal reasons (CHAOS-4291). Closed set, bounded label
// cardinality, same discipline as capacityRefusalReasons.
const (
	ComplexityRefusedUnavailable        = "clickhouse_unavailable"
	ComplexityRefusedSchemaIncompatible = "schema_incompatible"
)

var complexityRefusalReasons = []string{
	ComplexityRefusedUnavailable,
	ComplexityRefusedSchemaIncompatible,
}

// ObserveComplexityPartition records one completed native complexity
// partition.
func (collector *MetricsCollector) ObserveComplexityPartition(
	reposScanned, reposWithData, blameUnusableRepos int,
) error {
	if reposScanned < 0 || reposWithData < 0 || blameUnusableRepos < 0 {
		return errors.New("complexity partition counts cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.complexityPartitions++
	collector.complexityReposScanned += uint64(reposScanned)
	collector.complexityReposWithData += uint64(reposWithData)
	collector.complexityBlameUnusableRepos += uint64(blameUnusableRepos)
	return nil
}

// ObserveComplexityRefused records that the native complexity executor
// refused to build, by reason -- the positive signal an alert can bind to,
// since a flat partitions counter cannot be told apart from a quiet day.
func (collector *MetricsCollector) ObserveComplexityRefused(reason string) error {
	if !slices.Contains(complexityRefusalReasons, reason) {
		return fmt.Errorf("unknown complexity refusal reason %q", reason)
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if collector.complexityRefusals == nil {
		collector.complexityRefusals = map[string]uint64{}
	}
	collector.complexityRefusals[reason]++
	return nil
}

// Membership backfill refusal reasons (CHAOS-4282, CHAOS-2439/2433). Closed
// set, bounded label cardinality, same discipline as
// doraRefusalReasons/capacityRefusalReasons. Two of these have no capacity
// counterpart: clickhouse_unavailable is reachable because this executor
// (unlike capacity/dora, whose ClickHouse pool is provisioned unconditionally
// alongside every other daily kind) is opened lazily and only when this kind
// is actually selected -- see daily.go's construction block -- and
// writer_unavailable is reachable because this kind's writer is a SEPARATE
// wiring parameter from its ClickHouse connection (membership_write.go's
// MembershipWriter interface), so the two can fail independently.
const (
	MembershipRefusedUnavailable        = "clickhouse_unavailable"
	MembershipRefusedWriterUnavailable  = "writer_unavailable"
	MembershipRefusedSchemaIncompatible = "schema_incompatible"
	MembershipRefusedConfigInvalid      = "config_invalid"
	MembershipRefusedInspectFailed      = "inspect_failed"
)

var membershipRefusalReasons = []string{
	MembershipRefusedUnavailable,
	MembershipRefusedWriterUnavailable,
	MembershipRefusedSchemaIncompatible,
	MembershipRefusedConfigInvalid,
	MembershipRefusedInspectFailed,
}

// ObserveMembershipRefused records that the native membership-backfill
// executor refused to build, by reason -- the positive signal an alert can
// bind to, since a family whose job is a safety-net backstop can otherwise go
// quiet for a long time before anyone notices it stopped running at all.
func (collector *MetricsCollector) ObserveMembershipRefused(reason string) error {
	if !slices.Contains(membershipRefusalReasons, reason) {
		return fmt.Errorf("unknown membership backfill refusal reason %q", reason)
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if collector.membershipRefusals == nil {
		collector.membershipRefusals = map[string]uint64{}
	}
	collector.membershipRefusals[reason]++
	return nil
}

// ObserveMembershipRun records one completed native membership-backfill run
// (one org, or one repo scope within it). Every count must be >= 0; matched +
// skipped is NOT required to equal components here, because a caller reports
// per-run totals, not a per-row partition the way ObserveWorkGraphIssueEdges
// does -- there is no single "total" this run's counts must sum to.
func (collector *MetricsCollector) ObserveMembershipRun(
	components, matched, skipped, rowsWritten, oversizedComponents, droppedEdges, droppedNodes int,
) error {
	if components < 0 || matched < 0 || skipped < 0 || rowsWritten < 0 ||
		oversizedComponents < 0 || droppedEdges < 0 || droppedNodes < 0 {
		return errors.New("membership backfill run counts cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.membershipRuns++
	collector.membershipComponents += uint64(components)
	collector.membershipMatched += uint64(matched)
	collector.membershipSkipped += uint64(skipped)
	collector.membershipRowsWritten += uint64(rowsWritten)
	collector.membershipOversizedComponents += uint64(oversizedComponents)
	collector.membershipDroppedEdges += uint64(droppedEdges)
	collector.membershipDroppedNodes += uint64(droppedNodes)
	return nil
}

// ObserveMembershipPruneFailed records one failed retention prune. See the
// counter's own doc comment for why this exists (codex round 1, #2177, P2).
func (collector *MetricsCollector) ObserveMembershipPruneFailed() {
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.membershipPruneFailures++
}

// ObserveMembershipMarkerLagExceeded records one freshly published
// membership completion marker whose own lag behind the newest investment
// computation exceeded the alert bound -- the operational backstop for
// the read-side policy that scopes investment totals to the latest
// complete marker rather than ever falling back to unscoped on a time
// bound. A negative lagSeconds is clamped to zero rather than refused:
// the caller's own decision (membershipMarkerLag) never produces one, so
// treating it as "no lag" here is defensive, not load-bearing.
func (collector *MetricsCollector) ObserveMembershipMarkerLagExceeded(lagSeconds int64) {
	if lagSeconds < 0 {
		lagSeconds = 0
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.membershipMarkerLagAlerts++
	collector.membershipMarkerLagSecondsLast = uint64(lagSeconds)
}

func (collector *MetricsCollector) writeWorkGraphLease(output *strings.Builder) {
	writeMetadata(output, "worker_workgraph_lease_release_lost_total", "Work-graph releases that found their own lease already expired.", "counter")
	writeUintSample(output, "worker_workgraph_lease_release_lost_total", nil, collector.workGraphReleaseLost)
}

func (collector *MetricsCollector) writeRemainingMetricsLease(output *strings.Builder) {
	writeMetadata(output, "worker_remaining_metrics_lease_release_lost_total", "Remaining-metrics releases that found their own lease already expired.", "counter")
	writeUintSample(output, "worker_remaining_metrics_lease_release_lost_total", nil, collector.remainingReleaseLost)

	writeMetadata(output, "dev_health_remaining_metrics_open_day_zero_row_total", "Remaining-metrics dora cross-trigger coverage checks that found a 0-row succeeded partition for a day still open, and refused to treat it as terminal (CHAOS-4384).", "counter")
	for _, family := range remainingMetricsOpenDayZeroRowFamilies {
		writeUintSample(output, "dev_health_remaining_metrics_open_day_zero_row_total",
			[]metricLabel{{"family", family}}, collector.remainingOpenDayZeroRow[family])
	}

	writeMetadata(output, "dev_health_remaining_metrics_manual_overlap_total", "Automatic dora starts whose window shares a day with a pending or running manual backfill or recompute run, per overlapped manual run (CHAOS-9692). Both runs compute the day; the values are identical.", "counter")
	for _, family := range remainingMetricsManualOverlapFamilies {
		writeUintSample(output, "dev_health_remaining_metrics_manual_overlap_total",
			[]metricLabel{{"family", family}}, collector.remainingManualOverlap[family])
	}

	// Emitted for every (family, outcome) pair, including zeros -- same
	// alerting reasoning as worker_dora_native_refused_total below: a series
	// that only appears once an operator runs the CHAOS-4254 command cannot
	// be dashboarded ahead of the first use.
	writeMetadata(output, "dev_health_remaining_metrics_manual_backfill_total", "Operator-triggered CHAOS-4254 `metrics remaining start` requests, by family and outcome.", "counter")
	for _, family := range remainingMetricsManualBackfillFamilies {
		for _, outcome := range remainingMetricsManualBackfillOutcomes() {
			labels := remainingMetricsManualBackfillLabels{Family: family, Outcome: outcome}
			writeUintSample(output, "dev_health_remaining_metrics_manual_backfill_total",
				[]metricLabel{{"family", family}, {"outcome", string(outcome)}}, collector.remainingManualBackfill[labels])
		}
	}

	// Emitted for every (family, reason) pair, including zeros -- same
	// dashboard-ahead-of-first-use reasoning as the manual-backfill counter
	// just above.
	writeMetadata(output, "dev_health_remaining_metrics_scope_refused_total", "StartRunRequest scopes normalizeStartRunRequest refused, by family and bounded reason (CHAOS-5395).", "counter")
	for _, family := range remainingMetricsScopeRefusalFamilies {
		for _, reason := range remainingMetricsScopeRefusalReasons {
			labels := remainingMetricsScopeRefusalLabels{Family: family, Reason: reason}
			writeUintSample(output, "dev_health_remaining_metrics_scope_refused_total",
				[]metricLabel{{"family", family}, {"reason", reason}}, collector.remainingScopeRefusal[labels])
		}
	}

	writeMetadata(output, "worker_dora_native_partitions_total", "Partitions computed by the native Go DORA executor.", "counter")
	writeUintSample(output, "worker_dora_native_partitions_total", nil, collector.doraPartitions)
	writeMetadata(output, "worker_dora_native_days_total", "Days covered by native DORA partitions.", "counter")
	writeUintSample(output, "worker_dora_native_days_total", nil, collector.doraDays)
	writeMetadata(output, "worker_dora_native_rows_written_total", "Metric rows written by the native Go DORA executor.", "counter")
	writeUintSample(output, "worker_dora_native_rows_written_total", nil, collector.doraRowsWritten)
	writeMetadata(output, "worker_dora_native_skipped_rows_total", "Candidate rows the native DORA executor tolerated and skipped, matching Python's disposition.", "counter")
	writeUintSample(output, "worker_dora_native_skipped_rows_total", nil, collector.doraSkippedRows)
	writeMetadata(output, "worker_dora_native_empty_partitions_total", "Native DORA partitions that completed having written no rows.", "counter")
	writeUintSample(output, "worker_dora_native_empty_partitions_total", nil, collector.doraEmptyOutcomes)

	writeMetadata(output, "worker_release_impact_native_partitions_total", "Partitions computed by the native Go release_impact executor.", "counter")
	writeUintSample(output, "worker_release_impact_native_partitions_total", nil, collector.releaseImpactPartitions)
	writeMetadata(output, "worker_release_impact_native_days_total", "Days covered by native release_impact partitions.", "counter")
	writeUintSample(output, "worker_release_impact_native_days_total", nil, collector.releaseImpactDays)
	writeMetadata(output, "worker_release_impact_native_rows_written_total", "Metric rows written by the native Go release_impact executor.", "counter")
	writeUintSample(output, "worker_release_impact_native_rows_written_total", nil, collector.releaseImpactRowsWritten)
	writeMetadata(output, "worker_release_impact_native_empty_partitions_total", "Native release_impact partitions that completed having written no rows.", "counter")
	writeUintSample(output, "worker_release_impact_native_empty_partitions_total", nil, collector.releaseImpactEmptyOutcomes)
	writeMetadata(output, "dev_health_release_impact_degraded_missing_telemetry_total", "CHAOS-4258: days where deployments existed but telemetry produced no scope, so a zero-row result is a data gap rather than a quiet day. Aggregate, not per-org -- see the org/day detail in the paired structured log.", "counter")
	writeUintSample(output, "dev_health_release_impact_degraded_missing_telemetry_total", nil, collector.releaseImpactDegradedMissingTelemetry)

	// Emitted for EVERY reason, including zeros. A series that only appears
	// once it fires cannot be alerted on with a rate() rule until after the
	// first failure, which is the moment the alert was supposed to precede.
	writeMetadata(output, "worker_dora_native_refused_total", "Native DORA executor construction refusals, by reason.", "counter")
	for _, reason := range doraRefusalReasons {
		writeUintSample(output, "worker_dora_native_refused_total",
			[]metricLabel{{"reason", reason}}, collector.doraRefusals[reason])
	}

	// Emitted for EVERY reason, including zeros -- same reasoning as the dora
	// refusal counter above (CHAOS-5078 codex round 2 F4): the collector had
	// carried these counters since CHAOS-3092 PR-B, but nothing ever wrote
	// them here, so the work item attribution backstop's own refusal/run
	// telemetry was invisible to /metrics regardless of how faithfully
	// ObserveWorkItemAttributionRefused/Run were called.
	writeMetadata(output, "worker_work_item_attribution_native_refused_total", "Native work item attribution backstop construction refusals, by reason.", "counter")
	for _, reason := range workItemAttributionRefusalReasons {
		writeUintSample(output, "worker_work_item_attribution_native_refused_total",
			[]metricLabel{{"reason", reason}}, collector.workItemAttributionRefusals[reason])
	}
	writeMetadata(output, "worker_work_item_attribution_native_runs_total", "Completed native work item attribution backstop runs.", "counter")
	writeUintSample(output, "worker_work_item_attribution_native_runs_total", nil, collector.workItemAttributionRuns)
	writeMetadata(output, "worker_work_item_attribution_native_org_wide_runs_total", "Native work item attribution backstop runs that were org-wide (no repo/project scope).", "counter")
	writeUintSample(output, "worker_work_item_attribution_native_org_wide_runs_total", nil, collector.workItemAttributionOrgWideRuns)
	writeMetadata(output, "worker_work_item_attribution_native_scoped_runs_total", "Native work item attribution backstop runs scoped to specific repos/projects.", "counter")
	writeUintSample(output, "worker_work_item_attribution_native_scoped_runs_total", nil, collector.workItemAttributionScopedRuns)
	writeMetadata(output, "worker_work_item_attribution_native_noop_runs_total", "Native work item attribution backstop runs that found nothing to change.", "counter")
	writeUintSample(output, "worker_work_item_attribution_native_noop_runs_total", nil, collector.workItemAttributionNoopRuns)
	writeMetadata(output, "worker_work_item_attribution_native_repo_scopes_total", "Repo scopes considered across native work item attribution backstop runs.", "counter")
	writeUintSample(output, "worker_work_item_attribution_native_repo_scopes_total", nil, collector.workItemAttributionRepoScopes)
	writeMetadata(output, "worker_work_item_attribution_native_project_scopes_total", "Project scopes considered across native work item attribution backstop runs.", "counter")
	writeUintSample(output, "worker_work_item_attribution_native_project_scopes_total", nil, collector.workItemAttributionProjectScopes)
	writeMetadata(output, "worker_work_item_attribution_native_items_seen_total", "Work items considered across native work item attribution backstop runs.", "counter")
	writeUintSample(output, "worker_work_item_attribution_native_items_seen_total", nil, collector.workItemAttributionItemsSeen)
	writeMetadata(output, "worker_work_item_attribution_native_rows_written_total", "Attribution rows written by the native work item attribution backstop.", "counter")
	writeUintSample(output, "worker_work_item_attribution_native_rows_written_total", nil, collector.workItemAttributionRowsWritten)

	// Emitted for EVERY reason, including zeros -- same reasoning as the dora
	// counter above.
	writeMetadata(output, "worker_recommendations_native_refused_total", "Native recommendations executor construction refusals, by reason.", "counter")
	for _, reason := range recommendationsRefusalReasons {
		writeUintSample(output, "worker_recommendations_native_refused_total",
			[]metricLabel{{"reason", reason}}, collector.recommendationsRefusals[reason])
	}

	// Emitted for EVERY class, including zeros -- same reasoning as the dora
	// and recommendations refusal counters above, and the reason the class set
	// had to be closed rather than derived from Go error types.
	writeMetadata(output, "worker_recommendations_readiness_fail_open_total", "Readiness-gate reads that failed and were treated as ready anyway, by error class.", "counter")
	for _, class := range recommendationsReadinessFailOpenClasses {
		writeUintSample(output, "worker_recommendations_readiness_fail_open_total",
			[]metricLabel{{"class", class}}, collector.recommendationsReadinessFailOpen[class])
	}
	writeMetadata(output, "worker_recommendations_readiness_skipped_total", "Org/days the readiness gate withheld because the daily-metrics run was unfinished.", "counter")
	writeUintSample(output, "worker_recommendations_readiness_skipped_total", nil, collector.recommendationsReadinessSkipped)

	writeMetadata(output, "worker_capacity_native_partitions_total", "Partitions computed by the native Go capacity executor.", "counter")
	writeUintSample(output, "worker_capacity_native_partitions_total", nil, collector.capacityPartitions)
	writeMetadata(output, "worker_capacity_native_scopes_total", "Team/work-scope pairs the native capacity executor considered.", "counter")
	writeUintSample(output, "worker_capacity_native_scopes_total", nil, collector.capacityScopes)
	writeMetadata(output, "worker_capacity_native_rows_written_total", "Forecast rows written by the native Go capacity executor.", "counter")
	writeUintSample(output, "worker_capacity_native_rows_written_total", nil, collector.capacityRowsWritten)
	writeMetadata(output, "worker_capacity_native_skipped_scopes_total", "Scopes the native capacity executor tolerated and skipped, matching Python's disposition.", "counter")
	writeUintSample(output, "worker_capacity_native_skipped_scopes_total", nil, collector.capacitySkippedScopes)
	writeMetadata(output, "worker_capacity_native_refused_total", "Native capacity executor construction refusals, by reason.", "counter")
	for _, reason := range capacityRefusalReasons {
		writeUintSample(output, "worker_capacity_native_refused_total",
			[]metricLabel{{"reason", reason}}, collector.capacityRefusals[reason])
	}

	writeMetadata(output, "worker_complexity_native_partitions_total", "Partitions computed by the native Go complexity executor.", "counter")
	writeUintSample(output, "worker_complexity_native_partitions_total", nil, collector.complexityPartitions)
	writeMetadata(output, "worker_complexity_native_repos_scanned_total", "Repos the native complexity executor considered.", "counter")
	writeUintSample(output, "worker_complexity_native_repos_scanned_total", nil, collector.complexityReposScanned)
	writeMetadata(output, "worker_complexity_native_repos_with_data_total", "Repos the native complexity executor found at least one analysable file for.", "counter")
	writeUintSample(output, "worker_complexity_native_repos_with_data_total", nil, collector.complexityReposWithData)
	writeMetadata(output, "worker_complexity_native_blame_unusable_repos_total", "Repos where git_blame carried no usable line text for a file git_files could not source.", "counter")
	writeUintSample(output, "worker_complexity_native_blame_unusable_repos_total", nil, collector.complexityBlameUnusableRepos)
	writeMetadata(output, "worker_complexity_native_refused_total", "Native complexity executor construction refusals, by reason.", "counter")
	for _, reason := range complexityRefusalReasons {
		writeUintSample(output, "worker_complexity_native_refused_total",
			[]metricLabel{{"reason", reason}}, collector.complexityRefusals[reason])
	}

	writeMetadata(output, "worker_membership_backfill_native_runs_total", "Membership-backfill runs completed by the native Go executor.", "counter")
	writeUintSample(output, "worker_membership_backfill_native_runs_total", nil, collector.membershipRuns)
	writeMetadata(output, "worker_membership_backfill_native_components_total", "Work-graph components the native membership-backfill executor considered.", "counter")
	writeUintSample(output, "worker_membership_backfill_native_components_total", nil, collector.membershipComponents)
	writeMetadata(output, "worker_membership_backfill_native_matched_total", "Components with a persisted investment row the native membership-backfill executor projected.", "counter")
	writeUintSample(output, "worker_membership_backfill_native_matched_total", nil, collector.membershipMatched)
	writeMetadata(output, "worker_membership_backfill_native_skipped_total", "Components with no persisted investment row, skipped by the native membership-backfill executor.", "counter")
	writeUintSample(output, "worker_membership_backfill_native_skipped_total", nil, collector.membershipSkipped)
	writeMetadata(output, "worker_membership_backfill_native_rows_written_total", "work_unit_membership rows written by the native Go executor.", "counter")
	writeUintSample(output, "worker_membership_backfill_native_rows_written_total", nil, collector.membershipRowsWritten)
	writeMetadata(output, "worker_membership_backfill_native_oversized_components_total", "Oversized work-graph components split by the native membership-backfill executor (CHAOS-2775).", "counter")
	writeUintSample(output, "worker_membership_backfill_native_oversized_components_total", nil, collector.membershipOversizedComponents)
	writeMetadata(output, "worker_membership_backfill_native_dropped_edges_total", "Edges dropped by the native membership-backfill executor's oversized-component split.", "counter")
	writeUintSample(output, "worker_membership_backfill_native_dropped_edges_total", nil, collector.membershipDroppedEdges)
	writeMetadata(output, "worker_membership_backfill_native_dropped_nodes_total", "Nodes dropped by the native membership-backfill executor's oversized-component split.", "counter")
	writeUintSample(output, "worker_membership_backfill_native_dropped_nodes_total", nil, collector.membershipDroppedNodes)
	writeMetadata(output, "worker_membership_backfill_native_prune_failures_total", "Failed retention prunes (keep-latest-2) the native membership-backfill executor tolerated -- the partition still succeeds, but old generations accumulate until a later prune succeeds.", "counter")
	writeUintSample(output, "worker_membership_backfill_native_prune_failures_total", nil, collector.membershipPruneFailures)
	writeMetadata(output, "worker_membership_backfill_native_marker_lag_alerts_total", "Freshly published completion markers whose own lag behind the newest investment computation exceeded the alert bound.", "counter")
	writeUintSample(output, "worker_membership_backfill_native_marker_lag_alerts_total", nil, collector.membershipMarkerLagAlerts)
	writeMetadata(output, "worker_membership_backfill_native_marker_lag_seconds", "Seconds by which the most recently published completion marker trailed the newest investment computation, at the moment it last exceeded the alert bound.", "gauge")
	writeUintSample(output, "worker_membership_backfill_native_marker_lag_seconds", nil, collector.membershipMarkerLagSecondsLast)
	writeMetadata(output, "worker_membership_backfill_native_refused_total", "Native membership-backfill executor construction refusals, by reason.", "counter")
	for _, reason := range membershipRefusalReasons {
		writeUintSample(output, "worker_membership_backfill_native_refused_total",
			[]metricLabel{{"reason", reason}}, collector.membershipRefusals[reason])
	}

	writeMetadata(output, "worker_dispatch_budget_estimate_failures_total", "dispatch_sync_run BudgetGuard estimate batches that fell open because the estimator was unavailable, by reason.", "counter")
	for _, reason := range budgetEstimateFailureReasons {
		writeUintSample(output, "worker_dispatch_budget_estimate_failures_total",
			[]metricLabel{{"reason", reason}}, collector.budgetEstimateFailures[reason])
	}

}

// writeReportDedupGuard exposes CHAOS-4140's report dedup-guard counters
// (ObserveReportDedupGuard). Unlike the DORA/capacity refusal reasons above,
// the (table, reason) key set is not statically known to this package --
// internal/jobs/report owns tableReads, not jobruntime -- so only
// keys actually observed are emitted, in sorted order for a deterministic
// snapshot.
func (collector *MetricsCollector) writeReportDedupGuard(output *strings.Builder) {
	if len(collector.reportDedupObservedRows) == 0 {
		return
	}
	keys := make([]string, 0, len(collector.reportDedupObservedRows))
	for key := range collector.reportDedupObservedRows {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	writeMetadata(output, "worker_report_dedup_guard_observed_rows_total", "Physical rows a report chart's dedup guard scanned for its query's key range, by source table and reason.", "counter")
	for _, key := range keys {
		table, reason, _ := strings.Cut(key, "|")
		writeUintSample(output, "worker_report_dedup_guard_observed_rows_total",
			[]metricLabel{{"table", table}, {"reason", reason}}, collector.reportDedupObservedRows[key])
	}
	writeMetadata(output, "worker_report_dedup_guard_skipped_rows_total", "Rows a report chart's dedup guard discarded as a stale compute generation (a retried partition's earlier computed_at), by source table and reason.", "counter")
	for _, key := range keys {
		table, reason, _ := strings.Cut(key, "|")
		writeUintSample(output, "worker_report_dedup_guard_skipped_rows_total",
			[]metricLabel{{"table", table}, {"reason", reason}}, collector.reportDedupSkippedRows[key])
	}
}
