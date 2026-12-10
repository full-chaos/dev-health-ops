// Package testops ports the three metrics.daily families
// `testops_pipeline`/`testops_test`/`testops_coverage` compute
// (`src/dev_health_ops/metrics/compute_testops.py`) into pure, exported Go
// functions with no ClickHouse dependency -- callers own loading raw rows
// and writing output (day/computed_at are therefore NOT part of the output
// structs here, matching internal/jobs/metrics/numerical's convention: a
// writer stamps those at persist time, same as
// numerical.TeamWellbeingMetric).
//
// # Provenance and current callers (CHAOS-4294)
//
// This package exists first as CHAOS-4294's (testops_risk) own input
// recompute: TestopsRiskExecutor (internal/jobs/metrics/daily) needs the
// SAME pipeline/test/coverage aggregation Python's job_daily.py computes
// in-process a few lines before feeding testops_risk's own three
// risk-model functions, because Go's native families run BEFORE the
// Python compatibility bridge each partition -- see
// internal/jobs/metrics/daily/testops_risk_native_clickhouse.go's package
// doc comment for the full "why". CHAOS-4294 does NOT register these
// functions as native families and does NOT write
// testops_{pipeline,test,coverage}_metrics_daily -- those tables and their
// own families.json entries stay Python-bridge/"pending" (CHAOS-4284).
//
// team-lead's ruling (2026-09-01): these functions are exported here, and
// return the FULL Python record shape (not just the subset testops_risk
// itself reads), specifically so CHAOS-4284's eventual native cutover of
// testops_pipeline/testops_test/testops_coverage can import and reuse them
// verbatim -- write a ClickHouse loader + writer around them -- instead of
// re-porting the same Python source a second time. If you are picking up
// CHAOS-4284: the compute already exists here; do not re-derive it.
//
// # Fidelity
//
// The Python authority is src/dev_health_ops/metrics/compute_testops.py's
// compute_pipeline_metrics_daily / compute_test_metrics_daily /
// compute_coverage_metrics_daily. job_runs is accepted by the Python
// pipeline function only to be discarded immediately
// (compute_testops.py:123) and is therefore not a parameter here at all.
// See each function's own doc comment for further fidelity notes
// (grouping keys, tie-break order, etc).
package testops

import (
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/platform/percentileinput"
	"github.com/full-chaos/dev-health-ops/internal/pythonparity"
)

// -----------------------------------------------------------------------
// Raw row shapes (ports of the TypedDicts in testops_schemas.py, narrowed
// to the columns compute_testops.py actually reads).
// -----------------------------------------------------------------------

// PipelineRunRow ports PipelineRunExtendedRow (testops_schemas.py:64).
type PipelineRunRow struct {
	RepoID          uuid.UUID
	Status          *string
	QueuedAt        *time.Time
	StartedAt       time.Time
	FinishedAt      *time.Time
	DurationSeconds *float64
	QueueSeconds    *float64
	RetryCount      uint32
	TeamID          *string
	ServiceID       *string
	OrgID           string
	LastSynced      time.Time
}

// SuiteRow ports TestSuiteResultRow (testops_schemas.py:145).
type SuiteRow struct {
	RepoID           uuid.UUID
	RunID            string
	SuiteID          string
	TotalCount       uint32
	PassedCount      uint32
	FailedCount      uint32
	SkippedCount     uint32
	ErrorCount       uint32
	QuarantinedCount uint32
	DurationSeconds  *float64
	StartedAt        *time.Time
	FinishedAt       *time.Time
	TeamID           *string
	ServiceID        *string
	OrgID            string
}

// CaseRow ports TestCaseResultRow (testops_schemas.py:174), narrowed to
// the fields compute_test_metrics_daily reads (CHAOS-4350 already
// projected the Python loader down to this same narrow shape).
type CaseRow struct {
	RepoID       uuid.UUID
	RunID        string
	SuiteID      string
	CaseName     string
	Status       *string
	RetryAttempt uint32
}

// CoverageSnapshotRow ports CoverageSnapshotRow (testops_schemas.py:206),
// narrowed to the columns compute_coverage_metrics_daily reads.
type CoverageSnapshotRow struct {
	RepoID            uuid.UUID
	RunID             string
	SnapshotID        string
	LinesTotal        *uint32
	LinesCovered      *uint32
	LineCoveragePct   *float64
	BranchesTotal     *uint32
	BranchesCovered   *uint32
	BranchCoveragePct *float64
	TeamID            *string
	ServiceID         *string
	OrgID             string
}

// -----------------------------------------------------------------------
// Output shapes -- full ports of PipelineMetricsDailyRecord/
// TestMetricsDailyRecord/CoverageMetricsDailyRecord (testops_schemas.py),
// minus day/computed_at (caller concern, see package doc comment).
// -----------------------------------------------------------------------

// PipelineMetric ports PipelineMetricsDailyRecord (testops_schemas.py:339).
type PipelineMetric struct {
	RepoID                uuid.UUID
	PipelinesCount        int
	SuccessCount          int
	FailureCount          int
	CancelledCount        int
	SkippedCount          int
	UnfinishedCount       int
	OtherCount            int
	UnfinishedStaleCount  int
	SuccessRate           float64
	FailureRate           float64
	CancelRate            float64
	RerunRate             float64
	MedianDurationSeconds *float64
	P95DurationSeconds    *float64
	AvgQueueSeconds       *float64
	P95QueueSeconds       *float64
	TeamID                *string
	ServiceID             *string
	OrgID                 string
	// PooledSamples are the samples the duration and queue values above were taken over, stored with the row so the
	// pooled readers read the same sample set as the stored values.
	PooledSamples []PooledSample
}

// PooledSample is one counted run's (or suite's) samples with its own service id; nil is no sample.
type PooledSample struct {
	ServiceID *string
	Duration  *float64
	Queue     *float64
}

// TestMetric ports TestMetricsDailyRecord (testops_schemas.py:366).
type TestMetric struct {
	RepoID                  uuid.UUID
	TotalCases              int
	PassedCount             int
	FailedCount             int
	SkippedCount            int
	QuarantinedCount        int
	PassRate                float64 // stored pass_rate/failure_rate: over TotalCases, 0 on an all-skipped day; never read (report census)
	FailureRate             float64
	FlakeRate               float64
	FlakeCases              int
	DistinctCases           int
	RetryDependencyRate     float64
	TotalSuites             int
	SuiteDurationP50Seconds *float64
	SuiteDurationP95Seconds *float64
	FailureRecurrence       float64
	// RecurrentFailedNames and DistinctFailedNames are the two counts of FailureRecurrence: the failed names of the day
	// that also failed in the history window, and the distinct failed names of the day (0 and 0 with no failed name).
	RecurrentFailedNames int
	DistinctFailedNames  int
	// PooledSamples are the suite duration samples the suite percentiles above were taken over.
	PooledSamples []PooledSample
	// FlakeUnknown is set when the day holds case rows only of runs left out of
	// the flake measures (runs not shown to be on the default branch). Nothing
	// was measured: DistinctCases is 0, the rates above stay 0 here and the
	// writer stores them as NULL, as for any day that measured no case. The
	// written flake_cases/distinct_cases pair is 0/0, which adds nothing to the
	// org series.
	FlakeUnknown bool
	TeamID       *string
	ServiceID    *string
	OrgID        string
	// ReportRuns is the report completeness of the day's runs; nil = not measured (written as NULL, never 0).
	ReportRuns *ReportRunCounts
}

// ReportRunCounts counts the runs with a kept suite on a repo-day (Runs), the runs read as partial and the runs that carry
// no completeness mark for a counted attempt (unmarked). Partial and Unmarked are disjoint; the rest are complete.
type ReportRunCounts struct {
	Runs, Partial, Unmarked int
}

// CoverageMetric ports CoverageMetricsDailyRecord (testops_schemas.py:394).
// UncoveredFilesCount/CoverageRegressionCount are always 0 -- Python's own
// compute_coverage_metrics_daily hardcodes both to 0 (v1 has no per-file
// coverage input, see testops_schemas.py's module doc comment: "v1:
// aggregate ... coverage. Changed-code coverage deferred to v2"), so this
// is not a Go-side gap.
type CoverageMetric struct {
	RepoID                  uuid.UUID
	LineCoveragePct         *float64
	BranchCoveragePct       *float64
	LinesTotal              *uint32
	LinesCovered            *uint32
	BranchesTotal           *uint32
	BranchesCovered         *uint32
	CoverageDeltaPct        *float64
	UncoveredFilesCount     int
	CoverageRegressionCount int
	TeamID                  *string
	ServiceID               *string
	OrgID                   string
}

func derefStr(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func strPtr(value string) *string { return &value }

func median(values []float64) float64 {
	values = percentileinput.DropNonFinite(values, percentileinput.TestopsMedian)
	if len(values) == 0 {
		return 0
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	mid := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[mid]
	}
	return (sorted[mid-1] + sorted[mid]) / 2
}

// mean ports Python's `sum(queues) / len(queues)`
// (compute_testops.py:203's avg_queue_seconds).
//
// pythonparity.Sum is LOAD-BEARING, not a stylistic preference (CHAOS-4284):
// since CPython 3.12 (gh-100425) the builtin sum() applies NEUMAIER
// COMPENSATED summation to floats, and a `sum += value` loop is not
// equivalent -- internal/pythonparity/sum.go measures the two disagreeing on
// 3,202 of 20,000 random 2-8 element inputs (16%). The naive loop that used
// to live here was a real Python-parity defect that CHAOS-4294's pipeline
// oracle fixture was too benign to catch; testops_risk consumes the same
// ComputePipelineMetrics and inherits the correction.
func mean(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	return pythonparity.Sum(values) / float64(len(values))
}

// percentile mirrors compute.py's module-level _percentile: linear
// interpolation between closest ranks. Returns 0 for an empty slice.
func percentile(values []float64, pct float64) float64 {
	values = percentileinput.DropNonFinite(values, percentileinput.TestopsPercentile)
	if len(values) == 0 {
		return 0
	}
	switch {
	case pct <= 0:
		return minFloat(values)
	case pct >= 100:
		return maxFloat(values)
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	if len(sorted) == 1 {
		return sorted[0]
	}
	// float64(...) on rank is load-bearing (CHAOS-4818): sort.Float64s above
	// can push the compiler to rematerialize rank after the call instead of
	// reusing the already-rounded value, fusing that recomputation with the
	// next statement's subtraction (frac := rank - float64(lo)) into one
	// FNMSUBD on arm64 -- fusion "across statements", not just within one.
	rank := float64(float64(len(sorted)-1) * (pct / 100.0))
	lo := int(rank)
	hi := lo + 1
	if hi > len(sorted)-1 {
		hi = len(sorted) - 1
	}
	frac := rank - float64(lo)
	// float64(...) around each product prevents Go from fusing this into one
	// FMA on arm64, which would round differently than CPython's
	// compute._percentile (CHAOS-4818).
	return float64(sorted[lo]*(1-frac)) + float64(sorted[hi]*frac)
}

func minFloat(values []float64) float64 {
	result := values[0]
	for _, value := range values[1:] {
		if value < result {
			result = value
		}
	}
	return result
}

func maxFloat(values []float64) float64 {
	result := values[0]
	for _, value := range values[1:] {
		if value > result {
			result = value
		}
	}
	return result
}

func trimLower(value string) string {
	return strings.ToLower(strings.TrimSpace(value))
}

// pipelineSuccessStatuses and pipelineFailureStatuses are the stored run statuses (trimmed, lower case) of a completed
// run: the one list behind normalizePipelineStatus and CompletedRunStatuses.
var (
	pipelineSuccessStatuses = []string{"success", "succeeded", "passed"}
	pipelineFailureStatuses = []string{"failure", "failed", "error", "errors", "timeout", "timed_out"}
)

// CompletedRunStatuses are the stored ci_pipeline_runs statuses (trimmed, lower case) of a completed run, succeeded
// or failed: the runs the success and failure rates divide by. A reader that asks ClickHouse "did a run complete"
// uses this list, so it agrees with the compute.
func CompletedRunStatuses() []string {
	return append(append([]string(nil), pipelineSuccessStatuses...), pipelineFailureStatuses...)
}

func normalizePipelineStatus(status *string) string {
	normalized := trimLower(derefStr(status))
	switch {
	case slices.Contains(pipelineSuccessStatuses, normalized):
		return "success"
	case slices.Contains(pipelineFailureStatuses, normalized):
		return "failure"
	}
	switch normalized {
	case "cancelled", "canceled", "cancel":
		return "cancelled"
	default:
		return normalized
	}
}

// pipelineUnfinishedStatuses are the stored statuses of a run that has not finished yet.
var pipelineUnfinishedStatuses = []string{"running", "queued"}

// OpenRunRefreshLookback is how long a sync takes to read an open run again: the GitHub runs phase lists runs created
// up to this long before its window, and re-reads older open runs by id. An unfinished run whose row is older than this
// may already be finished.
const OpenRunRefreshLookback = 6 * time.Hour

// pipelineRunBucket is the one count of a day's row that a counted run adds to.
type pipelineRunBucket int

const (
	bucketOther pipelineRunBucket = iota
	bucketSuccess
	bucketFailure
	bucketCancelled
	bucketSkipped
	bucketUnfinished
)

// pipelineStatusBucket puts every stored status in exactly one bucket; a status no other bucket names is other.
func pipelineStatusBucket(status *string) pipelineRunBucket {
	switch normalized := normalizePipelineStatus(status); {
	case normalized == "success":
		return bucketSuccess
	case normalized == "failure":
		return bucketFailure
	case normalized == "cancelled":
		return bucketCancelled
	case normalized == "skipped":
		return bucketSkipped
	case slices.Contains(pipelineUnfinishedStatuses, normalized):
		return bucketUnfinished
	default:
		return bucketOther
	}
}

var failureStatuses = func() map[string]struct{} {
	set := make(map[string]struct{}, len(pipelineFailureStatuses))
	for _, status := range pipelineFailureStatuses {
		set[status] = struct{}{}
	}
	return set
}()

func normalizeTestStatus(status *string) string {
	normalized := trimLower(derefStr(status))
	switch normalized {
	case "success", "succeeded", "passed":
		return "passed"
	default:
		if _, ok := failureStatuses[normalized]; ok {
			return "failed"
		}
		switch normalized {
		case "quarantined", "quarantine":
			return "quarantined"
		case "skipped", "skip":
			return "skipped"
		default:
			return normalized
		}
	}
}

// RepoTeamResolver resolves a team from a repo's full name -- the same
// shape internal/jobs/metrics/numerical.RepoTeamResolver already declares
// (and internal/jobs/metrics/daily's repoPatternResolver already
// implements, via NewRepoPatternResolver), redeclared locally so this
// package stays free of a hard dependency on either -- Go's structural
// typing means any caller's existing resolver satisfies this without an
// adapter. An empty repoName, a nil resolver, or no match must all resolve
// to ("", "").
type RepoTeamResolver interface {
	ResolveRepo(repoName string) (teamID, teamName string)
}

// resolveRepoTeam ports _resolve_repo_team (compute_testops.py:24) exactly,
// including its truthy check: a FALSY raw team_id -- Python's `if
// row_team_id:`, true for both None and "" -- falls back to repo-pattern
// resolution, not just a nil one. This is the reason ComputePipelineMetrics
// never needs to distinguish a raw team_id of nil from "" in its grouping
// key (both take the identical fallback path and land on the identical
// resolved value), while ComputeServiceID-equivalent handling for
// service_id -- which Python never resolves this way -- still must (see
// ComputePipelineMetrics's own doc comment). Returns nil (Python's None)
// when there is nothing to resolve to, never a pointer to "".
func resolveRepoTeam(rawTeamID *string, repoName string, resolver RepoTeamResolver) *string {
	if rawTeamID != nil && *rawTeamID != "" {
		return rawTeamID
	}
	if resolver == nil {
		return nil
	}
	teamID, _ := resolver.ResolveRepo(repoName)
	if teamID == "" {
		return nil
	}
	return &teamID
}

// safeDurationSeconds ports _safe_duration_seconds/_safe_queue_seconds
// (compute_testops.py:72,85) -- both share this shape: prefer a
// non-negative explicit value, else derive from a start/end pair, never
// negative. isQueue picks the (queuedAt, startedAt) pair instead of
// (startedAt, finishedAt).
func safeDurationSeconds(queuedAt *time.Time, startedAt time.Time, finishedAt *time.Time, explicit *float64, isQueue bool) *float64 {
	if explicit != nil && *explicit >= 0 {
		v := *explicit
		return &v
	}
	if isQueue {
		if queuedAt == nil {
			return nil
		}
		d := startedAt.Sub(*queuedAt).Seconds()
		if d < 0 {
			return nil
		}
		return &d
	}
	if finishedAt == nil {
		return nil
	}
	d := finishedAt.Sub(startedAt).Seconds()
	if d < 0 {
		return nil
	}
	return &d
}

// ComputePipelineMetrics ports compute_pipeline_metrics_daily
// (compute_testops.py:114), narrowed to ONE repo -- callers scope `rows`
// to one (org, repo, day) themselves (this package has no ClickHouse
// dependency and does no filtering). repoName/resolver are exactly what
// _resolve_repo_team needs (job_daily.py passes its own repo_team_resolver
// and repo_names_by_id straight through) -- pass "", nil when there is no
// resolver available; that degrades to "never resolve", matching Python's
// own `repo_team_resolver is None` branch.
//
// Groups by (resolved team_id, RAW service_id) within that repo, exactly
// like Python: a single repo/day CAN return more than one row when its
// rows disagree on team/service. Two subtleties, both confirmed against
// compute_testops.py and both caught by codex adversarial review round 1
// (CHAOS-4294) against an earlier revision that got both wrong:
//
//  1. team_id in the grouping key is the RESOLVED value
//     (`_resolve_repo_team(repo_id, row.get("team_id"), ...)`,
//     compute_testops.py:135), not the raw row value -- a raw team_id of
//     None and "" are NOT distinct groups, because _resolve_repo_team's own
//     truthy check (`if row_team_id:`) treats both as "absent" and applies
//     the identical repo-pattern fallback to both.
//  2. service_id in the grouping key is the RAW row value
//     (`service_id = row.get("service_id")`, compute_testops.py:138) with
//     NO resolution step at all -- unlike team_id, a raw service_id of
//     None and "" ARE genuinely distinct Python dict keys and must produce
//     two separate output rows, not one merged row. serviceSet below
//     carries that distinction (a plain string key would silently collapse
//     a nil ServiceID and a non-nil empty one into the same group).
//
// Returned in sorted (team_id, service_id) order -- both `or ""` for the
// sort comparison only, matching Python's
// `sorted(by_group.items(), key=lambda item: (str(item[0][0]), item[0][1] or "", item[0][2] or ""))`
// -- with a STABLE sort so two groups whose sort keys tie (e.g. a nil vs a
// "" service_id, both sorting as "") keep Python's dict's own
// insertion-order tie-break instead of an arbitrary one.
func ComputePipelineMetrics(repoID uuid.UUID, rows []PipelineRunRow, repoName string, resolver RepoTeamResolver) []PipelineMetric {
	accumulator := NewPipelineAccumulator(repoID, repoName, resolver)
	for _, row := range rows {
		accumulator.Add(row)
	}
	return accumulator.Finish()
}

// pipelineBucket/pipelineKey are PipelineAccumulator's per-group state --
// formerly locals inside ComputePipelineMetrics, hoisted unchanged.
type pipelineBucket struct {
	pipelines, success, failure, cancelled, reruns int
	skipped, unfinished, unfinishedStale, other    int
	durations, queues                              []float64
	samples                                        []PooledSample
	orgID                                          string
}

type pipelineKey struct {
	teamID       string // "" means unresolved (Python None) -- see ComputePipelineMetrics's doc comment: never ambiguous with a real value post-resolution.
	serviceSet   bool
	serviceValue string
}

// PipelineAccumulator is ComputePipelineMetrics in streaming form
// (CHAOS-4284): Add one row at a time, Finish once.
//
// # Why this exists
//
// The native testops_pipeline family reads ci_pipeline_runs straight off a
// ClickHouse cursor and must NOT materialise the whole day's rows first --
// that materialisation, plus the 200k DEV_HEALTH_TESTOPS_LOADER_MAX_ROWS cap
// bolted on to bound it, is the choke this ticket removes. Per row this
// keeps only O(1) counters plus at most two float64s, so a repo with an
// arbitrarily large CI day costs bytes, not gigabytes, and needs no cap.
//
// ComputePipelineMetrics above is now a thin wrapper over this type, so the
// slice API and the streaming API are IDENTICAL BY CONSTRUCTION rather than
// by a second implementation kept in sync by hand -- which is what lets the
// existing frozen-golden tests (compute_test.go) keep covering the streaming path with no
// weakening. Do not reimplement Add's body anywhere else.
type PipelineAccumulator struct {
	repoID   uuid.UUID
	repoName string
	resolver RepoTeamResolver
	byGroup  map[pipelineKey]*pipelineBucket
	order    []pipelineKey
	// staleBefore is set by MeasureStaleAsOf; while it is zero, no run is stale.
	staleBefore time.Time
}

// NewPipelineAccumulator takes the same repoName/resolver contract as
// ComputePipelineMetrics: pass "", nil when there is no resolver.
func NewPipelineAccumulator(repoID uuid.UUID, repoName string, resolver RepoTeamResolver) *PipelineAccumulator {
	return &PipelineAccumulator{
		repoID:   repoID,
		repoName: repoName,
		resolver: resolver,
		byGroup:  make(map[pipelineKey]*pipelineBucket),
	}
}

// MeasureStaleAsOf makes Add count an unfinished run as stale when its row was last synced more than
// OpenRunRefreshLookback before computedAt.
func (accumulator *PipelineAccumulator) MeasureStaleAsOf(computedAt time.Time) {
	accumulator.staleBefore = computedAt.Add(-OpenRunRefreshLookback)
}

// Add folds one ci_pipeline_runs row into its (resolved team_id, raw
// service_id) group. Rows are expected pre-scoped to one (org, repo, day) by
// the caller, exactly as ComputePipelineMetrics expects them.
func (accumulator *PipelineAccumulator) Add(row PipelineRunRow) {
	if ExcludedFromPipelineCounts(derefStr(row.Status)) {
		return
	}
	resolvedTeam := resolveRepoTeam(row.TeamID, accumulator.repoName, accumulator.resolver)
	k := pipelineKey{teamID: derefStr(resolvedTeam)}
	if row.ServiceID != nil {
		k.serviceSet = true
		k.serviceValue = *row.ServiceID
	}
	b, ok := accumulator.byGroup[k]
	if !ok {
		b = &pipelineBucket{orgID: row.OrgID}
		accumulator.byGroup[k] = b
		accumulator.order = append(accumulator.order, k)
	}
	b.pipelines++
	switch pipelineStatusBucket(row.Status) {
	case bucketSuccess:
		b.success++
	case bucketFailure:
		b.failure++
	case bucketCancelled:
		b.cancelled++
	case bucketSkipped:
		b.skipped++
	case bucketUnfinished:
		b.unfinished++
		if row.LastSynced.Before(accumulator.staleBefore) {
			b.unfinishedStale++
		}
	default:
		b.other++
	}
	if row.RetryCount > 0 {
		b.reruns++
	}
	d := safeDurationSeconds(row.QueuedAt, row.StartedAt, row.FinishedAt, row.DurationSeconds, false)
	if d != nil {
		b.durations = append(b.durations, *d)
	}
	// A re-run's queued_at is the run's first creation and its started_at the latest attempt's start: no queue sample.
	var q *float64
	if row.RetryCount == 0 {
		q = safeDurationSeconds(row.QueuedAt, row.StartedAt, row.FinishedAt, row.QueueSeconds, true)
	}
	if q != nil {
		b.queues = append(b.queues, *q)
	}
	// Every counted run is one element, a run with no sample included: the pooled readers then hold the same rows as
	// the raw runs, so a computed day with no sample is a null bucket, not a missing one.
	b.samples = append(b.samples, PooledSample{ServiceID: row.ServiceID, Duration: d, Queue: q})
}

// Finish emits the groups in Python's sorted (team_id, service_id) order.
// Safe to call on an accumulator that received no rows (returns an empty,
// non-nil slice, same as ComputePipelineMetrics on empty input).
func (accumulator *PipelineAccumulator) Finish() []PipelineMetric {
	repoID := accumulator.repoID
	byGroup := accumulator.byGroup
	order := accumulator.order
	sort.SliceStable(order, func(i, j int) bool {
		if order[i].teamID != order[j].teamID {
			return order[i].teamID < order[j].teamID
		}
		return order[i].serviceValue < order[j].serviceValue
	})
	result := make([]PipelineMetric, 0, len(order))
	for _, k := range order {
		result = append(result, finishPipelineBucket(repoID, k, byGroup[k]))
	}
	return result
}

// finishPipelineBucket turns one group's counters into its PipelineMetric.
func finishPipelineBucket(repoID uuid.UUID, k pipelineKey, b *pipelineBucket) PipelineMetric {
	metric := PipelineMetric{
		RepoID: repoID, OrgID: b.orgID,
		PipelinesCount: b.pipelines, SuccessCount: b.success,
		FailureCount: b.failure, CancelledCount: b.cancelled,
		SkippedCount: b.skipped, UnfinishedCount: b.unfinished,
		OtherCount: b.other, UnfinishedStaleCount: b.unfinishedStale,
		PooledSamples: b.samples,
	}
	// Success and failure rates are over the completed runs (succeeded or failed); cancelled, skipped and unfinished
	// runs are in neither. A day with no completed run keeps 0 here (the columns are not nullable): every reader
	// takes the rate from the counts with NULL on 0 or leaves that day out.
	if completed := b.success + b.failure; completed > 0 {
		metric.SuccessRate = float64(b.success) / float64(completed)
		metric.FailureRate = float64(b.failure) / float64(completed)
	}
	if b.pipelines > 0 {
		n := float64(b.pipelines)
		metric.CancelRate = float64(b.cancelled) / n
		metric.RerunRate = float64(b.reruns) / n
	}
	// Check for a sample after normalization, with drops recorded under each kernel's label.
	if durations := percentileinput.DropNonFinite(b.durations, percentileinput.TestopsMedian); len(durations) > 0 {
		m := median(durations)
		metric.MedianDurationSeconds = &m
	}
	if durations := percentileinput.DropNonFinite(b.durations, percentileinput.TestopsPercentile); len(durations) > 0 {
		p95 := percentile(durations, 95.0)
		metric.P95DurationSeconds = &p95
	}
	if len(b.queues) > 0 {
		avg := mean(b.queues)
		metric.AvgQueueSeconds = &avg
	}
	if queues := percentileinput.DropNonFinite(b.queues, percentileinput.TestopsPercentile); len(queues) > 0 {
		p95 := percentile(queues, 95.0)
		metric.P95QueueSeconds = &p95
	}
	if k.teamID != "" {
		metric.TeamID = strPtr(k.teamID)
	}
	if k.serviceSet {
		metric.ServiceID = strPtr(k.serviceValue)
	}
	return metric
}

// FinishRepoDay merges every (team, service) group into ONE PipelineMetric
// for the (org, repo, day) the accumulator was fed (CHAOS-6774).
//
// testops_pipeline_metrics_daily is ReplacingMergeTree(computed_at) ORDER BY
// (org_id, repo_id, day) (migration 096): one row per repo/day is all the
// table can hold, and the per-group rows Finish returns collapse to one of
// themselves, arbitrarily, in production. The write path therefore
// aggregates first, and this is that aggregate:
//
//   - counts are summed across groups;
//   - the rates are recomputed from the summed counts (never averaged);
//   - median/p95 duration and avg/p95 queue are taken over the UNION of the
//     groups' samples;
//   - TeamID/ServiceID are set only when every contributing group agrees,
//     and are nil when they disagree: unknown, not a guess. A repo/day with a
//     single group is therefore exactly what Finish returns for it.
//
// Finish and ComputePipelineMetrics stay per-group: that is Python's own
// grouping (compute_testops.py:135-138), which the live-Python oracles compare
// against. The Python producer still writes several rows per repo/day; that
// divergence is named on CHAOS-6774 and is not fixed here.
//
// Returns nil when no row was added.
func (accumulator *PipelineAccumulator) FinishRepoDay() *PipelineMetric {
	order := append([]pipelineKey(nil), accumulator.order...)
	if len(order) == 0 {
		return nil
	}
	sort.SliceStable(order, func(i, j int) bool {
		if order[i].teamID != order[j].teamID {
			return order[i].teamID < order[j].teamID
		}
		return order[i].serviceValue < order[j].serviceValue
	})
	merged := pipelineBucket{}
	for _, k := range order {
		b := accumulator.byGroup[k]
		merged.pipelines += b.pipelines
		merged.success += b.success
		merged.failure += b.failure
		merged.cancelled += b.cancelled
		merged.skipped += b.skipped
		merged.unfinished += b.unfinished
		merged.unfinishedStale += b.unfinishedStale
		merged.other += b.other
		merged.reruns += b.reruns
		merged.durations = append(merged.durations, b.durations...)
		merged.queues = append(merged.queues, b.queues...)
		merged.samples = append(merged.samples, b.samples...)
		if merged.orgID == "" {
			merged.orgID = b.orgID
		}
	}
	metric := finishPipelineBucket(accumulator.repoID, mergedAttribution(order), &merged)
	return &metric
}

// mergedAttribution is the ONE place that decides the team_id/service_id of a
// merged repo/day row (CHAOS-6774 working default, lead D2547): a value when
// every group agrees on it, unset (NULL) when they disagree. Change the
// semantics here and nowhere else. groups is non-empty.
func mergedAttribution(groups []pipelineKey) pipelineKey {
	first := groups[0]
	key := pipelineKey{teamID: first.teamID, serviceSet: first.serviceSet, serviceValue: first.serviceValue}
	for _, k := range groups[1:] {
		if k.teamID != first.teamID {
			key.teamID = ""
		}
		if k.serviceSet != first.serviceSet || k.serviceValue != first.serviceValue {
			key.serviceSet, key.serviceValue = false, ""
		}
	}
	return key
}

// ComputeTestMetrics ports compute_test_metrics_daily
// (compute_testops.py:216), narrowed to one repo: suites/cases are
// expected pre-scoped to one (org, repo, day) by the caller (mirrors
// Python's own contract post-CHAOS-4350 -- see that function's docstring).
// historicalFailedNames is the CHAOS-4350-PR2 SQL-aggregate input
// (load_testops_historical_failed_case_names), a set of case names that
// failed OUTSIDE today's runs -- callers own deriving it. A repo with
// neither suites nor cases returns nil, matching Python's
// `if not repo_suites and not repo_cases: continue`. repoName/resolver
// resolve the OUTPUT team_id via _resolve_repo_team
// (compute_testops.py:357-362) -- same fallback ComputePipelineMetrics
// applies to its grouping key, here applied only to the single
// representative row's team_id, never as a grouping key (this function
// does not group by team at all).
func ComputeTestMetrics(
	repoID uuid.UUID, suites []SuiteRow, cases []CaseRow, historicalFailedNames map[string]struct{},
	repoName string, resolver RepoTeamResolver,
) []TestMetric {
	accumulator := NewTestAccumulator(repoID, repoName, resolver)
	for _, suite := range suites {
		accumulator.AddSuite(suite)
	}
	for _, c := range cases {
		accumulator.AddCaseRow(c)
	}
	return accumulator.Finish(historicalFailedNames)
}

// CaseGroup is one case_name's REDUCED form: the distinct RAW status strings
// seen for it and the largest retry_attempt. It is the unit the native
// testops_test reader gets back from ClickHouse
// (`groupUniqArray(status)`, `max(retry_attempt)`, `GROUP BY case_name`)
// instead of one struct per test_case_results row.
//
// Statuses are RAW, un-normalised, on purpose (CHAOS-4284): normalising in
// SQL would mean reproducing Python's `str.strip().lower()` in ClickHouse,
// and the two disagree -- str.strip() removes unicode whitespace, while
// ClickHouse's trim and RE2's \s do not. Normalisation therefore stays in Go,
// on these raw strings, through the same normalizeTestStatus the row-at-a-time
// path uses, so no new parity surface is opened.
type CaseGroup struct {
	CaseName string
	Statuses []string
	MaxRetry uint32
}

// TestAccumulator is ComputeTestMetrics in streaming form (CHAOS-4284).
//
// # Why this exists
//
// test_case_results is THE allocation choke this ticket removes: the Python
// loader (and today's Go row loader) materialise every case row for the day
// -- ~1M rows for repo 920f9442 once CHAOS-5045's 5x re-ingestion is counted
// -- only to reduce them to a per-case_name status set. This type accepts
// EITHER shape and produces identical output:
//
//   - AddCaseRow: one raw row at a time (what ComputeTestMetrics above feeds
//     it, and what the live-Python oracles exercise).
//   - AddCaseGroup: one already-reduced CaseGroup, which is what the native
//     executor feeds it after ClickHouse has done the reduction.
//
// Both funnel into the same caseStatuses/retry/currentFailedNames state, so
// the pushdown path cannot drift from the oracle-proved path by construction.
// The integration differential (testops_native_integration_test.go) proves
// the two agree row-exactly against a real ClickHouse anyway.
type TestAccumulator struct {
	repoID   uuid.UUID
	repoName string
	resolver RepoTeamResolver

	suites                                             []SuiteRow
	totalCases, passedCount, failedCount, skippedCount int
	quarantinedCount                                   int
	suiteDurations                                     []float64
	suiteSamples                                       []PooledSample
	caseStatuses                                       map[string]map[string]struct{}
	caseHasRetry                                       map[string]bool
	currentFailedNames                                 map[string]struct{}
	sawCaseRow                                         bool
	casesOffDefaultBranchOnly                          bool
}

// MarkCasesOffDefaultBranchOnly records that the day holds case rows, all of
// runs the reader left out of the flake measures. With no case row folded in,
// Finish then marks the record FlakeUnknown.
func (accumulator *TestAccumulator) MarkCasesOffDefaultBranchOnly() {
	accumulator.casesOffDefaultBranchOnly = true
}

// NewTestAccumulator takes the same repoName/resolver contract as
// ComputeTestMetrics: pass "", nil when there is no resolver.
func NewTestAccumulator(repoID uuid.UUID, repoName string, resolver RepoTeamResolver) *TestAccumulator {
	return &TestAccumulator{
		repoID:             repoID,
		repoName:           repoName,
		resolver:           resolver,
		caseStatuses:       make(map[string]map[string]struct{}),
		caseHasRetry:       make(map[string]bool),
		currentFailedNames: make(map[string]struct{}),
	}
}

// AddSuite folds one test_suite_results row in. Suites are retained (they are
// bounded by CI runs x suites/run, not by case count) because Finish needs
// len(suites) for total_suites and suites[0] as the representative row for
// team_id/service_id/org_id -- exactly Python's `first_suite`.
func (accumulator *TestAccumulator) AddSuite(row SuiteRow) {
	accumulator.suites = append(accumulator.suites, row)
	accumulator.totalCases += int(row.TotalCount)
	accumulator.passedCount += int(row.PassedCount)
	accumulator.failedCount += int(row.FailedCount) + int(row.ErrorCount)
	accumulator.skippedCount += int(row.SkippedCount)
	accumulator.quarantinedCount += int(row.QuarantinedCount)
	var duration *float64
	if row.DurationSeconds != nil && *row.DurationSeconds >= 0 {
		accumulator.suiteDurations = append(accumulator.suiteDurations, *row.DurationSeconds)
		value := *row.DurationSeconds
		duration = &value
	}
	// Every counted suite is one element, a suite with no duration included (the raw suite rows' shape).
	accumulator.suiteSamples = append(accumulator.suiteSamples, PooledSample{ServiceID: row.ServiceID, Duration: duration})
}

// AddCaseRow folds one raw test_case_results row in, reproducing Python's
// `if not case_name: continue` skip.
func (accumulator *TestAccumulator) AddCaseRow(row CaseRow) {
	accumulator.sawCaseRow = true
	accumulator.observeCase(row.CaseName, []string{derefStr(row.Status)}, row.RetryAttempt)
}

// AddCaseGroup folds one ClickHouse-reduced CaseGroup in. Equivalent to
// calling AddCaseRow for every row that fed the group: the status SET and the
// "any retry_attempt > 0" predicate are the only things the compute reads, and
// a set union plus a max reproduce both exactly.
func (accumulator *TestAccumulator) AddCaseGroup(group CaseGroup) {
	accumulator.sawCaseRow = true
	accumulator.observeCase(group.CaseName, group.Statuses, group.MaxRetry)
}

func (accumulator *TestAccumulator) observeCase(caseName string, rawStatuses []string, maxRetry uint32) {
	if caseName == "" {
		return
	}
	statuses := accumulator.caseStatuses[caseName]
	if statuses == nil {
		statuses = make(map[string]struct{})
		accumulator.caseStatuses[caseName] = statuses
	}
	for index := range rawStatuses {
		raw := rawStatuses[index]
		normalized := normalizeTestStatus(&raw)
		statuses[normalized] = struct{}{}
		if normalized == "failed" {
			accumulator.currentFailedNames[caseName] = struct{}{}
		}
	}
	if maxRetry > 0 {
		accumulator.caseHasRetry[caseName] = true
	}
}

// Finish emits the single per-repo record, or nil when this repo had neither
// suites nor cases (Python's `if not repo_suites and not repo_cases:
// continue`). historicalFailedNames is the CHAOS-4350-PR2 SQL-aggregate input.
func (accumulator *TestAccumulator) Finish(historicalFailedNames map[string]struct{}) []TestMetric {
	if len(accumulator.suites) == 0 && !accumulator.sawCaseRow {
		return nil
	}
	repoID := accumulator.repoID
	suites := accumulator.suites
	totalCases := accumulator.totalCases
	passedCount := accumulator.passedCount
	failedCount := accumulator.failedCount
	skippedCount := accumulator.skippedCount
	quarantinedCount := accumulator.quarantinedCount
	caseStatuses := accumulator.caseStatuses
	currentFailedNames := accumulator.currentFailedNames

	distinctCases := len(caseStatuses)
	var flakeCases, retryDependentCases int
	for name, statuses := range caseStatuses {
		_, hasPassed := statuses["passed"]
		_, hasFailed := statuses["failed"]
		if hasPassed && hasFailed {
			flakeCases++
		}
		if hasPassed && accumulator.caseHasRetry[name] {
			retryDependentCases++
		}
	}
	recurrentFailures := 0
	for name := range currentFailedNames {
		if _, ok := historicalFailedNames[name]; ok {
			recurrentFailures++
		}
	}

	var first *SuiteRow
	if len(suites) > 0 {
		first = &suites[0]
	}
	metric := TestMetric{
		RepoID: repoID, TotalCases: totalCases, PassedCount: passedCount,
		FailedCount: failedCount, SkippedCount: skippedCount, QuarantinedCount: quarantinedCount,
		TotalSuites: len(suites), FlakeCases: flakeCases, DistinctCases: distinctCases,
		RecurrentFailedNames: recurrentFailures, DistinctFailedNames: len(currentFailedNames),
		PooledSamples: accumulator.suiteSamples,
	}
	if totalCases > 0 {
		metric.PassRate = float64(passedCount) / float64(totalCases)
		metric.FailureRate = float64(failedCount) / float64(totalCases)
	}
	if distinctCases > 0 {
		metric.FlakeRate = float64(flakeCases) / float64(distinctCases)
		metric.RetryDependencyRate = float64(retryDependentCases) / float64(distinctCases)
	}
	if durations := percentileinput.DropNonFinite(accumulator.suiteDurations, percentileinput.TestopsMedian); len(durations) > 0 {
		p50 := median(durations)
		metric.SuiteDurationP50Seconds = &p50
	}
	if durations := percentileinput.DropNonFinite(accumulator.suiteDurations, percentileinput.TestopsPercentile); len(durations) > 0 {
		p95 := percentile(durations, 95.0)
		metric.SuiteDurationP95Seconds = &p95
	}
	if len(currentFailedNames) > 0 {
		metric.FailureRecurrence = float64(recurrentFailures) / float64(len(currentFailedNames))
	}
	metric.FlakeUnknown = accumulator.casesOffDefaultBranchOnly && !accumulator.sawCaseRow
	if first != nil {
		metric.TeamID = resolveRepoTeam(first.TeamID, accumulator.repoName, accumulator.resolver)
		metric.ServiceID = first.ServiceID
		metric.OrgID = first.OrgID
	}
	return []TestMetric{metric}
}

// ResolveTeam returns metric with TeamID resolved through resolver, for a
// record Finish produced with a nil resolver. It applies the same rule Finish
// does, so Finish(names) with a resolver equals Finish(names) without one
// followed by ResolveTeam: an explicit team on the first suite wins over the
// repo pattern, and a record with no suite has no representative row and keeps
// a nil team.
func (metric TestMetric) ResolveTeam(repoName string, resolver RepoTeamResolver) TestMetric {
	if metric.TotalSuites > 0 {
		metric.TeamID = resolveRepoTeam(metric.TeamID, repoName, resolver)
	}
	return metric
}

// ComputeCoverageMetric ports compute_coverage_metrics_daily
// (compute_testops.py:371), narrowed to one repo: the latest (by
// (run_id, snapshot_id) lexical order, matching Python's tuple-comparison
// tie-break) current-window snapshot and, if present, the latest
// prior-window snapshot for the coverage delta. Returns nil when `current`
// has no rows for this repo, matching Python's `latest_current_by_repo`
// lookup miss. repoName/resolver resolve the OUTPUT team_id via
// _resolve_repo_team (compute_testops.py:438-443), same as
// ComputeTestMetrics.
func ComputeCoverageMetric(repoID uuid.UUID, current, prior []CoverageSnapshotRow, repoName string, resolver RepoTeamResolver) *CoverageMetric {
	latest := latestSnapshot(current)
	if latest == nil {
		return nil
	}
	priorLatest := latestSnapshot(prior)
	metric := &CoverageMetric{
		RepoID: repoID, LineCoveragePct: latest.LineCoveragePct, BranchCoveragePct: latest.BranchCoveragePct,
		LinesTotal: latest.LinesTotal, LinesCovered: latest.LinesCovered,
		BranchesTotal: latest.BranchesTotal, BranchesCovered: latest.BranchesCovered,
		TeamID: resolveRepoTeam(latest.TeamID, repoName, resolver), ServiceID: latest.ServiceID, OrgID: latest.OrgID,
	}
	if latest.LineCoveragePct != nil && priorLatest != nil && priorLatest.LineCoveragePct != nil {
		delta := *latest.LineCoveragePct - *priorLatest.LineCoveragePct
		metric.CoverageDeltaPct = &delta
	}
	return metric
}

func latestSnapshot(rows []CoverageSnapshotRow) *CoverageSnapshotRow {
	var latest *CoverageSnapshotRow
	for index := range rows {
		row := &rows[index]
		if latest == nil || snapshotKeyLess(*latest, *row) {
			latest = row
		}
	}
	return latest
}

func snapshotKeyLess(a, b CoverageSnapshotRow) bool {
	if a.RunID != b.RunID {
		return a.RunID < b.RunID
	}
	return a.SnapshotID < b.SnapshotID
}
