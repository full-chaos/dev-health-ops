package daily

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/finite"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/testops"
	"github.com/full-chaos/dev-health-ops/internal/platform/percentileinput"
	"github.com/full-chaos/dev-health-ops/internal/pythonparity"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/testopspooled"
)

// -----------------------------------------------------------------------
// Fidelity notes (CHAOS-4294)
//
// The Python authority is:
//   - src/dev_health_ops/metrics/compute_testops.py
//     (compute_pipeline_metrics_daily, compute_test_metrics_daily,
//     compute_coverage_metrics_daily -- ported as the sibling
//     internal/jobs/metrics/testops package, purely as an in-memory input
//     to testops_risk's own three functions below. See that package's doc
//     comment for why it is a separate, exported package rather than
//     private helpers here: its accumulators are shared verbatim with the
//     sibling testops_pipeline/testops_test/testops_coverage native
//     families in testops_native_clickhouse.go, and TestopsRiskExecutor
//     streams its own reads into those same accumulators via that file's
//     cap-free pushdown readers rather than the raw, row-materialising
//     loaders below. Those loaders stay in THIS file as the raw reference
//     reader the pushdown-vs-raw differential test compares the streaming
//     path against -- see loadTestopsSuiteAndCaseRows's doc comment.)
//   - src/dev_health_ops/metrics/compute_testops_risk.py
//     (compute_release_confidence, compute_quality_drag,
//     compute_pipeline_stability -- the family THIS file's
//     compute{ReleaseConfidence,QualityDrag,PipelineStability} port and
//     TestopsRiskExecutor writes.)
//   - src/dev_health_ops/metrics/loaders/clickhouse.py
//     (load_testops_pipeline_data, load_testops_test_data,
//     load_testops_historical_failed_case_names, load_testops_coverage_data)
//
// WHY the pending families are re-derived here instead of read back from
// ClickHouse: job_daily.py computes testops_pipeline_metrics/
// testops_test_metrics/testops_coverage_metrics as LOCAL, IN-PROCESS values
// (job_daily.py:1602-1626) and feeds them directly into
// compute_release_confidence/compute_quality_drag/compute_pipeline_stability
// a few lines later (job_daily.py:1904-1927) -- it never re-reads
// testops_{pipeline,test,coverage}_metrics_daily from ClickHouse. Go's
// PartitionHandler.Work runs every native family BEFORE the one combined
// Python compatibility-bridge call (daily.go: computeNativeFamilies() then
// compatibility.ComputePartition()), so on the day this partition is
// computing, those bridge-written tables do not have TODAY's rows yet --
// only a prior day's, if any. Reading them back from ClickHouse here would
// silently score testops_risk against stale or missing inputs. Recomputing
// the same aggregation Python performs in-process, from the same raw
// tables, is what keeps this native path row-identical.
//
// SCOPE PER CALL: the Python bridge invokes run_daily_metrics_job once PER
// repo_id (worker_metrics.py:1729, CHAOS-4264) with backfill_days=1, so
// `days = [target_day]` and every local variable -- including the
// "pipeline_metrics_buffer" pipeline_stability reads -- is fresh per call.
// In production this buffer therefore holds AT MOST the current day's own
// row for that one repo: pipeline_stability's "7-day rolling window" is a
// real capability of the underlying function, but the live per-repo/per-day
// partition call site never gives it more than one day of history. This is
// a LATENT PYTHON DEFECT (team-lead, 2026-09-01): the buffer was clearly
// meant to accumulate across days, and does not in the live per-repo/
// per-day call shape. This executor reproduces that exact scope --
// one repo, one day, no synthetic history -- rather than "fixing" it,
// since fixing it here would silently diverge from Python's actual output
// until a ticket rules on the intended behavior. See TestopsRiskExecutor's
// doc comment for the loop structure, and CHAOS-4294's ticket comments.
// -----------------------------------------------------------------------

// testopsRiskConn is the narrow ClickHouse capability this file needs.
type testopsRiskConn interface {
	Query(context.Context, string, ...any) (driver.Rows, error)
}

// testopsRiskBatchConn is the narrow write capability writeTestopsRisk needs.
type testopsRiskBatchConn interface {
	PrepareBatch(context.Context, string, ...driver.PrepareBatchOption) (driver.Batch, error)
}

// -----------------------------------------------------------------------
// Raw row loaders -- ports of ClickHouseDataLoader.load_testops_*
// (loaders/clickhouse.py), building the internal/jobs/metrics/testops
// package's row types directly. Every loader here is scoped to exactly ONE
// repo (this executor's own per-repo loop, mirroring the Python bridge's
// per-repo_id call) and one organization, unlike the Python methods'
// optional org-wide mode -- a native executor is always constructed for one
// run.OrganizationID, so the "repo_id is None" / "self.org_id is empty"
// branches those methods carry for admin/backfill tooling are dropped here
// as genuinely unreachable from this call site.
//
// job_runs (ci_job_runs) is deliberately NOT loaded: compute_pipeline_metrics_daily
// receives job_runs only to `del` it immediately (compute_testops.py:123) --
// it is unused by the family this executor ports.
//
// NONE of these four loaders is on TestopsRiskExecutor's production read
// path any more: it streams straight into a testops.PipelineAccumulator /
// testops.TestAccumulator via loadNativeTestopsPipelineRuns /
// loadNativeTestopsSuites / loadNativeTestopsCaseAggregate /
// loadNativeTestopsLatestCoverage
// (testops_native_clickhouse.go), which never materialises a whole day's
// test_case_results and carries no row cap. These raw loaders are kept
// purely as the differential test's ground truth: it reads the SAME
// ClickHouse fixture through both the pushdown readers and these
// row-at-a-time loaders (feeding the testops package's slice API) and
// asserts the two produce identical records field by field, which is what
// proves the streaming path did not change testops_risk's output.
// -----------------------------------------------------------------------

func loadTestopsPipelineRuns(
	ctx context.Context, conn testopsRiskConn, orgID string, repoID uuid.UUID, start, end time.Time,
) ([]testops.PipelineRunRow, error) {
	rows, err := conn.Query(ctx, `
SELECT status, queued_at, started_at, finished_at, duration_seconds, queue_seconds,
       retry_count, team_id, service_id, org_id, last_synced
FROM ci_pipeline_runs FINAL
WHERE started_at >= ? AND started_at < ? AND repo_id = ? AND org_id = ?`,
		start.UTC(), end.UTC(), repoID, orgID)
	if err != nil {
		return nil, fmt.Errorf("load testops pipeline runs: %w", err)
	}
	defer rows.Close()

	var result []testops.PipelineRunRow
	for rows.Next() {
		row := testops.PipelineRunRow{RepoID: repoID}
		if err := rows.Scan(
			&row.Status, &row.QueuedAt, &row.StartedAt, &row.FinishedAt,
			&row.DurationSeconds, &row.QueueSeconds, &row.RetryCount,
			&row.TeamID, &row.ServiceID, &row.OrgID, &row.LastSynced,
		); err != nil {
			return nil, fmt.Errorf("scan testops pipeline run: %w", err)
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate testops pipeline runs: %w", err)
	}
	return result, nil
}

// loadTestopsSuiteAndCaseRows ports load_testops_test_data
// (loaders/clickhouse.py:1344), including its two-query semi-join shape:
// suites in [start,end) for this repo, then cases whose run has SOME suite
// in [start,end) for this repo AND whose OWN suite starts before `end`
// (the day-boundary guard load_testops_test_data:1459 documents).
//
// This is no longer the production read path for testops_risk (see
// TestopsRiskExecutor, which streams test_suite_results/test_case_results
// into a testops.TestAccumulator via the shared pushdown readers in
// testops_native_clickhouse.go instead of materialising them here). It is
// kept as the raw, row-at-a-time reference reader that the pushdown-vs-raw
// differential test compares the streaming path against.
func loadTestopsSuiteAndCaseRows(
	ctx context.Context, conn testopsRiskConn, orgID string, repoID uuid.UUID, start, end time.Time,
) ([]testops.SuiteRow, []testops.CaseRow, error) {
	suiteRows, err := conn.Query(ctx, `
SELECT repo_id, run_id, suite_id, total_count, passed_count, failed_count, skipped_count,
       error_count, quarantined_count, duration_seconds, started_at, finished_at,
       team_id, service_id, org_id
FROM test_suite_results FINAL
WHERE coalesce(started_at, finished_at) >= {start:DateTime64(3, 'UTC')} AND coalesce(started_at, finished_at) < {end:DateTime64(3, 'UTC')}
  AND repo_id IN {repo_ids:Array(UUID)} AND org_id = {org_id:String}
  AND `+testopspooled.SuiteRowsNewestAttempt("", testopsRuleScope), testopsSourceArgs(orgID, []uuid.UUID{repoID}, start, end)...)
	if err != nil {
		return nil, nil, fmt.Errorf("load testops suite results: %w", err)
	}
	var suites []testops.SuiteRow
	for suiteRows.Next() {
		var row testops.SuiteRow
		if err := suiteRows.Scan(
			&row.RepoID, &row.RunID, &row.SuiteID, &row.TotalCount, &row.PassedCount,
			&row.FailedCount, &row.SkippedCount, &row.ErrorCount, &row.QuarantinedCount,
			&row.DurationSeconds, &row.StartedAt, &row.FinishedAt, &row.TeamID, &row.ServiceID, &row.OrgID,
		); err != nil {
			suiteRows.Close()
			return nil, nil, fmt.Errorf("scan testops suite result: %w", err)
		}
		suites = append(suites, row)
	}
	suiteErr := suiteRows.Err()
	suiteRows.Close()
	if suiteErr != nil {
		return nil, nil, fmt.Errorf("iterate testops suite results: %w", suiteErr)
	}

	caseRows, err := conn.Query(ctx, `
SELECT c.repo_id, c.run_id, c.suite_id, c.case_name, c.status, c.retry_attempt
FROM test_case_results AS c FINAL
WHERE (c.repo_id, c.run_id) IN (
  SELECT repo_id, run_id FROM test_suite_results FINAL
  WHERE coalesce(started_at, finished_at) >= {start:DateTime64(3, 'UTC')} AND coalesce(started_at, finished_at) < {end:DateTime64(3, 'UTC')}
    AND repo_id IN {repo_ids:Array(UUID)} AND org_id = {org_id:String}
)
AND (c.repo_id, c.run_id, c.suite_id) IN (
  SELECT repo_id, run_id, suite_id FROM test_suite_results FINAL
  WHERE coalesce(started_at, finished_at) < {end:DateTime64(3, 'UTC')}
    AND repo_id IN {repo_ids:Array(UUID)} AND org_id = {org_id:String}
    AND `+testopsCaseSuitesNotRetired+`
)
AND c.repo_id IN {repo_ids:Array(UUID)} AND c.org_id = {org_id:String}`, testopsSourceArgs(orgID, []uuid.UUID{repoID}, start, end)...)
	if err != nil {
		return nil, nil, fmt.Errorf("load testops case results: %w", err)
	}
	var cases []testops.CaseRow
	for caseRows.Next() {
		var row testops.CaseRow
		if err := caseRows.Scan(&row.RepoID, &row.RunID, &row.SuiteID, &row.CaseName, &row.Status, &row.RetryAttempt); err != nil {
			caseRows.Close()
			return nil, nil, fmt.Errorf("scan testops case result: %w", err)
		}
		cases = append(cases, row)
	}
	caseErr := caseRows.Err()
	caseRows.Close()
	if caseErr != nil {
		return nil, nil, fmt.Errorf("iterate testops case results: %w", caseErr)
	}
	return suites, cases, nil
}

// loadHistoricalFailedCaseNames ports load_testops_historical_failed_case_names
// (loaders/clickhouse.py:1498), narrowed to one repo: distinct case names
// that failed in [start,end) EXCLUDING any run_id that also has a suite in
// [end,currentDayEnd) -- the same day-boundary run_id exclusion that
// prevents a straddling run from being double counted as both "today" and
// "historical".
//
// Kept as the differential test's raw-reader reference; the production
// testops_risk path calls loadNativeTestopsCaseAggregate instead (see
// loadTestopsSuiteAndCaseRows's doc comment).
func loadHistoricalFailedCaseNames(
	ctx context.Context, conn testopsRiskConn, orgID string, repoID uuid.UUID, start, end, currentDayEnd time.Time,
) (map[string]struct{}, error) {
	rows, err := conn.Query(ctx, `
SELECT DISTINCT c.case_name AS case_name
FROM test_case_results AS c FINAL
INNER JOIN test_suite_results AS s FINAL
  ON (s.repo_id = c.repo_id) AND (s.run_id = c.run_id) AND (s.suite_id = c.suite_id) AND (s.org_id = c.org_id)
WHERE coalesce(s.started_at, s.finished_at) >= {start:DateTime64(3, 'UTC')} AND coalesce(s.started_at, s.finished_at) < {end:DateTime64(3, 'UTC')}
  AND lower(trim(c.status)) IN {failure_statuses:Array(String)}
  AND (s.repo_id, s.run_id) NOT IN (
    SELECT repo_id, run_id FROM test_suite_results FINAL
    WHERE coalesce(started_at, finished_at) >= {end:DateTime64(3, 'UTC')} AND coalesce(started_at, finished_at) < {current_day_end:DateTime64(3, 'UTC')}
      AND repo_id IN {repo_ids:Array(UUID)} AND org_id = {org_id:String}
  )
  AND s.repo_id IN {repo_ids:Array(UUID)} AND s.org_id = {org_id:String}
  AND `+testopspooled.SuiteRowsNotRetired("s", testopsRuleScope), testopsHistoryNameArgs(orgID, repoID, start, end, currentDayEnd)...)
	if err != nil {
		return nil, fmt.Errorf("load testops historical failed case names: %w", err)
	}
	defer rows.Close()

	result := make(map[string]struct{})
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan testops historical failed case name: %w", err)
		}
		if name != "" {
			result[name] = struct{}{}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate testops historical failed case names: %w", err)
	}
	return result, nil
}

// loadTestopsCoverageSnapshots ports load_testops_coverage_data
// (loaders/clickhouse.py:1665): coverage snapshots joined to a pipeline run
// starting in [start,end), for one repo.
func loadTestopsCoverageSnapshots(
	ctx context.Context, conn testopsRiskConn, orgID string, repoID uuid.UUID, start, end time.Time,
) ([]testops.CoverageSnapshotRow, error) {
	rows, err := conn.Query(ctx, `
SELECT c.repo_id, c.run_id, c.snapshot_id, c.lines_total, c.lines_covered,
       c.line_coverage_pct, c.branch_coverage_pct, c.team_id, c.service_id, c.org_id
FROM coverage_snapshots AS c FINAL
INNER JOIN ci_pipeline_runs AS p FINAL
  ON (p.repo_id = c.repo_id) AND (p.run_id = c.run_id) AND (p.org_id = c.org_id)
WHERE p.started_at >= {start:DateTime64(3, 'UTC')} AND p.started_at < {end:DateTime64(3, 'UTC')}
  AND p.repo_id IN {repo_ids:Array(UUID)} AND p.org_id = {org_id:String}
  AND `+testopspooled.CoverageRowsNewestAttempt("c", testopsRuleScope), testopsSourceArgs(orgID, []uuid.UUID{repoID}, start, end)...)
	if err != nil {
		return nil, fmt.Errorf("load testops coverage snapshots: %w", err)
	}
	defer rows.Close()

	var result []testops.CoverageSnapshotRow
	for rows.Next() {
		var row testops.CoverageSnapshotRow
		if err := rows.Scan(
			&row.RepoID, &row.RunID, &row.SnapshotID, &row.LinesTotal, &row.LinesCovered,
			&row.LineCoveragePct, &row.BranchCoveragePct, &row.TeamID, &row.ServiceID, &row.OrgID,
		); err != nil {
			return nil, fmt.Errorf("scan testops coverage snapshot: %w", err)
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate testops coverage snapshots: %w", err)
	}
	return result, nil
}

// median mirrors compute.py's module-level _median (compute.py:43) -- used
// by computePipelineStability's median-recovery-time below. The pipeline/
// test/coverage compute itself (including its own median/percentile use)
// lives in internal/jobs/metrics/testops now.
func median(values []float64) float64 {
	values = percentileinput.DropNonFinite(values, percentileinput.TestopsRiskMedian)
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

// pyRound ports Python's round(x, ndigits): correctly-rounded decimal at
// ndigits, ties-to-even, based on the double's EXACT binary value -- not
// "multiply, round half away from zero, divide", which disagrees with
// Python at exact .5 boundaries. strconv.FormatFloat('f', ndigits, 64) is
// Go's own correctly-rounded (round-to-even on exact ties) decimal
// conversion of the same IEEE754 double, so re-parsing it reproduces
// CPython's round() for every finite value tested against it in this
// package's tests. Matches Python's OWN round() (not builtins.round on a
// Decimal), which is what every _clamp/round(..., 4)/round(..., 2) call in
// compute_testops_risk.py and compute_testops.py uses.
func pyRound(value float64, ndigits int) float64 {
	if value != value || value > 1e300 || value < -1e300 { // NaN/huge guard, never expected here
		return value
	}
	formatted := strconv.FormatFloat(value, 'f', ndigits, 64)
	rounded, err := strconv.ParseFloat(formatted, 64)
	if err != nil {
		return value
	}
	return rounded
}

// nullablePyRound is this file's R73 write boundary (CHAOS-4806, codex
// round chaos-4806-r2 P1) for a scalar numeric row field, analogous to
// benchmarking.nullableRound4: finite -> a pointer to its pyRound'd value;
// non-finite (NaN, or an infinity from an unconstrained Nullable(Float64)
// source column such as median_duration_seconds/avg_queue_seconds) -> the
// trip is recorded (family/field, the real reason) and nil is returned,
// for a Nullable(Float64) column to write ClickHouse NULL instead of the
// raw non-finite value.
func nullablePyRound(family, field string, value float64, ndigits int) *float64 {
	safe := finite.NullIfNonFinite(family, field, value)
	if safe == nil {
		return nil
	}
	rounded := pyRound(*safe, ndigits)
	return &rounded
}

func ratioOrAbsent(numerator, denominator int) *float64 {
	if denominator <= 0 {
		return nil
	}
	value := float64(numerator) / float64(denominator)
	return &value
}

func valueOrZero(value *float64) float64 {
	if value == nil {
		return 0
	}
	return *value
}

func roundedRate(value *float64) *float64 {
	if value == nil {
		return nil
	}
	rounded := pyRound(*value, 4)
	return &rounded
}

func knownRate(value float64, unknown bool) *float64 {
	if unknown {
		return nil
	}
	rounded := pyRound(value, 4)
	return &rounded
}

// knownCoverage is nil for a missing value and for a non-finite one; a non-finite value is one finite-boundary trip.
func knownCoverage(field string, value *float64) *float64 {
	if value == nil {
		return nil
	}
	finiteValue := finite.NullIfNonFinite("testops_release_confidence", field, *value)
	if finiteValue == nil {
		return nil
	}
	known := pythonparity.OrZero(*finiteValue)
	return &known
}

func roundedCoverage(value *float64) *float64 {
	if value == nil {
		return nil
	}
	rounded := pyRound(*value, 2)
	return &rounded
}

func flakeHoursOrUnknown(hours float64, unknown bool) *float64 {
	if unknown {
		return nil
	}
	return nullablePyRound("testops_quality_drag", "flake_investigation_hours", hours, 4)
}

func queueHoursOrUnknown(hours float64, unknown bool) *float64 {
	if unknown {
		return nil
	}
	return nullablePyRound("testops_quality_drag", "queue_wait_hours", hours, 4)
}

func knownQueueSeconds(value float64, unknown bool) *float64 {
	if unknown {
		return nil
	}
	rounded := pyRound(value, 2)
	return &rounded
}

// clampUnit ports Python's `_clamp(value, lo=0.0, hi=1.0) -> max(lo, min(hi,
// value))` (compute_testops_risk.py:20-21) bit-for-bit, including its NaN
// behavior, via pythonparity.Min2/Max2, which replicate CPython's
// two-argument min()/max() comparison order exactly (the FIRST argument is
// the running candidate, replaced only on a strict comparison, never on a
// tie and never when the comparison is unorderable). A naive
// `if value < 0 { 0 } else if value > 1 { 1 } else { value }` looks
// equivalent but is NOT: for NaN, both Go comparisons are false, so it falls
// through and returns NaN -- unlike Python, which always resolves NaN to 1.0
// here (min(1.0, nan) keeps its first arg 1.0 since `nan < 1.0` is false;
// max(0.0, 1.0) then keeps 1.0 since `1.0 > 0.0` is true):
// `max(0.0, min(1.0, float('nan'))) == 1.0`.
func clampUnit(value float64) float64 {
	return pythonparity.Max2(0.0, pythonparity.Min2(1.0, value))
}

// factorsJSONField is one key/value pair of a factors_json payload, kept as
// an ordered slice (not a map) because Python's json.dumps on a dict
// preserves INSERTION order while Go's encoding/json on a map sorts keys
// alphabetically -- a real divergence risk against the byte-identical
// row this ticket must prove. isFloat/precision select formatting: Python's
// json.dumps prints a Python int with no decimal point and a Python float
// (even a whole number like 5.0) WITH one, mirrored here by isFloat.
type factorsJSONField struct {
	key      string
	floatVal float64
	intVal   int
	isFloat  bool
	isNull   bool
}

func ff(key string, value float64) factorsJSONField {
	return factorsJSONField{key: key, floatVal: value, isFloat: true}
}

// ffRate is a rate factor that can be absent: a nil value is written as JSON null (missing, never 0 and never 1).
func ffRate(key string, value *float64) factorsJSONField {
	if value == nil {
		return factorsJSONField{key: key, isNull: true}
	}
	return ff(key, *value)
}

func fi(key string, value int) factorsJSONField {
	return factorsJSONField{key: key, intVal: value, isFloat: false}
}

// factorsJSON ports json.dumps(factors) as compute_testops_risk.py's two
// factors dicts build it: default separators (", " and ": "), no
// sort_keys, insertion order preserved.
//
// This is the write/serialization boundary for every float field in the
// payload -- each one routes through finite.JSONLiteral before
// pythonparity.FloatJSON ever sees it, so a NaN or +-Inf factor becomes the
// JSON literal `null` (tagged with family/field.key and counted) instead of
// Python's own non-spec "NaN"/"Infinity"/"-Infinity" json.dumps tokens,
// which this port deliberately does not mirror. The rest of the factors
// object, and the row it belongs to, keep writing regardless of which single
// key trips the guard. family identifies which of this file's two
// factors_json producers is calling (see the two call sites), so the
// counter can tell a release-confidence trip from a quality-drag trip.
func factorsJSON(family string, fields []factorsJSONField) string {
	var b strings.Builder
	b.WriteByte('{')
	for index, field := range fields {
		if index > 0 {
			b.WriteString(", ")
		}
		b.WriteByte('"')
		b.WriteString(field.key)
		b.WriteString("\": ")
		if field.isNull {
			b.WriteString("null")
		} else if field.isFloat {
			b.WriteString(finite.JSONLiteral(family, field.key, field.floatVal, pythonparity.FloatJSON))
		} else {
			b.WriteString(strconv.Itoa(field.intVal))
		}
	}
	b.WriteByte('}')
	return b.String()
}

// -----------------------------------------------------------------------
// Output rows -- ports of ReleaseConfidenceRecord/QualityDragRecord/
// PipelineStabilityRecord (testops_schemas.py:421,440,458).
// -----------------------------------------------------------------------

type testopsReleaseConfidenceRow struct {
	RepoID                uuid.UUID
	Day                   time.Time
	ConfidenceScore       float64
	PipelineSuccessFactor float64
	TestPassFactor        float64
	CoverageFactor        float64
	FlakePenalty          float64
	RegressionPenalty     float64
	FactorsJSON           string
	TeamID                *string
	ServiceID             *string
	OrgID                 string
	ComputedAt            time.Time
}

// DragHours/FailureReworkHours/FlakeInvestigationHours/QueueWaitHours/
// RetryOverheadHours are *float64, nil meaning undefined (CHAOS-4806,
// ruling R73, codex round chaos-4806-r2 P1 -- see migration
// 091_testops_quality_drag_nullable_fields.sql): median_duration_seconds
// and avg_queue_seconds are unconstrained Nullable(Float64) source
// columns, so a NaN/+-Inf reaching computeQualityDrag's own arithmetic is
// real, reachable input.
type testopsQualityDragRow struct {
	RepoID                  uuid.UUID
	Day                     time.Time
	DragHours               *float64
	FailureReworkHours      *float64
	FlakeInvestigationHours *float64
	QueueWaitHours          *float64
	RetryOverheadHours      *float64
	FactorsJSON             string
	TeamID                  *string
	ServiceID               *string
	OrgID                   string
	ComputedAt              time.Time
}

type testopsPipelineStabilityRow struct {
	RepoID                    uuid.UUID
	Day                       time.Time
	StabilityIndex            float64
	SuccessRate7d             float64
	SuccessRateTrend          float64
	FailureClusteringScore    float64
	MedianRecoveryTimeSeconds *float64
	TeamID                    *string
	ServiceID                 *string
	OrgID                     string
	ComputedAt                time.Time
}

// computeReleaseConfidence ports compute_release_confidence
// (compute_testops_risk.py:24), narrowed to one repo: pipe/test/cov are
// this repo's single representative rows (or nil), matching
// pipe_by_repo.get(repo_id) after Python's dict-overwrite collapse -- see
// this file's package doc comment on WHY a multi-team/service pipeline
// list collapses to its LAST entry. Returns nil when none of pipe/test/cov
// is present, matching Python's repo_ids union check.
func computeReleaseConfidence(
	repoID uuid.UUID, day time.Time, pipe *testops.PipelineMetric, test *testops.TestMetric, cov *testops.CoverageMetric, computedAt time.Time,
) *testopsReleaseConfidenceRow {
	if pipe == nil && test == nil && cov == nil {
		return nil
	}
	var flakeRate, failureRecurrence float64
	// A test row that measured no case (DistinctCases == 0) leaves the flake and recurrence factors unknown: they are
	// left out of the score and are null in factors_json, never read as a healthy 0. No test row at all is not
	// applicable (no tests exist): its 0.0 rates are known values.
	flakeUnknown := test != nil && test.DistinctCases == 0
	// The pipeline success rate and the test pass rate are the repository's summed counts over their
	// denominators (completed runs, success plus failure, for the pipeline: cancelled, skipped and running runs are
	// out; skipped cases are not in the pass-rate denominator); a zero denominator is absent
	// (missing, never 0 and never 100), and an absent factor adds 0 to the score.
	var successRate, passRate *float64
	if pipe != nil {
		successRate = ratioOrAbsent(pipe.SuccessCount, pipe.SuccessCount+pipe.FailureCount)
	}
	if test != nil {
		passRate = ratioOrAbsent(test.PassedCount, test.PassedCount+test.FailedCount)
		if !flakeUnknown {
			flakeRate = test.FlakeRate
			failureRecurrence = test.FailureRecurrence
		}
	}
	// Coverage with no snapshot, a NULL or a non-finite percentage is unknown: the coverage factor is left out and the
	// other weights are renormalized (a measured 0% keeps its weight). An unknown delta is no regression penalty.
	var coveragePct, coverageDelta *float64
	if cov != nil {
		coveragePct = knownCoverage("coverage_pct", cov.LineCoveragePct)
		coverageDelta = knownCoverage("coverage_delta_pct", cov.CoverageDeltaPct)
	}

	pipelineFactor := 0.4 * valueOrZero(successRate)
	testFactor := 0.3 * valueOrZero(passRate)
	covFactor := 0.0
	if coveragePct != nil {
		covFactor = 0.2 * clampUnit(*coveragePct/100.0)
	}
	flakeFactor := 0.1 * (1.0 - flakeRate)
	if flakeUnknown {
		flakeFactor = 0
	}
	// Every unknown factor is left out and the weights of the known ones are renormalized (weights in tenths, so a
	// divisor of 8 or 10 tenths is the same bits as the literal 0.8 or 1.0). No known factor leaves the score 0.
	knownTenths := 0
	if successRate != nil {
		knownTenths += 4
	}
	if passRate != nil {
		knownTenths += 3
	}
	if coveragePct != nil {
		knownTenths += 2
	}
	if !flakeUnknown {
		knownTenths++
	}
	baseScore := 0.0
	if knownTenths > 0 {
		baseScore = (pipelineFactor + testFactor + covFactor + flakeFactor) / (float64(knownTenths) / 10.0)
	}

	flakePenalty := 0.0
	if flakeRate > 0.05 {
		flakePenalty = 0.1
	}
	regressionPenalty := 0.0
	if coverageDelta != nil && *coverageDelta < -2.0 {
		regressionPenalty += 0.05
	}
	if failureRecurrence > 0.3 {
		regressionPenalty += 0.1
	}
	score := clampUnit(baseScore - flakePenalty - regressionPenalty)

	factorFields := []factorsJSONField{
		ffRate("pipeline_success_rate", roundedRate(successRate)),
		ffRate("test_pass_rate", roundedRate(passRate)),
		ffRate("coverage_pct", roundedCoverage(coveragePct)),
		ffRate("flake_rate", knownRate(flakeRate, flakeUnknown)),
		ffRate("failure_recurrence", knownRate(failureRecurrence, flakeUnknown)),
		ffRate("coverage_delta_pct", roundedCoverage(coverageDelta)),
		ff("base_score", pyRound(baseScore, 4)),
		ff("flake_penalty", pyRound(flakePenalty, 4)),
		ff("regression_penalty", pyRound(regressionPenalty, 4)),
	}
	// The runs behind test_pass_rate (CHAOS-14847). A test row with no completeness counts leaves the keys out: an absent
	// key is not measured, never 0.
	if test != nil && test.ReportRuns != nil {
		factorFields = append(factorFields,
			fi("report_runs", test.ReportRuns.Runs),
			fi("partial_report_runs", test.ReportRuns.Partial),
			fi("unmarked_report_runs", test.ReportRuns.Unmarked),
		)
	}
	factors := factorsJSON("testops_release_confidence", factorFields)

	row := &testopsReleaseConfidenceRow{
		RepoID: repoID, Day: day,
		ConfidenceScore:       pyRound(score, 4),
		PipelineSuccessFactor: pyRound(pipelineFactor, 4),
		TestPassFactor:        pyRound(testFactor, 4),
		CoverageFactor:        pyRound(covFactor, 4),
		FlakePenalty:          pyRound(flakePenalty, 4),
		RegressionPenalty:     pyRound(regressionPenalty, 4),
		FactorsJSON:           factors,
		ComputedAt:            computedAt,
	}
	if pipe != nil {
		row.TeamID, row.ServiceID, row.OrgID = pipe.TeamID, pipe.ServiceID, pipe.OrgID
	} else if test != nil {
		row.TeamID, row.ServiceID, row.OrgID = test.TeamID, test.ServiceID, test.OrgID
	}
	return row
}

// computeQualityDrag ports compute_quality_drag (compute_testops_risk.py:110).
// Unlike release confidence, coverage is never an input and the repo-id
// eligibility set is pipe/test only (compute_testops_risk.py:117-126).
func computeQualityDrag(
	repoID uuid.UUID, day time.Time, pipe *testops.PipelineMetric, test *testops.TestMetric, computedAt time.Time,
) *testopsQualityDragRow {
	if pipe == nil && test == nil {
		return nil
	}
	var medianDur float64
	var failureCount, pipelinesCount int
	var avgQueue, rerunRate float64
	if pipe != nil {
		if pipe.MedianDurationSeconds != nil {
			medianDur = pythonparity.OrZero(*pipe.MedianDurationSeconds)
		}
		failureCount = pipe.FailureCount
		pipelinesCount = pipe.PipelinesCount
		if pipe.AvgQueueSeconds != nil {
			avgQueue = pythonparity.OrZero(*pipe.AvgQueueSeconds)
		}
		rerunRate = pipe.RerunRate
	}
	// Pipelines with no queue sample (all re-runs) leave the queue part unknown; 0 pipelines wait a known 0 h.
	queueUnknown := pipe != nil && pipe.PipelinesCount > 0 && pipe.AvgQueueSeconds == nil
	var flakeRate float64
	var totalCases int
	flakeUnknown := test != nil && test.DistinctCases == 0
	if test != nil {
		flakeRate = test.FlakeRate
		totalCases = test.TotalCases
	}

	failureReworkHours := float64(failureCount) * medianDur / 3600.0
	flakeInvestigationHours := flakeRate * float64(totalCases) * 0.25
	queueWaitHours := float64(pipelinesCount) * avgQueue / 3600.0
	retryOverheadHours := rerunRate * float64(pipelinesCount) * medianDur / 3600.0
	// An unmeasured flake part is NULL and left out of the sum: drag_hours is the sum of the known parts.
	dragHours := failureReworkHours + flakeInvestigationHours + queueWaitHours + retryOverheadHours
	if flakeUnknown {
		dragHours = failureReworkHours + queueWaitHours + retryOverheadHours
	}

	factors := factorsJSON("testops_quality_drag", []factorsJSONField{
		fi("failure_count", failureCount),
		ff("median_duration_seconds", pyRound(medianDur, 2)),
		fi("pipelines_count", pipelinesCount),
		ffRate("avg_queue_seconds", knownQueueSeconds(avgQueue, queueUnknown)),
		ff("rerun_rate", pyRound(rerunRate, 4)),
		ffRate("flake_rate", knownRate(flakeRate, flakeUnknown)),
		fi("total_cases", totalCases),
	})

	row := &testopsQualityDragRow{
		RepoID: repoID, Day: day,
		DragHours:               nullablePyRound("testops_quality_drag", "drag_hours", dragHours, 4),
		FailureReworkHours:      nullablePyRound("testops_quality_drag", "failure_rework_hours", failureReworkHours, 4),
		FlakeInvestigationHours: flakeHoursOrUnknown(flakeInvestigationHours, flakeUnknown),
		QueueWaitHours:          queueHoursOrUnknown(queueWaitHours, queueUnknown),
		RetryOverheadHours:      nullablePyRound("testops_quality_drag", "retry_overhead_hours", retryOverheadHours, 4),
		FactorsJSON:             factors,
		ComputedAt:              computedAt,
	}
	if pipe != nil {
		row.TeamID, row.ServiceID, row.OrgID = pipe.TeamID, pipe.ServiceID, pipe.OrgID
	} else if test != nil {
		row.TeamID, row.ServiceID, row.OrgID = test.TeamID, test.ServiceID, test.OrgID
	}
	return row
}

// computePipelineStability ports compute_pipeline_stability
// (compute_testops_risk.py:185), scoped to ONE repo: dayEntries is every
// pipeline-metric row this repo produced for the partition's day (there can
// be more than one -- see testops.ComputePipelineMetrics's doc comment on
// (team_id, service_id) grouping), in the SAME order
// testops.ComputePipelineMetrics returned them (mirrors Python's stable
// sort by `.day`, which is a no-op tie for same-day rows and so preserves
// pipeline_metrics_buffer's own insertion order). Returns nil when
// dayEntries is empty, matching `if n == 0: continue`, and when no entry
// has a completed run.
func computePipelineStability(repoID uuid.UUID, day time.Time, dayEntries []testops.PipelineMetric, computedAt time.Time) *testopsPipelineStabilityRow {
	n := len(dayEntries)
	if n == 0 {
		return nil
	}
	// CHAOS-4824: pythonparity.Sum replaces every naive `+=` accumulation
	// below -- CPython's builtin sum() has been Neumaier-compensated since
	// 3.12, and a naive Go loop disagrees ~16-26% of the time on small
	// fractional inputs (see pythonparity.Sum's own doc comment). Every
	// term is collected into a slice first so pythonparity.Sum can
	// reproduce CPython's algorithm exactly, rather than accumulating in
	// the loop -- see weightedSuccessRate7d/successRateTrendFromRates
	// (which also carry the CHAOS-4818 FMA guards this same code needed
	// before extraction).
	//
	// A group with no completed run (succeeded or failed) has no success rate: it is left out, never a rate of 0, and
	// the later groups move one place in the weights and the trend (the positions are the groups of one day, not
	// days). With no completed run at all the day has no stability row; the failure loops below still walk every
	// group, so their adjacency does not change.
	successRates := make([]float64, 0, n)
	for _, m := range dayEntries {
		if m.SuccessCount+m.FailureCount > 0 {
			successRates = append(successRates, m.SuccessRate)
		}
	}
	if len(successRates) == 0 {
		return nil
	}
	successRate7d := weightedSuccessRate7d(successRates)

	successRateTrend := 0.0
	if len(successRates) >= 2 {
		successRateTrend = successRateTrendFromRates(successRates)
	}

	consecutiveFailures := 0
	totalFailures := 0
	for i, m := range dayEntries {
		if m.FailureCount > 0 {
			totalFailures++
			if i > 0 && dayEntries[i-1].FailureCount > 0 {
				consecutiveFailures++
			}
		}
	}
	failureClustering := 0.0
	if totalFailures > 0 {
		denom := totalFailures
		if denom < 1 {
			denom = 1
		}
		failureClustering = float64(consecutiveFailures) / float64(denom)
	}

	var durations []float64
	for _, m := range dayEntries {
		if m.MedianDurationSeconds != nil && m.FailureCount > 0 {
			durations = append(durations, *m.MedianDurationSeconds)
		}
	}
	// All-invalid durations have the same absent recovery time as an empty series.
	durations = percentileinput.DropNonFinite(durations, percentileinput.TestopsRiskMedian)
	var medianRecovery *float64
	if len(durations) > 0 {
		v := median(durations)
		medianRecovery = &v
	}

	trendComponent := successRateTrend
	if trendComponent > 0.1 {
		trendComponent = 0.1
	}
	stability := clampUnit(successRate7d * (1.0 - failureClustering) * (1.0 + trendComponent))

	latest := dayEntries[n-1]
	row := &testopsPipelineStabilityRow{
		RepoID: repoID, Day: day,
		StabilityIndex:         pyRound(stability, 4),
		SuccessRate7d:          pyRound(successRate7d, 4),
		SuccessRateTrend:       pyRound(successRateTrend, 4),
		FailureClusteringScore: pyRound(failureClustering, 4),
		TeamID:                 latest.TeamID,
		ServiceID:              latest.ServiceID,
		OrgID:                  latest.OrgID,
		ComputedAt:             computedAt,
	}
	if medianRecovery != nil {
		// The median of finite durations can still overflow during interpolation.
		row.MedianRecoveryTimeSeconds = nullablePyRound("testops_pipeline_stability", "median_recovery_time_seconds", *medianRecovery, 2)
	}
	return row
}

// weightedSuccessRate7d ports the UNROUNDED weighted-average half of
// compute_pipeline_stability (compute_testops_risk.py:200-204):
//
//	weights = [1.0 + i * 0.5 for i in range(n)]
//	total_weight = sum(weights)
//	success_rate_7d = sum(m.success_rate * w for m, w in zip(days_data, weights)) / total_weight
//
// Extracted from computePipelineStability into its own testable function
// (CHAOS-4824) so a live-Python golden can assert the exact bit pattern of
// the value BEFORE computePipelineStability rounds it to 4 decimals for
// storage -- the rounded, stored value only rarely differs between naive
// and compensated summation (measured: 0 divergences in 200,000 random
// 3-8 element fractional trials, since 4-decimal rounding is far coarser
// than the few-ULP difference the two algorithms produce), so a golden
// against the STORED value would almost never go red on the naive
// baseline. The unrounded value is where the defect is actually visible,
// matching every other CHAOS-4818/4824 bit-pattern golden in this repo.
//
// CHAOS-4824: every reduction below mirrors a Python `sum()` over floats,
// which is Neumaier-compensated since CPython 3.12 -- NOT the naive
// left-to-right `total += x` a Go loop would otherwise do (16% disagreement
// on random 2-8 element inputs, per pythonparity.Sum's own doc comment).
// Every term is collected into a slice first so pythonparity.Sum can
// reproduce CPython's algorithm exactly, rather than accumulating in the
// loop.
func weightedSuccessRate7d(successRates []float64) float64 {
	n := len(successRates)
	weights := make([]float64, n)
	for i := range successRates {
		// float64(...) is load-bearing (CHAOS-4818, site 9 on PR #2106,
		// carried forward here since this branch's extraction predates that
		// fix landing on main): Go may otherwise fuse this into one FMA on
		// arm64, rounding once where CPython's
		// `weights = [1.0 + i * 0.5 for i in range(n)]` rounds the multiply
		// and the add separately.
		weights[i] = 1.0 + float64(float64(i)*0.5)
	}
	totalWeight := pythonparity.Sum(weights) // sum(weights)

	weightedRates := make([]float64, n)
	for i, rate := range successRates {
		weightedRates[i] = rate * weights[i]
	}
	// sum(m.success_rate * w for m, w in zip(days_data, weights)) / total_weight
	return pythonparity.Sum(weightedRates) / totalWeight
}

// successRateTrendFromRates ports the UNROUNDED linear-regression-slope
// half of compute_pipeline_stability (compute_testops_risk.py:206-215),
// for n >= 2 (the caller's guard):
//
//	x_mean = (n - 1) / 2.0
//	y_mean = sum(m.success_rate for m in days_data) / n
//	num = sum((i - x_mean) * (m.success_rate - y_mean) for i, m in enumerate(days_data))
//	den = sum((i - x_mean) ** 2 for i in range(n))
//	success_rate_trend = num / den if den > 0 else 0.0
//
// See weightedSuccessRate7d's doc comment for why this returns the
// UNROUNDED value and why every sum below uses pythonparity.Sum.
func successRateTrendFromRates(successRates []float64) float64 {
	n := len(successRates)
	// CHAOS-4818 (lane-4441 review, AST-lint follow-up): the compiler
	// strength-reduces `float64(n-1) / 2.0` into `0.5 * float64(n-1)` and,
	// left unguarded, fuses that multiply into the `float64(i) - xMean`
	// subtraction below (FMSUBD, confirmed via `go tool objdump` on
	// arm64) -- a fusion the lint's static analysis cannot see, since no
	// multiply appears in source at all; the compiler invents it from a
	// division. The outer float64(...) here is the same guard idiom every
	// other CHAOS-4818 site uses (forcing IEEE-754 rounding at this
	// boundary, which the Go spec documents as blocking fusion into a
	// LATER expression) -- confirmed via objdump that it removes the
	// FMSUBD. Empirically this specific fusion was harmless even
	// unguarded (0.5 is a power-of-two constant, exact for every integer,
	// so round(i-0.5*k) == round(i-round(0.5*k)) regardless of fusion --
	// verified 0..100000 plus the 2**52/2**53 boundaries, 0 inexact; bit-
	// exact vs CPython on 5200 cases) -- but that equivalence is
	// CONDITIONAL on the divisor staying a power of two (e.g. /3.0 is
	// inexact for ~67% of integers in the same range), so the guard is
	// added defensively rather than relying on the property holding
	// forever if this formula ever changes.
	xMean := float64(float64(n-1) / 2.0)
	// sum(m.success_rate for m in days_data) / n
	yMean := pythonparity.Sum(successRates) / float64(n)
	numTerms := make([]float64, n)
	denTerms := make([]float64, n)
	for i, rate := range successRates {
		numTerms[i] = (float64(i) - xMean) * (rate - yMean)
		denTerms[i] = (float64(i) - xMean) * (float64(i) - xMean)
	}
	// sum((i - x_mean) * (m.success_rate - y_mean) for i, m in enumerate(days_data))
	num := pythonparity.Sum(numTerms)
	// sum((i - x_mean) ** 2 for i in range(n))
	den := pythonparity.Sum(denTerms)
	if den > 0 {
		return num / den
	}
	return 0.0
}

// -----------------------------------------------------------------------
// Write -- ports write_release_confidence/write_quality_drag/
// write_pipeline_stability (sinks/clickhouse/ci.py:190, wellbeing.py:84,106).
// One PrepareBatch/Send per table, exactly the column order those methods
// insert -- these are plain (non-Replacing) MergeTree tables, so this is a
// pure append, matching the append-only + reader-argMax-dedup contract the
// rest of metrics.daily's native families already use.
// -----------------------------------------------------------------------

func writeTestopsRisk(
	ctx context.Context, conn testopsRiskBatchConn, organizationID string,
	releaseConfidence []testopsReleaseConfidenceRow,
	qualityDrag []testopsQualityDragRow,
	pipelineStability []testopsPipelineStabilityRow,
) (int, error) {
	written := 0
	if len(releaseConfidence) > 0 {
		batch, err := conn.PrepareBatch(ctx, `INSERT INTO testops_release_confidence (
			repo_id, day, confidence_score, pipeline_success_factor, test_pass_factor,
			coverage_factor, flake_penalty, regression_penalty, factors_json,
			team_id, service_id, org_id, computed_at)`)
		if err != nil {
			return written, fmt.Errorf("prepare testops_release_confidence batch: %w", err)
		}
		for _, row := range releaseConfidence {
			if err := batch.Append(
				row.RepoID, chDate(row.Day), row.ConfidenceScore, row.PipelineSuccessFactor,
				row.TestPassFactor, row.CoverageFactor, row.FlakePenalty, row.RegressionPenalty,
				row.FactorsJSON, row.TeamID, row.ServiceID, organizationID, row.ComputedAt.UTC(),
			); err != nil {
				return written, fmt.Errorf("append testops_release_confidence row: %w", err)
			}
		}
		if err := batch.Send(); err != nil {
			// Send crosses the network -- a Send error is AMBIGUOUS,
			// ClickHouse may have committed this batch server-side and only
			// the acknowledgement was lost (same reasoning as
			// work_graph_edges_native_clickhouse.go:406-418). Report
			// `written` PLUS this batch's own count, not just the prior
			// batches' confirmed total, so the caller fails CLOSED on this
			// batch's ambiguity too.
			return written + len(releaseConfidence), fmt.Errorf("send testops_release_confidence batch: %w", err)
		}
		written += len(releaseConfidence)
	}

	if len(qualityDrag) > 0 {
		batch, err := conn.PrepareBatch(ctx, `INSERT INTO testops_quality_drag (
			repo_id, day, drag_hours, failure_rework_hours, flake_investigation_hours,
			queue_wait_hours, retry_overhead_hours, factors_json,
			team_id, service_id, org_id, computed_at)`)
		if err != nil {
			return written, fmt.Errorf("prepare testops_quality_drag batch: %w", err)
		}
		for _, row := range qualityDrag {
			if err := batch.Append(
				row.RepoID, chDate(row.Day), row.DragHours, row.FailureReworkHours,
				row.FlakeInvestigationHours, row.QueueWaitHours, row.RetryOverheadHours,
				row.FactorsJSON, row.TeamID, row.ServiceID, organizationID, row.ComputedAt.UTC(),
			); err != nil {
				return written, fmt.Errorf("append testops_quality_drag row: %w", err)
			}
		}
		if err := batch.Send(); err != nil {
			// Same ambiguous-ack reasoning as the release_confidence batch
			// above: report this batch's own count too, not just prior
			// batches' confirmed total.
			return written + len(qualityDrag), fmt.Errorf("send testops_quality_drag batch: %w", err)
		}
		written += len(qualityDrag)
	}

	if len(pipelineStability) > 0 {
		batch, err := conn.PrepareBatch(ctx, `INSERT INTO testops_pipeline_stability (
			repo_id, day, stability_index, success_rate_7d, success_rate_trend,
			failure_clustering_score, median_recovery_time_seconds,
			team_id, service_id, org_id, computed_at)`)
		if err != nil {
			return written, fmt.Errorf("prepare testops_pipeline_stability batch: %w", err)
		}
		for _, row := range pipelineStability {
			if err := batch.Append(
				row.RepoID, chDate(row.Day), row.StabilityIndex, row.SuccessRate7d,
				row.SuccessRateTrend, row.FailureClusteringScore, row.MedianRecoveryTimeSeconds,
				row.TeamID, row.ServiceID, organizationID, row.ComputedAt.UTC(),
			); err != nil {
				return written, fmt.Errorf("append testops_pipeline_stability row: %w", err)
			}
		}
		if err := batch.Send(); err != nil {
			// Same ambiguous-ack reasoning as the release_confidence batch
			// above: report this batch's own count too, not just prior
			// batches' confirmed total.
			return written + len(pipelineStability), fmt.Errorf("send testops_pipeline_stability batch: %w", err)
		}
		written += len(pipelineStability)
	}

	return written, nil
}

func chDate(day time.Time) time.Time {
	return time.Date(day.UTC().Year(), day.UTC().Month(), day.UTC().Day(), 0, 0, 0, 0, time.UTC)
}
