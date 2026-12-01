// Package analytics is the Go port of
// dev_health_ops.api.graphql.resolvers.analytics.resolve_analytics
// (ops/src/dev_health_ops/api/graphql/resolvers/analytics.py), CHAOS-4352
// plan Wave 4's batch `analytics` root -- the highest-fan-out operation in
// the wave (up to 10 counted sub-requests, more real ClickHouse queries
// once sankey/flowMatrix's internal expansion is counted; see
// resolve_analytics's doc comment below).
package analytics

import (
	"fmt"
	"github.com/full-chaos/dev-health-go/readers"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/prrework"
)

// ValidationError mirrors Python's api/graphql/errors.py ValidationError --
// a distinguishable error type carrying which input field was rejected, so
// callers/tests can assert on validation vs. a real ClickHouse failure the
// same way sql/validate.py's raises let Python's error handler tell the two
// apart.
type ValidationError struct {
	Message string
	Field   string
	Value   any
}

func (e *ValidationError) Error() string { return e.Message }

func newValidationError(field string, value any, format string, args ...any) error {
	return &ValidationError{Message: fmt.Sprintf(format, args...), Field: field, Value: value}
}

// dateBindingValue formats a time.Time as a bare "YYYY-MM-DD" string for
// binding into a {name:Date}-typed native ClickHouse parameter.
//
// REQUIRED, not cosmetic: dev-health-go v0.4.0's clickHouseParameter
// (clickhouse/bindings.go) formats every time.Time value with
// `.UTC().Format("2006-01-02 15:04:05.000")` regardless of the
// placeholder's declared type -- there is no Date-vs-DateTime awareness
// in the client at all. A {start_date:Date} placeholder bound to a raw
// time.Time therefore ALWAYS fails live with "Value ... cannot be parsed
// as Date ... only 10 of 23 bytes was parsed", a defect isolated by
// executing the flowMatrix query for real (2026-08-29, CHAOS-4506 slot):
// TEAM's dual-run test failed with an EMPTY Go result and no GraphQL
// error (resolve.go's swallow-to-empty), and only printing the swallowed
// error's full Unwrap() chain surfaced the real ClickHouse exception --
// `analytics: flowMatrix nodes: query: ClickHouse query failed` alone
// gives no hint the cause is a date-formatting bug, not a missing
// column or a broken query. hotspots.go's dateFromInput established the
// correct pattern for this exact class already (a different package,
// same client library, same constraint); this is that pattern's home in
// the analytics package, shared across breakdown/flowMatrix/sankey/
// timeseries's identical start_date/end_date bindings, all six of which
// carried this same bug -- none had ever been executed against a live
// ClickHouse before this fix.
func dateBindingValue(t time.Time) string {
	year, month, day := t.Date()
	return fmt.Sprintf("%04d-%02d-%02d", year, int(month), day)
}

// Dimension is the Go port of sql/validate.py's Dimension enum -- the
// internal representation used for DB column mapping, distinct from the
// wire-level model.DimensionInput (which gqlgen already constrains to the
// schema's allowed enum values at argument-coercion time, so this port
// does not need to re-validate an arbitrary string the way Python's
// validate_dimension does -- Python's own `dimension: DimensionInput!`
// field is likewise already Strawberry-enum-validated before
// resolve_analytics ever sees it. validate_dimension there mainly
// translates the enum's already-valid `.value` into Python's own
// Dimension class for db_column/db_expression lookups; this port's
// dimensionFromInput below is the same translation, not re-validation --
// EXCEPT for the AUTHOR-as-grouping-dimension business rule, which is a
// real rejection this port must reproduce.
type Dimension string

const (
	DimensionTeam        Dimension = "team"
	DimensionRepo        Dimension = "repo"
	DimensionAuthor      Dimension = "author"
	DimensionWorkType    Dimension = "work_type"
	DimensionTheme       Dimension = "theme"
	DimensionSubcategory Dimension = "subcategory"
)

// Measure is the Go port of sql/validate.py's Measure enum.
type Measure string

const (
	MeasureCount               Measure = "count"
	MeasureIssueSize           Measure = "issue_size"
	MeasureChurnLOC            Measure = "churn_loc"
	MeasurePRReworkRatio       Measure = "pr_rework_ratio"
	MeasureCycleTimeHours      Measure = "cycle_time_hours"
	MeasureThroughput          Measure = "throughput"
	MeasurePipelineSuccessRate Measure = "pipeline_success_rate"
	MeasurePipelineFailureRate Measure = "pipeline_failure_rate"
	MeasurePipelineDurationP95 Measure = "pipeline_duration_p95"
	MeasurePipelineQueueTime   Measure = "pipeline_queue_time"
	MeasurePipelineRerunRate   Measure = "pipeline_rerun_rate"
	// The pipeline run counts (CHAOS-14020), summed by pipelineRunCountSum.
	MeasurePipelineCompletedRuns       Measure = "pipeline_completed_runs"
	MeasurePipelineCancelledRuns       Measure = "pipeline_cancelled_runs"
	MeasurePipelineSkippedRuns         Measure = "pipeline_skipped_runs"
	MeasurePipelineUnfinishedRuns      Measure = "pipeline_unfinished_runs"
	MeasurePipelineUnfinishedStaleRuns Measure = "pipeline_unfinished_stale_runs"
	MeasureTestPassRate                Measure = "test_pass_rate"
	MeasureTestFailureRate             Measure = "test_failure_rate"
	MeasureTestFlakeRate               Measure = "test_flake_rate"
	MeasureTestSuiteDurationP95        Measure = "test_suite_duration_p95"
	MeasureCoverageLinePct             Measure = "coverage_line_pct"
	MeasureCoverageBranchPct           Measure = "coverage_branch_pct"
	MeasureCoverageDeltaPct            Measure = "coverage_delta_pct"
	MeasureFlagFrictionDelta           Measure = "flag_friction_delta"
	MeasureFlagErrorRateDelta          Measure = "flag_error_rate_delta"
	MeasureFlagCoverageRatio           Measure = "flag_coverage_ratio"
	MeasureFlagActivationRate          Measure = "flag_activation_rate"
)

// BucketInterval is the Go port of sql/validate.py's BucketInterval enum.
type BucketInterval string

const (
	BucketIntervalDay   BucketInterval = "day"
	BucketIntervalWeek  BucketInterval = "week"
	BucketIntervalMonth BucketInterval = "month"
)

// dbColumn ports Dimension.db_column (sql/validate.py:24-69) exactly,
// including the AUTHOR rejection (sql/validate.py:27-47): neither source
// table the compiler ever selects FROM has a scalar per-row author
// identity column, so AUTHOR is not a valid GROUP BY/breakdown dimension
// -- only usable via who.developers / scope.level=developer filtering.
//
// KNOWN GAP, established by reading the upstream path, not assumed
// (chris/orchestrator ruling on CHAOS-4538): a WORK_TYPE request whose
// resolved `useInvestment` is `false` is structurally invalid --
// `investment_metrics_daily` (this function's non-investment source,
// see nonInvestmentSourceAndDateFilter) has no `work_item_type` column
// at all (`_get_context_params`'s own comment, compiler.py:147-150), yet
// this function's non-investment branch below still maps
// DimensionWorkType -> "work_item_type" unconditionally, faithfully
// mirroring Python's OWN unguarded mapping (validate.py:65). NOTHING
// upstream of this function -- not validate_sankey_path, not
// _get_context_params, not compile_sankey/compile_timeseries/
// compile_breakdown -- rejects this combination on either side; it
// reaches ClickHouse and fails there with an unknown-identifier error.
// That is a LOUD failure on both planes (a real SQL error, not a
// silent wrong answer), so this port intentionally does NOT invent a
// cleaner rejection Python doesn't have -- doing so would make Go
// diverge from Python's actual (ugly, but not silent) runtime
// behavior for this combination, which is worse for dual-run parity
// than matching Python's own gap. THEME/SUBCATEGORY are NOT affected
// the same way: their non-investment mappings (investment_area/
// project_stream) ARE real columns on investment_metrics_daily, so an
// explicit useInvestment=false for those dimensions is a legitimate,
// different-semantics, successfully-executing query -- not a defect.
//
// The trap this matters for: `force_investment` in Python's
// `_get_context_params` wins whenever it is not None -- INCLUDING an
// explicit `False` -- so a client-sent `useInvestment: false` on a
// WORK_TYPE-dimensioned sankey/flowMatrix-AUTHOR-THEME-SUBCATEGORY
// request bypasses the dimension-based auto-routing
// (`investment_dims = {THEME, SUBCATEGORY, WORK_TYPE}`) that would
// otherwise have caught it. resolve_analytics's own use_investment
// resolution differs by operation: timeseries/breakdown always coerce
// via `bool(batch.use_investment)` (analytics.py:554, never leaves
// force_investment as None), while sankey/flowMatrix preserve `None`
// when both the per-item and batch flags are unset
// (`sk_req.use_investment if ... is not None else batch.use_investment`,
// analytics.py) -- meaning ONLY sankey/flowMatrix's auto-route can ever
// actually fire; timeseries/breakdown's force_investment is always a
// concrete bool and therefore NEVER auto-routes, so their WORK_TYPE gap
// is reachable through an unset OR explicit-false useInvestment alike.
// groupKeyNotNull is the health-path condition that keeps a NULL key out of a sankey node set. work_item_completion_daily
// stores a work item with no repository as a NULL repo_id: such a node had a value and no edge (the edges never kept a
// NULL key), and its share stays visible as the sankey's repoCoverage. The timeseries and the breakdown keep that share
// as their unassigned group keyed "". The investment path's keys are never NULL (dbColumn names its unassigned
// buckets), so it adds nothing there.
func groupKeyNotNull(dimCol string, useInvestment bool) string {
	if useInvestment {
		return ""
	}
	return "\n  AND " + dimCol + " IS NOT NULL"
}

// healthTeamColumn is the stored team column of the health path. work_item_completion_daily stores a work item with
// no owning team as an empty team_id (not Nullable).
const healthTeamColumn = "team_id"

// unassignedTeamKey is the one expression that names a team with no key: the empty string and NULL are the unassigned
// team, the token the investment path and the sankey coverage use.
func unassignedTeamKey(col string) string {
	return "ifNull(nullIf(" + col + ", ''), 'unassigned')"
}

// keyProjection is the SELECT expression of a group key. The health TEAM key names the empty team "unassigned" here
// and nowhere else: GROUP BY, ORDER BY, LIMIT and every filter keep the stored column (groupRef), so the groups kept at
// a cut, their order and the rows a scope selects are those of the stored key.
func keyProjection(dim Dimension, useInvestment bool, col string) string {
	if !useInvestment && dim == DimensionTeam && col == healthTeamColumn {
		return unassignedTeamKey(col)
	}
	return col
}

// groupRef is what GROUP BY and ORDER BY name for a key: the output alias, or the stored column when the projection
// renames it.
func groupRef(alias, projection, col string) string {
	if projection != col {
		return col
	}
	return alias
}

// storedTeamIDs maps a health-path team id of the request back to the stored key: "unassigned" selects the rows with
// the empty team_id.
func storedTeamIDs(ids []string) []string {
	for _, id := range ids {
		if id == "unassigned" {
			return append(append([]string(nil), ids...), "")
		}
	}
	return ids
}

func dbColumn(dim Dimension, useInvestment bool) (string, error) {
	if dim == DimensionAuthor {
		return "", newValidationError("dimension", string(dim),
			"author is not a supported breakdown/grouping dimension; "+
				"filter by who.developers or scope.level=developer instead "+
				"of grouping by author.")
	}
	if useInvestment {
		switch dim {
		case DimensionTeam:
			return unassignedTeamKey("ut.team_label"), nil
		case DimensionRepo:
			// Unassigned repo emits '' (NOT the bare 'unassigned'): the web
			// adapter renders an empty repo label as a distinct "Unassigned
			// repo" node. Emitting 'unassigned' collides with the TEAM
			// unassigned label at the ECharts node-name level and folds
			// TEAM->THEME->REPO into a cycle ("Sankey is a DAG" error).
			return "ifNull(nullIf(r.repo, ''), if(repo_id IS NULL, '', toString(repo_id)))", nil
		case DimensionWorkType:
			return "work_unit_type", nil
		case DimensionTheme:
			return "splitByChar('.', subcategory_kv.1)[1]", nil
		case DimensionSubcategory:
			return "subcategory_kv.1", nil
		}
	} else {
		switch dim {
		case DimensionTeam:
			return healthTeamColumn, nil
		case DimensionRepo:
			return "repo_id", nil
		case DimensionWorkType:
			return "work_item_type", nil
		case DimensionTheme, DimensionSubcategory:
			// CHAOS-9195: the legacy classifier's investment_area / project_stream are no
			// longer read; every caller resolves these dimensions to the canonical path.
			return "", fmt.Errorf("analytics: dbColumn: dimension %q is canonical-only (useInvestment path)", dim)
		}
	}
	return "", fmt.Errorf("analytics: dbColumn: unhandled dimension %q", dim)
}

// cycleTimeHoursOverRowsWithACompletion is the non-investment cycle time: the
// mean of cycle_p50_hours over the rows that have a completed item.
//
// A row of investment_metrics_daily with work_items_completed = 0 has no
// cycle time: its cycle_p50_hours is 0 because the column is not nullable,
// not because a cycle of 0 hours was measured. Such rows exist (the daily
// family writes a row of zeros for a key that lost its completion), and a
// plain AVG counts each one as a measured 0 and pulls the mean down. Missing
// is not zero, so the row is left out of the mean.
//
// The NULL branch, and not avgIf, is deliberate: avgIf over a group with no
// row that qualifies is NaN on a Float64 column, which no JSON encoder
// writes; the mean of no value over a Nullable column is NULL, which every
// caller scans into *float64 and serves as null (category 2 of the note
// on dbExpression, on purpose). A group with no completed item has no cycle time; it
// does not have a cycle time of 0.
//
// work_items_completed is the only sample count the row carries. It counts
// the completed items, not the items with a measured cycle: a row whose
// completed items all have no start time still has cycle_p50_hours = 0 and
// still counts.
const cycleTimeHoursOverRowsWithACompletion = "AVG(if(work_items_completed > 0, cycle_p50_hours, NULL))"

// dbExpression ports Measure.db_expression (sql/validate.py:101-171)
// exactly -- three overlapping mappings (investment-path base, the
// testops mapping, the feature-flag mapping) merged the same way Python's
// dict.update chain merges them (testops/ff entries only apply on the
// non-investment path, matching Python: the investment `mapping` dict
// never receives the testops_mapping/ff_mapping updates in the
// use_investment branch).
// CHAOS-4534 NaN-class note (see the PR's RISK-NOTES for the full
// enumeration): this function's outputs fall into three DISTINCT safety
// categories, not two -- conflating them is the mistake to avoid.
//  1. Non-nullable source column, no join that could inject NULL:
//     genuinely safe, verified against the ClickHouse DDL (e.g.
//     MeasurePipelineSuccessRate's `success_rate Float64`).
//  2. Nullable(Float64) source column: AT RISK -- an all-NULL group
//     NaNs (MeasurePipelineDurationP95/QueueTime,
//     MeasureTestSuiteDurationP95, MeasureCoverage*,
//     MeasureFlagFrictionDelta/ErrorRateDelta/ActivationRate).
//  3. Self-guarded by `.../NULLIF(SUM(...), 0)`: safe TODAY, but ONLY
//     because of the NULLIF -- MeasurePRReworkRatio below (its guard is
//     the `if(sum(...) = 0, NULL, ...)` of prrework.WindowRateSQL) and the
//     `useRepoAllocation` cycleTimeExpr/throughputExpr here are safe
//     SOLELY due to this guard, not their underlying column's
//     nullability. A future edit that "simplifies away" a NULLIF (e.g.
//     replacing `/ NULLIF(SUM(x), 0)` with a bare `/ SUM(x)`) silently
//     moves that measure into category 2 with NO DDL change to warn
//     anyone -- this comment is the only signal. Do not remove a
//     NULLIF from this file without re-running the CHAOS-4534
//     enumeration.
//
// The rate measures of the TestOps daily tables (pipeline success, failure and rerun; test pass, failure and flake;
// line coverage) are one rule: the rate of a group is the sum of its numerators over the sum of its denominators,
// never the AVG of the stored per-repository-day rates, which gives a repository of 10 runs the weight of one of
// 10,000 (CHAOS-13775). Each has a NULLIF, so a group with nothing to divide by is NULL, never 0 (category 3 above).
// The P95 durations and the queue time are pooled over the raw samples of the group (orgpooled.go), never a mean of
// the stored per-repository-day values. Branch coverage and coverage delta have no stored denominator and stay AVG.
func dbExpression(measure Measure, useInvestment, useRepoAllocation bool) (string, error) {
	if useInvestment {
		throughputExpr := "SUM(subcategory_kv.2)"
		cycleTimeExpr := "AVG(dateDiff('hour', from_ts, to_ts))" // safe: from_ts/to_ts are non-nullable DateTime64 (category 1)
		if useRepoAllocation {
			// category 3 -- safe ONLY via NULLIF, see doc comment above.
			throughputExpr = "SUM(subcategory_kv.2 * allocation_weight)"
			cycleTimeExpr = "SUM(dateDiff('hour', from_ts, to_ts) * allocation_weight) / NULLIF(SUM(allocation_weight), 0)"
		}
		switch measure {
		case MeasureCount, MeasureThroughput:
			return throughputExpr, nil
		case MeasureIssueSize:
			// CHAOS-9619 (D5999): each unit weighs its issue size, 1 when unsized; the source carries
			// unit_size_weight only when the context was sized for this measure (investmentContext.sizedFor).
			if useRepoAllocation {
				return "SUM(subcategory_kv.2 * allocation_weight * " + readers.UnitSizeWeightColumn + ")", nil
			}
			return "SUM(subcategory_kv.2 * " + readers.UnitSizeWeightColumn + ")", nil
		case MeasureChurnLOC:
			// CHAOS-9695 (D5999, D6014): lines of code are a health measure of delivery (the non-investment path
			// below), never an Investment measure: a request for it on the investment path is refused.
			return "", newValidationError("measure", string(measure), "measure %q is not an Investment measure: lines of code are not a measure of effort", measure)
		case MeasureCycleTimeHours:
			return cycleTimeExpr, nil
		default:
			return "", fmt.Errorf("analytics: dbExpression: measure %q has no investment-path mapping", measure)
		}
	}

	switch measure {
	case MeasureCount:
		return "SUM(work_items_completed)", nil
	case MeasureIssueSize:
		return "", newValidationError("measure", string(measure), "measure %q is an Investment measure: it needs a theme or subcategory dimension", measure)
	case MeasureChurnLOC:
		return "SUM(churn_loc)", nil
	case MeasurePRReworkRatio:
		// The ratio of the bucket's summed counts over REVIEWED pull requests
		// (package prrework), NULL when the bucket holds none: a pull request
		// with no review data says nothing about rework, and the stored ratio
		// of the old name counted it as "no rework". Self-guarded like
		// category 3: the expression is NULL, never a division by 0.
		return prrework.WindowRateSQL, nil
	case MeasureCycleTimeHours:
		return cycleTimeHoursOverRowsWithACompletion, nil
	case MeasureThroughput:
		return "SUM(work_items_completed)", nil
	case MeasurePipelineSuccessRate:
		return weightedRateSQL(pipelineSuccessTerms), nil
	case MeasurePipelineFailureRate:
		return weightedRateSQL(pipelineFailureTerms), nil
	case MeasurePipelineDurationP95:
		return pooledP95, nil // NULL for a group with no sample (orgpooled.go)
	case MeasurePipelineQueueTime:
		return pooledQueueMean, nil // NULL for a group with no sample (orgpooled.go)
	case MeasurePipelineRerunRate:
		return weightedRateSQL(pipelineRerunTerms), nil
	case MeasurePipelineCompletedRuns, MeasurePipelineCancelledRuns, MeasurePipelineSkippedRuns,
		MeasurePipelineUnfinishedRuns, MeasurePipelineUnfinishedStaleRuns:
		sum, _ := pipelineRunCountSum(measure)
		return sum, nil
	case MeasureTestPassRate:
		return weightedRateSQL(testPassTerms), nil
	case MeasureTestFailureRate:
		return weightedRateSQL(testFailureTerms), nil
	case MeasureTestFlakeRate:
		return weightedRateSQL(testFlakeTerms), nil
	case MeasureTestSuiteDurationP95:
		return pooledP95, nil // NULL for a group with no sample (orgpooled.go)
	case MeasureCoverageLinePct:
		return weightedRateSQL(coverageLineTerms), nil
	case MeasureCoverageBranchPct:
		return weightedRateSQL(coverageBranchTerms), nil
	case MeasureCoverageDeltaPct:
		return "AVG(coverage_delta_pct)", nil // AT RISK: Nullable(Float64) (category 2)
	case MeasureFlagFrictionDelta:
		return "AVG(release_user_friction_delta) * 100", nil // AT RISK: Nullable(Float64) (category 2)
	case MeasureFlagErrorRateDelta:
		return "AVG(release_error_rate_delta) * 100", nil // AT RISK: Nullable(Float64) (category 2)
	case MeasureFlagCoverageRatio:
		return "AVG(coverage_ratio) * 100", nil // safe: coverage_ratio is Float32 non-nullable (category 1)
	case MeasureFlagActivationRate:
		return "AVG(flag_activation_rate) * 100", nil // AT RISK: Nullable(Float64) (category 2)
	}
	return "", fmt.Errorf("analytics: dbExpression: unhandled measure %q", measure)
}

// measureSourceTable ports Measure.source_table (sql/validate.py:173-197):
// testops/feature-flag measures read a DIFFERENT daily table than the
// default investment_metrics_daily, applied via dedup_from in the
// compiler. Returns "" (Python: None) for every measure that stays on the
// default source.
func measureSourceTable(measure Measure) string {
	switch measure {
	case MeasurePipelineSuccessRate, MeasurePipelineFailureRate, MeasurePipelineDurationP95,
		MeasurePipelineQueueTime, MeasurePipelineRerunRate, MeasurePipelineCompletedRuns, MeasurePipelineCancelledRuns,
		MeasurePipelineSkippedRuns, MeasurePipelineUnfinishedRuns, MeasurePipelineUnfinishedStaleRuns:
		return "testops_pipeline_metrics_daily"
	case MeasureTestPassRate, MeasureTestFailureRate, MeasureTestFlakeRate, MeasureTestSuiteDurationP95:
		return "testops_test_metrics_daily"
	case MeasureCoverageLinePct, MeasureCoverageBranchPct, MeasureCoverageDeltaPct:
		return "testops_coverage_metrics_daily"
	case MeasureFlagFrictionDelta, MeasureFlagErrorRateDelta, MeasureFlagCoverageRatio, MeasureFlagActivationRate:
		return "release_impact_daily"
	case MeasurePRReworkRatio:
		return "repo_metrics_daily"
	}
	return ""
}

// dateTruncUnit ports BucketInterval.date_trunc_unit (sql/validate.py:211-214)
// -- an identity mapping (the enum value IS the ClickHouse date_trunc unit
// name), kept as a named function so a caller reads the same shape as the
// Python source rather than using the enum's string value directly.
func dateTruncUnit(interval BucketInterval) string { return string(interval) }

// rateTerms is a rate as its numerator and denominator over the stored rows of a group (SUM aggregates, so exactSums
// takes them in Decimal128 like every other measure).
type rateTerms struct{ numerator, denominator string }

// weightedRateSQL is the percent the terms give: NULL when the denominator is 0.
func weightedRateSQL(t rateTerms) string {
	return t.numerator + " / NULLIF(" + t.denominator + ", 0) * 100"
}

// The pipeline success and failure rates divide by the completed runs (succeeded or failed), so the two add up to 100;
// cancelled, skipped and unfinished runs are in neither, and a group with no completed run is NULL. The rerun rate
// stays over every run: the stored rerun rate is reruns / pipelines_count, so rerun_rate times pipelines_count is the
// rerun count and no column is added.
var (
	pipelineSuccessTerms = rateTerms{"SUM(success_count)", "SUM(success_count) + SUM(failure_count)"}
	pipelineFailureTerms = rateTerms{"SUM(failure_count)", "SUM(success_count) + SUM(failure_count)"}
	pipelineRerunTerms   = rateTerms{"SUM(rerun_rate * pipelines_count)", "SUM(pipelines_count)"}
)

// pipelineRunCountSum is the sum of a pipeline run count over the stored rows of a group; ok is false for every other
// measure. Completed runs are the succeeded and the failed runs. The skipped, unfinished and stale-unfinished counts are
// Nullable (migration 155): a row stored before the migration and not yet recomputed makes its whole group NULL, so a
// count is never 0 for runs that were not reported. The ORG series takes the same sum.
func pipelineRunCountSum(measure Measure) (sum string, ok bool) {
	switch measure {
	case MeasurePipelineCompletedRuns:
		return "SUM(success_count) + SUM(failure_count)", true
	case MeasurePipelineCancelledRuns:
		return "SUM(cancelled_count)", true
	case MeasurePipelineSkippedRuns:
		return reportedCountSum("skipped_count"), true
	case MeasurePipelineUnfinishedRuns:
		return reportedCountSum("unfinished_count"), true
	case MeasurePipelineUnfinishedStaleRuns:
		return reportedCountSum("unfinished_stale_count"), true
	}
	return "", false
}

func reportedCountSum(column string) string {
	return "if(countIf(" + column + " IS NULL) > 0, NULL, SUM(" + column + "))"
}

// The test pass and failure rates divide by the cases that passed or failed (failed_count holds failed and errored
// cases); skipped and quarantined cases are in neither side, so the two rates add up to 100.
var (
	testPassTerms    = rateTerms{"SUM(passed_count)", "SUM(passed_count) + SUM(failed_count)"}
	testFailureTerms = rateTerms{"SUM(failed_count)", "SUM(passed_count) + SUM(failed_count)"}
)

// A row stored without the flake counts (written before migration 129 and not yet recomputed) makes its whole group
// NULL, so a rate never covers a subset of the group's rows.
var testFlakeTerms = rateTerms{
	"if(countIf(flake_cases IS NULL OR distinct_cases IS NULL) > 0, NULL, SUM(flake_cases))",
	"SUM(distinct_cases)",
}

// Coverage counts only the rows that carry both line counts: a row with a percent but no counts, or with no lines,
// adds to neither side.
var coverageLineTerms = rateTerms{
	"SUM(if(" + coverageCounted + ", lines_covered, 0))",
	"SUM(if(" + coverageCounted + ", lines_total, 0))",
}

const coverageCounted = "lines_covered IS NOT NULL AND lines_total IS NOT NULL AND lines_total > 0"

// Branch coverage is the same rule over the stored branch counts: a row stored before the counts existed reads NULL and
// adds to neither side, so a group made only of such rows has no value.
var coverageBranchTerms = rateTerms{
	"SUM(if(" + coverageBranchCounted + ", branches_covered, 0))",
	"SUM(if(" + coverageBranchCounted + ", branches_total, 0))",
}

const coverageBranchCounted = "branches_covered IS NOT NULL AND branches_total IS NOT NULL AND branches_total > 0"
