package analytics

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graphqldate"
	"github.com/full-chaos/dev-health-ops/internal/storage/clickhouse/liverow"
)

// workItemCompletionDedupSource is the default non-investment source table for timeseries/breakdown: the completions
// of work_item_completion_daily (CHAOS-9264), deduped via argMax(col, computed_at) because the table is a plain
// MergeTree that does not self-merge duplicate (re)writes of the same natural key (CHAOS-2710). It replaces the
// reference's _INVESTMENT_METRICS_DAILY_DEDUP (compiler.py:63-79): same columns for the measures, no investment_area
// or project_stream (the rule classifier is gone), and one cycle p50 per (repository, team, day).
//
// The HAVING leaves out a key whose newest row is a retraction row (package liverow): the daily family writes a row
// of zeros over a key it no longer produces, for example the key of a retired team id. That row adds nothing to a
// sum, but it is a row to a count (sankey coverage) and a bucket to a team, repository or category dimension. A key
// with no measurement is not a bucket with a value of 0.
var workItemCompletionDedupSource = workItemCompletionNewestRows(
	"\n    HAVING "+liverow.NewestPredicate("work_item_completion_daily", ""),
	liverow.NewestValue("churn_loc", ""))

// workItemCompletionEveryNewestRow is the same source with the retraction rows kept: the text the frozen catalog
// golden pins. Only the catalog reads it (catalog.go), and only to order the ACTIVE teams it lists by a row count.
//
// The catalog counts rows per team and never reads churn_loc, so its source keeps the plain argMax text the golden pins.
var workItemCompletionEveryNewestRow = workItemCompletionNewestRows("", "argMax(churn_loc, computed_at)")

// churnNewest is the expression of the newest churn_loc of a key: churn_loc is Nullable (CHAOS-9920) and argMax skips
// a NULL newest row, so a reader of the value takes liverow.NewestValue.
func workItemCompletionNewestRows(having, churnNewest string) string {
	return `(
    SELECT
        org_id,
        day,
        repo_id,
        team_id,
        argMax(delivery_units, computed_at) AS delivery_units,
        argMax(work_items_completed, computed_at) AS work_items_completed,
        argMax(prs_merged, computed_at) AS prs_merged,
        ` + churnNewest + ` AS churn_loc,
        argMax(cycle_p50_hours, computed_at) AS cycle_p50_hours
    FROM work_item_completion_daily
    WHERE org_id = {org_id:String}
    GROUP BY org_id, day, repo_id, team_id` + having + `
) AS work_item_completion_daily`
}

// appendOnlyDailyNaturalKeys is the subset of clickhouse_dedup.py's
// _APPEND_ONLY_DAILY_KEYS registry this package's Measure.source_table()
// range can actually produce -- NOT a general port of the whole
// registry, which has entries this package never reads
// (dora_metrics_daily, file_metrics_daily, etc.). Scoped deliberately;
// extend it only if a new Measure routes to a new source table.
var appendOnlyDailyNaturalKeys = map[string][]string{
	"testops_pipeline_metrics_daily": {"org_id", "repo_id", "day"},
	"testops_test_metrics_daily":     {"org_id", "repo_id", "day"},
	"testops_coverage_metrics_daily": {"org_id", "repo_id", "day"},
	"repo_metrics_daily":             {"org_id", "repo_id", "day"},
	// release_impact_daily deliberately absent -- CHAOS-4536, confirmed
	// unregistered on the Python side too (clickhouse_dedup.py has no
	// entry for it, and it is not in RERUN_DEDUPED_DAILY_TABLES either:
	// plain MergeTree, 034_feature_flag_user_impact_tables.sql:99). This
	// port copies that gap faithfully -- see dedupFromMeasureSource's doc
	// comment. NOT a CHAOS-4506 fix site.
}

// dedupFromMeasureSource ports dedup_from (clickhouse_dedup.py:132-156)
// scoped to exactly the tables Measure.source_table (validate.go) can
// return -- Measure.source_table's tables are never in
// RERUN_DEDUPED_DAILY_TABLES (that set is {work_item_metrics_daily,
// work_item_user_metrics_daily}, neither of which any Measure in this
// package's scope reads), so the ReplacingMergeTree/FINAL branch of the
// real dedup_from never triggers here and is intentionally not
// reproduced. Returns (source SQL, FROM-clause alias).
//
// release_impact_daily returns the RAW table name, unwrapped -- Python's
// dedup_from falls through to `return table` for any table absent from
// both dedup registries, and this table is (CHAOS-4536). This is
// existing, still-live `main` behavior; hand-copied faithfully, not "fixed"
// here (root AGENTS.md's SQL-sourcing ruling: fix Python first, on `main`,
// THEN port -- this has not happened, so the port stays faithful to what
// ships today, undeduped).
func dedupFromMeasureSource(table string) (source string, alias string) {
	key, ok := appendOnlyDailyNaturalKeys[table]
	if !ok {
		return table, table
	}
	newest := fmt.Sprintf(`(
            SELECT *
            FROM %s
            ORDER BY computed_at DESC
            LIMIT 1 BY %s
        ) AS %s`, table, joinColumns(key), table)
	if !liverow.Registered(table) {
		return newest, table
	}
	// A key whose newest row retires it (package liverow) holds no measurement: the day reads as absent, never as a
	// sample of 0. The rule runs on the row LIMIT 1 BY kept; a filter before it would serve the older row.
	return fmt.Sprintf(`(
        SELECT * FROM %s
        WHERE %s
    ) AS %s`, newest, liverow.Predicate(table, ""), table), table
}

func joinColumns(cols []string) string {
	out := ""
	for i, c := range cols {
		if i > 0 {
			out += ", "
		}
		out += c
	}
	return out
}

// nonInvestmentSourceAndDateFilter resolves the FROM source + date
// predicate for a non-investment timeseries/breakdown query, applying
// Measure.source_table's testops/feature-flag override exactly like
// compile_timeseries/compile_breakdown do (compiler.py:325-328,369-372):
// the override REPLACES source_table and date_filter unconditionally
// once a measure routes to a non-default table, regardless of anything
// else about the request.
func nonInvestmentSourceAndDateFilter(measure Measure) (source, alias, dateFilter string) {
	if src, al, ok := pooledSource(measure); ok {
		return src, al, "day >= {start_date:Date} AND day < {end_date:Date}"
	}
	if table := measureSourceTable(measure); table != "" {
		src, al := dedupFromMeasureSource(table)
		return src, al, "day >= {start_date:Date} AND day < {end_date:Date}"
	}
	return workItemCompletionDedupSource, "work_item_completion_daily", "day >= {start_date:Date} AND day < {end_date:Date}"
}

// TimeseriesRequest is the Go port of compiler.py's TimeseriesRequest
// dataclass (compiler.py:82-91), restricted to the NON-INVESTMENT path
// (CHAOS-4506 scope split, orchestrator-approved: the investment-CTE
// path is a separate follow-up ticket). A request whose batch-level
// useInvestment resolves true is rejected explicitly by
// CompileTimeseries below -- never silently answered with
// non-investment numbers.
type TimeseriesRequest struct {
	Dimension Dimension
	Measure   Measure
	Interval  BucketInterval
	StartDate graphqldate.Date
	// EndDate is the EXCLUSIVE end of the window (windowEndExclusive): the day after the last day the request names.
	EndDate graphqldate.Date
}

func intervalFromInput(i model.BucketIntervalInput) (BucketInterval, error) {
	switch i {
	case model.BucketIntervalInputDay:
		return BucketIntervalDay, nil
	case model.BucketIntervalInputWeek:
		return BucketIntervalWeek, nil
	case model.BucketIntervalInputMonth:
		return BucketIntervalMonth, nil
	}
	return "", newValidationError("interval", string(i), "invalid interval: %q", i)
}

// TimeseriesRequestFromInput converts the GraphQL input, validating
// dimension/measure/interval like compile_timeseries's validate_*
// calls (compiler.py:309-311).
func TimeseriesRequestFromInput(input model.TimeseriesRequestInput) (TimeseriesRequest, error) {
	dim, err := dimensionFromInput(input.Dimension)
	if err != nil {
		return TimeseriesRequest{}, err
	}
	measure, err := measureFromInput(input.Measure)
	if err != nil {
		return TimeseriesRequest{}, err
	}
	interval, err := intervalFromInput(input.Interval)
	if err != nil {
		return TimeseriesRequest{}, err
	}
	if input.DateRange == nil {
		return TimeseriesRequest{}, newValidationError("dateRange", nil, "timeseries.dateRange is required")
	}
	start, end, err := dateRangeBounds(input.DateRange)
	if err != nil {
		return TimeseriesRequest{}, err
	}
	return TimeseriesRequest{
		Dimension: dim,
		Measure:   measure,
		Interval:  interval,
		StartDate: start,
		EndDate:   end,
	}, nil
}

// firstDateFilterToken ports templates.py's `date_col =
// date_filter.split(" ")[0]` (templates.py:41). The investment date filter
// (InvestmentWindowClause, CHAOS-9016) starts with work_unit_investments.to_ts,
// so the timeseries buckets a work unit by its END timestamp, the same stamp
// that puts it in exactly one window.
func firstDateFilterToken(dateFilter string) string {
	fields := strings.Fields(dateFilter)
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

// CompileTimeseries ports compile_timeseries (compiler.py:291-342,
// e9ea257ff) for BOTH the non-investment and investment (CHAOS-4538)
// paths. useInvestment is the resolved batch-level flag (analytics.py:554's
// `bool(batch.use_investment)`) -- BreakdownRequestInput/
// TimeseriesRequestInput carry no per-item override (schema.graphql;
// confirmed against model.TimeseriesRequestInput/BreakdownRequestInput,
// neither has a UseInvestment field), so this is threaded down from the
// batch by the caller, not read off req itself.
func CompileTimeseries(req TimeseriesRequest, orgID string, timeoutSeconds int, useInvestment bool, filters *model.FilterInput) (compiledQuery, error) {
	dimCol, err := dbColumn(req.Dimension, useInvestment)
	if err != nil {
		return compiledQuery{}, err
	}
	owner := newTestopsOwner(orgID, req.Measure, []Dimension{req.Dimension}, useInvestment, filters)
	dimCol = owner.column(req.Dimension, dimCol)
	dimOut := keyProjection(req.Dimension, useInvestment, dimCol)
	dimGroup := groupRef("dimension_value", dimOut, dimCol)

	fc, err := translateFilters(orgID, filters, useInvestment, owner.filterColumns(req.Measure, useInvestment))
	if err != nil {
		return compiledQuery{}, err
	}

	var source, alias, dateFilter, extraClauses, measureExpr string
	var contextBindings []clickhouse.Binding
	if useInvestment {
		ictx := investmentContextFor(orgID, []Dimension{req.Dimension}, false, needsRepoAllocation(filters), needsAuthorJoin(filters), teamScopeIDs(filters))
		ictx, err = ictx.sizedFor(req.Measure)
		if err != nil {
			return compiledQuery{}, err
		}
		source, alias, dateFilter, extraClauses = ictx.Source, ictx.Alias, ictx.DateFilter, ictx.ExtraClauses
		contextBindings = ictx.Bindings
		measureExpr, err = ictx.measure(req.Measure)
		if err != nil {
			return compiledQuery{}, err
		}
		// investment-path queries execute against org 70d529e0's live
		// membership state on every call -- RecordStaleInvestmentMembershipScope
		// is invoked by CompileTimeseries's caller (resolve.go's
		// resolveOneTimeseries) once the compiled query is about to
		// execute; see that call site's doc comment for why compile-time
		// is the wrong place (Python fires the telemetry query from
		// _query_investment_dicts, which wraps EXECUTION, not
		// compilation -- investment.py:175-181).
	} else {
		source, alias, dateFilter = nonInvestmentSourceAndDateFilter(req.Measure)
		extraClauses, contextBindings = owner.join, owner.bindings
		measureExpr, err = dbExpression(req.Measure, false, false)
		if err != nil {
			return compiledQuery{}, err
		}
	}
	if measureExpr, err = exactSums(measureExpr); err != nil {
		return compiledQuery{}, err
	}
	// Force a uniform Float64 result type. ClickHouse returns UInt64 for
	// the SUM()-based measures (COUNT, THROUGHPUT, CHURN_LOC) and Float64
	// for the AVG/ratio ones, and the native driver will NOT convert
	// between them at scan time -- it errors, exactly as
	// reviewedges.go:145 documents for UInt32. Coercing in SQL keeps ONE
	// scan type for every measure. Python does the same coercion one
	// layer later with `float(row["value"])`, so values are unchanged.
	measureExpr = "toFloat64(" + measureExpr + ")"

	dateCol := firstDateFilterToken(dateFilter)
	completeness := readsReportCompleteness(req.Measure)
	completenessSQL := ""
	if completeness {
		completenessSQL = reportCompletenessColumns
	}

	sql := fmt.Sprintf(`
SELECT
    date_trunc('%s', %s) AS bucket,
    %s AS dimension_value,
    %s AS value%s
FROM %s
%s
WHERE %s
  AND %s.org_id = {org_id:String}
%s
GROUP BY bucket, %s
ORDER BY bucket ASC, value DESC, %s ASC
%s
`, dateTruncUnit(req.Interval), dateCol, dimOut, measureExpr, completenessSQL, source, extraClauses, dateFilter, alias, fc.sql, dimGroup, dimGroup, statementSettings(source, timeoutSeconds))

	bindings := []clickhouse.Binding{
		{Name: "org_id", Value: orgID},
		{Name: "start_date", Value: dateBindingValue(req.StartDate.Time())},
		{Name: "end_date", Value: dateBindingValue(req.EndDate.Time())},
	}
	bindings = append(bindings, fc.bindings...)
	bindings = append(bindings, contextBindings...)

	return compiledQuery{sql: sql, bindings: bindings, completeness: completeness}, nil
}

// readsReportCompleteness reports whether a series of the measure reads the daily test rows, so the report completeness
// of a bucket rides in the statement of its value. TEST_SUITE_DURATION_P95 reads suite samples: its buckets take the
// completeness of a TEST_PASS_RATE read of the same series (attachReportCompleteness). The investment path refuses every
// TEST_* measure (dbExpression), so a compiled TEST_* read is always off it.
func readsReportCompleteness(measure Measure) bool {
	switch measure {
	case MeasureTestPassRate, MeasureTestFailureRate, MeasureTestFlakeRate:
		return true
	}
	return false
}

// reportCompletenessColumns are the report completeness of a bucket's live repository days of
// testops_test_metrics_daily, the rule of the stored-report note (jobs/report/testops_report_completeness.go) and of
// testopsTestWindow: the three run counts summed over the days that carry them, and the days with any NULL count (stored
// before the counts) counted as unmeasured, never as complete. Each repository day is one row of a group: the source keeps
// the newest live row of a key and the owner join one row per owning team. The aliases differ from the column names,
// which ClickHouse would resolve inside the aggregate.
const reportCompletenessColumns = `,
    toUInt64(ifNull(sum(report_runs), 0)) AS completeness_runs,
    toUInt64(ifNull(sum(partial_report_runs), 0)) AS completeness_partial_runs,
    toUInt64(ifNull(sum(unmarked_report_runs), 0)) AS completeness_unmarked_runs,
    toUInt64(countIf(report_runs IS NULL OR partial_report_runs IS NULL OR unmarked_report_runs IS NULL)) AS completeness_unmeasured_days`

// completenessScan holds the four completeness columns of a row.
type completenessScan struct{ runs, partial, unmarked, unmeasuredDays uint64 }

func (c *completenessScan) dest() []any {
	return []any{&c.runs, &c.partial, &c.unmarked, &c.unmeasuredDays}
}

func (c completenessScan) value() *model.TestOpsReportCompleteness {
	return &model.TestOpsReportCompleteness{
		ReportRuns: int(c.runs), PartialRuns: int(c.partial), UnmarkedRuns: int(c.unmarked), UnmeasuredDays: int(c.unmeasuredDays),
	}
}

// reportCompletenessReadMeasure is the measure whose series carries the completeness a pooled TEST_* series takes: the
// same dimension, owner join and filters over the daily test rows. A pooled bucket holds samples only of the live
// repository days of that table (testopspooled.LiveRepoDays), so each of its buckets has a bucket in that read.
func reportCompletenessReadMeasure(measure Measure) (Measure, bool) {
	if measure == MeasureTestSuiteDurationP95 {
		return MeasureTestPassRate, true
	}
	return "", false
}

// attachReportCompleteness sets each bucket of results to the completeness of the same series and day in from.
func attachReportCompleteness(results, from []model.TimeseriesResult) {
	type key struct {
		scope     model.TimeseriesScope
		dimension string
		day       string
	}
	known := map[key]*model.TestOpsReportCompleteness{}
	for _, series := range from {
		for _, bucket := range series.Buckets {
			known[key{series.Scope, series.DimensionValue, bucket.Date.String()}] = bucket.ReportCompleteness
		}
	}
	for i := range results {
		for j := range results[i].Buckets {
			bucket := &results[i].Buckets[j]
			bucket.ReportCompleteness = known[key{results[i].Scope, results[i].DimensionValue, bucket.Date.String()}]
		}
	}
}

// ExecuteTimeseries runs the compiled query and groups rows by
// dimension_value into TimeseriesResult, porting
// _execute_timeseries_query's grouping shape (analytics.py:334-383)
// exactly: one TimeseriesResult per distinct dimension_value observed,
// buckets appended in row-arrival order (the SQL's own `ORDER BY bucket
// ASC` already sorts them; Python does not re-sort after grouping,
// neither does this).
//
// The REPO series keyed "" is the unassigned group: the work items with no
// repository, which work_item_completion_daily stores with a NULL repo_id
// (workitemengine). It is ONE series whose buckets sum those rows; it is not
// left out, because no other field of the answer would show that share. A
// repository's key is its UUID text, never "", so the group cannot merge
// with a repository. "" names the unassigned repository on the investment
// path too (dbColumn).
//
// The value column is scanned into *float64, not float64 -- CHAOS-4657
// (chris 2026-08-31 04:18, Option B), the SAME shape and SAME product
// ruling CHAOS-4650 applied to breakdown.go's breakdownRow.Value; see
// that doc comment for the full mechanism writeup (verified against
// pinned clickhouse-go v2.48.0: Nullable.ScanRow only recognises **T
// for its NULL branch -- a bare *float64 destination never observes the
// NULL at all and silently keeps its zero-initialised 0.0). CompileTimeseries
// wraps every measure expression in toFloat64(...), which does NOT
// collapse a Nullable(Float64) source -- an all-NULL bucket (a
// dimension_value whose category-2 AT-RISK measure has no rows, or
// whose rows are all NULL, in that date bucket) still reaches the scan
// as SQL NULL. Scanning into *float64 preserves that as a nil pointer,
// and TimeseriesBucket.Value (models_gen.go, hand-edited to *float64
// the same way) carries it through so a nil marshals as a genuine JSON
// null the UI's empty state can render, instead of the literal 0 an
// "avg() over nothing" cannot be told apart from.
//
// EXPECTED DIVERGENCE, class = product-decision (CHAOS-4650 ruling,
// applied here verbatim): Python's timeseries builder collapses the
// same all-NULL case to 0.0 unchanged (root AGENTS.md GO-ONLY rule bars
// touching the Python GraphQL layer for this). Do not resolve this by
// reverting Go to Python's 0.0 collapse.
//
// REACHABILITY / CHAOS-4658 hazard, checked by mechanism, NOT assumed
// identical to breakdown.go's (2026-08-31 lane-4657 sweep): the batch
// `analytics.timeseries` field this function serves is NOT selected by
// EITHER investmentBreakdown or investmentFull (query_documents_investment.go's
// registeredInvestmentBreakdownDocument/registeredInvestmentFullDocument
// select only breakdowns/evidenceQuality*/sankey -- confirmed by
// reading both document literals). Its REAL web consumers are four
// DIFFERENT operations -- FeatureFlagTimeseries
// (web/src/lib/feature-flags/queries.ts) and TestOpsPipeline/
// TestOpsTest/TestOpsCoverage (web/src/lib/testops/queries.ts), all of
// which select `analytics.timeseries.buckets.value` and feed it straight
// into unguarded arithmetic (web/src/lib/feature-flags/fetchers.ts's
// mergeToSpark: `values.reduce((s, v) => s + v, 0) / values.length)` --
// no empty-state branch for a null bucket; JS's `+` coerces a null
// operand to 0, so a null would be silently averaged in as a measured
// zero, reproducing THIS SAME defect one layer up in the web client
// were it ever null on the wire). These four operations' documents are
// registered in query_route.go's digestByOperation map, so they are served
// from Go like any other registered document (the catalog switch). The
// SDL's TimeseriesBucket.value (and BreakdownItem.value) is nullable on
// both planes; the web client's mergeToSpark (or equivalent) still needs
// a real null-handling branch: they are already served.
func ExecuteTimeseries(ctx context.Context, client QueryClient, q compiledQuery, dimensionName, measureName string) ([]model.TimeseriesResult, error) {
	rows, err := client.Query(ctx, q.sql, q.bindings)
	if err != nil {
		return nil, fmt.Errorf("query: %w", err)
	}
	defer rows.Close()

	order := []string{}
	buckets := map[string][]model.TimeseriesBucket{}
	for rows.Next() {
		// Scan the DRIVER's type, convert after. graphqldate.Date has
		// no Scan method, so it is not an sql.Scanner and the native
		// Date.ScanRow rejects it outright -- every non-empty result
		// failed. Precedent: reviewedges.go:152.
		var bucketValue *time.Time
		var dimValueValue *string
		var value *float64 // nullable scan destination -- see this func's doc comment (CHAOS-4657)
		var completeness completenessScan
		dest := []any{&bucketValue, &dimValueValue, &value}
		if q.completeness {
			dest = append(dest, completeness.dest()...)
		}
		if scanErr := rows.Scan(dest...); scanErr != nil {
			return nil, fmt.Errorf("scan: %w", scanErr)
		}
		var bucketDay time.Time
		if bucketValue != nil {
			bucketDay = *bucketValue
		}
		var dimValue string
		if dimValueValue != nil {
			dimValue = *dimValueValue
		}
		bucket := graphqldate.New(bucketDay)
		if _, seen := buckets[dimValue]; !seen {
			order = append(order, dimValue)
		}
		point := model.TimeseriesBucket{Date: bucket, Value: value}
		if q.completeness {
			point.ReportCompleteness = completeness.value()
		}
		buckets[dimValue] = append(buckets[dimValue], point)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("rows: %w", err)
	}

	out := make([]model.TimeseriesResult, 0, len(order))
	for _, dimValue := range order {
		out = append(out, model.TimeseriesResult{
			Dimension:      dimensionName,
			DimensionValue: dimValue,
			Measure:        measureName,
			Scope:          model.TimeseriesScopeDimension,
			Buckets:        buckets[dimValue],
		})
	}
	return out, nil
}

// orgSeriesDimensionValue is the dimensionValue of the ORG result. A team or repository may carry the same text;
// scope, not this value, tells the two apart.
const orgSeriesDimensionValue = "org"

// orgRateTerms returns the numerator and denominator SQL of the rate measures that serve an org-level series, and the
// factor the ratio is scaled by (the dimension series serve a percent). ok is false for every other measure; the pooled
// measures (orgPooledTerms) serve an org-level series of their own.
//
// The org rate is the org's summed numerator over its summed denominator, never a mean of the dimension series
// (CHAOS-9736). TEST_FLAKE_RATE is the summed flake cases over the summed distinct case names (CHAOS-9737); a bucket
// with any row lacking the counts is unavailable.
//
// TEST_PASS_RATE and TEST_FAILURE_RATE are the summed passed (failed) cases over the summed passed and failed cases;
// PIPELINE_SUCCESS_RATE and PIPELINE_FAILURE_RATE are the summed successes (failures) over the summed completed runs
// (succeeded or failed); PIPELINE_RERUN_RATE is the summed reruns over the summed runs (CHAOS-13775).
// The same terms as the dimension series, so the ORG series and a team series differ only in the rows they cover.
//
// Coverage counts only the rows that carry both line counts: a row with a percent but no counts, or with no lines,
// adds to neither side.
func orgRateTerms(measure Measure) (numerator, denominator string, scale float64, ok bool) {
	switch measure {
	case MeasurePipelineSuccessRate:
		return pipelineSuccessTerms.numerator, pipelineSuccessTerms.denominator, 100, true
	case MeasurePipelineFailureRate:
		return pipelineFailureTerms.numerator, pipelineFailureTerms.denominator, 100, true
	case MeasurePipelineRerunRate:
		return pipelineRerunTerms.numerator, pipelineRerunTerms.denominator, 100, true
	case MeasureTestPassRate:
		return testPassTerms.numerator, testPassTerms.denominator, 100, true
	case MeasureTestFailureRate:
		return testFailureTerms.numerator, testFailureTerms.denominator, 100, true
	case MeasureCoverageLinePct:
		const counted = "lines_covered IS NOT NULL AND lines_total IS NOT NULL AND lines_total > 0"
		return "sumIf(lines_covered, " + counted + ")", "sumIf(lines_total, " + counted + ")", 100, true
	case MeasureTestFlakeRate:
		// All or nothing per bucket: one row without counts (written before migration 129 and not yet recomputed)
		// makes the whole bucket unavailable (NULL), so a rate never covers a subset of the org's rows.
		const uncounted = "(flake_cases IS NULL OR distinct_cases IS NULL)"
		return "if(countIf(" + uncounted + ") > 0, NULL, SUM(flake_cases))", "if(countIf(" + uncounted + ") > 0, NULL, SUM(distinct_cases))", 100, true
	}
	return "", "", 0, false
}

// CompileOrgTimeseries compiles the org-level series of a measure that has one: one row per bucket with the
// org's numerator and denominator (for a pooled measure, its value and its sample count; for a pipeline run count, its
// sum and 1). ok is false when the measure
// has no org series or the request is on the investment path. The request's own repository/team filters and date range
// apply; the dimension does not.
func CompileOrgTimeseries(req TimeseriesRequest, orgID string, timeoutSeconds int, investmentPath bool, filters *model.FilterInput) (q compiledQuery, ok bool, err error) {
	if investmentPath {
		return compiledQuery{}, false, nil
	}
	numerator, denominator, _, has := orgRateTerms(req.Measure)
	if !has {
		if numerator, denominator, has = orgPooledTerms(req.Measure); !has {
			if numerator, has = pipelineRunCountSum(req.Measure); !has {
				return compiledQuery{}, false, nil
			}
			denominator = "1"
		}
		if numerator, err = exactSums(numerator); err != nil {
			return compiledQuery{}, false, err
		}
	}
	fc, err := translateFilters(orgID, filters, false, testopsOwner{}.filterColumns(req.Measure, false))
	if err != nil {
		return compiledQuery{}, false, err
	}
	source, alias, dateFilter := nonInvestmentSourceAndDateFilter(req.Measure)
	completeness := readsReportCompleteness(req.Measure)
	completenessSQL := ""
	if completeness {
		completenessSQL = reportCompletenessColumns
	}
	sql := fmt.Sprintf(`
SELECT
    date_trunc('%s', %s) AS bucket,
    toFloat64(%s) AS numerator,
    toFloat64(%s) AS denominator%s
FROM %s
WHERE %s
  AND %s.org_id = {org_id:String}
%s
GROUP BY bucket
ORDER BY bucket ASC
%s
`, dateTruncUnit(req.Interval), firstDateFilterToken(dateFilter), numerator, denominator, completenessSQL, source, dateFilter, alias, fc.sql, statementSettings(source, timeoutSeconds))
	bindings := []clickhouse.Binding{
		{Name: "org_id", Value: orgID},
		{Name: "start_date", Value: dateBindingValue(req.StartDate.Time())},
		{Name: "end_date", Value: dateBindingValue(req.EndDate.Time())},
	}
	bindings = append(bindings, fc.bindings...)
	return compiledQuery{sql: sql, bindings: bindings, completeness: completeness}, true, nil
}

// orgMeasureLabel is a fixed label for the log line, so no request text reaches the log.
func orgMeasureLabel(measure Measure) string {
	switch measure {
	case MeasureCoverageLinePct:
		return "coverage_line_pct"
	case MeasureTestFlakeRate:
		return "test_flake_rate"
	case MeasurePipelineFailureRate:
		return "pipeline_failure_rate"
	case MeasurePipelineRerunRate:
		return "pipeline_rerun_rate"
	case MeasureTestPassRate:
		return "test_pass_rate"
	case MeasureTestFailureRate:
		return "test_failure_rate"
	case MeasurePipelineDurationP95:
		return "pipeline_duration_p95"
	case MeasurePipelineQueueTime:
		return "pipeline_queue_time"
	case MeasureTestSuiteDurationP95:
		return "test_suite_duration_p95"
	case MeasurePipelineCompletedRuns, MeasurePipelineCancelledRuns, MeasurePipelineSkippedRuns,
		MeasurePipelineUnfinishedRuns, MeasurePipelineUnfinishedStaleRuns:
		return string(measure)
	}
	return "pipeline_success_rate"
}

// ExecuteOrgTimeseries runs the compiled org query into the one ORG result. A bucket with no denominator (no
// stored count, or a sum of 0) has a nil value, never a 0: no measurement is not a rate of 0. A pooled measure's
// bucket is its value when it holds a sample, nil otherwise. A pipeline run count's bucket is its sum: nil when a row
// of the bucket was stored without the count, and a stored 0 stays 0.
func ExecuteOrgTimeseries(ctx context.Context, client QueryClient, q compiledQuery, dimensionName, measureName string, measure Measure) (model.TimeseriesResult, error) {
	_, _, scale, _ := orgRateTerms(measure)
	_, _, pooled := orgPooledTerms(measure)
	_, counted := pipelineRunCountSum(measure)
	rows, err := client.Query(ctx, q.sql, q.bindings)
	if err != nil {
		return model.TimeseriesResult{}, fmt.Errorf("query: %w", err)
	}
	defer rows.Close()

	buckets := []model.TimeseriesBucket{}
	for rows.Next() {
		var bucketValue *time.Time
		var num, den *float64
		var completeness completenessScan
		dest := []any{&bucketValue, &num, &den}
		if q.completeness {
			dest = append(dest, completeness.dest()...)
		}
		if scanErr := rows.Scan(dest...); scanErr != nil {
			return model.TimeseriesResult{}, fmt.Errorf("scan: %w", scanErr)
		}
		var bucketDay time.Time
		if bucketValue != nil {
			bucketDay = *bucketValue
		}
		var value *float64
		switch {
		case counted && num != nil:
			v := *num
			value = &v
		case pooled && num != nil && den != nil && *den > 0:
			v := *num
			value = &v
		case !pooled && num != nil && den != nil && *den > 0:
			v := *num / *den * scale
			value = &v
		}
		slog.DebugContext(ctx, "analytics: org series point",
			"measure", orgMeasureLabel(measure), "bucket", bucketDay.Format("2006-01-02"),
			"numerator", num, "denominator", den, "has_value", value != nil)
		point := model.TimeseriesBucket{Date: graphqldate.New(bucketDay), Value: value}
		if q.completeness {
			point.ReportCompleteness = completeness.value()
		}
		buckets = append(buckets, point)
	}
	if err := rows.Err(); err != nil {
		return model.TimeseriesResult{}, fmt.Errorf("rows: %w", err)
	}
	return model.TimeseriesResult{
		Dimension:      dimensionName,
		DimensionValue: orgSeriesDimensionValue,
		Measure:        measureName,
		Scope:          model.TimeseriesScopeOrg,
		Buckets:        buckets,
	}, nil
}
