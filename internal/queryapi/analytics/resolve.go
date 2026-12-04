// Package analytics: this file is the top-level port of resolve_analytics
// (analytics.py:488-981), the batch `analytics` GraphQL root -- the
// operation this whole package exists for. See the package doc comment
// (validate.go) for the CHAOS-4506/CHAOS-4538 scope split this port
// observes: NON-INVESTMENT ONLY. Every operation that resolves
// useInvestment=true (or, per validate.go's dbColumn doc comment, a
// dimension the compiler cannot serve without it) is rejected loudly by
// the Compile* functions this orchestrator calls -- never silently
// answered with wrong data.
//
// FOUR PHASES, not one flat gather -- this is the fan-out shape the
// ticket asks to be preserved, not flattened (see the PR's design notes
// for the full reasoning, cited to analytics.py line numbers):
//
//	Phase 0 (repo-filter resolution, analytics.py:555-557): ONE sequential
//	  query. FATAL on error (no try/except on the Python side).
//	Phase 1 (timeseries+breakdowns, analytics.py:584-617): every request
//	  runs CONCURRENTLY (asyncio.gather(..., return_exceptions=True) --
//	  no cancellation on first failure), but the error that surfaces is
//	  NOT whichever fails first in wall-clock time -- Python scans
//	  timeseries results by INDEX, then breakdown results by INDEX, and
//	  raises the first Exception it meets. FATAL.
//	Phase 2 (sankey, analytics.py:622-931, if requested): sequential AFTER
//	  phase 1. compile_sankey (incl. validate_sankey_path/measure) is
//	  FATAL. Python caught the ClickHouse execution step and answered an
//	  empty SankeyResult; this port returns that failure as an error
//	  (CHAOS-8186, a declared divergence: see resolveSankey).
//	Phase 3 (flowMatrix, analytics.py:935-963, if requested): sequential
//	  AFTER phase 2. Compile is fatal; a failed execute degrades to an empty
//	  result that carries degradedReason (CHAOS-7092).
//	Phase 4 (evidence quality stats, analytics.py:965-981): entirely
//	  investment-path (CHAOS-4538/CHAOS-4723). PORTED as of CHAOS-4723 --
//	  gated on useInvestment via resolveEvidenceQualityStats
//	  (investmentquality.go), mirroring _resolve_evidence_quality_stats's
//	  own gate (analytics.py:217-218, `if not bool(batch.use_investment):
//	  return None`) EXACTLY: that gate returns None when use_investment is
//	  FALSE, i.e. it PASSES (populates real data) when useInvestment is
//	  true -- the web client's default. CHAOS-4723's root cause was this
//	  file's OWN prior doc comment misreading that gate as "always nil on
//	  this port's scope" and hardcoding both fields to nil unconditionally
//	  regardless of useInvestment; see investmentquality.go for the real
//	  port of fetch_investment_quality_stats (investment.py:1008-1079,
//	  `FROM latest_work_unit_investments`). NOT wrapped in a try/except on
//	  the Python side (analytics.py:965-967, unlike sankey/flowMatrix's
//	  swallow-to-empty) -- a query failure here is FATAL, matching this
//	  port's existing fatal-by-default error handling.
package analytics

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graphqljson"
)

// Resolve is the Go port of resolve_analytics (analytics.py:488-981).
//
// `SankeyResult.Coverage` IS NOW PORTED -- see sankeycoverage.go, which
// ports the Python coverage computation (analytics.py:658-907) including
// its investment/non-investment branching, its own filter construction
// and its degrade-to-nil try/except. It previously returned an
// unconditional nil, which reached users as "Not reported" on the
// Allocation coverage tiles while Python showed real values.
// `SankeyCoverage` is still nullable in the schema
// (`coverage: SankeyCoverage`, no `!`), so nil remains a valid
// honestly-degraded value for a genuine query failure -- it is no longer
// the only value this port can produce.
//
// Breakdown item LABEL RESOLUTION (the A7/A8 display-name framework) is
// ported for the repo and team dimensions -- see breakdown.go's
// ExecuteBreakdown doc comment.
func Resolve(ctx context.Context, client QueryClient, orgID string, batch model.AnalyticsRequestInput) (*model.AnalyticsResult, error) {
	return ResolveSelected(ctx, client, orgID, batch, EverythingSelected())
}

// Selection says which parts of the answer the operation asked for. A part
// that has its OWN ClickHouse statement and that the operation did not select
// is not computed: its field of the result is left at its zero value, which
// the GraphQL layer never serializes for a field that is not in the selection.
//
// It holds only the parts that cost a statement of their own and that an
// operation can leave out while it asks for the rest of the batch:
//
//   - the breakdowns (one statement for each breakdown of the batch). A batch
//     can hold a breakdown only to give its window to the evidence quality
//     parts; when the operation does not select `breakdowns`, each breakdown
//     is still validated and compiled (a wrong one is an error as before) and
//     its statement is not sent.
//   - the evidence quality stats (one statement for an investment batch whose
//     first breakdown or timeseries gives a window).
//     evidenceQualityDistribution is the band counts of the same statement,
//     so either field selects it.
//   - the evidence quality by group (one statement, when the batch names a
//     group).
//   - the coverage of a sankey (one statement beside the grouped sankey).
//   - the flow of a sankey (nodes and edges: the grouped sankey statement and
//     its telemetry probes). An operation that selects only the coverage of a
//     sankey does not send them.
//
// The zero value selects nothing. A caller that does not know the selection
// uses EverythingSelected.
type Selection struct {
	Breakdowns             bool
	EvidenceQualityStats   bool
	EvidenceQualityByGroup bool
	SankeyCoverage         bool
	SankeyFlow             bool
	// TimeseriesScope: the operation selects timeseries.scope, so it can tell the org series from a dimension series.
	// An operation that does not select it is served the dimension series only (CHAOS-9736).
	TimeseriesScope bool
	// FilterEmptyReason: the operation selects filterEmptyReason. Its one statement (the team ownership count) is
	// sent only then, and only for a batch with a team scope (CHAOS-13868).
	FilterEmptyReason bool
}

// EverythingSelected is the selection of a caller that reads every part.
func EverythingSelected() Selection {
	return Selection{Breakdowns: true, EvidenceQualityStats: true, EvidenceQualityByGroup: true, SankeyCoverage: true, SankeyFlow: true, TimeseriesScope: true, FilterEmptyReason: true}
}

// ResolveSelected is Resolve for an operation whose selection is known: the
// statements of a part the operation did not select are not sent.
func ResolveSelected(ctx context.Context, client QueryClient, orgID string, batch model.AnalyticsRequestInput, selected Selection) (*model.AnalyticsResult, error) {
	return resolveSelected(ctx, client, orgID, batch, selected, nil)
}

// resolveSelected is ResolveSelected with readEnded, the way a read of the
// batch learns the context state at the moment it ended (nil: ctx.Err()); a
// test sets it to order two concurrent reads.
func resolveSelected(ctx context.Context, client QueryClient, orgID string, batch model.AnalyticsRequestInput, selected Selection, readEnded func(context.Context) error) (*model.AnalyticsResult, error) {
	if readEnded == nil {
		readEnded = func(ctx context.Context) error { return ctx.Err() }
	}
	if err := validateSubRequestCount(len(batch.Timeseries), len(batch.Breakdowns), batch.Sankey != nil, batch.FlowMatrix != nil); err != nil {
		return nil, err
	}

	for i, ts := range batch.Timeseries {
		if ts.DateRange == nil {
			return nil, newValidationError("dateRange", nil, "timeseries[%d].dateRange is required", i)
		}
		if err := validateDateRange(ts.DateRange.StartDate, ts.DateRange.EndDate); err != nil {
			return nil, err
		}
		interval, err := intervalFromInput(ts.Interval)
		if err != nil {
			return nil, err
		}
		if err := validateBuckets(ts.DateRange.StartDate, ts.DateRange.EndDate, interval); err != nil {
			return nil, err
		}
	}
	for i, bd := range batch.Breakdowns {
		if bd.DateRange == nil {
			return nil, newValidationError("dateRange", nil, "breakdowns[%d].dateRange is required", i)
		}
		if err := validateDateRange(bd.DateRange.StartDate, bd.DateRange.EndDate); err != nil {
			return nil, err
		}
		if err := validateTopN(bd.TopN); err != nil {
			return nil, err
		}
	}
	if batch.Sankey != nil {
		if batch.Sankey.DateRange == nil {
			return nil, newValidationError("dateRange", nil, "sankey.dateRange is required")
		}
		if err := validateDateRange(batch.Sankey.DateRange.StartDate, batch.Sankey.DateRange.EndDate); err != nil {
			return nil, err
		}
		if err := validateSankeyLimits(batch.Sankey.MaxNodes, batch.Sankey.MaxEdges); err != nil {
			return nil, err
		}
	}
	if batch.FlowMatrix != nil {
		if batch.FlowMatrix.DateRange == nil {
			return nil, newValidationError("dateRange", nil, "flowMatrix.dateRange is required")
		}
		if err := validateDateRange(batch.FlowMatrix.DateRange.StartDate, batch.FlowMatrix.DateRange.EndDate); err != nil {
			return nil, err
		}
		if err := validateSankeyLimits(batch.FlowMatrix.MaxNodes, batch.FlowMatrix.MaxEdges); err != nil {
			return nil, err
		}
	}

	// One request, one clock: every dateRange of the batch is read at the same instant of UTC, so a request that crosses
	// midnight reads one window in all its parts (CHAOS-10118).
	batch = snapshotWindows(batch)

	// batch-level useInvestment resolution: timeseries/breakdown ALWAYS
	// coerce to a concrete bool (analytics.py:554 `bool(batch.use_investment)`,
	// None -> false) -- never left as None, which is exactly why their
	// dimension-based auto-route can never fire (validate.go's dbColumn
	// doc comment, CHAOS-4538).
	useInvestment := batch.UseInvestment != nil && *batch.UseInvestment

	// Phase 0: repo-filter resolution. FATAL on error.
	resolvedFilters, err := ResolveAnalyticsRepoFilters(ctx, client, orgID, batch.Filters)
	if err != nil {
		return nil, fmt.Errorf("analytics: repo filter resolution: %w", markedIfClientCancel(ctx, err, "repo_filter", "org_id", orgID))
	}

	// Phase 1: timeseries + breakdowns, concurrent, index-ordered first
	// error (NOT first-in-wall-clock-time -- see package doc comment).
	type tsOutcome struct {
		result []model.TimeseriesResult
		err    error
		ended  error
	}
	type bdOutcome struct {
		result model.BreakdownResult
		err    error
		ended  error
	}
	tsOutcomes := make([]tsOutcome, len(batch.Timeseries))
	bdOutcomes := make([]bdOutcome, len(batch.Breakdowns))

	var wg sync.WaitGroup
	wg.Add(len(batch.Timeseries) + len(batch.Breakdowns))
	for i, input := range batch.Timeseries {
		go func(i int, input model.TimeseriesRequestInput) {
			defer wg.Done()
			tsOutcomes[i].result, tsOutcomes[i].err = resolveOneTimeseries(ctx, client, orgID, input, useInvestment, resolvedFilters, selected.TimeseriesScope)
			tsOutcomes[i].ended = readEnded(ctx)
		}(i, input)
	}
	for i, input := range batch.Breakdowns {
		go func(i int, input model.BreakdownRequestInput) {
			defer wg.Done()
			bdOutcomes[i].result, bdOutcomes[i].err = resolveOneBreakdown(ctx, client, orgID, input, useInvestment, resolvedFilters, selected.Breakdowns)
			bdOutcomes[i].ended = readEnded(ctx)
		}(i, input)
	}
	wg.Wait()

	// Index-ordered first-error scan: ALL of timeseries before ANY of
	// breakdowns, regardless of which index actually failed or when
	// (analytics.py:597-617's two separate enumerate loops).
	// Every statement the client's cancel ended is reported here, not only
	// the one whose error is returned; the mark keeps the GraphQL presenter
	// from reporting it again (graphql_error_presenter.go).
	for i := range tsOutcomes {
		if tsOutcomes[i].err != nil {
			tsOutcomes[i].err = markedIfClientCancelAt(ctx, tsOutcomes[i].ended, tsOutcomes[i].err, "timeseries", "org_id", orgID, "index", i)
		}
	}
	for i := range bdOutcomes {
		if bdOutcomes[i].err != nil {
			bdOutcomes[i].err = markedIfClientCancelAt(ctx, bdOutcomes[i].ended, bdOutcomes[i].err, "breakdown", "org_id", orgID, "index", i)
		}
	}
	for i, o := range tsOutcomes {
		if o.err != nil {
			return nil, fmt.Errorf("analytics: timeseries[%d]: %w", i, o.err)
		}
	}
	for i, o := range bdOutcomes {
		if o.err != nil {
			return nil, fmt.Errorf("analytics: breakdown[%d]: %w", i, o.err)
		}
	}

	var timeseriesResults []model.TimeseriesResult
	for _, o := range tsOutcomes {
		timeseriesResults = append(timeseriesResults, o.result...)
	}
	breakdownResults := make([]model.BreakdownResult, 0, len(bdOutcomes))
	for _, o := range bdOutcomes {
		breakdownResults = append(breakdownResults, o.result)
	}

	// Phase 2: sankey, sequential after phase 1. Compile is FATAL, and so
	// is a failed execute (CHAOS-8186).
	var sankeyResult *model.SankeyResult
	if batch.Sankey != nil {
		result, err := resolveSankey(ctx, client, orgID, *batch.Sankey, batch.UseInvestment, resolvedFilters, selected.SankeyCoverage, selected.SankeyFlow)
		if err != nil {
			return nil, fmt.Errorf("analytics: sankey: %w", err)
		}
		sankeyResult = result
	}

	// Phase 3: flowMatrix, sequential after phase 2 (NOT concurrent with
	// it). Compile is FATAL; a failed execute degrades to an empty result
	// with degradedReason set.
	var flowMatrixResult *model.FlowMatrixResult
	if batch.FlowMatrix != nil {
		result, err := resolveFlowMatrix(ctx, client, orgID, *batch.FlowMatrix, batch.UseInvestment, resolvedFilters)
		if err != nil {
			return nil, fmt.Errorf("analytics: flowMatrix: %w", err)
		}
		flowMatrixResult = result
	}

	// Phase 4: evidence quality stats -- entirely investment-path
	// (CHAOS-4538/CHAOS-4723), gated on useInvestment. FATAL on error,
	// no swallow (see this file's package doc comment).
	//
	// Each of the two is its own statement and is sent only for an operation
	// that selected it (Selection).
	// A THEME / SUBCATEGORY request anywhere in the batch is upgraded to the
	// canonical path per request (CHAOS-9195); the evidence-quality reads open
	// with it, also against an explicit useInvestment=false.
	qualityInvestment := useInvestment || batchHasCanonicalOnlyDimension(batch)
	var evidenceQualityStats *model.EvidenceQualityStats
	if selected.EvidenceQualityStats {
		stats, err := resolveEvidenceQualityStats(ctx, client, orgID, batch, qualityInvestment, resolvedFilters)
		if err != nil {
			return nil, fmt.Errorf("analytics: evidenceQualityStats: %w", markedIfClientCancel(ctx, err, "evidence_quality_stats", "org_id", orgID))
		}
		evidenceQualityStats = stats
	}
	// The groups: the batch's group dimension is validated in every case; the
	// statement is sent only when the groups are selected.
	evidenceQualityByGroup, err := resolveEvidenceQualityByGroup(ctx, client, orgID, batch, qualityInvestment, resolvedFilters, selected.EvidenceQualityByGroup)
	if err != nil {
		return nil, fmt.Errorf("analytics: evidenceQualityByGroup: %w", markedIfClientCancel(ctx, err, "evidence_quality_by_group", "org_id", orgID))
	}
	// analytics.py:970-973: evidence_quality_distribution is literally
	// evidence_quality_stats.band_counts, reused, never recomputed --
	// preserve that aliasing here (same JSON bytes on both fields) rather
	// than deriving it independently.
	var evidenceQualityDistribution graphqljson.JSON
	if evidenceQualityStats != nil {
		evidenceQualityDistribution = evidenceQualityStats.BandCounts
	}

	filterEmptyReason, err := resolveFilterEmptyReason(ctx, client, orgID, batch, useInvestment, selected.FilterEmptyReason)
	if err != nil {
		return nil, fmt.Errorf("analytics: filterEmptyReason: %w", markedIfClientCancel(ctx, err, "filter_empty_reason", "org_id", orgID))
	}

	return &model.AnalyticsResult{
		FilterEmptyReason:           filterEmptyReason,
		Timeseries:                  timeseriesResults,
		Breakdowns:                  breakdownResults,
		Sankey:                      sankeyResult,
		FlowMatrix:                  flowMatrixResult,
		EvidenceQualityDistribution: evidenceQualityDistribution,
		EvidenceQualityStats:        evidenceQualityStats,
		EvidenceQualityByGroup:      evidenceQualityByGroup,
	}, nil
}

func resolveOneTimeseries(ctx context.Context, client QueryClient, orgID string, input model.TimeseriesRequestInput, useInvestment bool, filters *model.FilterInput, withOrgSeries bool) ([]model.TimeseriesResult, error) {
	req, err := TimeseriesRequestFromInput(input)
	if err != nil {
		return nil, err
	}
	useInvestment = useInvestment || canonicalOnlyDimension(req.Dimension)
	q, err := CompileTimeseries(req, orgID, queryTimeoutSecs, useInvestment, filters)
	if err != nil {
		return nil, err
	}
	if useInvestment {
		// Ports _query_investment_dicts (investment.py:175-181): EVERY
		// investment query fires the stale-membership-scope telemetry
		// check immediately before its own real query, not at compile
		// time (a compile-only caller, e.g. a future dry-run/EXPLAIN
		// path, should not pay for or emit this signal). Swallowed
		// internally on its own fetch error -- see
		// RecordStaleInvestmentMembershipScope's doc comment.
		RecordStaleInvestmentMembershipScope(ctx, client, orgID, queryTimeoutSecs)
		// CHAOS-4759 transition guard: bounded-cooldown check, see
		// RecordArgMaxNullTransitionGuard's doc comment.
		RecordArgMaxNullTransitionGuard(ctx, client, orgID, queryTimeoutSecs)
		// CHAOS-4773 (codex round-1 finding): this path compiles the
		// same repos join investmentContextFor's REPO branch does --
		// wire the same telemetry resolveSankey/resolveSankeyCoverage
		// carry, not just the Sankey/coverage surfaces.
		if req.Dimension == DimensionRepo {
			RecordInvestmentRepoJoinDedupCollisions(ctx, client, orgID)
		}
	}
	results, err := ExecuteTimeseries(ctx, client, q, string(input.Dimension), string(input.Measure))
	if err != nil {
		return nil, pooledReadRefusal(ctx, orgID, req.Measure, err)
	}
	if withOrgSeries {
		orgQ, hasOrg, err := CompileOrgTimeseries(req, orgID, queryTimeoutSecs, useInvestment, filters)
		if err != nil {
			return nil, err
		}
		if hasOrg {
			orgResult, err := ExecuteOrgTimeseries(ctx, client, orgQ, string(input.Dimension), string(input.Measure), req.Measure)
			if err != nil {
				return nil, fmt.Errorf("org series: %w", pooledReadRefusal(ctx, orgID, req.Measure, err))
			}
			results = append(results, orgResult)
		}
	}
	if err := readPooledReportCompleteness(ctx, client, orgID, req, filters, withOrgSeries, results); err != nil {
		return nil, err
	}
	return results, nil
}

// readPooledReportCompleteness gives the buckets of a pooled TEST_* series the report completeness of the daily test rows
// of the same series (reportCompletenessReadMeasure), off the investment path like every compiled TEST_* read. A failed
// read fails the series: a bucket never reads as complete because its completeness could not be read.
func readPooledReportCompleteness(ctx context.Context, client QueryClient, orgID string, req TimeseriesRequest, filters *model.FilterInput, withOrgSeries bool, results []model.TimeseriesResult) error {
	measure, ok := reportCompletenessReadMeasure(req.Measure)
	if !ok {
		return nil
	}
	dailyReq := req
	dailyReq.Measure = measure
	q, err := CompileTimeseries(dailyReq, orgID, queryTimeoutSecs, false, filters)
	if err != nil {
		return err
	}
	from, err := ExecuteTimeseries(ctx, client, q, "", "")
	if err != nil {
		return fmt.Errorf("report completeness: %w", err)
	}
	if withOrgSeries {
		orgQ, hasOrg, err := CompileOrgTimeseries(dailyReq, orgID, queryTimeoutSecs, false, filters)
		if err != nil {
			return err
		}
		if hasOrg {
			orgFrom, err := ExecuteOrgTimeseries(ctx, client, orgQ, "", "", measure)
			if err != nil {
				return fmt.Errorf("org report completeness: %w", err)
			}
			from = append(from, orgFrom)
		}
	}
	attachReportCompleteness(results, from)
	return nil
}

func resolveOneBreakdown(ctx context.Context, client QueryClient, orgID string, input model.BreakdownRequestInput, useInvestment bool, filters *model.FilterInput, selected bool) (model.BreakdownResult, error) {
	req, err := BreakdownRequestFromInput(input)
	if err != nil {
		return model.BreakdownResult{}, err
	}
	useInvestment = useInvestment || canonicalOnlyDimension(req.Dimension)
	q, err := CompileBreakdown(req, orgID, queryTimeoutSecs, useInvestment, filters)
	if err != nil {
		return model.BreakdownResult{}, err
	}
	if !selected {
		// Validated and compiled, so a wrong breakdown is the error it was;
		// nobody reads the rows, so no statement is sent.
		return model.BreakdownResult{}, nil
	}
	if useInvestment {
		// See resolveOneTimeseries's identical call for the reasoning.
		RecordStaleInvestmentMembershipScope(ctx, client, orgID, queryTimeoutSecs)
		RecordArgMaxNullTransitionGuard(ctx, client, orgID, queryTimeoutSecs)
		if req.Dimension == DimensionRepo {
			RecordInvestmentRepoJoinDedupCollisions(ctx, client, orgID)
		}
	}
	result, err := ExecuteBreakdown(ctx, client, orgID, q, string(input.Dimension), string(input.Measure))
	if err != nil {
		return result, pooledReadRefusal(ctx, orgID, req.Measure, err)
	}
	if err := readPooledBreakdownCompleteness(ctx, client, orgID, req, filters, &result); err != nil {
		return model.BreakdownResult{}, err
	}
	return result, nil
}

// readPooledBreakdownCompleteness gives the items of a pooled TEST_* breakdown the report completeness of the daily test
// rows of the same keys (reportCompletenessReadMeasure, read with exactly the served keys, so no topN cut), off the
// investment path like every compiled TEST_* read. A failed read fails the breakdown: an item never reads as complete
// because its completeness could not be read.
func readPooledBreakdownCompleteness(ctx context.Context, client QueryClient, orgID string, req BreakdownRequest, filters *model.FilterInput, result *model.BreakdownResult) error {
	measure, ok := reportCompletenessReadMeasure(req.Measure)
	if !ok || len(result.Items) == 0 {
		return nil
	}
	dailyReq := req
	dailyReq.Measure = measure
	dailyReq.Keys = make([]string, 0, len(result.Items))
	for _, item := range result.Items {
		dailyReq.Keys = append(dailyReq.Keys, item.Key)
	}
	q, err := CompileBreakdown(dailyReq, orgID, queryTimeoutSecs, false, filters)
	if err != nil {
		return err
	}
	rows, err := executeBreakdownRaw(ctx, client, q)
	if err != nil {
		return fmt.Errorf("report completeness: %w", err)
	}
	known := make(map[string]*model.TestOpsReportCompleteness, len(rows))
	for _, row := range rows {
		known[row.DimensionValue] = row.ReportCompleteness
	}
	for i := range result.Items {
		result.Items[i].ReportCompleteness = known[result.Items[i].Key]
	}
	return nil
}

// resolveSankey ports the batch.sankey branch of resolve_analytics
// (analytics.py:622-931), MINUS coverage (see Resolve's doc comment).
// compile_sankey's own validation is FATAL (returned as an error).
// ExecuteSankeyQueries's failure is returned as an error too (CHAOS-8186).
// DECLARED DIVERGENCE from analytics.py:646-656, which caught it and answered
// an empty sankey: an empty result with HTTP 200 for a failed read cannot be
// told from an empty window.
// pathAutoRoutesToInvestment mirrors _get_context_params' auto-route
// (compiler.py:152-155): with force_investment None, any of THEME,
// SUBCATEGORY or WORK_TYPE in the dimension list selects the investment
// source. WORK_TYPE is in the set because investment_metrics_daily has
// no work_item_type column, so a non-investment WORK_TYPE query is
// structurally invalid -- Python treats it as an investment dimension
// rather than emitting broken SQL.
//
// Returning true here makes CompileSankey reject the request as
// not-yet-ported, which is correct: Python would have served it from the
// investment path this port does not implement (CHAOS-4538). Rejecting
// loudly beats answering with different semantics.
func pathAutoRoutesToInvestment(path []Dimension) bool {
	for _, d := range path {
		switch d {
		case DimensionTheme, DimensionSubcategory, DimensionWorkType:
			return true
		}
	}
	return false
}

func resolveSankey(ctx context.Context, client QueryClient, orgID string, input model.SankeyRequestInput, batchUseInvestment *bool, filters *model.FilterInput, coverageSelected, flowSelected bool) (*model.SankeyResult, error) {
	req, err := SankeyRequestFromInput(input)
	if err != nil {
		return nil, err
	}
	// Sankey resolves useInvestment as a genuine THREE-state value, and
	// collapsing it early is a real defect rather than a simplification.
	//
	// analytics.py:634-636 passes `sk_req.use_investment if ... is not
	// None else batch.use_investment` through UNWRAPPED -- note it is
	// `batch.use_investment`, NOT `bool(batch.use_investment)`. When both
	// are unset the value stays None, and _get_context_params
	// (compiler.py:152-155) then AUTO-ROUTES to the investment path for
	// any of {THEME, SUBCATEGORY, WORK_TYPE}.
	//
	// The earlier version of this code took `batchUseInvestment bool`,
	// already collapsed by Resolve, so unset became false and the
	// auto-route could never fire: Go silently applied non-investment
	// semantics where Python routes to investment -- or emitted
	// structurally invalid WORK_TYPE SQL, since investment_metrics_daily
	// has no work_item_type column. The comment above it cited
	// analytics.py:554's `bool(batch.use_investment)`, which is true for
	// timeseries/breakdown and NOT for sankey; a timeseries fact
	// generalised to sankey is how the bug got written.
	effective := input.UseInvestment
	if effective == nil {
		effective = batchUseInvestment
	}
	var useInvestment bool
	if effective != nil {
		useInvestment = *effective
	} else {
		useInvestment = pathAutoRoutesToInvestment(req.Path)
	}

	canonicalForced := false
	for _, d := range req.Path {
		if canonicalOnlyDimension(d) {
			useInvestment = true // canonical-only (CHAOS-9195), also against an explicit false
			canonicalForced = true
		}
	}
	groupedQuery, err := CompileSankeyGrouped(req, orgID, queryTimeoutSecs, useInvestment, filters)
	if err != nil {
		return nil, err
	}
	if useInvestment && flowSelected {
		// CHAOS-4759 transition guard (codex round-2 P1 fix): unlike
		// RecordStaleInvestmentMembershipScope below -- deliberately absent
		// here to mirror Python's _execute_sankey_inner, which has no
		// membership-scope call of its own -- this guard has no Python
		// call site to mirror. It exists purely to observe a Go-only
		// divergence LatestWorkUnitInvestmentsSource() can produce, so it
		// must fire whenever nodes/edges actually read that source,
		// AUTO-ROUTED or explicit alike -- gated on `useInvestment` (the
		// value CompileSankey just used), NOT `coverageUseInvestment`
		// below, which is deliberately the raw three-state flag for a
		// DIFFERENT, Python-faithful reason documented at that variable.
		RecordArgMaxNullTransitionGuard(ctx, client, orgID, queryTimeoutSecs)
		// CHAOS-4773 telemetry: only the investment path with REPO in the
		// dimension list compiles the repos join investmentContextFor's doc
		// comment (investment.go) roots this ticket's fan-out class on. See
		// investmentrepojointelemetry.go for what this reports and why.
		if dimensionListHas(req.Path, DimensionRepo) {
			RecordInvestmentRepoJoinDedupCollisions(ctx, client, orgID)
		}
	}
	// DELIBERATELY NO RecordStaleInvestmentMembershipScope call here.
	// Verified by reading analytics.py directly (not assumed from the
	// "timeseries/coverage/sankey" wording in _execute_breakdown_query's
	// own comment at :457-459, which overstates sankey's coverage --
	// _execute_sankey_inner (analytics.py:275-331), the function BOTH
	// sankey and flowMatrix execution route through, contains NO call
	// to record_stale_investment_membership_scope at all; only
	// _execute_timeseries_query (:359-360) and _execute_breakdown_query
	// (:462-463) do. The ONE sankey-adjacent call site that exists
	// (analytics.py:867, inside the coverage computation) is inside
	// SankeyResult.Coverage -- and now that coverage IS ported, that call
	// site is ported WITH it, inside resolveSankeyCoverage
	// (sankeycoverage.go), gated on useInvestment exactly as Python gates
	// it. It stays out of THIS function: firing it here as well would
	// double-report for one request.
	// analytics.py:658-660 -- coverage is computed unconditionally
	// whenever a sankey was requested (`if batch.sankey is
	// not None`, which is exactly the condition under which this function
	// runs at all). It degrades to nil on any failure rather than
	// propagating an error; see sankeycoverage.go.
	// COVERAGE USES THE RAW THREE-STATE FLAG, NOT THE AUTO-ROUTED ONE.
	// This asymmetry is Python's, and reproducing it is the whole point:
	// nodes/edges go through compile_sankey -> _get_context_params, which
	// AUTO-ROUTES a nil use_investment to the investment path for any of
	// {THEME, SUBCATEGORY, WORK_TYPE}. Coverage does not. It reads
	// `request.use_investment` DIRECTLY (analytics.py:665-677:
	// `bool(request.use_investment)` for the columns, and
	// `if request.use_investment` for the table), and `bool(None)` is
	// False -- so an auto-routed sankey with the flag OMITTED computes its
	// nodes/edges from latest_work_unit_investments while computing its
	// coverage from investment_metrics_daily.
	//
	// Passing the auto-routed `useInvestment` here instead was a real
	// divergence found by review: for `TEAM -> THEME` with both
	// sankey.useInvestment and batch.useInvestment omitted, Python reads
	// the daily table and Go read latest_work_unit_investments, so a daily
	// row with no overlapping current work-unit row gave Python a real
	// coverage value and Go 0/0.
	//
	// Whether Python's asymmetry is itself desirable is NOT this port's
	// call (root AGENTS.md: a port copied from a buggy tip is a defect only
	// when the bug is already fixed on the source tip -- this one is not).
	// If it is ever changed, change it in Python first.
	//
	// Nodes+edges (one grouped query) and coverage are independent reads
	// of the same window and neither reads the other's result, so they
	// run at the same time: the request costs the slower of the two, not
	// their sum. Python ran coverage after nodes/edges; the order is not
	// observable in the response.
	coverageUseInvestment := (effective != nil && *effective) || canonicalForced
	started := time.Now()
	var (
		nodes              []model.SankeyNode
		edges              []model.SankeyEdge
		execErr            error
		sankeyElapsed      time.Duration
		coverage           *model.SankeyCoverage
		coverageElapsed    time.Duration
		coverageConcurrent sync.WaitGroup
	)
	// The coverage is its own statement: it is sent only for an operation that
	// selected sankey.coverage.
	sankeyReads := 0
	if flowSelected {
		sankeyReads++
	}
	if coverageSelected {
		sankeyReads++
		coverageConcurrent.Add(1)
		go func() {
			defer coverageConcurrent.Done()
			coverage = resolveSankeyCoverage(ctx, client, orgID, req, queryTimeoutSecs, coverageUseInvestment, filters)
			coverageElapsed = time.Since(started)
		}()
	}
	if flowSelected {
		nodes, edges, execErr = executeSankeyGrouped(ctx, client, groupedQuery)
		execErr = pooledReadRefusal(ctx, orgID, req.Measure, execErr)
	}
	sankeyElapsed = time.Since(started)
	coverageConcurrent.Wait()
	if execErr != nil {
		// CHAOS-8186: a failed sankey read is an error. Python logged it and
		// answered an empty sankey (analytics.py:654-656) and this port copied
		// that, so the caller got `nodes: [], edges: []` with HTTP 200: the
		// same answer as a window with no flow at all. SankeyResult has no
		// field that could say "degraded" (FlowMatrixResult has one,
		// CHAOS-7092), so the two states were one on the wire. A failed
		// timeseries or breakdown read of the same batch already fails the
		// request (Resolve, above); the sankey now does the same.
		//
		// The telemetry report stays, under its old phase name, so the
		// counter and the span event keep counting failed sankey reads.
		//
		// A request the client closed is a cancel, not a failed read
		// (clientcancel.go): one INFO line, no failure report.
		if reportedAsClientCancel(ctx, execErr, "sankey", "org_id", orgID, "path", pathLabel(req.Path), "use_investment", useInvestment) {
			execErr = &reportedClientCancel{err: execErr}
		} else {
			recordDegradation(ctx, "sankey", execErr)
			slog.WarnContext(ctx, "analytics: sankey query failed",
				"org_id", orgID, "path", pathLabel(req.Path), "use_investment", useInvestment, "error", execErr)
		}
		return nil, fmt.Errorf("execute: %w", execErr)
	}
	slog.DebugContext(ctx, "analytics: sankey resolved",
		"org_id", orgID,
		"path", pathLabel(req.Path),
		"use_investment", useInvestment,
		"clickhouse_reads", sankeyReads, // the grouped sankey query, and the coverage when it was selected; telemetry probes are not counted
		"sankey_ms", sankeyElapsed.Milliseconds(),
		"coverage_ms", coverageElapsed.Milliseconds(),
		"total_ms", time.Since(started).Milliseconds(),
		"nodes", len(nodes),
		"edges", len(edges),
		"coverage_nil", coverage == nil,
	)

	return &model.SankeyResult{
		Nodes:    nodes,
		Edges:    edges,
		Coverage: coverage,
		Unit:     sankeyValueUnit(req.Measure),
	}, nil
}

// sankeyValueUnit names what a Sankey value counts: the issue size of the work units under ISSUE_SIZE
// (CHAOS-9619, an unsized unit counts 1), work units otherwise.
func sankeyValueUnit(measure Measure) model.SankeyValueUnit {
	if measure == MeasureIssueSize {
		return model.SankeyValueUnitIssueSize
	}
	return model.SankeyValueUnitWorkUnits
}

// resolveFlowMatrix ports the batch.flow_matrix branch of
// resolve_analytics (analytics.py:935-963). Compile is fatal; a failed
// execute degrades to an empty result with degradedReason set (resolveSankey
// no longer degrades: CHAOS-8186).
func resolveFlowMatrix(ctx context.Context, client QueryClient, orgID string, input model.FlowMatrixRequestInput, batchUseInvestment *bool, filters *model.FilterInput) (*model.FlowMatrixResult, error) {
	req, err := FlowMatrixRequestFromInput(input)
	if err != nil {
		return nil, err
	}
	// CHAOS-4538 codex round-1 P2 fix (2026-08-30): same three-state
	// resolution bug resolveSankey above already carries the scar tissue
	// for -- see that function's doc comment for the full incident. Before
	// this fix, req.UseInvestment was left as FlowMatrixRequestFromInput
	// set it: input.UseInvestment ONLY (the nested flowMatrix.useInvestment
	// field), so an explicit batch-level `useInvestment: false` with the
	// nested field unset could never reach compileFlowMatrixInvestmentDimension's
	// resolveUseInvestment call, and THEME/SUBCATEGORY silently kept
	// auto-routing to the investment source regardless of the batch flag.
	// Reproduced red on tip fccae28d5:
	// TestResolve_FlowMatrix_BatchUseInvestmentFalse_STILL_ROUTES_TO_INVESTMENT.
	// analytics.py:944-946 resolves this the same way sankey does:
	// `fm_req.use_investment if fm_req.use_investment is not None else
	// batch.use_investment`, UNWRAPPED (not bool()'d) so a genuine "both
	// unset" state still reaches resolveUseInvestment's own dimension
	// auto-route rather than being collapsed to false here.
	if req.UseInvestment == nil {
		req.UseInvestment = batchUseInvestment
	}

	nodesQuery, edgesQuery, err := CompileFlowMatrix(req, orgID, queryTimeoutSecs, filters)
	if err != nil {
		return nil, err
	}
	if flowMatrixUsesInvestmentSource(req) {
		// CHAOS-4759 transition guard (codex round-2 P1 fix): CompileFlowMatrix
		// resolves useInvestment INTERNALLY (compileFlowMatrixInvestmentDimension
		// or, since CHAOS-5426, compileFlowMatrixInvestmentTeamRepoDimension
		// for TEAM/REPO -- flowmatrix.go) and never returns the decision, so this mirrors
		// that same routing via flowMatrixUsesInvestmentSource -- see its
		// doc comment. Without this, a THEME/SUBCATEGORY flowMatrix that
		// auto-routes to LatestWorkUnitInvestmentsSource() with the flag
		// omitted would read that source with no guard ever firing.
		RecordArgMaxNullTransitionGuard(ctx, client, orgID, queryTimeoutSecs)
	}
	// CHAOS-5426: the CHAOS-4773 "structurally unreachable" reasoning that
	// used to live here no longer holds. CompileFlowMatrix now routes
	// REPO through compileFlowMatrixInvestmentTeamRepoDimension
	// (flowmatrix.go) whenever resolveUseInvestment resolves true for it
	// -- a DIFFERENT function than AUTHOR/THEME/SUBCATEGORY's
	// compileFlowMatrixInvestmentDimension (their same-row edges shape
	// doesn't fit TEAM/REPO's chord semantics), but it still calls
	// investmentContextFor with DimensionRepo in the dimensions list for
	// its own nodes query, so
	// investmentContextFor([]Dimension{DimensionRepo}, ...)'s `LEFT JOIN
	// repos AS r FINAL` (investment.go) IS reachable from a real
	// flowMatrix request now. Wire the same telemetry
	// resolveOneTimeseries/resolveOneBreakdown/resolveSankeyCoverage
	// already carry for every other investment-repo-dimension surface:
	// gated on the SAME flowMatrixUsesInvestmentSource(req) check above
	// (so a non-investment REPO flowMatrix, which never compiles the
	// repos join, still fires nothing) plus req.Dimension == DimensionRepo
	// specifically (TEAM/AUTHOR/THEME/SUBCATEGORY investment queries never
	// compile this join either -- investmentContextFor only adds it when
	// dimensionListHas(dimensions, DimensionRepo)).
	if flowMatrixUsesInvestmentSource(req) && req.Dimension == DimensionRepo {
		RecordInvestmentRepoJoinDedupCollisions(ctx, client, orgID)
	}
	nodes, edges, execErr := ExecuteFlowMatrix(ctx, client, nodesQuery, edgesQuery)
	// The swallow-to-empty behaviour itself is unchanged
	// (analytics.py:959-961's own "logs and degrades" is a parity-declared
	// answer, and changing it would change web's answer too).
	// What was missing is a way for the CALLER to tell this genuinely
	// empty flowMatrix apart from one that swallowed a real execution
	// failure: degradedReason is additive-only, non-nil ONLY on this
	// path, so an unaffected client sees exactly what it always has.
	var degradedReason *string
	if execErr != nil {
		// Swallow: analytics.py:959-961 logs and degrades to empty.
		// A request the client closed is a cancel, not a failed read
		// (clientcancel.go): one INFO line, no failure report. What is
		// returned does not change: nobody reads it.
		if !reportedAsClientCancel(ctx, execErr, "flowMatrix", "org_id", orgID, "dimension", req.Dimension, "use_investment", flowMatrixUsesInvestmentSource(req)) {
			recordDegradation(ctx, "flowMatrix", execErr)
			// The log line the sankey twin above has always had: telemetry
			// (counter + span event) is operator-only and needs a tracing
			// backend, while this is what a plain log reader sees. error_cause
			// carries the driver's own message, which the client's fixed
			// "ClickHouse query failed" text deliberately omits (see rootCause).
			slog.WarnContext(ctx, "analytics: flowMatrix query failed; returning an empty flowMatrix",
				"org_id", orgID, "dimension", req.Dimension, "use_investment", flowMatrixUsesInvestmentSource(req),
				"error", execErr, "error_cause", rootCause(execErr).Error())
		}
		nodes, edges = nil, nil
		reason := FlowMatrixExecutionFailedReason
		degradedReason = &reason
	}

	return &model.FlowMatrixResult{Nodes: nodes, Edges: edges, DegradedReason: degradedReason}, nil
}

// FlowMatrixExecutionFailedReason is CHAOS-7092's disclosure value for
// flowMatrix's swallow-to-empty path -- Go-only (no matching Python
// string to mirror; analytics.py's own degrade never exposed a reason
// to its own caller, only to its logger), same STABLE, machine-readable
// SCREAMING_SNAKE_CASE convention as
// featureflags.EventNotMaterializedReason and
// workgraph.MembershipNotMaterialized.
const FlowMatrixExecutionFailedReason = "FLOW_MATRIX_EXECUTION_FAILED"

// batchHasCanonicalOnlyDimension: any timeseries, breakdown or sankey step of
// the batch names THEME or SUBCATEGORY (CHAOS-9195).
func batchHasCanonicalOnlyDimension(batch model.AnalyticsRequestInput) bool {
	canon := func(d model.DimensionInput) bool {
		v, err := dimensionFromInput(d)
		return err == nil && canonicalOnlyDimension(v)
	}
	for _, ts := range batch.Timeseries {
		if canon(ts.Dimension) {
			return true
		}
	}
	for _, bd := range batch.Breakdowns {
		if canon(bd.Dimension) {
			return true
		}
	}
	if batch.Sankey != nil {
		for _, d := range batch.Sankey.Path {
			if canon(d) {
				return true
			}
		}
	}
	if batch.FlowMatrix != nil && canon(batch.FlowMatrix.Dimension) {
		return true
	}
	if batch.EvidenceQualityGroupBy != nil && canon(*batch.EvidenceQualityGroupBy) {
		return true
	}
	return false
}
