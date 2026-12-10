// Package operatingreview is the Go port of the `operatingReview` GraphQL
// root (DORA weekly review), CHAOS-4352 plan Wave 4 Lane B (CHAOS-4505).
// Two Python source files, both read at and cited against origin/main tip
// 4464c83c1 -- verified BYTE-IDENTICAL to the feature branch this port was
// cut from (`git diff origin/main -- <file>` empty for both) before any
// line was copied, per the epic's Wave 4 standing rule that a port must
// copy the Python source's CURRENT tip, never a stale one:
//
//   - dev_health_ops.metrics.operating_review
//     (ops/src/dev_health_ops/metrics/operating_review.py, last touched on
//     main at 19efcbd4c2) -- the query-building + pure compute layer.
//     build_operating_review_queries (lines 101-368) is the source of the
//     ten ClickHouse queries fetchPeriodRows below runs verbatim (subject
//     to the ONE declared, deliberate exception: fetchAIGovernance, see its
//     own doc comment). compute_operating_review (371-405) and everything
//     it calls (408-902) is the source Resolve/computeReview below port.
//   - dev_health_ops.api.graphql.resolvers.operating_review
//     (ops/src/dev_health_ops/api/graphql/resolvers/operating_review.py,
//     last touched on main at b37ebccdab4) -- the GraphQL-facing
//     orchestration layer: resolve_operating_review (29-63) and
//     _fetch_period_rows (66-96), the source Resolve/fetchPeriodRows below
//     port.
//
// Ported deliberately verbatim, with ONE declared exception (fetchAIGovernance):
//
//  1. Both periods, ten tables each: fetchPeriodRows runs the SAME ten
//     queries twice -- once for [weekStart, weekStart+7d) ("current"), once
//     for [weekStart-7d, weekStart) ("prior") -- exactly mirroring
//     resolve_operating_review's two _fetch_period_rows calls (lines 42-55)
//     and week_bounds/prior_week_start (metrics/operating_review.py:93-98).
//
//  2. Every read collapses the append-only source table with
//     argMax(<col>, computed_at) grouped at the table's natural key BEFORE
//     any outer SUM/AVG/MIN/MAX -- the same "reader dedups, never FINAL"
//     discipline every prior wave's port already documents. Three of the
//     ten tables (work_item_metrics_daily, ai_impact_metrics_daily,
//     ai_governance_coverage_daily) are ReplacingMergeTree(computed_at);
//     the other seven are plain MergeTree. Both groups are read through the
//     identical argMax collapse -- confirmed by reading every CREATE TABLE
//     in internal/chmigrate/history/ against every FROM
//     target in build_operating_review_queries before writing a single
//     query below (CHAOS-4505's DO-THIS-FIRST audit, reported and accepted
//     before this file was started; no CHAOS-4515/4516-class gate exists
//     for this operation).
//
//  3. Per-table error isolation: resolve_operating_review's
//     _fetch_period_rows (lines 66-96) wraps EACH of the ten queries in its
//     own try/except, logs, and defaults that table's rows to empty on
//     failure -- a single missing/broken table degrades that table's
//     section, not the whole response. This is a REAL, deliberate
//     divergence from every other operation ported so far (reviewedges,
//     cognitiveload, complexityTimeseries, hotspots all propagate a
//     ClickHouse error as a real GraphQL error, no swallow). fetchPeriodRows
//     below reproduces the per-table swallow exactly, at the SAME
//     per-query granularity Python has (9 tables can succeed while 1
//     fails -- never all-or-nothing) -- see its own doc comment.
//
//     THIS PORT'S SECOND EXPECTED DIVERGENCE, ruled by the orchestrator: the
//     swallow ships with the shape UNCHANGED (still a partial response, not
//     a hard error -- switching that would be a user-visible product
//     decision, not a porting one) but made LOUD, which Python is not:
//     errSwallow emits a WARN log AND an otel counter
//     (devhealth_query_api_operating_review_fetch_swallowed_total, tagged
//     by table key) on every swallowed failure. This is an OBSERVABILITY
//     divergence, not a VALUE divergence -- unlike fetchAIGovernance's fix
//     (which changes what a metric COMPUTES), this changes only what an
//     operator can SEE; the response a client receives is unaffected. The
//     reasoning matters: this exact swallow-with-no-signal shape is why
//     fetchAIGovernance's defect (CHAOS-4527) survived undetected -- an
//     unexecutable query became a silent 0.0 with nothing to alert on.
//     Porting the swallow without the telemetry would faithfully reproduce
//     the mechanism that hid that defect; porting it WITH telemetry keeps
//     response parity while ending the invisibility. The answer now says it
//     too (CHAOS-13977, parent CHAOS-9705): a metric whose value depends on
//     a read that failed carries degradedReason READ_FAILED, on the metric
//     for the current week and on its delta for the prior week, with
//     hasData / hasPriorData false and a 0 placeholder. A read stopped by a
//     cancelled request is not a failed read and carries no reason. See
//     readFailures and failedRead below.
//
//  4. ORDER BY totality (CHAOS-4505 brief item 2, reported to and confirmed
//     by the orchestrator before this file was written): only one of the
//     ten queries (work_items) returns multiple rows with an ORDER BY
//     (`ORDER BY day`, a total order -- day is both the GROUP BY key and
//     unique in the result). Three more (state_durations, investment,
//     ai_impact) return multiple rows with NO ORDER BY at all -- verified
//     SAFE, not a CHAOS-4472/L515-class gap, for two independently
//     sufficient reasons: (a) there is NO LIMIT anywhere in the file (zero
//     hits, confirmed by grep) so an unordered GROUP BY still returns its
//     full, deterministic row SET, never a truncated/varying subset; (b)
//     the response's only ordered lists (`changed`/`improved`/`worsened`
//     per section, `recommendations` on the whole review) are built by
//     iterating a CODE-DEFINED metrics list at each _section call site
//     (_delivery_section..._ai_workflow_section, lines 408-673), never by
//     iterating query rows -- so no client-visible order is SQL-row-order-
//     dependent in the first place. computeReview below reproduces that
//     same code-defined iteration order, not a data-dependent one.
//
// ONE declared exception -- fetchAIGovernance is a Go-side FIX, not a
// verbatim port, per the epic's Wave 4 standing rule ("Python readers are
// not maintained; a Go copy that carries the same defect as Python is not
// parity, it is the SAME bug in both planes"). See fetchAIGovernance's own
// doc comment for the full defect, the fix, and the resulting EXPECTED
// DUAL-RUN DIVERGENCE (Python: ai_governance_coverage/ai_opportunity_signals
// pinned to 0.0 in every real response today; Go: the real ratio). This was
// reported to and confirmed by the orchestrator (option (a): fix in Go,
// declare the divergence) before being written.
//
// Side effects: none to replicate -- every query in this package is
// read-only. Verified by reading resolve_operating_review/
// _fetch_period_rows/compute_operating_review and everything they call, top
// to bottom: ClickHouse reads and pure dataclass construction only, no
// writes, no telemetry/audit hook inside the resolver itself (telemetry
// lives one layer up, in graph/telemetry.go, same convention every prior
// wave already established).
//
// Authorization: resolve_operating_review's Strawberry field
// (api/graphql/schema.py:641-651) accepts an `org_id: str` GraphQL argument
// (matching the wire contract's `operatingReview(orgId: String!, ...)`,
// itself matching web/src/lib/graphql/queries.ts's OPERATING_REVIEW_QUERY,
// which sends $orgId) -- but NEVER passes it to resolve_operating_review,
// which takes only `input`. The org used for every query is
// `require_org_id(context)` alone (resolvers/operating_review.py:37) -- the
// SAME "authorized org always wins, a client-supplied orgId argument is
// parsed but never trusted for scoping" behavior cognitiveload/reviewedges/
// hotspots already document, just with an extra unused wire parameter this
// operation's schema happens to carry (shared by several not-yet-ported
// Query fields in contracts/graphql/v1/schema.graphql, not specific to this
// operation). Resolve below reproduces this by construction: it has no
// orgID-from-caller parameter at all, only the caller's OWN verified org.
package operatingreview

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/full-chaos/dev-health-go/clickhouse"
	"github.com/full-chaos/dev-health-go/readers"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/changefailure"
	"github.com/full-chaos/dev-health-ops/internal/jobs/workgraph/units"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/changefailureevidence"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/deltarule"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graphqldate"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/investmentexplain"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/pooledmttr"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/rowview"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/teamscope"
	"github.com/full-chaos/dev-health-ops/internal/storage/clickhouse/liverow"
)

// QueryClient is the read-only ClickHouse query boundary this package
// needs -- same single-method shape every sibling operation package
// (hotspots.QueryClient, cognitiveload.QueryClient, etc.) declares
// independently, per those packages' own "self-contained operation
// package" convention.
type QueryClient interface {
	Query(ctx context.Context, statement string, bindings []clickhouse.Binding) (clickhouse.RowScanner, error)
}

const dateLayout = "2006-01-02"

// weekBounds ports week_bounds (metrics/operating_review.py:93-95)
// verbatim: the half-open period [weekStart, weekStart+7days).
func weekBounds(weekStart time.Time) (time.Time, time.Time) {
	return weekStart, weekStart.AddDate(0, 0, 7)
}

// priorWeekStart ports prior_week_start (metrics/operating_review.py:97-98)
// verbatim: weekStart - 7 days.
func priorWeekStart(weekStart time.Time) time.Time {
	return weekStart.AddDate(0, 0, -7)
}

func formatDay(t time.Time) string {
	return t.Format(dateLayout)
}

// ---------------------------------------------------------------------------
// Reducer helpers -- port _value/_present_values/_sum/_avg/_max/_min/
// _weighted_avg (metrics/operating_review.py:769-816) verbatim. Python's
// `_value` does `float(raw)` unconditionally and only treats a raw `None`
// as absent; every numeric column this package scans is already a Go
// float64 (widened at scan time, matching Python's own unconditional
// float() widen) or nil for a genuinely SQL-NULL/Nullable(Float64) column
// -- nil is Python's None, a non-nil pointer is Python's "present" value.
//
// Zero-row average guard (CHAOS-4563, GO-ONLY -- Python is UNCHANGED, see
// CHAOS-4534): avg()/sum() over zero underlying ClickHouse rows in a
// non-Nullable Float64 column returns NaN, not NULL. Earlier revisions of
// this file let that NaN flow through unfiltered as Python's own
// `float(nan)` does (a "reproduce, don't fix" call at the time) -- but a
// bare NaN reaching gqlgen's marshaler is a hard GraphQL error where the
// Python side merely emits invalid-but-200 JSON (CHAOS-4534's full
// analysis), so this port now closes it for the THREE call sites where the
// query is a scalar aggregate over a window that can genuinely be empty --
// hotspotsAggRow.riskScore, complexityAggRow.cyclomaticPerKloc,
// repoMetricsRow.{singleOwnerFileRatio30d,changeFailureRate} -- via
// knownCountGuard, porting the shipped `known_count` pattern from
// resolvers/analytics.py:262-269 (EvidenceQualityStats.mean/stddev, base
// SHA e9ea257ff): a companion count() column from the SAME query decides
// nil vs. present, never a math.IsNaN check on the value itself (gating on
// a property of the value, rather than the counted fact about the rows, is
// the exact failure mode CHAOS-4563 exists to avoid -- an `is not None`-only
// port would compile, pass every fixture-based test, and still emit NaN).
// Every OTHER *float64 column in this package was already nil-safe before
// this fix (their underlying DDL columns are themselves Nullable(Float64),
// so ClickHouse's own Nullable-aware avg() already returns real NULL, not
// NaN, over zero rows -- verified per-column against every CREATE
// TABLE/ALTER TABLE in internal/chmigrate/history/ before
// picking the three guard sites, so as not to "attempt a general NaN
// policy" outside operatingReview's own reachable defect surface, which
// CHAOS-4534 owns). repoMetricsRow.codeOwnershipGini shares the identical
// NaN-risk shape but is deliberately left un-gated: it is scanned but never
// read by any section builder below, so a NaN there can never reach
// marshaling -- see its own doc comment.
// ---------------------------------------------------------------------------

func presentValues(vals []*float64) []float64 {
	out := make([]float64, 0, len(vals))
	for _, v := range vals {
		if v != nil {
			out = append(out, *v)
		}
	}
	return out
}

func sumF(vals []*float64) float64 {
	var total float64
	for _, v := range presentValues(vals) {
		total += v
	}
	return total
}

func avgF(vals []*float64) float64 {
	present := presentValues(vals)
	if len(present) == 0 {
		return 0.0
	}
	var total float64
	for _, v := range present {
		total += v
	}
	return total / float64(len(present))
}

func maxF(vals []*float64) float64 {
	present := presentValues(vals)
	if len(present) == 0 {
		return 0.0
	}
	m := present[0]
	for _, v := range present[1:] {
		if v > m {
			m = v
		}
	}
	return m
}

func minF(vals []*float64) float64 {
	present := presentValues(vals)
	if len(present) == 0 {
		return 0.0
	}
	m := present[0]
	for _, v := range present[1:] {
		if v < m {
			m = v
		}
	}
	return m
}

// weightedAvgF ports _weighted_avg (metrics/operating_review.py:804-816)
// verbatim: a nil/missing weight defaults to 1.0 (Python's
// `weight = _value(row, weight_key) or 1.0` -- note this also treats a
// PRESENT weight of exactly 0.0 as falsy and substitutes 1.0, a real
// quirk of Python's `or`, reproduced here rather than "corrected", since
// it is not part of this port's declared fix set).
func weightedAvgF(values, weights []*float64) float64 {
	var total, totalWeight float64
	n := len(values)
	if len(weights) < n {
		n = len(weights)
	}
	for i := 0; i < n; i++ {
		if values[i] == nil {
			continue
		}
		w := 1.0
		if weights[i] != nil && *weights[i] != 0 {
			w = *weights[i]
		}
		total += *values[i] * w
		totalWeight += w
	}
	if totalWeight == 0 {
		return 0.0
	}
	return total / totalWeight
}

// pluck extracts one nullable-float column from a typed row slice --
// the Go analogue of Python's generic `row.get(key)` string-keyed access,
// using a field-accessor func instead of a string key (same values, no
// stringly-typed lookup).
func pluck[T any](rows []T, get func(T) *float64) []*float64 {
	out := make([]*float64, len(rows))
	for i, r := range rows {
		out[i] = get(r)
	}
	return out
}

func f(v float64) *float64 { return &v }

// floatOrZero is the 0 placeholder a metric value carries when it is
// undefined; hasData (dataIn) says it is not a measured 0.
func floatOrZero(v *float64) float64 {
	if v == nil {
		return 0
	}
	return *v
}

// knownCountGuard ports the shipped `known_count` guard
// (resolvers/analytics.py:262-269, cited at this port's base SHA
// e9ea257ff -- EvidenceQualityStats.mean/stddev):
//
//	known_count = int(row.get("quality_known_count") or 0)
//	mean_value = row.get("quality_mean")
//	...
//	mean=float(mean_value) if mean_value is not None and known_count > 0 else None,
//
// into this package, CHAOS-4563. Python's guard checks BOTH `mean_value is
// not None` AND `known_count > 0` -- but the second clause is the one that
// actually matters here, and porting only the first (an `is not None` /
// Go nil-check analogue) would NOT catch this port's failure mode: NaN is
// not None. ClickHouse `avg()` over a plain (non-Nullable) Float64 column
// returns NaN, never NULL, when the underlying window has zero rows --
// see the package doc comment's "Zero-row average guard" section for the
// full defect (CHAOS-4534) this closes. Gating on `knownCount > 0` (a
// property of the ROWS ClickHouse actually scanned, via a companion
// count() in the SAME query -- never a math.IsNaN check on the aggregate
// value itself, which would be gating on a property of the VALUE, the
// exact anti-pattern CHAOS-4563 warns against) makes the NaN case
// unreachable: when knownCount is 0, raw (whatever NaN or otherwise
// ClickHouse happened to compute) is discarded and nil returned instead,
// exactly mirroring Python's `None`. avgF/presentValues already treat a
// nil *float64 as absent (matching Python's `_avg`'s `v is not None`
// filter, metrics/operating_review.py:772-780) -- no further change needed
// once a field is nil-gated at the fetch boundary.
//
// field identifies which GraphQL metric key this guard call is protecting
// (a closed vocabulary: "hotspot_risk_score", "ownership_concentration",
// "complexity_per_kloc") -- recorded on
// knownCountGuardFiredCounter ONLY when the guard actually fires, per
// brief §8 ("emit its decision basis... that the guard fired, and on what
// counted basis"), never unconditionally (an unconditional emit would
// record a decision that was never made).
func knownCountGuard(ctx context.Context, field string, raw float64, knownCount uint64) *float64 {
	if knownCount == 0 {
		knownCountGuardFiredCounter.Add(ctx, 1, metric.WithAttributes(attribute.String("field", field)))
		return nil
	}
	return f(raw)
}

// closeRows closes a read's rows and returns their Close error through err when
// the read has no error yet (CHAOS-13977): a read is complete only when its
// stream ended without an error (rows.Err after the loop) AND its rows closed
// without one. A read that served its rows and then failed to close is a failed
// read, whose rows discardOnError drops, never a measured week. Every fetcher
// below names err as a result for this.
func closeRows(rows interface{ Close() error }, err *error) {
	if closeErr := rows.Close(); closeErr != nil && *err == nil {
		*err = fmt.Errorf("operatingreview: close rows: %w", closeErr)
	}
}

// discardOnError drops a fetcher's PARTIAL result on a mid-stream failure --
// codex review round 1 (PR #2008, P2), verified against source before this
// fix: a fetchXxx function's loop can successfully Scan() one or more rows
// via rows.Next() before the native driver's iteration itself fails, at
// which point rows.Next() returns false and rows.Err() (returned as this
// function's err) is non-nil -- but the ALREADY-APPENDED rows are still
// sitting in the slice fetchPeriodRows was about to keep. Without this,
// errSwallow's log-and-continue contract would compute "plausible-looking"
// metrics from a table's INCOMPLETE data instead of treating the failure as
// absent, same as a query-level failure already does (those return nil by
// construction -- the `out` var is never assigned before the query error
// path returns). Python has no equivalent partial-success state to
// reproduce here: resolvers/operating_review.py:66-96's try/except wraps a
// single `await query_dicts(...)` call whose underlying clickhouse-connect
// query() either returns the FULL row list or raises -- there is no
// mid-stream partial-rows-then-error shape on that side to match, so
// discarding the partial slice here is the correct "same effective
// contract" behavior, not a divergence from Python.
func discardOnError[T any](rows []T, err error) []T {
	if err != nil {
		return nil
	}
	return rows
}

// ---------------------------------------------------------------------------
// Row types + fetchers, one pair per table, in build_operating_review_queries'
// own order (metrics/operating_review.py:122-368). Every SELECT below is a
// direct parameter-syntax translation of the cited Python query text
// (`%(name)s` -> `{name:Type}`, the `team_filter`/`team_group` f-string
// splices -> the equivalent Go string conditionals) -- same content, not
// reformatted. ClickHouse aggregate return-type widening is scanned
// verbatim (SUM(UInt32) -> UInt64, MAX/MIN(UInt32) -> UInt32, AVG(*) ->
// (Nullable) Float64), the same "match the driver's real wire type, widen
// after" discipline cognitiveload.fetchUserMetrics's own doc comment
// documents, then converted to float64/*float64 for the reducers above.
// ---------------------------------------------------------------------------

type workItemsRow struct {
	itemsStarted      float64
	itemsCompleted    float64
	wipCountEndOfDay  float64
	cycleTimeP50Hours *float64
	cycleTimeP90Hours *float64
	wipAgeP50Hours    *float64
	wipAgeP90Hours    *float64
}

// fetchWorkItems ports the "work_items" query verbatim
// (metrics/operating_review.py:123-156).
// cycle_time_p50_hours, cycle_time_p90_hours, wip_age_p50_hours and
// wip_age_p90_hours are Nullable(Float64) on work_item_metrics_daily;
// each is tuple-wrapped so argMax cannot skip a newest row that carries
// NULL in one of them.
func fetchWorkItems(ctx context.Context, client QueryClient, orgID string, teams teamSelection, start, end time.Time) (out []workItemsRow, err error) {
	teamFilter, teamGroup, teamBinding := teamClauses(teams)
	if len(teams) > 1 {
		teamFilter = "" // the team-set view takes the set as its own predicate
	}
	query := `
        SELECT
          day,
          sum(items_started) AS items_started,
          sum(items_completed) AS items_completed,
          max(wip_count_end_of_day) AS wip_count_end_of_day,
          avg(cycle_time_p50_hours) AS cycle_time_p50_hours,
          avg(cycle_time_p90_hours) AS cycle_time_p90_hours,
          avg(wip_age_p50_hours) AS wip_age_p50_hours,
          avg(wip_age_p90_hours) AS wip_age_p90_hours
        FROM (
          SELECT
            day,
            provider,
            work_scope_id,
            argMax(
              tuple(
                work_item_metrics_daily.items_started, work_item_metrics_daily.items_completed,
                work_item_metrics_daily.items_started_unassigned,
                work_item_metrics_daily.items_completed_unassigned,
                work_item_metrics_daily.wip_count_end_of_day,
                work_item_metrics_daily.wip_unassigned_end_of_day, work_item_metrics_daily.bug_completed_ratio,
                work_item_metrics_daily.story_points_completed, work_item_metrics_daily.new_bugs_count,
                work_item_metrics_daily.new_items_count, work_item_metrics_daily.defect_intro_rate,
                work_item_metrics_daily.wip_congestion_ratio, work_item_metrics_daily.predictability_score,
                work_item_metrics_daily.cycle_time_p50_hours, work_item_metrics_daily.cycle_time_p90_hours,
                work_item_metrics_daily.lead_time_p50_hours, work_item_metrics_daily.lead_time_p90_hours,
                work_item_metrics_daily.wip_age_p50_hours, work_item_metrics_daily.wip_age_p90_hours),
              ` + rowview.WorkItemMetricsNewestOrder + `
            ) AS picked,
            picked.1 AS items_started,
            picked.2 AS items_completed,
            picked.3 AS items_started_unassigned,
            picked.4 AS items_completed_unassigned,
            picked.5 AS wip_count_end_of_day,
            picked.6 AS wip_unassigned_end_of_day,
            picked.7 AS bug_completed_ratio,
            picked.8 AS story_points_completed,
            picked.9 AS new_bugs_count,
            picked.10 AS new_items_count,
            picked.11 AS defect_intro_rate,
            picked.12 AS wip_congestion_ratio,
            picked.13 AS predictability_score,
            picked.14 AS cycle_time_p50_hours,
            picked.15 AS cycle_time_p90_hours,
            picked.16 AS lead_time_p50_hours,
            picked.17 AS lead_time_p90_hours,
            picked.18 AS wip_age_p50_hours,
            picked.19 AS wip_age_p90_hours
          FROM ` + workItemSource("work_item_metrics_daily", teams) + `
          WHERE org_id = {org_id:String}
            ` + teamFilter + `
            AND day >= {start:Date} AND day < {end:Date}` + workItemView("work_item_metrics_daily", teams) + `
          GROUP BY day, provider, work_scope_id, row_view` + teamGroup + `
        ) AS newest
        WHERE ` + liverow.Predicate("work_item_metrics_daily", "newest") + `
        GROUP BY day
        ORDER BY day`

	bindings := periodBindings(orgID, start, end, teamBinding)
	rows, err := client.Query(ctx, query, bindings)
	if err != nil {
		return nil, fmt.Errorf("operatingreview: work_items query: %w", err)
	}
	defer closeRows(rows, &err)

	for rows.Next() {
		var day time.Time
		var itemsStarted, itemsCompleted uint64
		var wipCountEndOfDay uint32
		var cycleP50, cycleP90, wipAgeP50, wipAgeP90 *float64
		if scanErr := rows.Scan(&day, &itemsStarted, &itemsCompleted, &wipCountEndOfDay, &cycleP50, &cycleP90, &wipAgeP50, &wipAgeP90); scanErr != nil {
			return nil, fmt.Errorf("operatingreview: work_items scan: %w", scanErr)
		}
		out = append(out, workItemsRow{
			itemsStarted:      float64(itemsStarted),
			itemsCompleted:    float64(itemsCompleted),
			wipCountEndOfDay:  float64(wipCountEndOfDay),
			cycleTimeP50Hours: cycleP50,
			cycleTimeP90Hours: cycleP90,
			wipAgeP50Hours:    wipAgeP50,
			wipAgeP90Hours:    wipAgeP90,
		})
	}
	return out, rows.Err()
}

type stateDurationRow struct {
	itemsTouched  float64
	durationHours float64
	avgWip        float64
}

// fetchStateDurations ports the "state_durations" query verbatim
// (metrics/operating_review.py:157-182).
func fetchStateDurations(ctx context.Context, client QueryClient, orgID string, teams teamSelection, start, end time.Time) (out []stateDurationRow, err error) {
	teamFilter, teamGroup, teamBinding := teamClauses(teams)
	if len(teams) > 1 {
		teamFilter = "" // the team-set view takes the set as its own predicate
	}
	query := `
        SELECT
          status,
          sum(items_touched) AS items_touched,
          avg(duration_hours) AS duration_hours,
          avg(avg_wip) AS avg_wip
        FROM (
          SELECT
            day,
            provider,
            work_scope_id,
            status,
            argMax(
              tuple(
                work_item_state_durations_daily.duration_hours, work_item_state_durations_daily.items_touched,
                work_item_state_durations_daily.avg_wip),
              ` + stateDurationsVersionOrder + `
            ) AS picked,
            picked.1 AS duration_hours,
            picked.2 AS items_touched,
            picked.3 AS avg_wip
          FROM ` + workItemSource("work_item_state_durations_daily", teams) + `
          WHERE org_id = {org_id:String}
            ` + teamFilter + `
            AND day >= {start:Date} AND day < {end:Date}` + workItemView("work_item_state_durations_daily", teams) + `
          GROUP BY day, provider, work_scope_id, status, row_view` + teamGroup + `
        ) AS newest
        WHERE ` + liverow.Predicate("work_item_state_durations_daily", "newest") + `
        GROUP BY status`

	bindings := periodBindings(orgID, start, end, teamBinding)
	rows, err := client.Query(ctx, query, bindings)
	if err != nil {
		return nil, fmt.Errorf("operatingreview: state_durations query: %w", err)
	}
	defer closeRows(rows, &err)

	for rows.Next() {
		var status string
		var itemsTouched uint64
		var durationHours, avgWip float64
		if scanErr := rows.Scan(&status, &itemsTouched, &durationHours, &avgWip); scanErr != nil {
			return nil, fmt.Errorf("operatingreview: state_durations scan: %w", scanErr)
		}
		out = append(out, stateDurationRow{
			itemsTouched:  float64(itemsTouched),
			durationHours: durationHours,
			avgWip:        avgWip,
		})
	}
	return out, rows.Err()
}

type repoMetricsRow struct {
	prsMerged             float64
	prFirstReviewP50Hours *float64
	// singleOwnerFileRatio30d is nil when the
	// query's companion count is 0 -- the same CHAOS-4563 known_count
	// guard as hotspotsAggRow.riskScore/complexityAggRow.cyclomaticPerKloc
	// above. Both underlying columns are plain (non-Nullable) Float64
	// (repo_metrics_daily.single_owner_file_ratio_30d,
	// internal/chmigrate/history/004_quality_delivery_metrics.sql:8;
	// .change_failure_rate, internal/chmigrate/history/001_metrics_v2.sql:22),
	// so an empty window's avg() is NaN -- CHAOS-4534's
	// "ownership_concentration" and "change_failure_rate" reachable cases.
	// codeOwnershipGini below is DELIBERATELY left un-gated (still plain
	// float64): it is scanned but never read by any section builder in
	// this package (grepped -- no reference outside this struct/scan), so
	// a NaN there can never reach GraphQL marshaling; gating it would be
	// exactly the "attempt a general NaN policy" CHAOS-4563 is scoped
	// against, for a field with no reachable defect to fix.
	singleOwnerFileRatio30d *float64
	codeOwnershipGini       float64
	busFactor               float64
	// revertRate is the week's reverted / merged pull requests (each day's
	// revert_rate weighted by its merged count); nil when no day of the week
	// has a stored revert rate.
	revertRate *float64
	mttrHours  *float64
	// storedRows is repo_metrics_known_count: the number of (day, repo) rows
	// the week holds. The aggregate always returns one row, so this, not the
	// row itself, says whether the week has data (CHAOS-8115).
	storedRows uint64
}

// fetchRepoMetrics ports the "repo_metrics" query verbatim
// (metrics/operating_review.py:183-211), plus the CHAOS-4563 known_count
// guard: `count() AS repo_metrics_known_count` added to the outer SELECT
// (not present in the Python source -- see repoMetricsRow's doc comment;
// CHAOS-4534: neither plane is correct today). No team_filter/team_group --
// repo_metrics_daily has no team_id column, matching the Python query
// (which does not splice either f-string placeholder into this one).
// pr_first_review_p50_hours, revert_rate and mttr_hours are Nullable(Float64)
// on repo_metrics_daily; each is tuple-wrapped so argMax cannot skip a
// newest row that carries NULL. revert_rate is the day's reverted / merged
// pull requests, so the week's rate is total reverted / total merged:
// sum(revert_rate_day * merged_prs) over the merged pull requests of the days
// that have a stored revert rate. A day without one is unknown and adds
// nothing to either sum; the deprecated change_failure_rate column is never
// read for it, because its 0 was not measured. No writer stores a revert rate
// yet, so the week has none.
// The inner read names the column `repo_metrics_daily.prs_merged` and uses its
// own aliases, because a bare `prs_merged` there resolves to the aggregate
// alias of the same name and ClickHouse refuses the nested aggregate.
func fetchRepoMetrics(ctx context.Context, client QueryClient, orgID string, start, end time.Time) (out []repoMetricsRow, err error) {
	query := `
        SELECT
          sum(prs_merged) AS prs_merged,
          avg(pr_first_review_p50_hours) AS pr_first_review_p50_hours,
          avg(single_owner_file_ratio_30d) AS single_owner_file_ratio_30d,
          avg(code_ownership_gini) AS code_ownership_gini,
          min(bus_factor) AS bus_factor,
          toFloat64(sum(revert_rate_day * merged_prs) / nullIf(sumIf(merged_prs, isNotNull(revert_rate_day)), 0)) AS revert_rate,
          avg(mttr_hours) AS mttr_hours,
          count() AS repo_metrics_known_count
        FROM (
          SELECT
            day,
            repo_id,
            argMax(
              tuple(
                repo_metrics_daily.prs_merged, repo_metrics_daily.pr_first_review_p50_hours,
                repo_metrics_daily.single_owner_file_ratio_30d, repo_metrics_daily.code_ownership_gini,
                repo_metrics_daily.bus_factor, repo_metrics_daily.revert_rate, repo_metrics_daily.mttr_hours,
                repo_metrics_daily.retracted),
              (repo_metrics_daily.computed_at, cityHash64(tuple(
                repo_metrics_daily.prs_merged, repo_metrics_daily.pr_first_review_p50_hours,
                repo_metrics_daily.single_owner_file_ratio_30d, repo_metrics_daily.code_ownership_gini,
                repo_metrics_daily.bus_factor, repo_metrics_daily.revert_rate, repo_metrics_daily.mttr_hours,
                repo_metrics_daily.retracted)))
            ) AS picked,
            picked.1 AS prs_merged,
            picked.2 AS pr_first_review_p50_hours,
            picked.3 AS single_owner_file_ratio_30d,
            picked.4 AS code_ownership_gini,
            picked.5 AS bus_factor,
            picked.6 AS revert_rate_day,
            picked.1 AS merged_prs,
            picked.7 AS mttr_hours,
            picked.8 AS retracted
          FROM repo_metrics_daily
          WHERE org_id = {org_id:String}
            AND day >= {start:Date} AND day < {end:Date}
          GROUP BY day, repo_id
        ) AS newest
        WHERE ` + liverow.Predicate("repo_metrics_daily", "newest")

	bindings := periodBindings(orgID, start, end, nil)
	rows, err := client.Query(ctx, query, bindings)
	if err != nil {
		return nil, fmt.Errorf("operatingreview: repo_metrics query: %w", err)
	}
	defer closeRows(rows, &err)

	for rows.Next() {
		var prsMerged uint64
		var prFirstReviewP50 *float64
		var singleOwnerRatio, codeOwnershipGini float64
		var busFactor uint32
		var revertRate *float64
		var mttrHours *float64
		var knownCount uint64
		if scanErr := rows.Scan(&prsMerged, &prFirstReviewP50, &singleOwnerRatio, &codeOwnershipGini, &busFactor, &revertRate, &mttrHours, &knownCount); scanErr != nil {
			return nil, fmt.Errorf("operatingreview: repo_metrics scan: %w", scanErr)
		}
		out = append(out, repoMetricsRow{
			prsMerged:               float64(prsMerged),
			prFirstReviewP50Hours:   prFirstReviewP50,
			singleOwnerFileRatio30d: knownCountGuard(ctx, "ownership_concentration", singleOwnerRatio, knownCount),
			codeOwnershipGini:       codeOwnershipGini,
			busFactor:               float64(busFactor),
			revertRate:              revertRate,
			mttrHours:               mttrHours,
			storedRows:              knownCount,
		})
	}
	return out, rows.Err()
}

// changeFailureAggRow is the week's summed change-failure counts
// (repo_change_failure_daily, newest computed_at per repository and day).
// storedRows is the number of (repository, day) rows the week holds.
type changeFailureAggRow struct {
	view changefailure.View
}

// fetchChangeFailureAgg reads the organisation's change-failure counts for
// the week and the number of stored rows behind them (CHAOS-8981). The rate
// itself is changefailure.Evaluate over the sum, never an average of daily
// rates.
func fetchChangeFailureAgg(ctx context.Context, client QueryClient, orgID string, start, end time.Time) (out []changeFailureAggRow, err error) {
	query := `
        SELECT ` + changefailure.ViewSumsSQL + `
        FROM ` + changefailure.LatestRowsSQL("start", "end", "")

	bindings := periodBindings(orgID, start, end, nil)
	rows, err := client.Query(ctx, query, bindings)
	if err != nil {
		return nil, fmt.Errorf("operatingreview: change_failure query: %w", err)
	}
	defer closeRows(rows, &err)

	for rows.Next() {
		var row changeFailureAggRow
		if scanErr := rows.Scan(changefailure.ViewScanDest(&row.view)...); scanErr != nil {
			return nil, fmt.Errorf("operatingreview: change_failure scan: %w", scanErr)
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

type hotspotsAggRow struct {
	// riskScore is nil when hotspotsCount == 0 -- CHAOS-4563's known_count
	// guard, see this package doc comment's "Zero-row average guard"
	// section. avg(latest_risk_score) is a plain (non-Nullable) Float64
	// aggregate (file_hotspot_daily.risk_score Float64,
	// internal/chmigrate/history/007_complexity_investment_issues.sql:48), so
	// ClickHouse returns NaN, not NULL, when the HAVING-filtered inner
	// subquery is empty -- the exact CHAOS-4534 "hotspot_risk_score"
	// reachable case. hotspotsCount (count() in the SAME query, already
	// present before this fix) is the scanned-count companion column that
	// decides it -- never a math.IsNaN check on riskScore itself.
	riskScore     *float64
	hotspotsCount float64
}

// fetchHotspotsAgg ports the "hotspots" query verbatim
// (metrics/operating_review.py:212-229). Distinct from, and unrelated to,
// this repo's OWN hotspots.go package (the ported `hotspots` GraphQL
// operation, CHAOS-4369) -- this is operatingReview's own risk-summary
// query over the same table, a different SELECT shape entirely.
func fetchHotspotsAgg(ctx context.Context, client QueryClient, orgID string, start, end time.Time) (out []hotspotsAggRow, err error) {
	query := `
        SELECT avg(latest_risk_score) AS risk_score, count() AS hotspots_count
        FROM (
          SELECT
            day,
            repo_id,
            file_path,
            argMax(file_hotspot_daily.risk_score,
              (file_hotspot_daily.computed_at, cityHash64(tuple(file_hotspot_daily.risk_score)))) AS latest_risk_score
          FROM file_hotspot_daily
          WHERE org_id = {org_id:String}
            AND day >= {start:Date} AND day < {end:Date}
          GROUP BY day, repo_id, file_path
          HAVING latest_risk_score > 0
        )`

	bindings := periodBindings(orgID, start, end, nil)
	rows, err := client.Query(ctx, query, bindings)
	if err != nil {
		return nil, fmt.Errorf("operatingreview: hotspots query: %w", err)
	}
	defer closeRows(rows, &err)

	for rows.Next() {
		var riskScore float64
		var hotspotsCount uint64
		if scanErr := rows.Scan(&riskScore, &hotspotsCount); scanErr != nil {
			return nil, fmt.Errorf("operatingreview: hotspots scan: %w", scanErr)
		}
		out = append(out, hotspotsAggRow{riskScore: knownCountGuard(ctx, "hotspot_risk_score", riskScore, hotspotsCount), hotspotsCount: float64(hotspotsCount)})
	}
	return out, rows.Err()
}

type complexityAggRow struct {
	// cyclomaticPerKloc is nil when the query's companion count is 0 --
	// same CHAOS-4563 known_count guard as hotspotsAggRow.riskScore above.
	// repo_complexity_daily.cyclomatic_per_kloc is a plain Float64
	// (internal/chmigrate/history/007_complexity_investment_issues.sql:28), so
	// an empty window's avg() is NaN, matching CHAOS-4534's
	// "complexity_per_kloc" reachable case. Unlike hotspotsAggRow, this
	// query had no pre-existing count() column -- one is added below
	// (`complexity_known_count`) purely to carry the guard; it is not a
	// Python source line, since Python's own query has no such guard
	// either (CHAOS-4534: neither plane is correct today).
	cyclomaticPerKloc *float64
}

// fetchComplexityAgg ports the "complexity" query verbatim
// (metrics/operating_review.py:230-245), plus the CHAOS-4563
// known_count guard: `count() AS complexity_known_count` added to the
// outer SELECT (not present in the Python source -- see cyclomaticPerKloc's
// doc comment).
func fetchComplexityAgg(ctx context.Context, client QueryClient, orgID string, start, end time.Time) (out []complexityAggRow, err error) {
	query := `
        SELECT avg(cyclomatic_per_kloc) AS cyclomatic_per_kloc, count() AS complexity_known_count
        FROM (
          SELECT
            day,
            repo_id,
            argMax(repo_complexity_daily.cyclomatic_per_kloc,
              (repo_complexity_daily.computed_at, cityHash64(tuple(repo_complexity_daily.cyclomatic_per_kloc)))) AS cyclomatic_per_kloc
          FROM repo_complexity_daily
          WHERE org_id = {org_id:String}
            AND day >= {start:Date} AND day < {end:Date}
          GROUP BY day, repo_id
        )`

	bindings := periodBindings(orgID, start, end, nil)
	rows, err := client.Query(ctx, query, bindings)
	if err != nil {
		return nil, fmt.Errorf("operatingreview: complexity query: %w", err)
	}
	defer closeRows(rows, &err)

	for rows.Next() {
		var cyclomaticPerKloc float64
		var knownCount uint64
		if scanErr := rows.Scan(&cyclomaticPerKloc, &knownCount); scanErr != nil {
			return nil, fmt.Errorf("operatingreview: complexity scan: %w", scanErr)
		}
		out = append(out, complexityAggRow{cyclomaticPerKloc: knownCountGuard(ctx, "complexity_per_kloc", cyclomaticPerKloc, knownCount)})
	}
	return out, rows.Err()
}

type deploymentsAggRow struct {
	deploymentsCount       float64
	failedDeploymentsCount float64
	// storedRows is deployments_known_count (CHAOS-8115, Go-only): the number
	// of (day, repo) rows the week holds. The aggregate always returns one
	// row, and sum() over no rows is 0, so only this count tells a week with
	// no stored row from a week of stored zeros.
	storedRows uint64
}

// fetchDeploymentsAgg ports the "deployments" query verbatim
// (metrics/operating_review.py:246-264).
func fetchDeploymentsAgg(ctx context.Context, client QueryClient, orgID string, start, end time.Time) (out []deploymentsAggRow, err error) {
	query := `
        SELECT
          sum(deployments_count) AS deployments_count,
          sum(failed_deployments_count) AS failed_deployments_count,
          count() AS deployments_known_count
        FROM (
          SELECT
            day,
            repo_id,
            argMax(
              tuple(
                deploy_metrics_daily.deployments_count, deploy_metrics_daily.failed_deployments_count,
                deploy_metrics_daily.retracted),
              (deploy_metrics_daily.computed_at, cityHash64(tuple(
                deploy_metrics_daily.deployments_count, deploy_metrics_daily.failed_deployments_count,
                deploy_metrics_daily.retracted)))
            ) AS picked,
            picked.1 AS deployments_count,
            picked.2 AS failed_deployments_count,
            picked.3 AS retracted
          FROM deploy_metrics_daily
          WHERE org_id = {org_id:String}
            AND day >= {start:Date} AND day < {end:Date}
          GROUP BY day, repo_id
        ) AS newest
        WHERE ` + liverow.Predicate("deploy_metrics_daily", "newest")

	bindings := periodBindings(orgID, start, end, nil)
	rows, err := client.Query(ctx, query, bindings)
	if err != nil {
		return nil, fmt.Errorf("operatingreview: deployments query: %w", err)
	}
	defer closeRows(rows, &err)

	for rows.Next() {
		var deploymentsCount, failedDeploymentsCount, knownCount uint64
		if scanErr := rows.Scan(&deploymentsCount, &failedDeploymentsCount, &knownCount); scanErr != nil {
			return nil, fmt.Errorf("operatingreview: deployments scan: %w", scanErr)
		}
		out = append(out, deploymentsAggRow{
			deploymentsCount:       float64(deploymentsCount),
			failedDeploymentsCount: float64(failedDeploymentsCount),
			storedRows:             knownCount,
		})
	}
	return out, rows.Err()
}

type incidentsAggRow struct {
	incidentsCount float64
	mttrP50Hours   *float64
	// storedRows is incidents_known_count (CHAOS-8115, Go-only); see
	// deploymentsAggRow.storedRows.
	storedRows uint64
}

// fetchIncidentsAgg ports the "incidents" query verbatim
// (metrics/operating_review.py:265-281).
// mttr_p50_hours is Nullable(Float64) on incident_metrics_daily;
// tuple-wrapped so argMax cannot skip the newest row when it carries
// NULL.
func fetchIncidentsAgg(ctx context.Context, client QueryClient, orgID string, start, end time.Time) (out []incidentsAggRow, err error) {
	query := `
        SELECT sum(incidents_count) AS incidents_count, avg(mttr_p50_hours) AS mttr_p50_hours,
          count() AS incidents_known_count
        FROM (
          SELECT
            day,
            repo_id,
            argMax(
              tuple(
                incident_metrics_daily.incidents_count, incident_metrics_daily.mttr_p50_hours,
                incident_metrics_daily.retracted),
              (incident_metrics_daily.computed_at, cityHash64(tuple(
                incident_metrics_daily.incidents_count, incident_metrics_daily.mttr_p50_hours,
                incident_metrics_daily.retracted)))
            ) AS picked,
            picked.1 AS incidents_count,
            picked.2 AS mttr_p50_hours,
            picked.3 AS retracted
          FROM incident_metrics_daily
          WHERE org_id = {org_id:String}
            AND day >= {start:Date} AND day < {end:Date}
          GROUP BY day, repo_id
        ) AS newest
        WHERE ` + liverow.Predicate("incident_metrics_daily", "newest")

	bindings := periodBindings(orgID, start, end, nil)
	rows, err := client.Query(ctx, query, bindings)
	if err != nil {
		return nil, fmt.Errorf("operatingreview: incidents query: %w", err)
	}
	defer closeRows(rows, &err)

	for rows.Next() {
		var incidentsCount, knownCount uint64
		var mttrP50 *float64
		if scanErr := rows.Scan(&incidentsCount, &mttrP50, &knownCount); scanErr != nil {
			return nil, fmt.Errorf("operatingreview: incidents scan: %w", scanErr)
		}
		out = append(out, incidentsAggRow{incidentsCount: float64(incidentsCount), mttrP50Hours: mttrP50, storedRows: knownCount})
	}
	return out, rows.Err()
}

// investmentRow is one canonical theme of the week: its work (OperatingReviewMeasure) over the units that END in the
// week (the Jev categorization, work_unit_investments: the Investment page's own read; CHAOS-9199).
type investmentRow struct {
	theme string
	value float64
}

// ownershipAsOf is the instant team ownership is read at: the week's end, or now for a week that has
// not ended (ownership is as-synced, never historical).
func ownershipAsOf(weekEnd time.Time) time.Time {
	if now := time.Now().UTC(); weekEnd.After(now) {
		return now
	}
	return weekEnd
}

// fetchInvestment reads the week's work per canonical theme from the categorization the
// Investment page reads (investmentexplain.FetchInvestmentThemeEffort: the latest row of each
// unit, every categorization status, a unit dated by its END day as the Home tile dates it).
// A week with units but no effort stores zeros (a stored zero is not a missing week).
// A team selection narrows to the repositories the teams own (teamscope), never to a team column.
// DECLARED DIVERGENCE from the reference, which summed delivery_units of
// investment_metrics_daily by the legacy rule classifier's investment_area (CHAOS-9195, D5933).
func fetchInvestment(ctx context.Context, client QueryClient, orgID string, teams teamSelection, start, end time.Time, sized bool) ([]investmentRow, *readers.SizingCoverage, error) {
	reader, err := investmentexplain.NewReader(client)
	if err != nil {
		return nil, nil, fmt.Errorf("operatingreview: investment: %w", err)
	}
	measure := investmentexplain.OperatingReviewMeasure
	if sized {
		measure = investmentexplain.OperatingReviewSizedMeasure
	}
	filters := investmentexplain.BreakdownFilters{OrgID: orgID, StartTS: start, EndTS: end, DatedByEnd: true, Measure: measure}
	if len(teams) > 0 {
		filters.TeamScopeCondition, filters.TeamScopeBindings = teamscope.RepoCondition(orgID, "repo_id", []string(teams), ownershipAsOf(end))
		filters.TeamIDs, filters.TeamAsOf = []string(teams), ownershipAsOf(end)
	}
	themeRows, err := reader.FetchInvestmentThemeEffort(ctx, filters)
	if err != nil {
		return nil, nil, fmt.Errorf("operatingreview: investment query: %w", err)
	}
	// ISSUE_SIZE is never served without the coverage that labels it (D6027): a failed coverage read fails the
	// whole investment read, which the caller degrades to "no data" like any other failed table.
	var sizing *readers.SizingCoverage
	if sized {
		coverage, err := reader.FetchSizingCoverage(ctx, filters)
		if err != nil {
			return nil, nil, fmt.Errorf("operatingreview: investment sizing query: %w", err)
		}
		sizing = &coverage
	}
	slog.DebugContext(ctx, "operatingreview: investment read", "measure", measure, "themes", len(themeRows), "sized_read", sizing != nil)
	var out []investmentRow
	for _, row := range themeRows {
		if units.IsTheme(row.Theme) {
			out = append(out, investmentRow{theme: row.Theme, value: row.Value})
		}
	}
	return out, sizing, nil
}

type sizedInvestmentKey struct{}

// WithSizedInvestment asks for the investment section in ISSUE_SIZE with its sizing coverage (CHAOS-9873, D6027,
// D6032). The GraphQL resolver sets it only for a document that selects the section's whole sizing; every other
// caller reads the section in work units.
func WithSizedInvestment(ctx context.Context) context.Context {
	return context.WithValue(ctx, sizedInvestmentKey{}, true)
}

func sizedInvestmentRequested(ctx context.Context) bool {
	sized, _ := ctx.Value(sizedInvestmentKey{}).(bool)
	return sized
}

// impactNewestOrder orders the versions of one ai_impact_metrics_daily key: the newest computed_at, then a hash of
// the version's values, so two versions that share a computed_at serve one of them whatever the scan order. The hash
// covers the same columns in the same order as the AI analytics reads of the table, so the operating review and those
// pages serve the same version of a tied key.
const impactNewestOrder = `(ai_impact_metrics_daily.computed_at, cityHash64(tuple(
    ai_impact_metrics_daily.prs_total, ai_impact_metrics_daily.prs_merged,
    ai_impact_metrics_daily.ai_assisted_prs, ai_impact_metrics_daily.agent_created_prs,
    ai_impact_metrics_daily.human_prs, ai_impact_metrics_daily.unknown_prs,
    ai_impact_metrics_daily.ai_assisted_pr_ratio, ai_impact_metrics_daily.cycle_time_avg_hours,
    ai_impact_metrics_daily.ai_cycle_time_delta_hours, ai_impact_metrics_daily.reviews_per_pr,
    ai_impact_metrics_daily.ai_review_amplification, ai_impact_metrics_daily.changes_requested_per_pr,
    ai_impact_metrics_daily.rework_prs, ai_impact_metrics_daily.rework_drag_rate,
    ai_impact_metrics_daily.followup_commits_count, ai_impact_metrics_daily.revert_prs,
    ai_impact_metrics_daily.revert_rate, ai_impact_metrics_daily.incidents_count,
    ai_impact_metrics_daily.incident_drag_rate, ai_impact_metrics_daily.test_gap_prs,
    ai_impact_metrics_daily.test_gap_rate, ai_impact_metrics_daily.leverage_prs_component,
    ai_impact_metrics_daily.leverage_cycle_time_component, ai_impact_metrics_daily.leverage_review_component,
    ai_impact_metrics_daily.leverage_rework_component, ai_impact_metrics_daily.leverage_test_component,
    ai_impact_metrics_daily.leverage_incident_component)))`

type aiImpactRow struct {
	prsTotal              float64
	aiAssistedPrs         float64
	agentCreatedPrs       float64
	humanPrs              float64
	unknownPrs            float64
	aiCycleTimeDeltaHours *float64
	aiReviewAmplification *float64
	reworkDragRate        *float64
	testGapRate           *float64
	incidentDragRate      *float64
}

// CHAOS-9676: the stored ai_assisted_prs, agent_created_prs, human_prs and
// unknown_prs carry the whole (day, repository, team, work type) group's counts
// on EVERY bucket row of the group, so summing one of them over the bucket rows
// counted the group once per emitted bucket row and the adoption ratio read
// too high. The query now takes each of the four from the row's own bucket: the
// prs_total of the ai_assisted, agent_created, human and unknown rows.
//
// fetchAIImpact ports the "ai_impact" query verbatim
// (metrics/operating_review.py:302-342). Verified column-by-column against
// migration 036_ai_metrics.sql's real ai_impact_metrics_daily schema --
// every referenced column exists (unlike ai_governance; see
// fetchAIGovernance's doc comment), so no divergence here.
// ai_cycle_time_delta_hours, ai_review_amplification, rework_drag_rate,
// test_gap_rate and incident_drag_rate are Nullable(Float64) on
// ai_impact_metrics_daily; each is tuple-wrapped so argMax cannot skip a
// newest row that carries NULL in one of them.
func fetchAIImpact(ctx context.Context, client QueryClient, orgID string, teams teamSelection, start, end time.Time) (out []aiImpactRow, err error) {
	teamFilter, _, teamBinding := teamClauses(teams)
	query := `
        SELECT
          attribution_bucket,
          sum(prs_total) AS bucket_prs_total,
          if(attribution_bucket = 'ai_assisted', bucket_prs_total, 0) AS bucket_ai_assisted_prs,
          if(attribution_bucket = 'agent_created', bucket_prs_total, 0) AS bucket_agent_created_prs,
          if(attribution_bucket = 'human', bucket_prs_total, 0) AS bucket_human_prs,
          if(attribution_bucket = 'unknown', bucket_prs_total, 0) AS bucket_unknown_prs,
          avg(ai_cycle_time_delta_hours) AS ai_cycle_time_delta_hours,
          avg(ai_review_amplification) AS ai_review_amplification,
          avg(rework_drag_rate) AS rework_drag_rate,
          avg(test_gap_rate) AS test_gap_rate,
          avg(incident_drag_rate) AS incident_drag_rate
        FROM (
          SELECT
            day,
            repo_id,
            team_id,
            work_type,
            attribution_bucket,
            argMax(
              tuple(
                ai_impact_metrics_daily.prs_total, ai_impact_metrics_daily.ai_assisted_prs,
                ai_impact_metrics_daily.agent_created_prs, ai_impact_metrics_daily.human_prs,
                ai_impact_metrics_daily.unknown_prs, ai_impact_metrics_daily.ai_cycle_time_delta_hours,
                ai_impact_metrics_daily.ai_review_amplification, ai_impact_metrics_daily.rework_drag_rate,
                ai_impact_metrics_daily.test_gap_rate, ai_impact_metrics_daily.incident_drag_rate),
              ` + impactNewestOrder + `
            ) AS picked,
            picked.1 AS prs_total,
            picked.2 AS ai_assisted_prs,
            picked.3 AS agent_created_prs,
            picked.4 AS human_prs,
            picked.5 AS unknown_prs,
            picked.6 AS ai_cycle_time_delta_hours,
            picked.7 AS ai_review_amplification,
            picked.8 AS rework_drag_rate,
            picked.9 AS test_gap_rate,
            picked.10 AS incident_drag_rate
          FROM ai_impact_metrics_daily
          WHERE org_id = {org_id:String}
            ` + teamFilter + `
            AND day >= {start:Date} AND day < {end:Date}
          GROUP BY day, repo_id, team_id, work_type, attribution_bucket
        )
        GROUP BY attribution_bucket`

	bindings := periodBindings(orgID, start, end, teamBinding)
	rows, err := client.Query(ctx, query, bindings)
	if err != nil {
		return nil, fmt.Errorf("operatingreview: ai_impact query: %w", err)
	}
	defer closeRows(rows, &err)

	for rows.Next() {
		var bucket string
		var prsTotal, aiAssistedPrs, agentCreatedPrs, humanPrs, unknownPrs float64
		var aiCycleTimeDelta, aiReviewAmp, reworkDrag, testGap, incidentDrag *float64
		if scanErr := rows.Scan(&bucket, &prsTotal, &aiAssistedPrs, &agentCreatedPrs, &humanPrs, &unknownPrs, &aiCycleTimeDelta, &aiReviewAmp, &reworkDrag, &testGap, &incidentDrag); scanErr != nil {
			return nil, fmt.Errorf("operatingreview: ai_impact scan: %w", scanErr)
		}
		switch bucket {
		case "ai_assisted", "agent_created", "ai_review":
		default:
			// Only AI buckets measure AI impact. Human rows are the baseline
			// the deltas are taken against (CHAOS-10020) and bot rows are
			// neither AI nor human (chris, D6045); both still count as pull
			// requests, but neither is a term in an AI average.
			aiCycleTimeDelta, aiReviewAmp, reworkDrag, testGap, incidentDrag = nil, nil, nil, nil, nil
			slog.DebugContext(ctx, "operatingreview: non-AI bucket excluded from AI measures", "bucket", bucket)
		}
		out = append(out, aiImpactRow{
			prsTotal:              prsTotal,
			aiAssistedPrs:         aiAssistedPrs,
			agentCreatedPrs:       agentCreatedPrs,
			humanPrs:              humanPrs,
			unknownPrs:            unknownPrs,
			aiCycleTimeDeltaHours: aiCycleTimeDelta,
			aiReviewAmplification: aiReviewAmp,
			reworkDragRate:        reworkDrag,
			testGapRate:           testGap,
			incidentDragRate:      incidentDrag,
		})
	}
	return out, rows.Err()
}

// aiGovernanceRawRow is one (day, team_id, repo_id) group's LATEST raw
// governance-artifact counts -- the REAL columns of
// ai_governance_coverage_daily (migration 038_ai_governance.sql:26-41),
// collapsed with the same argMax(<col>, computed_at) discipline every
// other table in this package uses.
type aiGovernanceRawRow struct {
	aiArtifacts        float64
	declaredArtifacts  float64
	humanReviewedPrs   float64
	securityScannedPrs float64
	inPolicyArtifacts  float64
}

// fetchAIGovernance is the ONE query in this package that is a Go-side FIX,
// not a verbatim port -- CHAOS-4505, ruled by the orchestrator (option (a):
// fix in Go, declare the divergence) after being reported before being
// written.
//
// THE DEFECT (Python, unfixed, main tip 4464c83c1): the "ai_governance"
// query (metrics/operating_review.py:343-367) selects
// `argMax(declaration_coverage, computed_at)`,
// `human_review_coverage`, `security_scan_coverage`, `in_policy_coverage`
// FROM ai_governance_coverage_daily. NONE of those four names are columns
// of that table -- verified against migration 038_ai_governance.sql:26-41,
// whose real columns are `ai_artifacts`, `declared_artifacts`,
// `human_reviewed_prs`, `security_scanned_prs`, `in_policy_artifacts`
// (raw counts). The four names Python's SQL selects are Python
// `@property` RATIOS on a DIFFERENT, ORM-style dataclass,
// `AIGovernanceCoverageDaily` (audit/ai_governance/models.py:125-158,
// main 84875aa4, byte-identical) -- `resolvers/ai.py:1116` reads them
// correctly, as `row.declaration_coverage` on a real loaded row object,
// never as a raw SQL column. operating_review.py's raw SQL copy-pasted
// the derived-property names as if they were table columns; run against a
// real ClickHouse engine this query fails with an unknown-identifier
// error.
//
// THE BLAST RADIUS (Python, TODAY, in production): resolvers/
// operating_review.py:66-96's `_fetch_period_rows` wraps EVERY one of the
// ten queries in its own try/except, logs (`logger.exception`, so this is
// a steady, MEASURABLE stream in prod logs, not a silent failure), and
// defaults that table's rows to `[]` on failure. Tracing
// `_ai_governance_coverage` (metrics/operating_review.py:847-857) with
// `rows=[]`: `_avg([], key)` returns 0.0 for all four inputs, `present =
// [v for v in coverage if v > 0]` is then empty, so the function returns
// 0.0 unconditionally. `ai_governance_coverage` and `ai_opportunity_signals`
// (which folds the same call in, line 871) are therefore pinned to 0.0 in
// EVERY real operatingReview response today. Untested:
// tests/metrics/test_operating_review.py hand-builds
// `OperatingReviewRows(ai_governance=[{"declaration_coverage": 0.9, ...}])`
// directly (lines 80-82, 137-139), never through
// build_operating_review_queries -- the same "mock-only, no live-engine
// proof" gap class root AGENTS.md already names for argMax syntax, here
// hitting column existence instead.
//
// THE FIX: fetch the table's REAL columns (raw counts, argMax-collapsed
// per (day, team_id, repo_id) -- the exact grain the broken query's inner
// subquery already used). aiGovernanceCoverage sums each numerator and
// denominator across those rows, then computes one ratio per coverage kind.
// This avoids giving a small group the same period weight as a large group
// (CHAOS-8524). aiGovernanceRatio preserves the 1.0 "fully covered" default
// when the total denominator is zero.
//
// EXPECTED DUAL-RUN DIVERGENCE: Python returns 0.0 for
// ai_governance_coverage/ai_opportunity_signals in every real response
// (the query never executes). Go returns the real ratio. A dual-run MATCH
// on this query would mean the fix did not take effect -- see this
// package's proof for the declared expected-divergence list.
func fetchAIGovernance(ctx context.Context, client QueryClient, orgID string, teams teamSelection, start, end time.Time) (out []aiGovernanceRawRow, err error) {
	teamFilter, _, teamBinding := teamClauses(teams)
	query := `
        SELECT
          day,
          team_id,
          repo_id,
          ai_artifacts,
          declared_artifacts,
          human_reviewed_prs,
          security_scanned_prs,
          in_policy_artifacts
        FROM (
          SELECT
            day,
            team_id,
            repo_id,
            argMax(
              tuple(
                ai_governance_coverage_daily.ai_artifacts, ai_governance_coverage_daily.declared_artifacts,
                ai_governance_coverage_daily.human_reviewed_prs,
                ai_governance_coverage_daily.security_scanned_prs,
                ai_governance_coverage_daily.in_policy_artifacts),
              (ai_governance_coverage_daily.computed_at, cityHash64(tuple(
                ai_governance_coverage_daily.ai_artifacts, ai_governance_coverage_daily.declared_artifacts,
                ai_governance_coverage_daily.human_reviewed_prs,
                ai_governance_coverage_daily.security_scanned_prs,
                ai_governance_coverage_daily.in_policy_artifacts)))
            ) AS picked,
            picked.1 AS ai_artifacts,
            picked.2 AS declared_artifacts,
            picked.3 AS human_reviewed_prs,
            picked.4 AS security_scanned_prs,
            picked.5 AS in_policy_artifacts
          FROM ai_governance_coverage_daily
          WHERE org_id = {org_id:String}
            ` + teamFilter + `
            AND day >= {start:Date} AND day < {end:Date}
          GROUP BY day, team_id, repo_id
        ) AS newest
        WHERE ` + liverow.Predicate("ai_governance_coverage_daily", "newest")

	bindings := periodBindings(orgID, start, end, teamBinding)
	rows, err := client.Query(ctx, query, bindings)
	if err != nil {
		return nil, fmt.Errorf("operatingreview: ai_governance query: %w", err)
	}
	defer closeRows(rows, &err)

	for rows.Next() {
		var day time.Time
		var groupTeamID *string
		var groupRepoID *string
		var aiArtifacts, declaredArtifacts, humanReviewedPrs, securityScannedPrs, inPolicyArtifacts uint64
		if scanErr := rows.Scan(&day, &groupTeamID, &groupRepoID, &aiArtifacts, &declaredArtifacts, &humanReviewedPrs, &securityScannedPrs, &inPolicyArtifacts); scanErr != nil {
			return nil, fmt.Errorf("operatingreview: ai_governance scan: %w", scanErr)
		}
		out = append(out, aiGovernanceRawRow{
			aiArtifacts:        float64(aiArtifacts),
			declaredArtifacts:  float64(declaredArtifacts),
			humanReviewedPrs:   float64(humanReviewedPrs),
			securityScannedPrs: float64(securityScannedPrs),
			inPolicyArtifacts:  float64(inPolicyArtifacts),
		})
	}
	return out, rows.Err()
}

// aiGovernanceRatio ports AIGovernanceCoverageDaily's _ratio EXACTLY
// (audit/ai_governance/models.py:156-158): 1.0 when the denominator is
// <= 0 ("fully covered" when there is no AI activity to measure coverage
// against -- NOT the same as 0.0, and getting this backwards would invert
// the metric for every org with no AI usage), else numerator/denominator.
func aiGovernanceRatio(numerator, denominator float64) float64 {
	if denominator <= 0 {
		return 1.0
	}
	return numerator / denominator
}

// aiGovernanceCoverage calculates each coverage kind from all returned raw
// counts. It weights every artifact once across the selected period instead
// of averaging the ratios for individual (day, team_id, repo_id) groups.
// Empty rows are missing data and remain 0.0; present rows with no AI
// artifacts remain fully covered through aiGovernanceRatio.
func aiGovernanceCoverage(rows []aiGovernanceRawRow) float64 {
	if len(rows) == 0 {
		return 0.0
	}

	var total aiGovernanceRawRow
	for _, row := range rows {
		total.aiArtifacts += row.aiArtifacts
		total.declaredArtifacts += row.declaredArtifacts
		total.humanReviewedPrs += row.humanReviewedPrs
		total.securityScannedPrs += row.securityScannedPrs
		total.inPolicyArtifacts += row.inPolicyArtifacts
	}

	coverage := []float64{
		aiGovernanceRatio(total.declaredArtifacts, total.aiArtifacts),
		aiGovernanceRatio(total.humanReviewedPrs, total.aiArtifacts),
		aiGovernanceRatio(total.securityScannedPrs, total.aiArtifacts),
		aiGovernanceRatio(total.inPolicyArtifacts, total.aiArtifacts),
	}
	var present []float64
	for _, v := range coverage {
		if v > 0 {
			present = append(present, v)
		}
	}
	if len(present) == 0 {
		return 0.0
	}
	var coverageTotal float64
	for _, v := range present {
		coverageTotal += v
	}
	return coverageTotal / float64(len(present))
}

// ---------------------------------------------------------------------------
// Period fetch orchestration -- ports resolve_operating_review's
// _fetch_period_rows (resolvers/operating_review.py:66-96) verbatim,
// INCLUDING the per-table try/except-and-default-to-empty behavior. This
// is why fetchPeriodRows itself never returns an error for an individual
// table's failure -- only a true precondition failure (nil client) aborts,
// checked once by the caller (Resolve), same as every sibling package.
// ---------------------------------------------------------------------------

type periodRows struct {
	workItems      []workItemsRow
	stateDurations []stateDurationRow
	repoMetrics    []repoMetricsRow
	hotspots       []hotspotsAggRow
	complexity     []complexityAggRow
	deployments    []deploymentsAggRow
	changeFailure  []changeFailureAggRow
	incidents      []incidentsAggRow
	// mttrPooledP50 and mttrPooledMean are the week's MTTR pooled over the raw samples, the value the report charts
	// (pooledmttr.MTTR); nil = no sample.
	mttrPooledP50, mttrPooledMean *float64
	investment                    []investmentRow
	// investmentSizing is the sizing coverage of the week's units, read only when the investment section is read in
	// ISSUE_SIZE (CHAOS-9873); nil otherwise.
	investmentSizing *readers.SizingCoverage
	// investmentSized says the investment rows above are in ISSUE_SIZE: the section's unit and its sizing follow it.
	investmentSized bool
	aiImpact        []aiImpactRow
	aiGovernance    []aiGovernanceRawRow
	// failed holds the table keys whose read failed in the week (CHAOS-13977); a
	// read stopped by a cancelled request is not in it. nil = no read failed.
	failed readFailures
}

// readFailures is the set of table keys whose read failed in a week.
type readFailures map[string]bool

// degradedReadFailed is the degradedReason of a metric whose value depends on a
// read that failed (CHAOS-13977).
const degradedReadFailed = "READ_FAILED"

// readFailed reports whether err is a failed read: an error that is not the
// request's cancel. A cancelled request context, or an error that wraps
// context.Canceled, is the caller going away, not the store failing.
func readFailed(ctx context.Context, err error) bool {
	return err != nil && ctx.Err() == nil && !errors.Is(err, context.Canceled)
}

// teamClauses returns (teamFilter, teamGroup, teamBinding) mirroring
// build_operating_review_queries' `team_filter`/`team_group` f-string
// splices (metrics/operating_review.py:119-120) exactly: team_filter is
// non-empty (and a binding is returned) only when teamID is set;
// team_group (the extra GROUP BY column that keeps per-team rows from
// collapsing together in cross-team "All Teams" mode, CHAOS-1755) is
// non-empty only when teamID is UNSET -- the two conditions are inverses
// of each other, matching Python exactly.
func teamClauses(teams teamSelection) (teamFilter, teamGroup string, binding *clickhouse.Binding) {
	switch len(teams) {
	case 0:
		return "", ", team_id", nil
	case 1:
		return "AND team_id = {team_id:String}", "", &clickhouse.Binding{Name: "team_id", Value: teams[0]}
	}
	// Several teams (CHAOS-8516): the rows of the selected teams, kept apart per
	// team exactly as the all-teams mode keeps them, so the reducers see the
	// UNION of the teams' stored rows and never a pre-mixed row.
	return "AND team_id IN {team_ids:Array(String)}", ", team_id", &clickhouse.Binding{Name: "team_ids", Value: []string(teams)}
}

// stateDurationsVersionOrder is the version order of each key in the state_durations read: computed_at, then the
// hash of the picked values (CHAOS-14355). The work_items read takes rowview.WorkItemMetricsNewestOrder, the one order
// of work_item_metrics_daily. The one-team source picks each view's version by the same order as the org form
// (rowview.ServedTeamSource, CHAOS-14405), so on a computed_at tie both forms serve one version.
const stateDurationsVersionOrder = rowview.StateDurationsNewestOrder

// workItemSource is the FROM source of a read of a work item daily table. No team
// reads the table. Exactly one team reads the served team view of that team
// (CHAOS-14379): one row per key, the newest row of each view of the key, a live row
// first, then team, org, legacy (rowview.ServedTeamSource); the argMax/GROUP BY of
// the read runs over that row. A team set reads the served team-set view
// (rowview.ServedTeamSetSource, CHAOS-10665): each item once when any team of the
// set owns a live copy; the set is the helper's own predicate on team_ids. Each call
// names its table as a literal, so a census reads the table.
func workItemSource(table string, teams teamSelection) string {
	if len(teams) == 0 {
		return table
	}
	if len(teams) > 1 {
		const setWhere = "day >= {start:Date} AND day < {end:Date}"
		switch table {
		case "work_item_metrics_daily":
			return rowview.ServedTeamSetSource("work_item_metrics_daily", setWhere, rowview.WorkItemMetricsNewestOrder, "team_ids") + " AS work_item_metrics_daily"
		case "work_item_state_durations_daily":
			return rowview.ServedTeamSetSource("work_item_state_durations_daily", setWhere, stateDurationsVersionOrder, "team_ids") + " AS work_item_state_durations_daily"
		}
		panic("operatingreview: no team-set view of " + table)
	}
	const where = "team_id = {team_id:String} AND day >= {start:Date} AND day < {end:Date}"
	switch table {
	case "work_item_metrics_daily":
		return rowview.ServedTeamSource("work_item_metrics_daily", where, rowview.WorkItemMetricsNewestOrder) + " AS work_item_metrics_daily"
	case "work_item_state_durations_daily":
		return rowview.ServedTeamSource("work_item_state_durations_daily", where, stateDurationsVersionOrder) + " AS work_item_state_durations_daily"
	}
	panic("operatingreview: no team view of " + table)
}

// workItemView is the view predicate of a read of a work item daily table: the org
// view, or none when workItemSource already picked the view of one team or of the set.
func workItemView(table string, teams teamSelection) string {
	if len(teams) > 0 {
		return ""
	}
	return "\n            AND " + rowview.OrgPredicate(table, "")
}

// teamSelection is the teams a review is for: none (all teams), one, or several
// (CHAOS-8516). One team gives the statements the one-team review always had,
// none gives the all-teams statements; several is the one new shape.
type teamSelection []string

// selectTeams is the selection of a teamIds argument: blank ids dropped, a
// repeated id kept once, in the order given.
func selectTeams(teamIDs []string) teamSelection {
	seen := make(map[string]bool, len(teamIDs))
	var out teamSelection
	for _, id := range teamIDs {
		if lowerTrim(id) == "" || seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, id)
	}
	return out
}

func periodBindings(orgID string, start, end time.Time, teamBinding *clickhouse.Binding) []clickhouse.Binding {
	bindings := []clickhouse.Binding{
		{Name: "org_id", Value: orgID},
		{Name: "start", Value: formatDay(start)},
		{Name: "end", Value: formatDay(end)},
	}
	if teamBinding != nil {
		bindings = append(bindings, *teamBinding)
	}
	return bindings
}

// fetchPeriodRows ports _fetch_period_rows (resolvers/operating_review.py:
// 66-96) verbatim: end = week_bounds(start)[1] (line 74), then all ten
// tables for [start, end), each query's failure logged and defaulted to
// empty independently -- one broken/missing table degrades only that
// table's section, never the whole response. errSwallow below is this
// function's ONLY logging seam; every one of the ten calls goes through it,
// matching Python's identical `except Exception: logger.exception(...)`
// block repeated at every loop iteration (Python loops over one shared
// try/except inside `for query in build_operating_review_queries(...)`;
// this port has ten call sites instead of one loop body, since each query
// has a distinct Go return type -- same swallow-and-log behavior at every
// one).
func fetchPeriodRows(ctx context.Context, client QueryClient, orgID string, teams teamSelection, start time.Time, mappingAsOf time.Time) periodRows {
	_, end := weekBounds(start)
	var failed readFailures
	swallow := func(table string, err error) {
		errSwallow(ctx, table, err)
		if readFailed(ctx, err) {
			if failed == nil {
				failed = readFailures{}
			}
			failed[table] = true
		}
	}

	workItems, err := fetchWorkItems(ctx, client, orgID, teams, start, end)
	swallow("work_items", err)
	workItems = discardOnError(workItems, err)

	stateDurations, err := fetchStateDurations(ctx, client, orgID, teams, start, end)
	swallow("state_durations", err)
	stateDurations = discardOnError(stateDurations, err)

	repoMetrics, err := fetchRepoMetrics(ctx, client, orgID, start, end)
	swallow("repo_metrics", err)
	repoMetrics = discardOnError(repoMetrics, err)

	hotspots, err := fetchHotspotsAgg(ctx, client, orgID, start, end)
	swallow("hotspots", err)
	hotspots = discardOnError(hotspots, err)

	complexity, err := fetchComplexityAgg(ctx, client, orgID, start, end)
	swallow("complexity", err)
	complexity = discardOnError(complexity, err)

	deployments, err := fetchDeploymentsAgg(ctx, client, orgID, start, end)
	swallow("deployments", err)
	deployments = discardOnError(deployments, err)

	incidents, err := fetchIncidentsAgg(ctx, client, orgID, start, end)
	swallow("incidents", err)
	incidents = discardOnError(incidents, err)

	sized := sizedInvestmentRequested(ctx)
	investment, investmentSizing, err := fetchInvestment(ctx, client, orgID, teams, start, end, sized)
	swallow("investment", err)
	investment = discardOnError(investment, err)
	if err != nil {
		investmentSizing = nil
	}

	aiImpact, err := fetchAIImpact(ctx, client, orgID, teams, start, end)
	swallow("ai_impact", err)
	aiImpact = discardOnError(aiImpact, err)

	aiGovernance, err := fetchAIGovernance(ctx, client, orgID, teams, start, end)
	swallow("ai_governance", err)
	aiGovernance = discardOnError(aiGovernance, err)

	// Read last so the first ten reads keep their order (CHAOS-8981).
	changeFailure, err := fetchChangeFailureAgg(ctx, client, orgID, start, end)
	swallow("change_failure", err)
	changeFailure = discardOnError(changeFailure, err)

	mttrPooledP50, mttrPooledMean, err := pooledmttr.MTTR(ctx, client, orgID, start, end, mappingAsOf)
	swallow("mttr_pooled", err)
	if err != nil {
		mttrPooledP50, mttrPooledMean = nil, nil
	}

	return periodRows{
		mttrPooledP50:    mttrPooledP50,
		mttrPooledMean:   mttrPooledMean,
		workItems:        workItems,
		stateDurations:   stateDurations,
		repoMetrics:      repoMetrics,
		hotspots:         hotspots,
		complexity:       complexity,
		deployments:      deployments,
		changeFailure:    changeFailure,
		incidents:        incidents,
		investment:       investment,
		investmentSizing: investmentSizing,
		investmentSized:  sized,
		aiImpact:         aiImpact,
		aiGovernance:     aiGovernance,
		failed:           failed,
	}
}

// fetchSwallowedCounter counts every per-table fetch failure this package
// swallows (returns partial data for instead of a hard error) -- the
// orchestrator's ruling on this port's SECOND expected divergence (see
// the package doc comment's "Per-table error isolation" section): match
// Python's swallow-and-degrade SHAPE exactly, but make the failure LOUD,
// which Python's `logger.exception` alone is not (it only reaches log
// aggregation, never metrics/alerting). Declared locally in this leaf
// package rather than one layer up in graph/telemetry.go (every sibling
// operation's convention) because the per-TABLE granularity this counter
// needs only exists inside fetchPeriodRows -- graph/telemetry.go's spans
// wrap the whole Resolve call and cannot see an individual table's
// failure. mustSwallowCounter mirrors graph/telemetry.go's mustCounter
// exactly: an Int64Counter never returns nil even on error, so a broken
// meter provider must not panic a resolver it instruments.
var fetchSwallowedCounter = mustSwallowCounter()

func mustSwallowCounter() metric.Int64Counter {
	meter := otel.Meter("github.com/full-chaos/dev-health-ops/internal/queryapi/operatingreview")
	counter, err := meter.Int64Counter(
		"devhealth_query_api_operating_review_fetch_swallowed_total",
		metric.WithDescription("operatingReview per-table ClickHouse fetch failures swallowed into an empty section instead of erroring, by table key"),
	)
	if err != nil {
		counter, _ = otel.GetMeterProvider().Meter("noop").Int64Counter("devhealth_query_api_operating_review_fetch_swallowed_total")
	}
	return counter
}

// knownCountGuardFiredCounter counts every CHAOS-4563 known_count guard
// trip -- i.e. every time knownCountGuard discarded a raw scanned value
// (NaN on the live path) in favor of nil because its query's companion
// count was 0 -- tagged by `field`, a closed vocabulary of the guard
// sites' GraphQL metric keys (hotspot_risk_score, ownership_concentration,
// complexity_per_kloc). change_failure_rate left this vocabulary with
// CHAOS-8981: its states are changefailure.Evaluate's, not a guard's.
// This is telemetry FOR THE GUARD ITSELF -- distinct
// from fetchSwallowedCounter above, which counts a whole TABLE's query
// failing; this counts one FIELD's average being genuinely absent, which
// is not a failure at all, just a decision the guard is now making
// observable (brief §8: "emit its decision basis... that the guard fired,
// and on what counted basis"). Same mustSwallowCounter shape: an
// Int64Counter never returns nil even on error, so a broken meter provider
// must not panic a resolver it instruments.
var knownCountGuardFiredCounter = mustKnownCountGuardFiredCounter()

func mustKnownCountGuardFiredCounter() metric.Int64Counter {
	meter := otel.Meter("github.com/full-chaos/dev-health-ops/internal/queryapi/operatingreview")
	counter, err := meter.Int64Counter(
		"devhealth_query_api_operating_review_known_count_guard_fired_total",
		metric.WithDescription("operatingReview CHAOS-4563 known_count guard: a zero-row average was gated to null instead of NaN, by metric field key"),
	)
	if err != nil {
		counter, _ = otel.GetMeterProvider().Meter("noop").Int64Counter("devhealth_query_api_operating_review_known_count_guard_fired_total")
	}
	return counter
}

// errSwallow logs a per-table fetch failure AND increments
// fetchSwallowedCounter (tagged by table key) -- the Go analogue of
// Python's `logger.exception("Failed to fetch operating review rows for
// %s", query.key)`, PLUS the orchestrator-ruled telemetry addition
// Python does not have (see the package doc comment). Callers already
// default to a nil/empty slice on error (fetchXxx returns the
// accumulated `out` so far, which is nil on the first-row scan/query
// failure), so there is nothing further to do here besides making the
// failure OBSERVABLE on both channels. The log is WARN with the table key as
// its own attribute (CHAOS-13977): a log.Printf reached the process's slog
// handler at INFO. Whether the answer marks the failure is fetchPeriodRows'
// call (readFailed); a cancel is logged and counted here as before.
func errSwallow(ctx context.Context, table string, err error) {
	if err == nil {
		return
	}
	slog.WarnContext(ctx, "operatingreview: failed to fetch rows", "table", table, "error", err.Error(), "cause", rootCause(err))
	fetchSwallowedCounter.Add(ctx, 1, metric.WithAttributes(attribute.String("table", table)))
}

// rootCause walks err's full errors.Unwrap() chain to its innermost cause
// and returns that cause's OWN Error() text -- required because this
// package's real QueryClient (github.com/full-chaos/dev-health-go/
// clickhouse.Client) wraps every driver error as an unexported
// operationError whose Error() method returns ONLY a fixed
// "ClickHouse <operation> failed" string (clickhouse/client.go: `func (e
// *operationError) Error() string { return "ClickHouse " + e.operation +
// " failed" }`) -- it never includes the real driver message, even
// though its Unwrap() DOES return the real cause. A plain %v/.Error() on
// err (or on this package's own fmt.Errorf(...: %w, err) wrapper around
// it, which embeds operationError's fixed string, not the cause) stops
// at that fixed string. Confirmed live: without this, every one of the
// ten tables' swallowed failures would log the byte-identical
// "ClickHouse query failed" regardless of WHY it failed -- an
// ai_governance UNKNOWN_IDENTIFIER, a genuinely missing table, a
// connection timeout, and a query-syntax mistake would all be
// indistinguishable in the log, which defeats the entire purpose of this
// port's own per-table telemetry (the errSwallow doc comment two
// sections up: "the swallow ships... made LOUD"). This is the exact
// class of defect a sibling lane's codex round found in
// isMissingMembershipTableError's single-level err.Error() substring
// match -- a fake QueryClient whose Error() already returns raw driver
// text cannot catch it; discardOnError's own test-verification discipline
// (revert -> confirm red -> restore -> verify by content digest) is the
// same standard this fix is held to (see this package's test file).
//
// Deliberately walks to the SINGLE innermost cause rather than joining
// every level: each level's Error() (aside from operationError's) already
// EMBEDS the next level's text via %w, so joining all levels would be
// redundant/noisy; only operationError's fixed string actually discards
// information, and only the innermost cause recovers it. The counter
// (fetchSwallowedCounter, immediately below) deliberately does NOT carry
// this text as a label -- unbounded-cardinality error strings belong in
// logs, not metric labels.
func rootCause(err error) string {
	for {
		next := errors.Unwrap(err)
		if next == nil {
			return err.Error()
		}
		err = next
	}
}

// ---------------------------------------------------------------------------
// Compute layer -- ports compute_operating_review and everything it calls
// (metrics/operating_review.py:371-902) verbatim, except aiGovernanceCoverage
// above (the declared fix).
// ---------------------------------------------------------------------------

const (
	lowerIsBetter  = "lower"
	higherIsBetter = "higher"
	neutral        = "neutral"
)

type metricDelta struct {
	value      float64
	priorValue float64
	absolute   float64
	percent    *float64
	status     string
	// hasPriorData: the prior week holds a stored value for the metric
	// (CHAOS-8115). False = priorValue is a 0 placeholder.
	hasPriorData bool
	// degradedReason: READ_FAILED when a prior-week read the prior value
	// depends on failed (CHAOS-13977); nil otherwise.
	degradedReason *string
}

type reviewMetric struct {
	key   string
	label string
	value float64
	unit  string
	delta metricDelta
	// hasData: the week holds a stored value for the metric (CHAOS-8115).
	// False = value is a 0 placeholder, not a measured zero.
	hasData bool
	// organisationWide: the metric's daily tables hold no team, so its value is
	// the whole organisation's whatever team is selected (CHAOS-8516).
	organisationWide bool
	// rateState is the state of change failure rate for the week
	// (changefailure.Outcome.StateOrNil): why it has a value or not. nil for
	// every other metric and for a week with no stored counts (CHAOS-8981).
	rateState *string
	// changeFailureEvidence is what the week's change failure rate stands on
	// (changefailure.Outcome.Evidence, CHAOS-9630): basis, D, K, coverage and
	// the unknown reason. nil for every other metric.
	changeFailureEvidence *changefailure.Evidence
	// degradedReason: READ_FAILED when a current-week read the value depends
	// on failed (CHAOS-13977); nil otherwise.
	degradedReason *string
}

// state attaches the week's change-failure state and its evidence to the
// metric.
func (m reviewMetric) state(outcome changefailure.Outcome) reviewMetric {
	m.rateState = outcome.StateOrNil()
	m.changeFailureEvidence = outcome.Evidence()
	return m
}

// organisation marks a metric whose reads carry no team filter: the request's
// team selection does not narrow it. TestOrganisationMetricsAreTheOnesWhoseReadsHaveNoTeam
// pins the marked set to the reads.
func (m reviewMetric) organisation() reviewMetric {
	m.organisationWide = true
	return m
}

func metricScope(m reviewMetric) model.OperatingReviewMetricScope {
	if m.organisationWide {
		return model.OperatingReviewMetricScopeOrganization
	}
	return model.OperatingReviewMetricScopeTeam
}

// dataIn records whether each of the two weeks holds a stored value for the
// metric, by the metric's own presence rule (the has* functions below). The
// reducers turn "no value" into 0.0 (as the reference does), so the value
// alone cannot tell a missing week from a zero one; this is the only place
// that keeps the difference (CHAOS-8115, Go-only: the reference never served
// it). A comparison needs both weeks. When either is absent, clear the status
// claim; buildSection and recommendationsFromSections then omit the derived
// sentence or recommendation (CHAOS-8525). Numeric wire placeholders remain
// unchanged and the two flags explain them.
func (m reviewMetric) dataIn(current, prior periodRows, has func(periodRows) bool) reviewMetric {
	m.hasData = has(current)
	m.delta.hasPriorData = has(prior)
	return m.settleDelta()
}

// readFrom marks the metric unavailable in each week where a read its value
// depends on failed (CHAOS-13977), by the metric's own failure rule (failedRead).
// That week has no value: hasData (hasPriorData) is false, the value (priorValue) is the 0 placeholder, and degradedReason says
// READ_FAILED. A metric computed from two reads never keeps the value of the one
// read that worked: that is a smaller number, not the metric.
func (m reviewMetric) readFrom(current, prior periodRows, failed func(periodRows) bool) reviewMetric {
	if failed(current) {
		m.hasData = false
		m.value = 0
		m.delta.value = 0
		m.degradedReason = degradedReason()
	}
	if failed(prior) {
		m.delta.hasPriorData = false
		m.delta.priorValue = 0
		m.delta.degradedReason = degradedReason()
	}
	return m.settleDelta()
}

func degradedReason() *string {
	reason := degradedReadFailed
	return &reason
}

// settleDelta clears the comparison when a week has no value (see dataIn).
func (m reviewMetric) settleDelta() reviewMetric {
	if !deltarule.Complete(m.hasData, m.delta.hasPriorData) {
		// One contract with Home and /explain: a delta states a move between
		// two measured values, so the absolute change is 0, the percent is null
		// (a percent has no meaning against a value nobody measured; CHAOS-9111)
		// and the flags carry the fact. priorValue stays: a measured prior is a
		// fact, and a missing one is already a 0 placeholder.
		m.delta.status = ""
		m.delta.absolute = deltarule.Absolute(m.value, m.delta.priorValue, m.hasData, m.delta.hasPriorData)
		m.delta.percent = nil
	}
	return m
}

// anyPresent reports whether a column holds at least one non-NULL value.
func anyPresent(vals []*float64) bool { return len(presentValues(vals)) > 0 }

// The presence rules, one per input a metric is computed from. "Stored" means
// a row of the metric's daily table inside the week: a stored 0 is data, no
// row is not. A table whose read failed has no rows (fetchPeriodRows), so its
// metrics have no data. Three shapes:
//   - a table read row by row (work items, state durations, investment, AI
//     governance): at least one row;
//   - a NULLable column, or a column the known_count guard turns into nil
//     over zero rows: at least one non-NULL value;
//   - a scalar aggregate that always returns one row (repository metrics,
//     deployments, incidents): its storedRows count above 0.

func hasWorkItemRows(p periodRows) bool { return len(p.workItems) > 0 }

func hasCycleTimeP50(p periodRows) bool {
	return anyPresent(pluck(p.workItems, func(r workItemsRow) *float64 { return r.cycleTimeP50Hours }))
}

func hasWipAgeP90(p periodRows) bool {
	return anyPresent(pluck(p.workItems, func(r workItemsRow) *float64 { return r.wipAgeP90Hours }))
}

func hasStateDurationRows(p periodRows) bool { return len(p.stateDurations) > 0 }

func hasReviewLatency(p periodRows) bool {
	return anyPresent(pluck(p.repoMetrics, func(r repoMetricsRow) *float64 { return r.prFirstReviewP50Hours }))
}

func hasHotspotRisk(p periodRows) bool {
	return anyPresent(pluck(p.hotspots, func(r hotspotsAggRow) *float64 { return r.riskScore }))
}

func hasOwnershipConcentration(p periodRows) bool {
	return anyPresent(pluck(p.repoMetrics, func(r repoMetricsRow) *float64 { return r.singleOwnerFileRatio30d }))
}

func hasComplexity(p periodRows) bool {
	return anyPresent(pluck(p.complexity, func(r complexityAggRow) *float64 { return r.cyclomaticPerKloc }))
}

func hasRepoMetricRows(p periodRows) bool {
	for _, r := range p.repoMetrics {
		if r.storedRows > 0 {
			return true
		}
	}
	return false
}

func hasDeploymentRows(p periodRows) bool {
	for _, r := range p.deployments {
		if r.storedRows > 0 {
			return true
		}
	}
	return false
}

// hasChangeFailureRate: the week's rate is measured (a deployment and
// incident evidence). Every other state is no data, and the metric's rateState
// says which one.
func hasChangeFailureRate(p periodRows) bool {
	return changeFailureOutcome(p).State == changefailure.StateMeasured
}

// hasDeploymentFailureRate: the week counts at least one deployment.
func hasDeploymentFailureRate(p periodRows) bool {
	return sumF(pluck(p.deployments, func(r deploymentsAggRow) *float64 { return f(r.deploymentsCount) })) > 0
}

// hasRevertRate: a day of the week has a stored revert rate.
func hasRevertRate(p periodRows) bool { return revertRate(p) != nil }

func hasIncidentRows(p periodRows) bool {
	for _, r := range p.incidents {
		if r.storedRows > 0 {
			return true
		}
	}
	return false
}

// hasPooledMTTR: the week's pooled MTTR holds a sample, of an incident or of a bug repair. A pooled zero is a
// measured zero; an empty pool is no data.
func hasPooledMTTR(p periodRows) bool {
	return p.mttrPooledP50 != nil || p.mttrPooledMean != nil
}

// hasInvestmentRows: the week's investment distribution is stored. An area
// with no row in a week that has rows is a real 0.
func hasInvestmentRows(p periodRows) bool { return len(p.investment) > 0 }

// hasAIPullRequests: the adoption ratio is a share of the week's pull requests,
// so it needs at least one.
func hasAIPullRequests(p periodRows) bool {
	return sumF(pluck(p.aiImpact, func(r aiImpactRow) *float64 { return f(r.prsTotal) })) > 0
}

func hasAICycleTimeDelta(p periodRows) bool {
	return anyPresent(pluck(p.aiImpact, func(r aiImpactRow) *float64 { return r.aiCycleTimeDeltaHours }))
}

func hasAIReviewAmplification(p periodRows) bool {
	return anyPresent(pluck(p.aiImpact, func(r aiImpactRow) *float64 { return r.aiReviewAmplification }))
}

func hasAIReworkDrag(p periodRows) bool {
	return anyPresent(pluck(p.aiImpact, func(r aiImpactRow) *float64 { return r.reworkDragRate }))
}

func hasAITestGap(p periodRows) bool {
	return anyPresent(pluck(p.aiImpact, func(r aiImpactRow) *float64 { return r.testGapRate }))
}

func hasAIIncidentDrag(p periodRows) bool {
	return anyPresent(pluck(p.aiImpact, func(r aiImpactRow) *float64 { return r.incidentDragRate }))
}

// hasAIRiskDrag: at least one of the three rates aiRiskDrag averages.
func hasAIRiskDrag(p periodRows) bool {
	return hasAIReworkDrag(p) || hasAITestGap(p) || hasAIIncidentDrag(p)
}

func hasAIGovernanceRows(p periodRows) bool { return len(p.aiGovernance) > 0 }

// hasAIOpportunityInputs: at least one of the four inputs aiOpportunitySignals
// tests against a threshold.
func hasAIOpportunityInputs(p periodRows) bool {
	return hasAIReviewAmplification(p) || hasAIReworkDrag(p) || hasAITestGap(p) || hasAIGovernanceRows(p)
}

// failedRead is the failure rule of a metric computed from the reads of the
// given tables (CHAOS-13977): the week is unavailable when any of them failed.
// TestHasData_AFailedReadIsNoDataForItsMetricsOnly pins each metric's tables.
func failedRead(tables ...string) func(periodRows) bool {
	return func(p periodRows) bool {
		for _, table := range tables {
			if p.failed[table] {
				return true
			}
		}
		return false
	}
}

// pooledMTTR is the tile value: the pooled incident median, or the pooled bug repair mean when no incident sample
// exists (NULL) or the median is 0, the precedence the stored values had (firstNonZero).
func pooledMTTR(p periodRows) float64 {
	return firstNonZero(floatOrZero(p.mttrPooledP50), floatOrZero(p.mttrPooledMean))
}

type reviewSection struct {
	key     string
	title   string
	metrics []reviewMetric
	// sizing is the measure and the sizing coverage of the investment section only (CHAOS-9873).
	sizing   *model.OperatingReviewSizing
	changed  []string
	improved []string
	worsened []string
}

// buildMetric ports _metric (metrics/operating_review.py:700-735) verbatim,
// including the `abs(delta_value) < 0.000001` unchanged epsilon and the
// `percent = None if delta_value else 0.0` zero-prior special case.
func buildMetric(key, label string, value, prior float64, unit, direction string) reviewMetric {
	deltaValue := value - prior
	var percent *float64
	if prior == 0 {
		if deltaValue != 0 {
			percent = nil
		} else {
			percent = f(0.0)
		}
	} else {
		percent = f(deltaValue / absF(prior) * 100.0)
	}

	var status string
	switch {
	case absF(deltaValue) < 0.000001, deltaRoundsToZero(deltaValue, unit):
		status = "unchanged"
	case direction == higherIsBetter:
		if deltaValue > 0 {
			status = "improved"
		} else {
			status = "worsened"
		}
	case direction == lowerIsBetter:
		if deltaValue < 0 {
			status = "improved"
		} else {
			status = "worsened"
		}
	default:
		status = "changed"
	}

	return reviewMetric{
		key:   key,
		label: label,
		value: value,
		unit:  unit,
		delta: metricDelta{
			value:      value,
			priorValue: prior,
			absolute:   deltaValue,
			percent:    percent,
			status:     status,
		},
	}
}

// deltaDecimals is the displayed precision of a delta by unit: a ratio lives
// on a 0-1 scale, so one decimal would hide a real move of 0.02.
func deltaDecimals(unit string) int {
	if unit == "ratio" {
		return 2
	}
	return 1
}

// deltaRoundsToZero reports a change whose text at the unit's precision
// would read "+0.0" or "-0.0": a direction nobody can see is not a finding
// (CHAOS-9073). The threshold is the displayed precision, no constant.
func deltaRoundsToZero(v float64, unit string) bool {
	return v != 0 && strings.Trim(fmt.Sprintf("%+.*f", deltaDecimals(unit), v), "+-0.") == ""
}

// formatDeltaAmount is the one text of a served absolute delta, for the
// sentences and the recommendations: one signed number at the unit's
// precision; a non-zero change that it cannot show prints "<0.1" (">-0.1"
// below zero; "<0.01" for a ratio), never "+0.0" or "-0.0".
func formatDeltaAmount(v float64, unit string) string {
	d := deltaDecimals(unit)
	if deltaRoundsToZero(v, unit) {
		floor := fmt.Sprintf("0.%0*d", d, 1)
		if v > 0 {
			return "<" + floor
		}
		return ">-" + floor
	}
	return fmt.Sprintf("%+.*f", d, v)
}

func absF(v float64) float64 {
	if v < 0 {
		return -v
	}
	return v
}

// deltaSummary ports _delta_summary (metrics/operating_review.py:738-745).
// DECLARED DIVERGENCE (CHAOS-9073): the amount is formatDeltaAmount's
// signed number at the unit's precision (ratio two decimals, others one),
// and a change that precision cannot show prints "<0.1"; Python prints
// `:+.1f` for every unit, "+0.0" included.
func deltaSummary(m reviewMetric) string {
	direction := map[string]string{
		"changed":   "changed",
		"improved":  "improved",
		"worsened":  "worsened",
		"unchanged": "did not change",
	}[m.delta.status]
	return fmt.Sprintf("%s %s by %s %s", m.label, direction, formatDeltaAmount(m.delta.absolute, m.unit), m.unit)
}

// buildSection ports _section (metrics/operating_review.py:676-697)
// verbatim.
func buildSection(key, title string, metrics []reviewMetric) reviewSection {
	var changed, improved, worsened []string
	for _, m := range metrics {
		summary := deltaSummary(m)
		switch m.delta.status {
		case "changed":
			changed = append(changed, summary)
		case "improved":
			improved = append(improved, summary)
		case "worsened":
			worsened = append(worsened, summary)
		}
	}
	return reviewSection{
		key:      key,
		title:    title,
		metrics:  metrics,
		changed:  changed,
		improved: improved,
		worsened: worsened,
	}
}

// recommendationsFromSections ports _recommendations_from_sections
// (metrics/operating_review.py:748-766) verbatim: one sentence per
// "worsened" metric, iterating sections then metrics in the CODE-DEFINED
// order computeReview builds them in (never a query-row order -- see the
// package doc comment's ORDER BY section).
func recommendationsFromSections(sections []reviewSection) []string {
	var recommendations []string
	for _, section := range sections {
		for _, m := range section.metrics {
			if m.delta.status == "worsened" {
				recommendations = append(recommendations, fmt.Sprintf(
					"Review %s: worsened by %s %s week-over-week.",
					m.label, formatDeltaAmount(m.delta.absolute, m.unit), m.unit,
				))
			}
		}
	}
	return recommendations
}

// changeFailureOutcome is the week's incident-based change failure rate with
// its state (CHAOS-8981): changefailure.Evaluate over the week's summed counts
// and stored rows. The value is set only for a measured rate; the state says
// whether the week is unknown, not applicable or was never counted. Python's
// _change_failure_rate (failed deployment runs / deployments, else the
// average stored revert ratio) is deliberately not followed: the first is
// deploymentFailureRate, the second revertRate.
func changeFailureOutcome(current periodRows) changefailure.Outcome {
	var view changefailure.View
	for _, row := range current.changeFailure {
		view.Counts = view.Counts.Add(row.view.Counts)
		view.StoredRows += row.view.StoredRows
	}
	return changefailure.Evaluate(view)
}

// deploymentFailureRate is failed deployment runs / deployments for the week
// (0 when the week has no deployment; hasDeploymentFailureRate says so).
func deploymentFailureRate(current periodRows) float64 {
	deployments := sumF(pluck(current.deployments, func(r deploymentsAggRow) *float64 { return f(r.deploymentsCount) }))
	failed := sumF(pluck(current.deployments, func(r deploymentsAggRow) *float64 { return f(r.failedDeploymentsCount) }))
	if deployments > 0 {
		return failed / deployments
	}
	return 0
}

// revertRate is the week's reverted / merged pull requests.
func revertRate(current periodRows) *float64 {
	values := presentValues(pluck(current.repoMetrics, func(r repoMetricsRow) *float64 { return r.revertRate }))
	if len(values) == 0 {
		return nil
	}
	return f(values[0])
}

// aiAdoptionRatio ports _ai_adoption_ratio (metrics/operating_review.py:
// 827-832) verbatim.
func aiAdoptionRatio(rows []aiImpactRow) float64 {
	totals := sumF(pluck(rows, func(r aiImpactRow) *float64 { return f(r.prsTotal) }))
	if totals == 0 {
		return 0.0
	}
	aiPrs := sumF(pluck(rows, func(r aiImpactRow) *float64 { return f(r.aiAssistedPrs) })) +
		sumF(pluck(rows, func(r aiImpactRow) *float64 { return f(r.agentCreatedPrs) }))
	return aiPrs / totals
}

// aiRiskDrag ports _ai_risk_drag (metrics/operating_review.py:835-844)
// verbatim.
func aiRiskDrag(rows []aiImpactRow) float64 {
	rates := []float64{
		avgF(pluck(rows, func(r aiImpactRow) *float64 { return r.reworkDragRate })),
		avgF(pluck(rows, func(r aiImpactRow) *float64 { return r.testGapRate })),
		avgF(pluck(rows, func(r aiImpactRow) *float64 { return r.incidentDragRate })),
	}
	var present []float64
	for _, v := range rates {
		if v > 0 {
			present = append(present, v)
		}
	}
	if len(present) == 0 {
		return 0.0
	}
	var total float64
	for _, v := range present {
		total += v
	}
	return total / float64(len(present))
}

// aiOpportunitySignals ports _ai_opportunity_signals
// (metrics/operating_review.py:860-873) verbatim.
func aiOpportunitySignals(impactRows []aiImpactRow, governanceRows []aiGovernanceRawRow) float64 {
	var signals float64
	if avgF(pluck(impactRows, func(r aiImpactRow) *float64 { return r.aiReviewAmplification })) >= 1.5 {
		signals += 1.0
	}
	if avgF(pluck(impactRows, func(r aiImpactRow) *float64 { return r.reworkDragRate })) >= 0.25 {
		signals += 1.0
	}
	if avgF(pluck(impactRows, func(r aiImpactRow) *float64 { return r.testGapRate })) >= 0.50 {
		signals += 1.0
	}
	coverage := aiGovernanceCoverage(governanceRows)
	if coverage > 0.0 && coverage < 0.80 {
		signals += 1.0
	}
	return signals
}

// firstNonZero ports _first_non_zero (metrics/operating_review.py:876-880)
// verbatim.
func firstNonZero(values ...float64) float64 {
	for _, v := range values {
		if v != 0 {
			return v
		}
	}
	return 0.0
}

// investmentThemes is the fixed theme order of the Investment section (the taxonomy's own order).
var investmentThemes = []struct{ key, label string }{
	{"feature_delivery", "Feature delivery"},
	{"operational", "Operational / support"},
	{"maintenance", "Maintenance / tech debt"},
	{"quality", "Quality / reliability"},
	{"risk", "Risk / security"},
}

// investmentUnits is the work per canonical theme (OperatingReviewMeasure); a theme with no work is 0.
func investmentUnits(rows []investmentRow) map[string]float64 {
	out := make(map[string]float64, len(investmentThemes))
	for _, theme := range investmentThemes {
		out[theme.key] = 0.0
	}
	for _, row := range rows {
		if _, ok := out[row.theme]; ok {
			out[row.theme] += row.value
		}
	}
	return out
}

func lowerTrim(s string) string {
	start, end := 0, len(s)
	for start < end && isSpace(s[start]) {
		start++
	}
	for end > start && isSpace(s[end-1]) {
		end--
	}
	s = s[start:end]
	out := make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		out[i] = c
	}
	return string(out)
}

func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f'
}

// computeReview ports compute_operating_review and its six _xxx_section
// builders (metrics/operating_review.py:371-673) verbatim.
func computeReview(orgID string, teamID *string, weekStart time.Time, current, prior periodRows) *model.OperatingReview {
	sections := []reviewSection{
		deliverySection(current, prior),
		bottleneckSection(current, prior),
		riskSection(current, prior),
		reliabilitySection(current, prior),
		investmentSection(current, prior),
		aiWorkflowSection(current, prior),
	}
	recommendations := recommendationsFromSections(sections)

	out := &model.OperatingReview{
		OrgID:                     orgID,
		TeamID:                    teamID,
		WeekStart:                 graphqldate.New(weekStart),
		PriorWeekStart:            graphqldate.New(priorWeekStart(weekStart)),
		Sections:                  make([]model.OperatingReviewSection, 0, len(sections)),
		Recommendations:           recommendations,
		RecommendationsEmptyState: "No signals worsened this week.",
	}
	for _, s := range sections {
		out.Sections = append(out.Sections, toGraphQLSection(s))
	}
	// Non-nil even with zero recommendations: the schema declares
	// recommendations: [String!]! (non-null list), the same "initialize
	// explicitly" convention every sibling port's Resolve documents.
	if out.Recommendations == nil {
		out.Recommendations = []string{}
	}
	return out
}

func toGraphQLSection(s reviewSection) model.OperatingReviewSection {
	metrics := make([]model.OperatingReviewMetric, 0, len(s.metrics))
	for _, m := range s.metrics {
		metrics = append(metrics, model.OperatingReviewMetric{
			Key:       m.key,
			Label:     m.label,
			Value:     m.value,
			Unit:      m.unit,
			HasData:   m.hasData,
			Scope:     metricScope(m),
			RateState: m.rateState,

			ChangeFailureEvidence: changefailureevidence.Model(m.changeFailureEvidence),
			DegradedReason:        m.degradedReason,
			Delta: &model.OperatingReviewDelta{
				Value:          m.delta.value,
				PriorValue:     m.delta.priorValue,
				Absolute:       m.delta.absolute,
				Percent:        m.delta.percent,
				Status:         m.delta.status,
				HasPriorData:   m.delta.hasPriorData,
				DegradedReason: m.delta.degradedReason,
			},
		})
	}
	changed, improved, worsened := s.changed, s.improved, s.worsened
	if changed == nil {
		changed = []string{}
	}
	if improved == nil {
		improved = []string{}
	}
	if worsened == nil {
		worsened = []string{}
	}
	return model.OperatingReviewSection{
		Key:      s.key,
		Title:    s.title,
		Metrics:  metrics,
		Changed:  changed,
		Improved: improved,
		Worsened: worsened,
		Sizing:   s.sizing,
	}
}

// deliverySection ports _delivery_section (metrics/operating_review.py:
// 408-440) verbatim.
func deliverySection(current, prior periodRows) reviewSection {
	return buildSection("delivery_movement", "Delivery movement", []reviewMetric{
		buildMetric("cycle_time_p50_hours", "Cycle time p50",
			avgF(pluck(current.workItems, func(r workItemsRow) *float64 { return r.cycleTimeP50Hours })),
			avgF(pluck(prior.workItems, func(r workItemsRow) *float64 { return r.cycleTimeP50Hours })),
			"hours", lowerIsBetter).dataIn(current, prior, hasCycleTimeP50).readFrom(current, prior, failedRead("work_items")),
		buildMetric("throughput", "Throughput",
			sumF(pluck(current.workItems, func(r workItemsRow) *float64 { return f(r.itemsCompleted) })),
			sumF(pluck(prior.workItems, func(r workItemsRow) *float64 { return f(r.itemsCompleted) })),
			"items completed", higherIsBetter).dataIn(current, prior, hasWorkItemRows).readFrom(current, prior, failedRead("work_items")),
		buildMetric("wip_count", "WIP",
			maxF(pluck(current.workItems, func(r workItemsRow) *float64 { return f(r.wipCountEndOfDay) })),
			maxF(pluck(prior.workItems, func(r workItemsRow) *float64 { return f(r.wipCountEndOfDay) })),
			"items", lowerIsBetter).dataIn(current, prior, hasWorkItemRows).readFrom(current, prior, failedRead("work_items")),
	})
}

// bottleneckSection ports _bottleneck_section (metrics/operating_review.py:
// 443-477) verbatim.
func bottleneckSection(current, prior periodRows) reviewSection {
	return buildSection("bottleneck", "Bottleneck", []reviewMetric{
		buildMetric("state_duration_hours", "State duration",
			weightedAvgF(
				pluck(current.stateDurations, func(r stateDurationRow) *float64 { return f(r.durationHours) }),
				pluck(current.stateDurations, func(r stateDurationRow) *float64 { return f(r.itemsTouched) }),
			),
			weightedAvgF(
				pluck(prior.stateDurations, func(r stateDurationRow) *float64 { return f(r.durationHours) }),
				pluck(prior.stateDurations, func(r stateDurationRow) *float64 { return f(r.itemsTouched) }),
			),
			"hours", lowerIsBetter).dataIn(current, prior, hasStateDurationRows).readFrom(current, prior, failedRead("state_durations")),
		buildMetric("review_latency_hours", "Review latency",
			avgF(pluck(current.repoMetrics, func(r repoMetricsRow) *float64 { return r.prFirstReviewP50Hours })),
			avgF(pluck(prior.repoMetrics, func(r repoMetricsRow) *float64 { return r.prFirstReviewP50Hours })),
			"hours", lowerIsBetter).dataIn(current, prior, hasReviewLatency).readFrom(current, prior, failedRead("repo_metrics")).organisation(),
		buildMetric("wip_age_p90_hours", "WIP age p90",
			avgF(pluck(current.workItems, func(r workItemsRow) *float64 { return r.wipAgeP90Hours })),
			avgF(pluck(prior.workItems, func(r workItemsRow) *float64 { return r.wipAgeP90Hours })),
			"hours", lowerIsBetter).dataIn(current, prior, hasWipAgeP90).readFrom(current, prior, failedRead("work_items")),
	})
}

// riskSection ports _risk_section (metrics/operating_review.py:480-520)
// verbatim.
func riskSection(current, prior periodRows) reviewSection {
	return buildSection("risk", "Risk", []reviewMetric{
		buildMetric("hotspot_risk_score", "Hotspot risk",
			avgF(pluck(current.hotspots, func(r hotspotsAggRow) *float64 { return r.riskScore })),
			avgF(pluck(prior.hotspots, func(r hotspotsAggRow) *float64 { return r.riskScore })),
			"score", lowerIsBetter).dataIn(current, prior, hasHotspotRisk).readFrom(current, prior, failedRead("hotspots")).organisation(),
		buildMetric("ownership_concentration", "Ownership concentration",
			avgF(pluck(current.repoMetrics, func(r repoMetricsRow) *float64 { return r.singleOwnerFileRatio30d })),
			avgF(pluck(prior.repoMetrics, func(r repoMetricsRow) *float64 { return r.singleOwnerFileRatio30d })),
			"ratio", lowerIsBetter).dataIn(current, prior, hasOwnershipConcentration).readFrom(current, prior, failedRead("repo_metrics")).organisation(),
		buildMetric("complexity_per_kloc", "Complexity",
			avgF(pluck(current.complexity, func(r complexityAggRow) *float64 { return r.cyclomaticPerKloc })),
			avgF(pluck(prior.complexity, func(r complexityAggRow) *float64 { return r.cyclomaticPerKloc })),
			"cyclomatic/KLOC", lowerIsBetter).dataIn(current, prior, hasComplexity).readFrom(current, prior, failedRead("complexity")).organisation(),
		buildMetric("bus_factor", "Bus factor",
			minF(pluck(current.repoMetrics, func(r repoMetricsRow) *float64 { return f(r.busFactor) })),
			minF(pluck(prior.repoMetrics, func(r repoMetricsRow) *float64 { return f(r.busFactor) })),
			"people", higherIsBetter).dataIn(current, prior, hasRepoMetricRows).readFrom(current, prior, failedRead("repo_metrics")).organisation(),
	})
}

// reliabilitySection ports _reliability_section
// (metrics/operating_review.py:523-569) verbatim.
func reliabilitySection(current, prior periodRows) reviewSection {
	return buildSection("reliability", "Reliability", []reviewMetric{
		buildMetric("deployments_count", "Deployments",
			sumF(pluck(current.deployments, func(r deploymentsAggRow) *float64 { return f(r.deploymentsCount) })),
			sumF(pluck(prior.deployments, func(r deploymentsAggRow) *float64 { return f(r.deploymentsCount) })),
			"deployments", higherIsBetter).dataIn(current, prior, hasDeploymentRows).readFrom(current, prior, failedRead("deployments")).organisation(),
		buildMetric("change_failure_rate", "Change failure rate",
			floatOrZero(changeFailureOutcome(current).Value), floatOrZero(changeFailureOutcome(prior).Value), "ratio", lowerIsBetter).
			dataIn(current, prior, hasChangeFailureRate).readFrom(current, prior, failedRead("change_failure")).organisation().state(changeFailureOutcome(current)),
		buildMetric("deployment_failure_rate", "Deployment failure rate",
			deploymentFailureRate(current), deploymentFailureRate(prior), "ratio", lowerIsBetter).dataIn(current, prior, hasDeploymentFailureRate).readFrom(current, prior, failedRead("deployments")).organisation(),
		buildMetric("revert_rate", "Revert rate",
			floatOrZero(revertRate(current)), floatOrZero(revertRate(prior)), "ratio", lowerIsBetter).dataIn(current, prior, hasRevertRate).readFrom(current, prior, failedRead("repo_metrics")).organisation(),
		buildMetric("incidents_count", "Incidents",
			sumF(pluck(current.incidents, func(r incidentsAggRow) *float64 { return f(r.incidentsCount) })),
			sumF(pluck(prior.incidents, func(r incidentsAggRow) *float64 { return f(r.incidentsCount) })),
			"incidents", lowerIsBetter).dataIn(current, prior, hasIncidentRows).readFrom(current, prior, failedRead("incidents")).organisation(),
		buildMetric("mttr_hours", "MTTR",
			pooledMTTR(current), pooledMTTR(prior),
			"hours", lowerIsBetter).dataIn(current, prior, hasPooledMTTR).readFrom(current, prior, failedRead("mttr_pooled")).organisation(),
	})
}

// investmentSection is the week's work per canonical theme (CHAOS-9199), in the measure
// investmentexplain.OperatingReviewMeasure names (COUNT) or, for a document that selects the section's sizing,
// OperatingReviewSizedMeasure (ISSUE_SIZE) with that sizing (CHAOS-9873, D6027); never the units' lines of code. The metrics are named <theme>_work with the unit "work units"
// (they were <theme>_effort and "effort" while the value was the unit's churn_loc effort_value). Feature delivery
// reads higher-is-better and maintenance lower-is-better, as "new value" and "KTLO" did; the
// other themes are neutral.
func investmentSection(current, prior periodRows) reviewSection {
	unit := "work units"
	if current.investmentSized {
		unit = "issue size"
	}
	currentUnits := investmentUnits(current.investment)
	priorUnits := investmentUnits(prior.investment)
	metrics := make([]reviewMetric, 0, len(investmentThemes))
	for _, theme := range investmentThemes {
		direction := neutral
		switch theme.key {
		case "feature_delivery":
			direction = higherIsBetter
		case "maintenance":
			direction = lowerIsBetter
		}
		metrics = append(metrics, buildMetric(theme.key+"_work", theme.label, currentUnits[theme.key], priorUnits[theme.key], unit, direction).dataIn(current, prior, hasInvestmentRows).readFrom(current, prior, failedRead("investment")))
	}
	section := buildSection("investment", "Investment", metrics)
	section.sizing = investmentSizing(current)
	return section
}

// investmentSizing is the section's measure and, in ISSUE_SIZE, the sizing coverage of the current week's units: the
// three sizing fields are null when the week holds no unit (not measured, never 0).
func investmentSizing(current periodRows) *model.OperatingReviewSizing {
	if !current.investmentSized {
		return &model.OperatingReviewSizing{Measure: model.SankeyValueUnitWorkUnits}
	}
	out := &model.OperatingReviewSizing{Measure: model.SankeyValueUnitIssueSize}
	if current.investmentSizing == nil || current.investmentSizing.Units == 0 {
		return out
	}
	units := current.investmentSizing.Units
	out.SizingCoverage = current.investmentSizing.Share()
	out.UnsizedUnitCount = current.investmentSizing.Unsized()
	out.WorkUnitCount = &units
	return out
}

// aiWorkflowSection ports _ai_workflow_section (metrics/operating_review.py:
// 617-673) verbatim -- ai_governance_coverage is the ONE metric fed by the
// Go-side fix (aiGovernanceCoverage); every other metric in this section
// is a verbatim port.
func aiWorkflowSection(current, prior periodRows) reviewSection {
	return buildSection("ai_workflow_intelligence", "AI Workflow Intelligence", []reviewMetric{
		buildMetric("ai_adoption_ratio", "AI adoption mix",
			aiAdoptionRatio(current.aiImpact), aiAdoptionRatio(prior.aiImpact), "ratio", neutral).dataIn(current, prior, hasAIPullRequests).readFrom(current, prior, failedRead("ai_impact")),
		buildMetric("ai_cycle_time_delta_hours", "AI delivery impact",
			avgF(pluck(current.aiImpact, func(r aiImpactRow) *float64 { return r.aiCycleTimeDeltaHours })),
			avgF(pluck(prior.aiImpact, func(r aiImpactRow) *float64 { return r.aiCycleTimeDeltaHours })),
			"hours", lowerIsBetter).dataIn(current, prior, hasAICycleTimeDelta).readFrom(current, prior, failedRead("ai_impact")),
		buildMetric("ai_review_amplification", "AI review pressure",
			avgF(pluck(current.aiImpact, func(r aiImpactRow) *float64 { return r.aiReviewAmplification })),
			avgF(pluck(prior.aiImpact, func(r aiImpactRow) *float64 { return r.aiReviewAmplification })),
			"ratio", lowerIsBetter).dataIn(current, prior, hasAIReviewAmplification).readFrom(current, prior, failedRead("ai_impact")),
		buildMetric("ai_risk_drag", "AI risk drag",
			aiRiskDrag(current.aiImpact), aiRiskDrag(prior.aiImpact), "ratio", lowerIsBetter).dataIn(current, prior, hasAIRiskDrag).readFrom(current, prior, failedRead("ai_impact")),
		buildMetric("ai_governance_coverage", "AI governance coverage",
			aiGovernanceCoverage(current.aiGovernance), aiGovernanceCoverage(prior.aiGovernance),
			"ratio", higherIsBetter).dataIn(current, prior, hasAIGovernanceRows).readFrom(current, prior, failedRead("ai_governance")),
		buildMetric("ai_opportunity_signals", "AI opportunity signals",
			aiOpportunitySignals(current.aiImpact, current.aiGovernance),
			aiOpportunitySignals(prior.aiImpact, prior.aiGovernance),
			"signals", lowerIsBetter).dataIn(current, prior, hasAIOpportunityInputs).readFrom(current, prior, failedRead("ai_impact", "ai_governance")),
	})
}

// ---------------------------------------------------------------------------
// Resolve -- ports resolve_operating_review (resolvers/operating_review.py:
// 29-63) verbatim.
// ---------------------------------------------------------------------------

// Resolve ports resolve_operating_review. orgID must already be the
// AUTHORIZED org (the caller's verified envelope claim) -- see this
// package's doc comment's Authorization section for why the GraphQL
// schema's separate `orgId` argument is intentionally NOT a parameter
// here: Python parses and discards it, using require_org_id(context)
// alone, and this port reproduces that by construction.
func Resolve(ctx context.Context, client QueryClient, orgID string, teamID *string, weekStart graphqldate.Date) (*model.OperatingReview, error) {
	var teams teamSelection
	if teamID != nil {
		teams = teamSelection{*teamID}
	}
	return resolveSelection(ctx, client, orgID, teamID, teams, weekStart)
}

// ErrBothTeamArguments is the answer to a request that gives teamId AND
// teamIds: the two say who the review is for in two ways, and neither wins.
var ErrBothTeamArguments = errors.New("give teamId or teamIds, not both")

// ResolveInput answers operatingReview for the request's team arguments
// (CHAOS-8516): teamId (one team), teamIds (the teams reviewed together), or
// neither (all teams).
//
// The review of several teams is the review of the UNION of the teams' stored
// rows, by the same reducers as the one-team and the all-teams review. So one
// id in teamIds is the one-team review, and a count of several teams is a sum, a
// ratio is made from summed numerators and denominators, and a mean is a mean
// over the stored rows, never a mean of team values. The metrics marked
// organisation() are not narrowed: their tables hold no team.
//
// Rows with no team are in the all-teams review only: no id selects them.
// A teamIds list of only blank ids is neither: it names ids and selects none, so
// the answer is the no-data review, never all teams and never the teamId team.
func ResolveInput(ctx context.Context, client QueryClient, orgID string, teamID *string, teamIDs []string, weekStart graphqldate.Date) (*model.OperatingReview, error) {
	if teamscope.BlankOnly(teamIDs) {
		// teamIds names only blank ids: no team is selected, so no rows are read and
		// teamId does not apply. The answer is the review of a week with no data.
		weekStartT := weekStart.Time()
		return computeReview(orgID, nil, weekStartT, periodRows{}, periodRows{}), nil
	}
	teams := selectTeams(teamIDs)
	switch {
	case teamID != nil && len(teams) > 0:
		return nil, ErrBothTeamArguments
	case len(teams) == 0:
		return Resolve(ctx, client, orgID, teamID, weekStart)
	case len(teams) == 1:
		one := teams[0]
		return resolveSelection(ctx, client, orgID, &one, teams, weekStart)
	}
	// Several teams: the answer's teamId is null, as for all teams.
	return resolveSelection(ctx, client, orgID, nil, teams, weekStart)
}

func resolveSelection(ctx context.Context, client QueryClient, orgID string, teamID *string, teams teamSelection, weekStart graphqldate.Date) (*model.OperatingReview, error) {
	if client == nil {
		return nil, errors.New("operatingreview: clickhouse client is required")
	}

	weekStartT := weekStart.Time()
	// One request instant for the incident mappings of both weeks, as the report reads them (jobs/report/query.go): a
	// historical week uses the mappings at request time.
	requestedAt := time.Now().UTC()
	current := fetchPeriodRows(ctx, client, orgID, teams, weekStartT, requestedAt)
	prior := fetchPeriodRows(ctx, client, orgID, teams, priorWeekStart(weekStartT), requestedAt)

	return computeReview(orgID, teamID, weekStartT, current, prior), nil
}
