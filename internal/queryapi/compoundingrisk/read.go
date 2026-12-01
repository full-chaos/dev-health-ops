// Package compoundingrisk serves the compoundingRisk GraphQL field from the
// append-only compounding_risk_daily table. It only reads: it surfaces the
// persisted composite, components, weights and thresholds exactly as they
// were computed and never recomputes a score.
//
// The org is always the caller's own org. A repository breakout reads the
// stored repo-scope rows; a team breakout reads the stored team-scope rows
// keyed by team id as they are, and only when no team row exists for the
// day does it derive team points from the repo rows, selecting each team's
// repositories through the shared team-ownership condition.
package compoundingrisk

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/activeteams"
	"github.com/full-chaos/dev-health-ops/internal/storage/clickhouse/liverow"
)

// QueryClient is the narrow ClickHouse boundary this package needs.
type QueryClient interface {
	Query(ctx context.Context, statement string, bindings []clickhouse.Binding) (clickhouse.RowScanner, error)
}

const (
	// maxRows bounds the rows a read returns and the entries of a caller
	// repoIds list: Resolve refuses a longer list.
	maxRows = 500
	// maxTrendDays bounds the trend window.
	maxTrendDays = 365
	dateLayout   = "2006-01-02"
)

// storedRow is one latest-per-scope compounding_risk_daily row.
type storedRow struct {
	scopeID           string
	score             *float64
	severity          string
	churnNorm         *float64
	complexityNorm    *float64
	ownershipNorm     *float64
	reviewNorm        *float64
	reworkChurn       *float64
	complexityDelta   *float64
	busFactor         *float64
	ownershipGini     *float64
	singleOwnerRatio  *float64
	reviewLatencyP90h *float64
	wChurn            float64
	wComplexity       float64
	wOwnership        float64
	wReview           float64
	thresholdElevated float64
	thresholdHigh     float64
	computedAt        time.Time
	// The 30-day review window behind reviewLatencyP90h (CHAOS-9400); nil when
	// the row holds no window.
	mergedPrs30d   *float64
	reviewedPrs30d *float64
	reviewShare30d *float64
	// coverage is the share of the weight that was present in the score,
	// derived from the stored weights and component norms (CHAOS-6545).
	coverage *float64
}

// idList is an optional list of ids: nil is "no filter", an empty non-nil
// list is "the filter excludes everything".
type idList []string

func (l idList) excludesEverything() bool { return l != nil && len(l) == 0 }

func (l idList) bounded() []string {
	if len(l) > maxRows {
		return append([]string(nil), l[:maxRows]...)
	}
	return append([]string(nil), l...)
}

func (l idList) values() []string { return l.bounded() }

// resolvedIDs is a repository id set the team scope resolved from the org's
// ownership rows, not a request list: it is bound whole, never cut at maxRows.
type resolvedIDs []string

func (l resolvedIDs) excludesEverything() bool { return l != nil && len(l) == 0 }

func (l resolvedIDs) values() []string { return append([]string(nil), l...) }

// namedTeamIDs is the team ids a request names: bound whole, never cut at
// maxRows, so every named team answers its row (CHAOS-14409).
type namedTeamIDs []string

func (l namedTeamIDs) excludesEverything() bool { return l != nil && len(l) == 0 }

func (l namedTeamIDs) values() []string { return append([]string(nil), l...) }

// repoFilter is the id filter of a read: a request list (idList, at most
// maxRows entries, as Resolve refuses a longer one), a resolved set
// (resolvedIDs) or the named teams (namedTeamIDs). A nil filter is no filter.
type repoFilter interface {
	excludesEverything() bool
	values() []string
}

// filterIDs is the ids a read binds and whether the filter excludes everything.
func filterIDs(f repoFilter) (ids []string, excludesEverything bool) {
	if f == nil {
		return nil, false
	}
	return f.values(), f.excludesEverything()
}

// measuredRowHaving keeps a scope id only when its newest row of the day is a
// measurement (package liverow). The daily family writes a retraction row over
// the key of a team id it no longer produces. That row has a NULL score, like
// the row of a team that was measured with too little data, but it is not a
// team: it must not be listed as a point with no score, and a day that holds
// only such rows must give no team row (the breakout then derives the teams
// from the repositories). The newest-day pick counts the rows with a score,
// which a retraction row never is; it carries the clause so that each read of
// the table states the rule.
var measuredRowHaving = "\n                HAVING " + liverow.NewestPredicate("compounding_risk_daily", "")

// repoIDFilter is the predicate that keeps stored repo rows whose scope id
// names a repository of the org by id or by full name.
const repoIDFilter = `
                  AND scope_id IN (
                      SELECT toString(id) FROM repos FINAL
                      WHERE org_id = {org_id:String}
                        AND (repo IN {repo_ids:Array(String)} OR toString(id) IN {repo_ids:Array(String)})
                  )
`

// latestDay returns the newest day in [start, end] holding at least one
// scored row for the scope, or nil.
func latestDay(ctx context.Context, client QueryClient, orgID, scope string, filter repoFilter, start, end time.Time) (*time.Time, error) {
	ids, none := filterIDs(filter)
	if none {
		return nil, nil
	}
	query := `
        SELECT maxOrNull(day) AS day
        FROM (
            SELECT
                day,
                countIf(tupleElement(latest_row, 1) IS NOT NULL) AS scored_rows
            FROM (
                SELECT
                    day,
                    scope_id,
                    argMax(tuple(compounding_risk), computed_at) AS latest_row
                FROM compounding_risk_daily
                WHERE org_id = {org_id:String}
                  AND scope = {scope:String}
                  AND day >= {start_day:Date}
                  AND day <= {end_day:Date}
    `
	bindings := []clickhouse.Binding{
		{Name: "org_id", Value: orgID},
		{Name: "scope", Value: scope},
		{Name: "start_day", Value: start.Format(dateLayout)},
		{Name: "end_day", Value: end.Format(dateLayout)},
	}
	if len(ids) > 0 {
		if scope == "repo" {
			query += repoIDFilter
			bindings = append(bindings, clickhouse.Binding{Name: "repo_ids", Value: ids})
		} else {
			query += "\n                  AND scope_id IN {scope_ids:Array(String)}"
			bindings = append(bindings, clickhouse.Binding{Name: "scope_ids", Value: ids})
		}
	}
	query += `
                GROUP BY day, scope_id` + measuredRowHaving + `
            )
            GROUP BY day
        )
        WHERE scored_rows > 0
    `
	rs, err := client.Query(ctx, query, bindings)
	if err != nil {
		return nil, fmt.Errorf("compoundingrisk: latest day query: %w", err)
	}
	defer rs.Close()
	var out *time.Time
	if rs.Next() {
		var day *time.Time
		if err := rs.Scan(&day); err != nil {
			return nil, fmt.Errorf("compoundingrisk: latest day scan: %w", err)
		}
		out = day
	}
	if err := rs.Err(); err != nil {
		return nil, fmt.Errorf("compoundingrisk: latest day rows: %w", err)
	}
	return out, nil
}

// latestRows returns the latest computed row per scope id on one day,
// ordered by score descending with unscored rows last, capped at maxRows.
func latestRows(ctx context.Context, client QueryClient, orgID string, day time.Time, scope string, ids idList) ([]storedRow, error) {
	return latestRowsLimit(ctx, client, orgID, day, scope, ids, maxRows)
}

// latestRowsLimit is latestRows with a row cap of limit; limit <= 0 reads every
// row, for a caller that aggregates the rows before it applies a cap.
func latestRowsLimit(ctx context.Context, client QueryClient, orgID string, day time.Time, scope string, filter repoFilter, limit int) ([]storedRow, error) {
	ids, none := filterIDs(filter)
	if none {
		return nil, nil
	}
	query := `
        SELECT
            scope_id,
            tupleElement(latest_row, 1)  AS score,
            tupleElement(latest_row, 2)  AS severity,
            tupleElement(latest_row, 3)  AS churn_norm,
            tupleElement(latest_row, 4)  AS complexity_norm,
            tupleElement(latest_row, 5)  AS ownership_norm,
            tupleElement(latest_row, 6)  AS review_norm,
            tupleElement(latest_row, 7)  AS rework_churn,
            tupleElement(latest_row, 8)  AS complexity_delta,
            tupleElement(latest_row, 9)  AS bus_factor,
            tupleElement(latest_row, 10) AS ownership_gini,
            tupleElement(latest_row, 11) AS single_owner_ratio,
            tupleElement(latest_row, 12) AS review_latency_p90h,
            tupleElement(latest_row, 13) AS w_churn,
            tupleElement(latest_row, 14) AS w_complexity,
            tupleElement(latest_row, 15) AS w_ownership,
            tupleElement(latest_row, 16) AS w_review,
            tupleElement(latest_row, 17) AS threshold_elevated,
            tupleElement(latest_row, 18) AS threshold_high,
            tupleElement(latest_row, 19) AS latest_computed_at,
            tupleElement(latest_row, 20) AS merged_prs_30d,
            tupleElement(latest_row, 21) AS reviewed_prs_30d,
            tupleElement(latest_row, 22) AS review_share_30d
        FROM (
            SELECT
                scope_id,
                argMax(
                    tuple(
                        compounding_risk,
                        severity,
                        churn_norm,
                        complexity_norm,
                        ownership_norm,
                        review_norm,
                        rework_churn,
                        complexity_delta,
                        bus_factor,
                        ownership_gini,
                        single_owner_ratio,
                        review_latency_p90h,
                        w_churn,
                        w_complexity,
                        w_ownership,
                        w_review,
                        threshold_elevated,
                        threshold_high,
                        computed_at,
                        merged_prs_30d,
                        reviewed_prs_30d,
                        review_share_30d
                    ),
                    computed_at
                ) AS latest_row
            FROM compounding_risk_daily
            WHERE org_id = {org_id:String}
              AND scope = {scope:String}
              AND day = {day:Date}
    `
	bindings := []clickhouse.Binding{
		{Name: "org_id", Value: orgID},
		{Name: "day", Value: day.Format(dateLayout)},
		{Name: "scope", Value: scope},
	}
	if len(ids) > 0 {
		if scope == "repo" {
			query += repoIDFilter
			bindings = append(bindings, clickhouse.Binding{Name: "repo_ids", Value: ids})
		} else {
			query += "\n  AND scope_id IN {scope_ids:Array(String)}"
			bindings = append(bindings, clickhouse.Binding{Name: "scope_ids", Value: ids})
		}
	}
	query += fmt.Sprintf("\n    GROUP BY scope_id%s\n)\nORDER BY score DESC NULLS LAST", measuredRowHaving)
	if limit > 0 {
		query += fmt.Sprintf("\nLIMIT %d", limit)
	}

	rs, err := client.Query(ctx, query, bindings)
	if err != nil {
		return nil, fmt.Errorf("compoundingrisk: latest rows query: %w", err)
	}
	defer rs.Close()
	var out []storedRow
	for rs.Next() {
		var r storedRow
		if err := rs.Scan(&r.scopeID, &r.score, &r.severity, &r.churnNorm, &r.complexityNorm, &r.ownershipNorm,
			&r.reviewNorm, &r.reworkChurn, &r.complexityDelta, &r.busFactor, &r.ownershipGini,
			&r.singleOwnerRatio, &r.reviewLatencyP90h, &r.wChurn, &r.wComplexity, &r.wOwnership,
			&r.wReview, &r.thresholdElevated, &r.thresholdHigh, &r.computedAt,
			&r.mergedPrs30d, &r.reviewedPrs30d, &r.reviewShare30d); err != nil {
			return nil, fmt.Errorf("compoundingrisk: latest rows scan: %w", err)
		}
		r.coverage = coverageOf(r)
		out = append(out, r)
	}
	if err := rs.Err(); err != nil {
		return nil, fmt.Errorf("compoundingrisk: latest rows rows: %w", err)
	}
	return out, nil
}

// trendRow is one day of the mean of the latest repo scores.
type trendRow struct {
	day      time.Time
	avgScore *float64
}

// repoTrend returns, per day of [end-(days-1), end], the mean over repos of
// the latest score computed that day.
func repoTrend(ctx context.Context, client QueryClient, orgID string, end time.Time, days int, filter repoFilter) ([]trendRow, error) {
	ids, none := filterIDs(filter)
	if none {
		return nil, nil
	}
	if days < 1 {
		days = 1
	}
	start := end.AddDate(0, 0, -(days - 1))
	query := `
        SELECT day,
               avg(score) AS avg_score
        FROM (
            SELECT
                day,
                scope_id,
                tupleElement(argMax(tuple(compounding_risk), computed_at), 1) AS score
            FROM compounding_risk_daily
            WHERE org_id = {org_id:String}
              AND scope = 'repo'
              AND day >= {start:Date} AND day <= {end:Date}
    `
	bindings := []clickhouse.Binding{
		{Name: "org_id", Value: orgID},
		{Name: "start", Value: start.Format(dateLayout)},
		{Name: "end", Value: end.Format(dateLayout)},
	}
	if len(ids) > 0 {
		query += `
              AND scope_id IN (
                  SELECT toString(id) FROM repos FINAL
                  WHERE org_id = {org_id:String}
                    AND (repo IN {repo_ids:Array(String)} OR toString(id) IN {repo_ids:Array(String)})
              )`
		bindings = append(bindings, clickhouse.Binding{Name: "repo_ids", Value: ids})
	}
	query += `
            GROUP BY day, scope_id
        )
        GROUP BY day ORDER BY day
    `
	rs, err := client.Query(ctx, query, bindings)
	if err != nil {
		return nil, fmt.Errorf("compoundingrisk: trend query: %w", err)
	}
	defer rs.Close()
	var out []trendRow
	for rs.Next() {
		var t trendRow
		if err := rs.Scan(&t.day, &t.avgScore); err != nil {
			return nil, fmt.Errorf("compoundingrisk: trend scan: %w", err)
		}
		out = append(out, t)
	}
	if err := rs.Err(); err != nil {
		return nil, fmt.Errorf("compoundingrisk: trend rows: %w", err)
	}
	return out, nil
}

// repoLabels maps repo ids to their full names; an empty name reads as the id.
func repoLabels(ctx context.Context, client QueryClient, orgID string, ids []string) (map[string]string, error) {
	out := map[string]string{}
	if len(ids) == 0 {
		return out, nil
	}
	rs, err := client.Query(ctx, `
        SELECT toString(id) AS repo_id, repo AS full_name
        FROM repos FINAL
        WHERE org_id = {org_id:String}
          AND toString(id) IN {repo_ids:Array(String)}
        `, []clickhouse.Binding{{Name: "org_id", Value: orgID}, {Name: "repo_ids", Value: ids}})
	if err != nil {
		return nil, fmt.Errorf("compoundingrisk: repo labels query: %w", err)
	}
	defer rs.Close()
	for rs.Next() {
		var id, name string
		if err := rs.Scan(&id, &name); err != nil {
			return nil, fmt.Errorf("compoundingrisk: repo labels scan: %w", err)
		}
		if name == "" {
			name = id
		}
		out[id] = name
	}
	if err := rs.Err(); err != nil {
		return nil, fmt.Errorf("compoundingrisk: repo labels rows: %w", err)
	}
	return out, nil
}

// teamLabels maps team ids to their names. The lookup is best effort: when
// the teams table cannot be read the labels are empty and every team reads
// as its id, so a broken catalog never fails the request.
func teamLabels(ctx context.Context, client QueryClient, orgID string) (map[string]string, []string) {
	labels := map[string]string{}
	var order []string
	rs, err := client.Query(ctx, `
            SELECT id, name, id IN (`+activeteams.IDsSubquery+`) AS listable
            FROM teams FINAL
            WHERE org_id = {org_id:String}
            `, []clickhouse.Binding{{Name: "org_id", Value: orgID}})
	if err != nil {
		log.Printf("compoundingrisk: could not load teams: %v", err)
		return map[string]string{}, nil
	}
	defer rs.Close()
	for rs.Next() {
		var id, name string
		var listable uint8
		if err := rs.Scan(&id, &name, &listable); err != nil {
			log.Printf("compoundingrisk: could not read a team row: %v", err)
			return map[string]string{}, nil
		}
		// Every team row labels its id (a rollup may still carry a retired
		// id), but only an active team is a candidate to list.
		if _, seen := labels[id]; !seen && listable == 1 {
			order = append(order, id)
		}
		if name == "" {
			name = id
		}
		labels[id] = name
	}
	if err := rs.Err(); err != nil {
		log.Printf("compoundingrisk: could not read teams: %v", err)
		return map[string]string{}, nil
	}
	return labels, order
}

var errNoClient = errors.New("compoundingrisk: clickhouse client is required")
