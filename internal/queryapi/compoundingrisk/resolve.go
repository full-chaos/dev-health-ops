package compoundingrisk

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-go/clickhouse"
	"github.com/vektah/gqlparser/v2/gqlerror"

	"github.com/full-chaos/dev-health-ops/internal/pythonparity"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/activeteams"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graphqldate"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/teamscope"
)

const (
	defaultTrendDays = 30
	scopeRepo        = "repo"
	scopeTeam        = "team"

	unassignedTeamLabel = "Unassigned team"
)

func severityFrom(v string) model.CompoundingRiskSeverity {
	switch strings.ToLower(v) {
	case "low":
		return model.CompoundingRiskSeverityLow
	case "elevated":
		return model.CompoundingRiskSeverityElevated
	case "high":
		return model.CompoundingRiskSeverityHigh
	}
	return model.CompoundingRiskSeverityUnknown
}

func point(scope model.CompoundingRiskScope, day time.Time, scopeID, label string, r storedRow) model.CompoundingRiskPoint {
	return model.CompoundingRiskPoint{
		Day:        graphqldate.New(day),
		Scope:      scope,
		ScopeID:    scopeID,
		ScopeLabel: label,
		Score:      r.score,
		Coverage:   r.coverage,
		Severity:   severityFrom(r.severity),
		Components: &model.CompoundingRiskComponents{
			ChurnNorm: r.churnNorm, ComplexityNorm: r.complexityNorm, OwnershipNorm: r.ownershipNorm,
			ReviewNorm: r.reviewNorm, ReworkChurn: r.reworkChurn, ComplexityDelta: r.complexityDelta,
			BusFactor: r.busFactor, OwnershipGini: r.ownershipGini, SingleOwnerRatio: r.singleOwnerRatio,
			ReviewLatencyP90h: r.reviewLatencyP90h,
			MergedPrs30d:      r.mergedPrs30d, ReviewedPrs30d: r.reviewedPrs30d, ReviewShare30d: r.reviewShare30d,
		},
		Weights:     &model.CompoundingRiskWeights{Churn: r.wChurn, Complexity: r.wComplexity, Ownership: r.wOwnership, Review: r.wReview},
		Thresholds:  &model.CompoundingRiskThresholds{Elevated: r.thresholdElevated, High: r.thresholdHigh},
		ComputedAt:  r.computedAt,
		ScopeEntity: &model.CompoundingRiskScopeEntity{ID: scopeID, DisplayName: label},
	}
}

// coverageOf is the share of the weight that was present in a stored row's
// score: the sum of the weights of its present component norms over the sum
// of its four weights, in [0, 1]. It is read from the row itself (weights and
// norms are stored). It is served ONLY beside a score: a row with no score
// (no input at all, or written before the score covered partial inputs and
// not yet recomputed) has no coverage, so a client never describes a score
// that does not exist. nil also when the weights sum to zero.
func coverageOf(r storedRow) *float64 {
	if r.score == nil {
		return nil
	}
	total := r.wChurn + r.wComplexity + r.wOwnership + r.wReview
	if total <= 0 {
		return nil
	}
	var present float64
	for _, component := range []struct {
		norm   *float64
		weight float64
	}{
		{r.churnNorm, r.wChurn}, {r.complexityNorm, r.wComplexity},
		{r.ownershipNorm, r.wOwnership}, {r.reviewNorm, r.wReview},
	} {
		if component.norm != nil {
			present += component.weight
		}
	}
	coverage := present / total
	if coverage > 1 {
		coverage = 1
	}
	return &coverage
}

func labelOr(labels map[string]string, id string) string {
	if v, ok := labels[id]; ok {
		return v
	}
	return id
}

// meanOf is the mean of the non-null values in row order, using the same
// compensated float summation Python's sum() applies.
func meanOf(rows []storedRow, pick func(storedRow) *float64) *float64 {
	var vals []float64
	for _, r := range rows {
		if v := pick(r); v != nil {
			vals = append(vals, *v)
		}
	}
	if len(vals) == 0 {
		return nil
	}
	m := pythonparity.Sum(vals) / float64(len(vals))
	return &m
}

// teamPoints derives team points from repo rows: each repo row joins every
// team that owns its repository, and a team's point is the unweighted mean
// of its rows' score and components with weights and thresholds taken from
// its first row and severity re-bucketed from the mean score; the review-window
// counts are summed (reviewWindowOf).
func teamPoints(day time.Time, rows []storedRow, teamsOfRepo map[string][]string, labels map[string]string, teamFilter []string, now time.Time) []model.CompoundingRiskPoint {
	byTeam := map[string][]storedRow{}
	var order []string
	for _, r := range rows {
		for _, team := range teamsOfRepo[r.scopeID] {
			if len(teamFilter) > 0 && !contains(teamFilter, team) {
				continue
			}
			if _, seen := byTeam[team]; !seen {
				order = append(order, team)
			}
			byTeam[team] = append(byTeam[team], r)
		}
	}
	out := make([]model.CompoundingRiskPoint, 0, len(order))
	for _, team := range order {
		rs := byTeam[team]
		first := rs[0]
		// ONE row set for the mean score and the mean coverage: the rows that
		// carry a score. A row with no score has no coverage (coverageOf), and
		// meanOf takes the non-null values only, so it is in neither mean.
		avg := meanOf(rs, func(r storedRow) *float64 { return r.score })
		sev := model.CompoundingRiskSeverityUnknown
		switch {
		case avg == nil:
		case *avg >= first.thresholdHigh:
			sev = model.CompoundingRiskSeverityHigh
		case *avg >= first.thresholdElevated:
			sev = model.CompoundingRiskSeverityElevated
		default:
			sev = model.CompoundingRiskSeverityLow
		}
		agg := first
		agg.score = avg
		agg.coverage = meanOf(rs, func(r storedRow) *float64 { return r.coverage })
		agg.churnNorm = meanOf(rs, func(r storedRow) *float64 { return r.churnNorm })
		agg.complexityNorm = meanOf(rs, func(r storedRow) *float64 { return r.complexityNorm })
		agg.ownershipNorm = meanOf(rs, func(r storedRow) *float64 { return r.ownershipNorm })
		agg.reviewNorm = meanOf(rs, func(r storedRow) *float64 { return r.reviewNorm })
		agg.reworkChurn = meanOf(rs, func(r storedRow) *float64 { return r.reworkChurn })
		agg.complexityDelta = meanOf(rs, func(r storedRow) *float64 { return r.complexityDelta })
		agg.busFactor = meanOf(rs, func(r storedRow) *float64 { return r.busFactor })
		agg.ownershipGini = meanOf(rs, func(r storedRow) *float64 { return r.ownershipGini })
		agg.singleOwnerRatio = meanOf(rs, func(r storedRow) *float64 { return r.singleOwnerRatio })
		agg.reviewLatencyP90h = meanOf(rs, func(r storedRow) *float64 { return r.reviewLatencyP90h })
		agg.mergedPrs30d, agg.reviewedPrs30d, agg.reviewShare30d = reviewWindowOf(rs)
		p := point(model.CompoundingRiskScopeTeam, day, team, labelOr(labels, team), agg)
		p.Severity = sev
		if first.computedAt.IsZero() {
			p.ComputedAt = now
		}
		out = append(out, p)
	}
	sortByScore(out)
	return out
}

// reviewWindowOf is the review window of a derived team point. The counts are
// additive, so they are summed over the rows that hold a window (a stored team
// row sums them the same way, at the owner's share; a derived point takes each
// repository whole). The share is that of the sums, nil when nothing merged.
// All three are nil when no row holds a window: missing is not zero.
func reviewWindowOf(rows []storedRow) (merged, reviewed, share *float64) {
	var m, r float64
	found := false
	for _, row := range rows {
		if row.mergedPrs30d == nil || row.reviewedPrs30d == nil {
			continue
		}
		found = true
		m += *row.mergedPrs30d
		r += *row.reviewedPrs30d
	}
	if !found {
		return nil, nil, nil
	}
	if m > 0 {
		s := r / m
		share = &s
	}
	return &m, &r, share
}

func sortByScore(points []model.CompoundingRiskPoint) {
	sort.SliceStable(points, func(i, j int) bool {
		a, b := points[i].Score, points[j].Score
		if (a == nil) != (b == nil) {
			return b == nil
		}
		if a == nil {
			return false
		}
		return *a > *b
	})
}

// teamsOwningRepos maps each repository the candidate teams own at asOf to
// those teams, sorted.
func teamsOwningRepos(ctx context.Context, client QueryClient, orgID string, candidates []string, asOf time.Time) (map[string][]string, error) {
	teamsOfRepo := map[string][]string{}
	for _, t := range candidates {
		owned, err := ownedRepos(ctx, client, orgID, t, asOf)
		if err != nil {
			return nil, err
		}
		for id := range owned {
			teamsOfRepo[id] = append(teamsOfRepo[id], t)
		}
	}
	for id := range teamsOfRepo {
		sort.Strings(teamsOfRepo[id])
	}
	return teamsOfRepo, nil
}

// assignUnowned is the one rule for a repository no team owns on a breakout
// that names no team: it is listed under the no-team value, so the rows cover
// every repository the trend covers. Both team paths (derived from repository
// rows, and stored team rows) use it.
func assignUnowned(teamsOfRepo map[string][]string, repoRows []storedRow, labels map[string]string) {
	for _, r := range repoRows {
		if len(teamsOfRepo[r.scopeID]) == 0 {
			teamsOfRepo[r.scopeID] = []string{activeteams.UnassignedID}
		}
	}
	labels[activeteams.UnassignedID] = unassignedTeamLabel
}

// withUnassignedPoint adds the no-team point to a breakout built from stored
// team rows: the writer stores no team row for a repository no team owns, so
// the point is derived from the day's repository rows of the unowned
// repositories by the same rule as the derived path. A stored no-team row is
// kept as it is. Ownership is read at the selected day, the instant the
// daily writer resolves it at, never at request time.
func withUnassignedPoint(ctx context.Context, client QueryClient, orgID string, d time.Time, points []model.CompoundingRiskPoint, teams []string, labels map[string]string, repoIDs idList, now time.Time) ([]model.CompoundingRiskPoint, error) {
	for _, p := range points {
		if p.ScopeID == activeteams.UnassignedID {
			return points, nil
		}
	}
	repoRows, err := latestRowsLimit(ctx, client, orgID, d, scopeRepo, repoIDs, 0)
	if err != nil {
		return nil, err
	}
	teamsOfRepo, err := teamsOwningRepos(ctx, client, orgID, teams, d)
	if err != nil {
		return nil, err
	}
	var unowned []storedRow
	for _, r := range repoRows {
		if len(teamsOfRepo[r.scopeID]) == 0 {
			unowned = append(unowned, r)
		}
	}
	if len(unowned) == 0 {
		return points, nil
	}
	assignUnowned(teamsOfRepo, unowned, labels)
	points = append(points, teamPoints(d, unowned, teamsOfRepo, labels, nil, now)...)
	sortByScore(points)
	return points, nil
}

// withUnstoredTeamPoints adds to a breakout built from stored team rows the
// candidate teams that own a selected repository row of the day and have no
// live stored row, derived from those rows by the rule of the derived path.
// Ownership is read at the selected day, as withUnassignedPoint reads it.
func withUnstoredTeamPoints(ctx context.Context, client QueryClient, orgID string, d time.Time, points []model.CompoundingRiskPoint, candidates []string, labels map[string]string, rows []storedRow, now time.Time) ([]model.CompoundingRiskPoint, error) {
	if len(rows) == 0 || len(candidates) == 0 {
		return points, nil
	}
	served := map[string]bool{}
	for _, p := range points {
		served[p.ScopeID] = true
	}
	teamsOfRepo, err := teamsOwningRepos(ctx, client, orgID, candidates, d)
	if err != nil {
		return nil, err
	}
	var missing []string
	for _, r := range rows {
		for _, team := range teamsOfRepo[r.scopeID] {
			if !served[team] {
				served[team] = true
				missing = append(missing, team)
			}
		}
	}
	// teamPoints reads an empty team filter as every team.
	if len(missing) == 0 {
		return points, nil
	}
	points = append(points, teamPoints(d, rows, teamsOfRepo, labels, missing, now)...)
	sortByScore(points)
	return points, nil
}

// listedTeamRows is the team rows a breakout with no team filter may list:
// the rows of the active teams and of the documented no-team value. A team id
// that only survives in stored risk rows (a bare id that was retired for a
// provider-keyed id) is not a team and is not listed beside the id that
// replaced it. A breakout that names its teams keeps the rows of those ids:
// an id the caller already holds may be a retired one.
func listedTeamRows(rows []storedRow, active map[string]bool) []storedRow {
	var kept []storedRow
	for _, row := range rows {
		if row.scopeID == activeteams.UnassignedID || active[row.scopeID] {
			kept = append(kept, row)
		}
	}
	return kept
}

// activeTeamIDs reads the ids of the active teams of the org through the
// shared activeteams rule.
func activeTeamIDs(ctx context.Context, client QueryClient, orgID string) (map[string]bool, error) {
	rs, err := client.Query(ctx, activeteams.IDsSubquery, []clickhouse.Binding{{Name: "org_id", Value: orgID}})
	if err != nil {
		return nil, fmt.Errorf("compoundingrisk: active teams query: %w", err)
	}
	defer rs.Close()
	active := map[string]bool{}
	for rs.Next() {
		var id string
		if err := rs.Scan(&id); err != nil {
			return nil, fmt.Errorf("compoundingrisk: active teams scan: %w", err)
		}
		active[id] = true
	}
	if err := rs.Err(); err != nil {
		return nil, fmt.Errorf("compoundingrisk: active teams rows: %w", err)
	}
	return active, nil
}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

// ownedRepos returns the repositories a team owns at asOf, id to full name.
func ownedRepos(ctx context.Context, client QueryClient, orgID, teamID string, asOf time.Time) (map[string]string, error) {
	cond, teamBindings := teamscope.RepoCondition(orgID, "toString(rp.id)", []string{teamID}, asOf)
	out := map[string]string{}
	if cond == "" {
		return out, nil
	}
	bindings := append([]clickhouse.Binding{{Name: "org_id", Value: orgID}}, teamBindings...)
	rs, err := client.Query(ctx, `SELECT toString(rp.id) AS repo_id, rp.repo AS full_name
FROM repos AS rp FINAL
WHERE rp.org_id = {org_id:String}
  AND `+cond, bindings)
	if err != nil {
		return nil, fmt.Errorf("compoundingrisk: owned repos query: %w", err)
	}
	defer rs.Close()
	for rs.Next() {
		var id, name string
		if err := rs.Scan(&id, &name); err != nil {
			return nil, fmt.Errorf("compoundingrisk: owned repos scan: %w", err)
		}
		out[id] = name
	}
	if err := rs.Err(); err != nil {
		return nil, fmt.Errorf("compoundingrisk: owned repos rows: %w", err)
	}
	return out, nil
}

// repoScopeForTeams narrows the repo scope to the repositories the named
// teams own. With no team filter the repo scope is returned as given; with
// one, the result is the sorted owned repository ids, further limited to
// the repo filter (by id or full name) when that is non-empty.
func repoScopeForTeams(ctx context.Context, client QueryClient, orgID string, repoIDs, teamIDs []string, asOf time.Time) (repoFilter, error) {
	if len(teamIDs) == 0 {
		return idList(repoIDs), nil
	}
	owned := map[string]bool{}
	for _, t := range teamIDs {
		repos, err := ownedRepos(ctx, client, orgID, t, asOf)
		if err != nil {
			return nil, err
		}
		for id, name := range repos {
			if len(repoIDs) > 0 && !contains(repoIDs, id) && !contains(repoIDs, name) {
				continue
			}
			owned[id] = true
		}
	}
	out := resolvedIDs{}
	for id := range owned {
		out = append(out, id)
	}
	sort.Strings(out)
	return out, nil
}

// Resolve answers compoundingRisk for the org. Breakout TEAM with no team named
// means every team: rows and trend then cover every repository (a repository no
// team owns is listed as "Unassigned team"). With teams named, rows and trend
// cover only the repositories those teams own.
func Resolve(ctx context.Context, client QueryClient, orgID string, filter *model.CompoundingRiskFilterInput, now time.Time) (*model.CompoundingRiskResult, error) {
	if client == nil {
		return nil, errNoClient
	}
	now = now.UTC()
	breakout, trendDays := model.CompoundingRiskScopeRepo, defaultTrendDays
	var wantDay *time.Time
	var repoIDs, teamIDs []string
	if filter != nil {
		breakout, trendDays = filter.Breakout, filter.TrendDays
		repoIDs, teamIDs = filter.RepoIds, filter.TeamIds
		// An empty teamIds or repoIds means the same as an absent one: no scope.
		// A teamIds or repoIds of only blank ids reads no rows (below); blank
		// ids beside real ids are dropped.
		if len(teamIDs) == 0 {
			teamIDs = nil
		}
		if len(repoIDs) == 0 {
			repoIDs = nil
		}
		// A caller repoIds list over maxRows entries is refused, never cut: an
		// answer for part of the list would read as complete. A set the team
		// scope resolves is not a request list and is bound whole. teamIds is
		// not limited: every named team answers its row.
		if len(repoIDs) > maxRows {
			return nil, &gqlerror.Error{
				Message: fmt.Sprintf("compoundingRisk: filter.repoIds holds %d entries; the limit is %d", len(repoIDs), maxRows),
				Extensions: map[string]any{
					"code":  "BAD_USER_INPUT",
					"field": "filter.repoIds",
					"cap":   maxRows,
				},
			}
		}
		if filter.Day != nil {
			d := filter.Day.Time()
			wantDay = &d
		}
	}
	if trendDays > maxTrendDays {
		trendDays = maxTrendDays
	}
	if trendDays < 1 {
		trendDays = 1
	}
	blankRepoIDs := teamscope.BlankOnly(repoIDs)
	blankTeamIDs := teamscope.BlankOnly(teamIDs)
	if len(teamIDs) > 0 {
		kept := make([]string, 0, len(teamIDs))
		for _, id := range teamIDs {
			if strings.TrimSpace(id) != "" {
				kept = append(kept, id)
			}
		}
		teamIDs = kept
	}
	if len(repoIDs) > 0 {
		kept := make([]string, 0, len(repoIDs))
		for _, id := range repoIDs {
			if strings.TrimSpace(id) != "" {
				kept = append(kept, id)
			}
		}
		repoIDs = kept
	}
	endDay := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	startDay := endDay.AddDate(0, 0, -(trendDays - 1))

	empty := func() *model.CompoundingRiskResult {
		return &model.CompoundingRiskResult{OrgID: orgID, Breakout: breakout, Rows: []model.CompoundingRiskPoint{}, Trend: []model.CompoundingRiskTrendPoint{}, GeneratedAt: now}
	}

	if blankRepoIDs || blankTeamIDs {
		return empty(), nil
	}

	var fallbackRepoIDs repoFilter = idList(repoIDs)
	teamFilteredSet := false
	narrow := func() error {
		ids, err := repoScopeForTeams(ctx, client, orgID, repoIDs, teamIDs, now)
		if err != nil {
			return err
		}
		teamFilteredSet = true
		fallbackRepoIDs = ids
		return nil
	}

	var day *time.Time
	var err error
	switch {
	case wantDay != nil:
		day = wantDay
	case breakout == model.CompoundingRiskScopeTeam:
		if day, err = latestDay(ctx, client, orgID, scopeTeam, namedTeamIDs(teamIDs), startDay, endDay); err != nil {
			return nil, err
		}
		if day == nil {
			if err = narrow(); err != nil {
				return nil, err
			}
			if day, err = latestDay(ctx, client, orgID, scopeRepo, fallbackRepoIDs, startDay, endDay); err != nil {
				return nil, err
			}
		}
	default:
		if day, err = latestDay(ctx, client, orgID, scopeRepo, idList(repoIDs), startDay, endDay); err != nil {
			return nil, err
		}
	}
	if day == nil {
		return empty(), nil
	}
	d := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, time.UTC)
	// CHAOS-14473: on the TEAM breakout the rows group repositories by their
	// owners on the selected day, as the writer of the stored team rows does,
	// and the trend of named teams covers their repositories of that day. The
	// day pick keeps the ownership of now.
	rowsAsOf := now
	if breakout == model.CompoundingRiskScopeTeam {
		rowsAsOf = d
	}
	var rowScope repoFilter
	rowScopeSet := false
	namedRowScope := func() (repoFilter, error) {
		if !rowScopeSet {
			ids, err := repoScopeForTeams(ctx, client, orgID, repoIDs, teamIDs, rowsAsOf)
			if err != nil {
				return nil, err
			}
			rowScope, rowScopeSet = ids, true
		}
		return rowScope, nil
	}

	var points []model.CompoundingRiskPoint
	if breakout == model.CompoundingRiskScopeRepo {
		rows, err := latestRows(ctx, client, orgID, d, scopeRepo, repoIDs)
		if err != nil {
			return nil, err
		}
		ids := make([]string, 0, len(rows))
		for _, r := range rows {
			ids = append(ids, r.scopeID)
		}
		labels, err := repoLabels(ctx, client, orgID, ids)
		if err != nil {
			return nil, err
		}
		for _, r := range rows {
			points = append(points, point(model.CompoundingRiskScopeRepo, d, r.scopeID, labelOr(labels, r.scopeID), r))
		}
	} else {
		// A named list is bound whole; the row cap applies only to the read that names no team.
		teamLimit := maxRows
		if len(teamIDs) > teamLimit {
			teamLimit = len(teamIDs)
		}
		teamRows, err := latestRowsLimit(ctx, client, orgID, d, scopeTeam, namedTeamIDs(teamIDs), teamLimit)
		if err != nil {
			return nil, err
		}
		storedReadCut := len(teamRows) >= teamLimit
		if len(teamIDs) == 0 && len(teamRows) > 0 {
			// Which stored rows are rows of a team is a decision, not a label:
			// a failed read of the active teams fails the answer. (teamLabels
			// is best effort and answers nothing when it fails.)
			active, err := activeTeamIDs(ctx, client, orgID)
			if err != nil {
				return nil, err
			}
			teamRows = listedTeamRows(teamRows, active)
		}
		// CHAOS-14462: on the TEAM breakout a stored team row covers every
		// repository of its team, so it is served only when the filter keeps
		// every repository row of the day in the team scope; otherwise the
		// teams are derived from the selected repository rows.
		var selectedRows []storedRow
		if breakout == model.CompoundingRiskScopeTeam && len(teamRows) > 0 {
			var scope, selected repoFilter = idList(nil), idList(repoIDs)
			if len(teamIDs) > 0 {
				if selected, err = namedRowScope(); err != nil {
					return nil, err
				}
				if scope, err = repoScopeForTeams(ctx, client, orgID, nil, teamIDs, rowsAsOf); err != nil {
					return nil, err
				}
			}
			dayRows, err := latestRowsLimit(ctx, client, orgID, d, scopeRepo, scope, 0)
			if err != nil {
				return nil, err
			}
			selectedRows = dayRows
			if len(repoIDs) > 0 {
				if selectedRows, err = latestRowsLimit(ctx, client, orgID, d, scopeRepo, selected, 0); err != nil {
					return nil, err
				}
			}
			if len(selectedRows) < len(dayRows) {
				teamRows = nil
			}
		}
		labels, order := teamLabels(ctx, client, orgID)
		if len(teamRows) > 0 {
			if len(teamIDs) == 0 {
				labels[activeteams.UnassignedID] = unassignedTeamLabel
			}
			for _, r := range teamRows {
				points = append(points, point(model.CompoundingRiskScopeTeam, d, r.scopeID, labelOr(labels, r.scopeID), r))
			}
			if len(teamIDs) == 0 {
				if points, err = withUnassignedPoint(ctx, client, orgID, d, points, order, labels, repoIDs, now); err != nil {
					return nil, err
				}
			}
			// A read cut at its cap may leave out a team that has a live stored row.
			// A named read reaches its limit only when every named team has its row.
			if breakout == model.CompoundingRiskScopeTeam && !storedReadCut {
				candidates := teamIDs
				if len(candidates) == 0 {
					candidates = order
				}
				if points, err = withUnstoredTeamPoints(ctx, client, orgID, d, points, candidates, labels, selectedRows, now); err != nil {
					return nil, err
				}
			}
		} else {
			// On TEAM the row scope is namedRowScope, read at the selected day.
			if len(teamIDs) > 0 && !teamFilteredSet && breakout != model.CompoundingRiskScopeTeam {
				if err = narrow(); err != nil {
					return nil, err
				}
			}
			rowRepoIDs := fallbackRepoIDs
			if breakout == model.CompoundingRiskScopeTeam && len(teamIDs) > 0 {
				if rowRepoIDs, err = namedRowScope(); err != nil {
					return nil, err
				}
			}
			repoRows, err := latestRowsLimit(ctx, client, orgID, d, scopeRepo, rowRepoIDs, 0)
			if err != nil {
				return nil, err
			}
			candidates := teamIDs
			if len(candidates) == 0 {
				candidates = order
			}
			teamsOfRepo, err := teamsOwningRepos(ctx, client, orgID, candidates, rowsAsOf)
			if err != nil {
				return nil, err
			}
			if len(teamIDs) == 0 {
				assignUnowned(teamsOfRepo, repoRows, labels)
			}
			points = teamPoints(d, repoRows, teamsOfRepo, labels, teamIDs, now)
		}
	}

	var trendIDs repoFilter
	if breakout == model.CompoundingRiskScopeTeam {
		if len(teamIDs) > 0 {
			if trendIDs, err = namedRowScope(); err != nil {
				return nil, err
			}
		} else {
			trendIDs = fallbackRepoIDs
		}
	} else {
		trendIDs = idList(repoIDs)
	}
	trendRows, err := repoTrend(ctx, client, orgID, d, trendDays, trendIDs)
	if err != nil {
		return nil, err
	}
	trend := make([]model.CompoundingRiskTrendPoint, 0, len(trendRows))
	for _, t := range trendRows {
		trend = append(trend, model.CompoundingRiskTrendPoint{Day: graphqldate.New(t.day), Score: t.avgScore, Severity: model.CompoundingRiskSeverityUnknown})
	}
	if points == nil {
		points = []model.CompoundingRiskPoint{}
	}
	return &model.CompoundingRiskResult{OrgID: orgID, Breakout: breakout, Rows: points, Trend: trend, GeneratedAt: now}, nil
}
