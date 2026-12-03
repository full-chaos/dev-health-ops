package explain

import (
	"context"
	"fmt"
	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"time"

	dhclickhouse "github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/changefailure"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/deltarule"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/scoperesolve"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/teamscope"
)

// scopeClauseRepo/scopeClauseTeam port build_scope_filter_multi
// (api/queries/scopes.py:101-113) for the two branches this route
// reaches, team_column/repo_column always "team_id"/"repo_id" (this
// route's own metricConfigs never overrides either default). Empty ids
// -> no filter, matching build_scope_filter_multi's own
// `if not scope_ids: return "", {}`.
func scopeClauseRepo(repoIDs []string) (filterSQL string, bindings []dhclickhouse.Binding) {
	if len(repoIDs) == 0 {
		return "", nil
	}
	return " AND repo_id IN {scope_ids:Array(String)}", []dhclickhouse.Binding{
		{Name: "scope_ids", Value: repoIDs},
	}
}

func scopeClauseTeam(teamIDs []string) (filterSQL string, bindings []dhclickhouse.Binding) {
	if len(teamIDs) == 0 {
		return "", nil
	}
	return " AND team_id IN {scope_ids:Array(String)}", []dhclickhouse.Binding{
		{Name: "scope_ids", Value: teamIDs},
	}
}

// metricStatusFilterSQL returns the WHERE-clause fragment restricting a
// metric's read to its own config.StatusFilter status ("" when the metric
// carries none). Appended to scopeFilterSQL so it lands inside
// metricFromClause's own dedup subquery, at the SAME nesting depth as
// org_id and any team/repo scope filter. status is a fixed metricConfigs
// value, never caller input, so a literal is safe here the same way the
// day-window/tenancy literals elsewhere in this package are.
func metricStatusFilterSQL(status string) string {
	if status == "" {
		return ""
	}
	return fmt.Sprintf(" AND status = '%s'", status)
}

// scopeFilterForMetric ports scope_filter_for_metric (api/services/
// filtering.py:129-147).
//
// DECLARED PYTHON-PLANE DEFECT (org_id): explain.py's own call site for
// this chain (api/services/explain.py:150-152) is the ONLY caller of
// scope_filter_for_metric or resolve_repo_filter_ids anywhere in the
// Python source (services/{investment,work_units,heatmap,home,
// investment_segments,sankey,investment_flow}.py all pass org_id=org_id)
// that OMITS the org_id keyword entirely -- it silently defaults to "".
// For a "repo" metricScope (review_latency/deploy_freq/churn/
// change_failure_rate), that flows into resolve_repo_id's own
// `org_id = %(org_id)s` filter (api/queries/scopes.py:26,42), which no
// real org's repos row ever matches -- every UUID/name ref fails to
// resolve, repo_ids ends up [], and build_scope_filter_multi returns
// ("", {}): the user's repo/team/what.repos scope is SILENTLY DROPPED,
// and the metric aggregates over the WHOLE ORG instead (still correctly
// org-bounded by the metric query's own separate `org_id = {org_id}`
// filter -- this is a scope-filter defect, not a cross-tenant leak). This
// is a genuine Python-plane defect, not a data-semantics choice: it does
// not match any other call site's behavior, and nothing in the source
// suggests it is intentional. This port passes the REAL orgID here --
// the Go answer is canonical (parallel to the class ruling's own org-
// filter-placement defect class); a repo/team-scoped GET/POST to
// /api/v1/explain for review_latency/deploy_freq/churn/
// change_failure_rate now actually narrows to the requested scope, where
// Python's real endpoint today does not. Flagged in RISK-NOTES for a
// follow-up ticket against the Python route while it still exists.
func (reader *Reader) scopeFilterForMetric(ctx context.Context, metricScope string, scopeLevel string, scopeIDs, whatRepos []string, orgID string, asOf time.Time) (filterSQL string, bindings []dhclickhouse.Binding, err error) {
	if metricScope == "team" && scopeLevel == "team" {
		filterSQL, bindings = scopeClauseTeam(scopeIDs)
		return filterSQL, bindings, nil
	}
	if metricScope == "repo" {
		repoRefs := teamscope.NamedRepoRefs(scopeLevel, scopeIDs, whatRepos)
		repoIDs, resolveErr := reader.resolveRepoIDs(ctx, repoRefs, orgID)
		if resolveErr != nil {
			return "", nil, resolveErr
		}
		explicitSQL, explicitBindings := scopeClauseRepo(repoIDs)

		var teamCondition string
		var teamBindings []dhclickhouse.Binding
		if scopeLevel == "team" {
			teamCondition, teamBindings = teamscope.RepoCondition(orgID, "repo_id", scopeIDs, asOf)
		}

		filterSQL, bindings = teamscope.NarrowRepoScope(len(repoRefs) > 0, explicitSQL, explicitBindings, teamCondition, teamBindings)
		return filterSQL, bindings, nil
	}
	return "", nil, nil
}

// BuildExplainResponse is the Go port of build_explain_response
// (api/services/explain.py:121-261), minus the EXPLAIN_CACHE wrapper --
// see explain.go's own package doc comment for that declared, no-op
// divergence. Auth (current_user), the outer try/except -> 503 fallback,
// and the GET route's X-DevHealth-Deprecated response header are the
// CALLER's job (route file), matching drilldown.BuildPRsResponse's own
// division of labor: this function returns a plain Go error for any
// failure, never an HTTP status.
func BuildExplainResponse(ctx context.Context, reader *Reader, orgID string, params Params) (*Response, error) {
	if reader == nil {
		return nil, ErrUnavailable
	}

	config, known := resolveMetricConfig(params.Metric)
	if !known {
		return nil, ErrUnknownMetric
	}
	// The scope ids are a SET (CHAOS-14379): each id once, in the order of its first use. Every read below takes that
	// set, so [t, t] is the one team t and [t, u, t] the team set [t, u].
	params.ScopeIDs = distinctIDs(params.ScopeIDs)

	// One instant for the whole response: the current and comparison windows
	// below share one scope filter, so they must share one team membership.
	asOf := time.Now().UTC()
	// An unresolved repository, service or developer scope answers nothing on every metric scope (CHAOS-13705, R335).
	unresolved, err := scoperesolve.Unresolved(ctx, reader.client, orgID, params.ScopeLevel, params.ScopeIDs)
	if err != nil {
		return nil, err
	}
	scopeFilterSQL, scopeBindings := " AND 1 = 0", []dhclickhouse.Binding(nil)
	if !unresolved {
		scopeFilterSQL, scopeBindings, err = reader.scopeFilterForMetric(ctx, config.Scope, params.ScopeLevel, params.ScopeIDs, params.WhatRepos, orgID, asOf)
		if err != nil {
			return nil, err
		}
	}
	shareSQL := ""
	if config.Scope == "repo" && config.Aggregator == "sum" && params.ScopeLevel == "team" {
		// A team scope sums a repository metric at the share of each repository the team holds (CHAOS-9413, D5988).
		var shareBindings []dhclickhouse.Binding
		shareSQL, shareBindings = teamscope.RepoShare(orgID, "repo_id", params.ScopeIDs, asOf)
		scopeBindings = append(scopeBindings, shareBindings...)
	}
	scopeFilterSQL += metricStatusFilterSQL(config.StatusFilter)
	// A team metric of exactly one team reads that team's view of the stored rows (CHAOS-14379). The value of no team
	// reads the org view; the value of a team set reads the team-set view, each item once when a team of the set owns
	// it (CHAOS-10665), with the status filter only (the set is the view's own predicate). The driver and contributor
	// rows, one per team, read each team's view (CHAOS-14771), so the row of a team and the one-team answer of that
	// team are one answer.
	teamMetric := !unresolved && config.Scope == "team" && params.ScopeLevel == "team"
	oneTeam := teamMetric && len(params.ScopeIDs) == 1
	valueRead, valueFilterSQL := orgRows, scopeFilterSQL
	if oneTeam {
		valueRead = oneTeamRows
	} else if teamMetric && len(params.ScopeIDs) > 1 {
		valueRead, valueFilterSQL = teamSetRows, metricStatusFilterSQL(config.StatusFilter)
	}

	var (
		currentRaw, previousRaw float64
		hasData, hasPriorData   bool
		rateState, linkTier     *string
		evidenceBasis           *string
	)
	if config.Table == changefailure.Table {
		// Change failure rate: the window's summed counts through the one rule
		// (changefailure.Evaluate). The state goes out with the value, so
		// unknown, not applicable and "never counted" are not one empty answer,
		// and a measured rate names the weakest link tier behind it: a
		// heuristic link is never presented as a native one.
		current, err := reader.fetchChangeFailureView(ctx, params.StartDay, params.EndDay, scopeFilterSQL, scopeBindings, orgID)
		if err != nil {
			return nil, err
		}
		previous, err := reader.fetchChangeFailureView(ctx, params.CompareStart, params.CompareEnd, scopeFilterSQL, scopeBindings, orgID)
		if err != nil {
			return nil, err
		}
		currentOutcome, previousOutcome := changefailure.Evaluate(current), changefailure.Evaluate(previous)
		currentRaw, hasData = floatOrZero(currentOutcome.Value), currentOutcome.State == changefailure.StateMeasured
		previousRaw, hasPriorData = floatOrZero(previousOutcome.Value), previousOutcome.State == changefailure.StateMeasured
		rateState, linkTier = currentOutcome.StateOrNil(), currentOutcome.LinkTierOrNil()
		evidenceBasis = currentOutcome.BasisOrNil()
	} else {
		var err error
		currentRaw, hasData, err = reader.fetchMetricValue(ctx, config.Table, config.Column, config.Aggregator, params.StartDay, params.EndDay, valueFilterSQL, scopeBindings, orgID, shareSQL, valueRead)
		if err != nil {
			return nil, err
		}
		previousRaw, hasPriorData, err = reader.fetchMetricValue(ctx, config.Table, config.Column, config.Aggregator, params.CompareStart, params.CompareEnd, valueFilterSQL, scopeBindings, orgID, shareSQL, valueRead)
		if err != nil {
			return nil, err
		}
	}
	currentValue := safeFloat(currentRaw)
	previousValue := safeFloat(previousRaw)
	pctChange := deltarule.Of(currentValue, previousValue, hasData, hasPriorData).Pct
	if pctChange != nil {
		safe := safeFloat(*pctChange)
		pctChange = &safe
	}

	drivers, err := reader.fetchMetricDriverDelta(ctx, config.Table, config.Column, config.GroupBy, config.Aggregator, params.StartDay, params.EndDay, params.CompareStart, params.CompareEnd, scopeFilterSQL, scopeBindings, orgID, shareSQL, oneTeam)
	if err != nil {
		return nil, err
	}
	contributors, err := reader.fetchMetricContributors(ctx, config.Table, config.Column, config.GroupBy, config.Aggregator, params.StartDay, params.EndDay, scopeFilterSQL, scopeBindings, orgID, shareSQL, oneTeam)
	if err != nil {
		return nil, err
	}

	// Resolve scope ids -> display names server-side so labels never
	// carry a bare UUID (Framework A7/A8). group_by is repo_id or
	// team_id (explain.py:205-219).
	scopeKind, hasScopeKind := scopeKindForGroupBy(config.GroupBy)
	var displayNames map[string]string
	if hasScopeKind {
		allIDs := collectRowIDs(drivers, contributors)
		if len(allIDs) > 0 {
			displayNames = reader.resolveScopeDisplayNames(ctx, orgID, scopeKind, allIDs)
		}
	}
	if displayNames == nil {
		displayNames = map[string]string{}
	}

	primaryID := primaryScopeID(params.ScopeIDs)

	driverModels := make([]Contributor, 0, len(drivers))
	for _, row := range drivers {
		driverModels = append(driverModels, buildContributor(row, params.Metric, params.ScopeLevel, primaryID, config.Transform, displayNames))
	}

	contributorModels := make([]Contributor, 0, len(contributors))
	for _, row := range contributors {
		// explain.py:240 serves delta_value=0.0 for a contributor row: it
		// never carries its own delta (only a driver row does), and the row
		// is read for the current window only, so it serves none (null).
		contributorModels = append(contributorModels, buildContributor(row, params.Metric, params.ScopeLevel, primaryID, config.Transform, displayNames))
	}

	// CHAOS-8103 (Go-only fields). Repositories: the contributor rows of a
	// metric stored per repository, the same aggregation, with names and
	// provider URLs; null for a metric stored per team. SourceURL: the
	// provider URL of the scope's repository when the scope is one
	// repository. One read of the stored URLs serves both.
	var repositories *[]Repository
	var sourceURL *string
	var source *string
	perRepository := config.GroupBy == "repo_id"
	scopeRef, scopeIsOneRepository := scopeRepositoryRef(params)
	if perRepository || scopeIsOneRepository {
		var urlIDs []string
		if perRepository {
			urlIDs = append(urlIDs, collectRowIDs(nil, contributors)...)
		}
		scopeRepoID := ""
		if scopeIsOneRepository {
			id, found, err := reader.resolveRepoID(ctx, scopeRef, orgID)
			if err != nil {
				return nil, err
			}
			if found {
				scopeRepoID = id
				urlIDs = append(urlIDs, id)
			}
		}
		sourceURLs, err := reader.fetchRepoSourceURLs(ctx, orgID, urlIDs)
		if err != nil {
			return nil, err
		}
		if perRepository {
			list := buildRepositories(contributors, config.Transform, displayNames, sourceURLs)
			repositories = &list
		}
		providers, err := reader.fetchRepoProviders(ctx, orgID, urlIDs)
		if err != nil {
			return nil, err
		}
		source = joinProviders(urlIDs, providers)
		if served, ok := sourceURLs[scopeRepoID]; ok && scopeRepoID != "" {
			sourceURL = &served
		}
	}

	// A metric stored per team has no repository behind it: its source is the provider of the
	// work items in the metric's own table, window and scope.
	if config.GroupBy == "team_id" {
		workItemProviders, err := reader.fetchWorkItemProviders(ctx, config.Table, params.StartDay, params.EndDay, scopeFilterSQL, scopeBindings, orgID)
		if err != nil {
			return nil, err
		}
		source = joinProviderNames(workItemProviders)
	}

	return &Response{
		Metric:       params.Metric,
		Label:        config.Label,
		Unit:         config.Unit,
		Value:        safeTransform(config.Transform, currentValue),
		DeltaPct:     pctChange,
		HasData:      hasData,
		HasPriorData: hasPriorData,
		Drivers:      driverModels,
		Contributors: contributorModels,
		// explain.py builds prs, then issues; a Python dict keeps that order.
		DrilldownLinks: pyjson.OrderedMapOf(
			pyjson.KeyValue[string]{Key: "prs", Value: fmt.Sprintf("/api/v1/drilldown/prs?metric=%s", params.Metric)},
			pyjson.KeyValue[string]{Key: "issues", Value: fmt.Sprintf("/api/v1/drilldown/issues?metric=%s", params.Metric)},
		),
		Repositories:  repositories,
		SourceURL:     sourceURL,
		Source:        source,
		LinkTier:      linkTier,
		RateState:     rateState,
		EvidenceBasis: evidenceBasis,
	}, nil
}

// collectRowIDs ports explain.py:208-210's
// `{str(r.get("id") or "") for r in (*drivers, *contributors)} - {""}`.
func collectRowIDs(drivers, contributors []metricRow) []string {
	seen := make(map[string]struct{}, len(drivers)+len(contributors))
	var out []string
	add := func(id string) {
		if id == "" {
			return
		}
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	for _, row := range drivers {
		add(row.ID)
	}
	for _, row := range contributors {
		add(row.ID)
	}
	return out
}

// buildContributor ports explain.py's _build_contributor (282-312).
func buildContributor(row metricRow, metric, scopeLevel, primaryID string, transform func(float64) float64, displayNames map[string]string) Contributor {
	scopeID := row.ID
	resolved, hasResolved := displayNames[scopeID]
	var label string
	var displayName *string
	if hasResolved && resolved != "" && !looksLikeUUID(resolved) {
		label = resolved
		resolvedCopy := resolved
		displayName = &resolvedCopy
	} else {
		label = shortToken(scopeID)
		displayName = nil
	}
	rawValue := safeFloat(row.Value)
	return Contributor{
		ID:           scopeID,
		Label:        label,
		DisplayName:  displayName,
		Value:        safeTransform(transform, rawValue),
		DeltaPct:     row.DeltaPct,
		HasData:      row.HasData,
		HasPriorData: row.HasPriorData,
		EvidenceLink: fmt.Sprintf("/api/v1/drilldown/prs?metric=%s&scope_type=%s&scope_id=%s", metric, scopeLevel, primaryID),
	}
}

// distinctIDs is a list of ids as a set: each id once, in the order of its first use.
func distinctIDs(ids []string) []string {
	var out []string
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, repeated := seen[id]; repeated {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}
