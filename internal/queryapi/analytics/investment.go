package analytics

// Go port of the investment-path pieces of api/queries/investment.py
// (e9ea257ff) that api/graphql/sql/compiler.py's `_get_context_params`
// (compiler.py:140-241) actually composes -- NOT a port of the whole
// 1079-line file. investment.py's own `fetch_investment_*` functions
// (:524-1079) back a DIFFERENT surface (api/services/sankey.py /
// investment_flow.py's REST-shaped Sankey endpoints, not the GraphQL
// `analytics` root this package serves) and are out of this PR's scope;
// confirmed by reading compiler.py's imports (investment.py:12-17),
// which pull in exactly LATEST_WORK_UNIT_INVESTMENTS_CTE,
// LATEST_WORK_UNIT_REPO_EFFORT_CTE, LATEST_WORK_UNIT_AUTHORS_CTE and
// build_unit_team_subquery -- nothing else from that file.
//
// RESTRUCTURING (§9 of the brief, same discipline as
// investmentmembershipscope.go): every Python fragment here is a WITH
// CTE; the ClickHouse client requires a leading SELECT, so each becomes
// a bare Go function returning `(SELECT ...)`, composed by string
// substitution at the point of use rather than by name.

import (
	"fmt"
	"github.com/full-chaos/dev-health-go/readers"
	"log/slog"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/teamscope"
	"github.com/full-chaos/dev-health-ops/internal/storage/clickhouse/latestrow"
)

// --- investment.py:342-396: evidence-ref resolution machinery ---------

// workUnitEvidenceRepoSource ports WORK_UNIT_EVIDENCE_REPO_SOURCE
// (investment.py:342-352). No CHAOS-4547 tuple-wrap needed: repos.repo
// is non-nullable String and repos.provider is non-nullable String
// DEFAULT 'unknown' (internal/chmigrate/history/000_raw_tables.sql:2,
// 028_repos_provider.sql:4) -- matching investment.py's own comment that
// provider is "never legitimately empty here".
func workUnitEvidenceRepoSource() string {
	return `(
    SELECT
        org_id,
        toString(id) AS repo_uuid,
        argMax(repo, last_synced) AS repo,
        if(uniqExact(provider) = 1, argMax(provider, last_synced), '') AS provider
    FROM repos
    WHERE org_id = {org_id:String}
    GROUP BY org_id, id
)`
}

// workUnitEvidenceWorkItemRefsExpr ports WORK_UNIT_EVIDENCE_WORK_ITEM_REFS
// (investment.py:360-363) verbatim -- a fixed expression, not
// parameterized on anything, so a plain const rather than a func.
const workUnitEvidenceWorkItemRefsExpr = `arrayDistinct(arrayConcat(
                    JSONExtract(structural_evidence_json, 'issues', 'Array(String)'),
                    JSONExtract(structural_evidence_json, 'prs', 'Array(String)')
                ))`

// resolvedEvidenceWorkItemIDExpr ports RESOLVED_EVIDENCE_WORK_ITEM_ID
// (investment.py:385-396) verbatim.
const resolvedEvidenceWorkItemIDExpr = `multiIf(
                        NOT match(evidence_ref, '^[0-9a-fA-F-]{36}#pr[0-9]+$'),
                        evidence_ref,
                        evidence_repo.repo = '' OR evidence_repo.provider = '',
                        '',
                        concat(
                            if(evidence_repo.provider = 'gitlab', 'gitlab:', 'ghpr:'),
                            evidence_repo.repo,
                            if(evidence_repo.provider = 'gitlab', '!', '#'),
                            splitByString('#pr', evidence_ref)[2]
                        )
                    )`

// --- investment.py:23-58: LATEST_WORK_UNIT_INVESTMENTS_CTE -------------

// LatestWorkUnitInvestmentsSource ports LATEST_WORK_UNIT_INVESTMENTS_CTE
// (investment.py:23-58, e9ea257ff), restructured from `WITH ... AS (...)`
// into an inlined derived-table subquery (no trailing alias -- callers
// append their own, exactly like this package's existing
// teamScopedWorkItemTeamAttributionSource convention in flowmatrix.go).
// The membership-scope gate this CTE chained by name
// (INVESTMENT_MEMBERSHIP_SCOPE_CTES/_FILTER) is inlined via
// investmentMembershipScopeFilter() (investmentmembershipscope.go).
//
// CHAOS-4547 FIX (this port only; chris's GO-ONLY routing, 06:52 PT
// 08-29): four of this CTE's sixteen argMax'd columns are Nullable per
// DDL and Python does not tuple-wrap them:
//   - work_unit_type, work_unit_name: Nullable(String)
//     (internal/chmigrate/history/019_work_unit_investment_labels.sql:3,6)
//   - repo_id: Nullable(UUID), provider: Nullable(String)
//     (internal/chmigrate/history/017_investment_materialize_tables.sql --
//     CHAOS-4547's already-known pair)
//
// argMax(col, ver) SKIPS rows where col is NULL when picking the row
// with the greatest ver, so a work unit's newest generation losing its
// type/name/repo/provider (a legitimate categorization-run transition)
// would silently keep reporting a STALE non-null value from an OLDER
// generation instead of the true latest value. Fixed via
// (argMax(tuple(col), computed_at)).1, which cannot null-skip since the
// tuple itself is never NULL. The other twelve projected columns are
// non-nullable String/Float64/Map per DDL (Map cannot be Nullable in
// ClickHouse at all) and are left as plain argMax, matching Python.
//
// CHAOS-4759 DECISION (chris, 2026-09-01 15:56 PT, "Go is the route"):
// this fix means Go and Python's argMax READS deliberately diverge --
// Go returns the true latest generation (possibly NULL); Python still
// null-skips to a stale non-null value from an earlier generation. That
// is a KNOWN, RULED-ON divergence, not a parity bug to "fix" by matching
// Python: Python's null-skip is the thing CHAOS-4547 exists to fix, and
// Python is not being touched (chris's standing no-Python-graphql-work
// rule). The two planes read identically as long as no work unit's
// newest generation ever clears one of these four columns relative to an
// earlier generation -- true for all 203 multi-generation work units on
// org 70d529e0 as of the ruling, but a snapshot, not a property.
// RecordArgMaxNullTransitionGuard (investmentargmaxtransitionguard.go)
// is the guard: it detects, per org and per column, the moment that
// snapshot stops holding, so the day the two planes start silently
// disagreeing is observed via telemetry rather than rediscovered by a
// future adversarial review with nothing to point at.
//
// CHAOS-4441 plan.md section 5a: also excludes any work_unit_id present in
// work_unit_supersessions (supersededWorkUnitIDsFilter(),
// investmentsupersessions.go), UNCONDITIONALLY -- independent of
// investmentMembershipScopeFilter()'s own membership gate, per that
// section's binding condition. See investmentsupersessions.go for why
// folding the two together would defeat the sidecar's purpose.
// Exported (CHAOS-4977) so internal/queryapi/investmentexplain can
// reuse this exact dedup query instead of a second, unsynced copy of it --
// this is the one place the argMax-tuple/null-skip history above
// (CHAOS-2374 cross-org leak, CHAOS-4547 null-transition) lives; a
// duplicate would only reintroduce it silently. A test in this package
// (investment_export_rename_test.go) asserts this export changed nothing
// but the identifier's case -- the function's own RETURNED SQL is
// byte-identical to what it returned before the rename.
func LatestWorkUnitInvestmentsSource() string {
	return fmt.Sprintf(`(
        SELECT
            work_unit_id,
            %s AS work_unit_type,
            %s AS work_unit_name,
            %s AS from_ts,
            %s AS to_ts,
            %s AS repo_id,
            %s AS provider,
            %s AS effort_metric,
            %s AS effort_value,
            %s AS theme_distribution_json,
            %s AS subcategory_distribution_json,
            %s AS structural_evidence_json,
            %s AS evidence_quality,
            %s AS evidence_quality_band,
            %s AS categorization_status,
            %s AS categorization_model_version,
            %s AS categorization_run_id,
            org_id,
            max(computed_at) AS latest_computed_at
        FROM work_unit_investments
        WHERE org_id = {org_id:String}%s%s
        GROUP BY org_id, work_unit_id
    )`,
		latestrow.ArgMaxKeepNull("work_unit_type"),
		latestrow.ArgMaxKeepNull("work_unit_name"),
		latestrow.ArgMax("from_ts"),
		latestrow.ArgMax("to_ts"),
		latestrow.ArgMaxKeepNull("repo_id"),
		latestrow.ArgMaxKeepNull("provider"),
		latestrow.ArgMax("effort_metric"),
		latestrow.ArgMax("effort_value"),
		latestrow.ArgMax("theme_distribution_json"),
		latestrow.ArgMax("subcategory_distribution_json"),
		latestrow.ArgMax("structural_evidence_json"),
		latestrow.ArgMax("evidence_quality"),
		latestrow.ArgMax("evidence_quality_band"),
		latestrow.ArgMax("categorization_status"),
		latestrow.ArgMax("categorization_model_version"),
		latestrow.ArgMax("categorization_run_id"),
		supersededWorkUnitIDsFilter(), investmentMembershipScopeFilter())
}

// --- investment.py:90-127: LATEST_WORK_UNIT_REPO_EFFORT_CTE ------------

// LatestWorkUnitRepoEffortSource ports LATEST_WORK_UNIT_REPO_EFFORT_CTE
// (investment.py:90-127, e9ea257ff), inlined. Exported (same reasoning as
// LatestWorkUnitInvestmentsSource above) so
// other query packages can compose their own port of
// REPO_ALLOCATED_WORK_UNIT_INVESTMENTS_SOURCE (investment.py:155-172,
// a DIFFERENT source from this package's own repoAllocationInvestmentSource
// below -- see that function's doc comment) from this exact,
// already-argMax-tuple-fixed CTE instead of a second, unsynced copy of
// this same history.
//
// CHAOS-4547 (AMENDED by CHAOS-5483 -- this comment previously claimed
// "no CHAOS-4547 fix needed", which was true only while this source
// selected three columns): the three ORIGINAL argMax'd columns
// (effort_metric, effort_value -> repo_effort_value, allocation_source)
// are non-nullable String/Float64/String per work_unit_repo_effort's DDL
// (internal/chmigrate/history/064_work_unit_repo_effort.sql), and repo_id is a
// GROUP BY key in the inner subquery, never argMax'd, so its own
// Nullable(UUID) declaration there carries no null-skip risk.
//
// GO-ONLY ADDITION (CHAOS-5483): repo_source. Python's CTE does not select
// it, so this source now carries one column Python's does not -- stated
// rather than hidden, in the same spirit as the CHAOS-4773 repos-FINAL
// divergence in sankeycoverage.go. It is additive: every consumer
// (repoAllocationInvestmentSource below, compileSankeyCoverage) names its
// columns explicitly, so nothing that ignores repo_source changes shape.
//
// repo_source IS Nullable(String) (internal/chmigrate/history/089_repo_source_
// provenance.sql), which is exactly the CHAOS-4547 hazard: a bare
// argMax(repo_source, computed_at) SKIPS rows whose value is NULL and
// would return an OLDER non-null provenance for a repo whose newest
// generation has none -- silently mislabelling an unattributed row as
// team-fallback or hierarchy. The tuple wrapper
// (argMax(tuple(x), computed_at)).1 is the repo's standing fix for that
// (see LatestWorkUnitInvestmentsSource above, which wraps every nullable
// column the same way) and is what makes the CHAOS-5483 coverage split an
// exact partition rather than a best-effort one.
func LatestWorkUnitRepoEffortSource() string { return latestWorkUnitRepoEffortSource(false) }

// latestWorkUnitRepoEffortWithTotalsSource is LatestWorkUnitRepoEffortSource with the unit's totals beside every
// repository row: repo_row_count and repo_effort_sum, the count and the effort sum of the unit's rows of that source.
// The allocation weight of a row is its effort over repo_effort_sum (1/repo_row_count when that sum is 0:
// allocationWeightExpr).
func latestWorkUnitRepoEffortWithTotalsSource() string { return latestWorkUnitRepoEffortSource(true) }

// latestWorkUnitRepoEffortSource reads work_unit_repo_effort ONCE (CHAOS-9231). The text it replaced grouped the table
// per (unit, repository), grouped it again per unit for the unit's newest generation and joined the two; every reader
// that weighted a row (the grouped sankey, the breakdowns, the coverage) then read this source a second time for the
// unit's totals, so one statement scanned the table four times. Here the newest generation is the window max over the
// per-repository latest computed_at (the max over all of a unit's rows, as before) and the totals are windows over the rows
// that remain. The rows, their columns and their values are those of the grouped-and-joined text (the seeded equivalence
// test against the frozen reference text: p9231_latest_sources_integration_test.go).
func latestWorkUnitRepoEffortSource(withTotals bool) string {
	totals := ""
	if withTotals {
		totals = `,
            count() OVER (PARTITION BY org_id, work_unit_id) AS repo_row_count,
            sum(repo_effort_value) OVER (PARTITION BY org_id, work_unit_id) AS repo_effort_sum`
	}
	return fmt.Sprintf(`(
        SELECT
            work_unit_id,
            repo_id,
            effort_metric,
            repo_effort_value,
            allocation_source,
            repo_source,
            org_id,
            latest_repo_effort_computed_at,
            1 AS has_allocation%s
        FROM (
            SELECT
                d.work_unit_id AS work_unit_id,
                d.repo_id AS repo_id,
                d.effort_metric AS effort_metric,
                d.repo_effort_value AS repo_effort_value,
                d.allocation_source AS allocation_source,
                d.repo_source AS repo_source,
                d.org_id AS org_id,
                d.latest_repo_effort_computed_at AS latest_repo_effort_computed_at,
                max(d.latest_repo_effort_computed_at) OVER (PARTITION BY d.org_id, d.work_unit_id) AS unit_generation_at
            FROM (
                SELECT
                    work_unit_id,
                    repo_id,
                    org_id,
                    argMax(effort_metric, computed_at) AS effort_metric,
                    argMax(effort_value, computed_at) AS repo_effort_value,
                    argMax(allocation_source, computed_at) AS allocation_source,
                    (argMax(tuple(repo_source), computed_at)).1 AS repo_source,
                    max(computed_at) AS latest_repo_effort_computed_at
                FROM work_unit_repo_effort
                WHERE org_id = {org_id:String}
                GROUP BY org_id, work_unit_id, repo_id
            ) AS d
        )
        WHERE latest_repo_effort_computed_at = unit_generation_at
    )`, totals)
}

// --- compiler.py:162-190: the compiler's OWN repo-allocation source ----

// repoAllocationInvestmentSource ports compiler.py's `_get_context_params`
// repo-allocation `source_table` (compiler.py:162-190, e9ea257ff)
// EXACTLY -- this is NOT investment.py's
// REPO_ALLOCATED_WORK_UNIT_INVESTMENTS_SOURCE (investment.py:155-172),
// which is a similar-looking but DIFFERENT definition used only by
// investment.py's own fetch_investment_* functions (out of this PR's
// scope, see this file's package doc comment). Two differences that
// matter if the two are ever conflated: this version projects the FULL
// investment-row column set (work_unit_type/name, provider, theme_json,
// evidence_quality*, categorization_*) that dimension/measure
// expressions further down the query need, and its match flag is
// `wure.work_unit_id != '` (an unmatched LEFT JOIN's String column
// reads as ' under ClickHouse's default join_use_nulls=0, not NULL) --
// NOT the explicit `has_allocation` flag investment.py's version adds.
// Both are real Python behavior at their respective call sites; this
// port follows compiler.py's shape because THAT is what
// `_get_context_params` (my actual scope) uses. No new argMax
// nullability risk here: every column is a plain reference into
// already-deduped LatestWorkUnitInvestmentsSource /
// LatestWorkUnitRepoEffortSource, not a fresh aggregate.
func repoAllocationInvestmentSource() string {
	return fmt.Sprintf(`(
                SELECT
                    wui.work_unit_id AS work_unit_id,
                    wui.work_unit_type AS work_unit_type,
                    wui.work_unit_name AS work_unit_name,
                    wui.from_ts AS from_ts,
                    wui.to_ts AS to_ts,
                    %s AS repo_id,
                    wui.provider AS provider,
                    if(wure.work_unit_id != '', wure.effort_metric, wui.effort_metric) AS effort_metric,
                    if(wure.work_unit_id != '', wure.repo_effort_value, wui.effort_value) AS effort_value,
                    if(wure.work_unit_id != '', wure.allocation_source, 'scalar_fallback') AS allocation_source,
                    if(wure.work_unit_id != '', %s, 1.0) AS allocation_weight,
                    wui.theme_distribution_json AS theme_distribution_json,
                    wui.subcategory_distribution_json AS subcategory_distribution_json,
                    wui.structural_evidence_json AS structural_evidence_json,
                    wui.evidence_quality AS evidence_quality,
                    wui.evidence_quality_band AS evidence_quality_band,
                    wui.categorization_status AS categorization_status,
                    wui.categorization_model_version AS categorization_model_version,
                    wui.categorization_run_id AS categorization_run_id,
                    wui.org_id AS org_id,
                    wui.latest_computed_at AS latest_computed_at
                FROM %s AS wui
                LEFT JOIN %s AS wure
                    ON wure.org_id = wui.org_id
                    AND wure.work_unit_id = wui.work_unit_id
            ) AS work_unit_investments`, unitRepoExpr("wure", "wui"), allocationWeightExpr("wure", "wure"), LatestWorkUnitInvestmentsSource(), latestWorkUnitRepoEffortWithTotalsSource())
}

// allocationWeightExpr is the share of a unit one repository row stands for: the row's effort over the sum of the
// unit's repository efforts, or 1/n over its n rows when that sum is 0. Every unit sums to exactly 1 across its rows,
// whatever its stored unit effort, so it is counted once on every path (CHAOS-9321). totalsAlias is the alias of a source
// that carries repo_row_count and repo_effort_sum (latestWorkUnitRepoEffortWithTotalsSource, the same alias as effortAlias).
func allocationWeightExpr(effortAlias, totalsAlias string) string {
	return fmt.Sprintf("if(%[2]s.repo_effort_sum > 0, %[1]s.repo_effort_value / %[2]s.repo_effort_sum, 1.0 / %[2]s.repo_row_count)", effortAlias, totalsAlias)
}

// RepoAllocationInvestmentSource is repoAllocationInvestmentSource for the readers outside this package that scope
// a work-unit read by repository or team (Home tile, Investment page): one row per (unit, repository the unit
// touches), repo_id = that repository, effort_value = the repository's allocated effort (work_unit_repo_effort),
// allocation_weight = its share of the unit (allocationWeightExpr); a unit with no repository row keeps its own repo_id,
// its whole effort and weight 1. The sum over the repositories of a unit is the unit's effort (CHAOS-9221).
func RepoAllocationInvestmentSource() string { return repoAllocationInvestmentSource() }

// sizedFor is the context a read of measure m runs on: for ISSUE_SIZE its source carries UnitSizeWeightColumn
// (IssueSizedSource); for every other measure it is the context unchanged, so their SQL does not move.
func (c investmentContext) sizedFor(m Measure) (investmentContext, error) {
	if m != MeasureIssueSize {
		return c, nil
	}
	source, err := readers.IssueSizedSource(c.Source, c.Alias)
	if err != nil {
		return investmentContext{}, err
	}
	slog.Debug("analytics: investment measure selected", "measure", string(m), "repo_allocation", c.UseRepoAllocation, "ownership_team", c.OwnershipTeam, "scope_share", c.ScopeShare != "")
	c.Source = source
	return c, nil
}

// --- investment.py:214-256: LATEST_WORK_UNIT_AUTHORS_CTE ----------------

// workUnitAuthorsSource ports LATEST_WORK_UNIT_AUTHORS_CTE (investment.py:
// 214-256, e9ea257ff), inlined -- its two `FROM latest_work_unit_investments
// AS wui` references (investment.py:223, :241, one per UNION ALL branch)
// each become a FRESH call to LatestWorkUnitInvestmentsSource(), so this
// one query embeds that CTE's full text three times in total once
// composed into a caller (main FROM + this function's two branches).
// Real Python cost parity, not a regression this port introduces: a
// non-recursive ClickHouse WITH clause is closer to macro substitution
// than a materialized temp table for this query shape, so Python's own
// WITH-referenced-thrice CTE already re-executes per reference.
//
// CHAOS-4547 FIX, site 2 of 3 this lane found (Go plane only): both
// UNION ALL branches' `argMax(author_email, last_synced)` project a
// Nullable(String) column -- git_commits.author_email
// (internal/chmigrate/history/000_raw_tables.sql:26) and
// git_pull_requests.author_email (000_raw_tables.sql:68), confirmed
// against the EXACT tables this CTE reads (git_blame also declares a
// Nullable author_email at :52 but this CTE never reads git_blame).
// Without the fix, a commit/PR whose newest sync loses its author_email
// (identity resolution regressing, or an upstream field going private)
// would keep the STALE prior author attributed via argMax's null-skip,
// rather than correctly excluding it from `work_unit_authors` the way
// the immediately-following `WHERE ca.author_email IS NOT NULL` clause
// intends. Fixed via (argMax(tuple(author_email), last_synced)).1 in
// both branches.
func workUnitAuthorsSource() string {
	commitsBranch := fmt.Sprintf(`
                SELECT
                    wui.work_unit_id AS work_unit_id,
                    ca.author_email AS author_email
                FROM %s AS wui
                ARRAY JOIN JSONExtract(wui.structural_evidence_json, 'commits', 'Array(String)') AS commit_ref
                INNER JOIN (
                    SELECT
                        org_id,
                        concat(toString(repo_id), '@', hash) AS commit_ref,
                        (argMax(tuple(author_email), last_synced)).1 AS author_email
                    FROM git_commits
                    WHERE org_id = {org_id:String}
                    GROUP BY org_id, repo_id, hash
                ) AS ca ON ca.commit_ref = commit_ref AND ca.org_id = wui.org_id
                WHERE ca.author_email IS NOT NULL AND ca.author_email != ''`, LatestWorkUnitInvestmentsSource())

	prsBranch := fmt.Sprintf(`
                SELECT
                    wui.work_unit_id AS work_unit_id,
                    pa.author_email AS author_email
                FROM %s AS wui
                ARRAY JOIN JSONExtract(wui.structural_evidence_json, 'prs', 'Array(String)') AS pr_ref
                INNER JOIN (
                    SELECT
                        org_id,
                        concat(toString(repo_id), '#pr', toString(number)) AS pr_ref,
                        (argMax(tuple(author_email), last_synced)).1 AS author_email
                    FROM git_pull_requests
                    WHERE org_id = {org_id:String}
                    GROUP BY org_id, repo_id, number
                ) AS pa ON pa.pr_ref = pr_ref AND pa.org_id = wui.org_id
                WHERE pa.author_email IS NOT NULL AND pa.author_email != ''`, LatestWorkUnitInvestmentsSource())

	return fmt.Sprintf(`(
        SELECT
            work_unit_id,
            groupUniqArray(author_email) AS author_emails
        FROM (%s
                UNION ALL%s
        )
        GROUP BY work_unit_id
    )`, commitsBranch, prsBranch)
}

// --- compiler.py:140-265: _get_context_params + its two needs_* gates --

// investmentContext is the Go equivalent of _get_context_params's return
// dict (compiler.py:140-241), restructured for the inline-subquery
// world: no with_clause field -- every fragment that dict's with_clause
// would have chained onto a WITH keyword is embedded directly inside
// Source/ExtraClauses at its point of use instead.
type investmentContext struct {
	Source            string
	Alias             string
	DateFilter        string
	ExtraClauses      string
	UseInvestment     bool
	UseRepoAllocation bool
	// Bindings are the bindings of a join the context adds beyond the request's filters (the ownership team join).
	Bindings []clickhouse.Binding
	// OwnershipTeam says the `ut` join is the repository's owner (ownershipTeamSource), so a measure is weighted by
	// the owner's share (measure).
	OwnershipTeam bool
	// ScopeShare is the team scope's RepoShare over the unit's repository (teamscope.RepoShare; CHAOS-9629, D5988) when
	// the request is team-scoped and the read has no `ut` join: a measure is weighted by the share of each repository
	// the teams in view hold, as the explanation and the REST readers weigh it. Empty = no team scope (weight 1) or the
	// `ut` join carries the share (OwnershipTeam). Its bindings are in Bindings.
	ScopeShare string
}

// measure is the measure's SQL on this context: dbExpression, weighted by the owner's share of the repository when
// the team is read from ownership.
func (c investmentContext) measure(m Measure) (string, error) {
	switch {
	case c.OwnershipTeam:
		return ownershipDbExpression(m, ownershipShareExpr)
	case c.ScopeShare != "":
		return ownershipDbExpression(m, c.ScopeShare)
	}
	return dbExpression(m, true, c.UseRepoAllocation)
}

// resolveUseInvestment ports _get_context_params's own use_investment
// resolution (compiler.py:151-155): investment_dims = {THEME,
// SUBCATEGORY, WORK_TYPE}; forceInvestment wins whenever non-nil
// (INCLUDING an explicit false -- validate.go's dbColumn doc comment
// documents the resulting WORK_TYPE gap this preserves faithfully),
// auto-routing to true only when forceInvestment is nil AND the
// dimension list contains one of the three investment-only dimensions.
func resolveUseInvestment(dimensions []Dimension, forceInvestment *bool) bool {
	// THEME and SUBCATEGORY are canonical-only (CHAOS-9195, D5932): the legacy rule
	// classifier's raw investment_area/project_stream keys are not a theme source any
	// more, so an explicit useInvestment=false does not send them there. DECLARED
	// DIVERGENCE from the reference (the explicit false won).
	for _, d := range dimensions {
		if canonicalOnlyDimension(d) {
			return true
		}
	}
	if forceInvestment != nil {
		return *forceInvestment
	}
	for _, d := range dimensions {
		switch d {
		case DimensionTheme, DimensionSubcategory, DimensionWorkType:
			return true
		}
	}
	return false
}

// needsRepoAllocation is true when the request is narrowed by repository or team: the read then runs on the
// per-repository allocation source (one row per unit and repository, the repository's allocated effort), so the
// repositories of a unit sum to the unit's effort and a team's repositories to the team's (CHAOS-9221).
func needsRepoAllocation(filters *model.FilterInput) bool {
	if filters == nil {
		return false
	}
	if filters.What != nil && len(filters.What.Repos) > 0 {
		return true
	}
	if filters.Scope == nil || len(filters.Scope.Ids) == 0 {
		return false
	}
	return filters.Scope.Level == model.ScopeLevelInputTeam || filters.Scope.Level == model.ScopeLevelInputRepo
}

// needsAuthorJoin ports _needs_author_join (compiler.py:250-265) exactly.
func needsAuthorJoin(filters *model.FilterInput) bool {
	if filters == nil {
		return false
	}
	if filters.Who != nil && len(filters.Who.Developers) > 0 {
		return true
	}
	return filters.Scope != nil && filters.Scope.Level == model.ScopeLevelInputDeveloper && len(filters.Scope.Ids) > 0
}

func dimensionListHas(dimensions []Dimension, want Dimension) bool {
	for _, d := range dimensions {
		if d == want {
			return true
		}
	}
	return false
}

// investmentContextFor ports _get_context_params's INVESTMENT branch
// (compiler.py:157-232, e9ea257ff) -- the piece that PRODUCES the
// `ut.team_label`/`ut.team_id`/`au.author_emails`/`r.repo` aliases
// validate.go's dbColumn and filtertranslation.go's translateFilters
// already reference. Call ONLY when resolveUseInvestment has already
// returned true for this dimension list; the non-investment default
// (_INVESTMENT_METRICS_DAILY_DEDUP) stays in
// nonInvestmentSourceAndDateFilter (timeseries.go), unchanged by this
// port -- Python's `_get_context_params` is one function with two
// branches selected by one boolean; this port is the same shape as two
// Go functions selected by the same boolean, which is what
// resolveUseInvestment computes.
func investmentContextFor(orgID string, dimensions []Dimension, forceTeamJoin, repoScopedFlag, needsAuthorJoinFlag bool, scopedTeams []string) investmentContext {
	teamJoin := dimensionListHas(dimensions, DimensionTeam) || forceTeamJoin
	// The team is the owner of the repository of the effort row (CHAOS-9297): ownership is a property of the
	// per-repository allocation rows, so a team join always reads them.
	// A team scope weighs by the owners' share of each repository (below), which is a property of the per-repository
	// allocation rows too (CHAOS-9629).
	useRepoAllocation := dimensionListHas(dimensions, DimensionRepo) || repoScopedFlag || teamJoin || len(scopedTeams) > 0

	var source string
	if useRepoAllocation {
		source = repoAllocationInvestmentSource()
	} else {
		source = fmt.Sprintf("%s AS work_unit_investments", LatestWorkUnitInvestmentsSource())
	}

	// ALWAYS joined for every investment query (compiler.py:191-194) --
	// every investment dimension/measure expression reads
	// subcategory_kv.
	joins := []string{
		"ARRAY JOIN CAST(subcategory_distribution_json AS Array(Tuple(String, Float32))) AS subcategory_kv",
	}

	// Team join: compiler.py:196-206. The team-vote subquery ALWAYS
	// reads the plain (non-repo-allocated) latest_work_unit_investments
	// source, regardless of use_repo_allocation -- a deliberate Python
	// asymmetry (compiler.py:199: `source="latest_work_unit_investments
	// AS work_unit_investments"`, never the repo-allocation source, even
	// when the OUTER query's own FROM is repo-allocated) preserved
	// faithfully here, so this embeds its OWN fresh copy of
	// LatestWorkUnitInvestmentsSource() independent of `source` above.
	var bindings []clickhouse.Binding
	scopeShare := ""
	if teamJoin {
		shares, shareBindings := ownershipTeamSource(orgID, scopedTeams)
		joins = append(joins, fmt.Sprintf("LEFT JOIN %s AS ut ON ut.owner_repo_id = toString(work_unit_investments.repo_id)", shares))
		bindings = shareBindings
	} else if len(scopedTeams) > 0 {
		// THEME, SUBCATEGORY, REPO, ... under a team scope: no team group to split a repository by, so each repository
		// row is weighed by the share of it the teams in view hold, the SAME expression the explanation and the REST
		// readers use (teamscope.RepoShare), with no join and so no row fan-out.
		scopeShare, bindings = teamscope.RepoShare(orgID, "work_unit_investments.repo_id", scopedTeams, time.Now().UTC())
	}

	// Repo join: compiler.py:209-210, GO-ONLY DIVERGENCE (CHAOS-4773).
	//
	// Python's `LEFT JOIN repos AS r ON toString(r.id) = toString(repo_id)`
	// reads the raw `repos` table -- ReplacingMergeTree(org_id, id) -- with
	// no FINAL and no dedup. Confirmed live (system.part_log on org
	// 70d529e0): `repos` churns continuously, NewPart landing every sync
	// cycle with MergeParts collapsing roughly every 10-40 minutes. Any
	// repo rewritten since the last merge has 2+ live physical parts for
	// the same (org_id, id) sort key, and this join has nothing to collapse
	// them before the aggregate -- so it silently fans out EVERY investment
	// aggregate (TEAM/THEME/REPO alike, whichever dimension is grouped)
	// for every work unit referencing that repo, by exactly the number of
	// unmerged versions, for the window between the write and the next
	// merge. Deterministic repro (throwaway scratch db, CHAOS-4773 comment
	// cd7799c5): 2 unmerged versions of one repos row + a unit with
	// allocation_weight=2.5357 read 5.0714 through this join unfixed and
	// 2.5357 with `FINAL` added -- matching the ticket's worked example
	// (unit d86aca6013467340..., reported 5.0713) almost exactly.
	//
	// `FINAL` forces the merge-on-read this join was missing, matching the
	// convention already used elsewhere in this package for the same table
	// (team_repo_ownership_derivation_clickhouse.go's `FROM repos FINAL`).
	// Also adds the org_id predicate this join never carried (harmless
	// today only because repo UUIDs do not collide across orgs in
	// practice; free to add since {org_id:String} is already bound by
	// every caller of this function).
	//
	// This is a Go-only fix (CHAOS-4547-class divergence): Python keeps
	// the defect until CHAOS-2600 retires that read path -- see the parity
	// note on CHAOS-4773.
	if dimensionListHas(dimensions, DimensionRepo) {
		joins = append(joins, "LEFT JOIN repos AS r FINAL ON toString(r.id) = toString(repo_id) AND r.org_id = {org_id:String}")
	}

	// Author join: compiler.py:212-223 (CHAOS-2492).
	if dimensionListHas(dimensions, DimensionAuthor) || needsAuthorJoinFlag {
		joins = append(joins, fmt.Sprintf("LEFT JOIN %s AS au ON au.work_unit_id = work_unit_investments.work_unit_id", workUnitAuthorsSource()))
	}

	return investmentContext{
		Source: source,
		Alias:  "work_unit_investments",
		// compiler.py:227 -- from_ts/to_ts are DateTime64(3,'UTC')
		// (already-deduped via LatestWorkUnitInvestmentsSource's own
		// argMax), compared against the same {start_date:Date}/
		// {end_date:Date} bindings the non-investment path uses;
		// ClickHouse implicitly promotes a Date value to midnight UTC
		// DateTime for this comparison, matching Python's own date (not
		// datetime) request.start_date/end_date parameters.
		DateFilter:        investmentDateFilter(dimensions),
		ExtraClauses:      strings.Join(joins, "\n"),
		UseInvestment:     true,
		UseRepoAllocation: useRepoAllocation,
		Bindings:          bindings,
		OwnershipTeam:     teamJoin,
		ScopeShare:        scopeShare,
	}
}

// canonicalOnlyDimension: THEME and SUBCATEGORY are read from the canonical categorization
// (work_unit_investments, the five themes and fifteen subcategories of the Jev
// categorizer) and never from the legacy investment_metrics_daily keys (CHAOS-9195).
func canonicalOnlyDimension(d Dimension) bool {
	return d == DimensionTheme || d == DimensionSubcategory
}

// unitRepoExpr is the ONE definition of "the repository a unit is in": the allocation row's repository when the
// unit has one, else the unit's OWN repo_id. The chart (repoAllocationInvestmentSource) and every scope condition
// over the allocation join (sankey coverage's team and repository filters) read this one expression, so a unit in
// the chart is in its coverage (CHAOS-9221 rounds 135 and 138).
func unitRepoExpr(effortAlias, unitAlias string) string {
	return fmt.Sprintf("if(%[1]s.work_unit_id != '', %[1]s.repo_id, %[2]s.repo_id)", effortAlias, unitAlias)
}

// CategorizedOnlySQL keeps the units that reached the model. A unit under the evidence gate (too little text, or no
// text source) carries a fixed uniform prior, not a measured split, so a read of the theme or subcategory MIX leaves it
// out; the evidence-quality stats count it (uncategorized_count).
const CategorizedOnlySQL = "work_unit_investments.categorization_status NOT IN ('insufficient_evidence', 'no_text_sources')"

// InvestmentMixWindowClause is InvestmentWindowClause for a read that shows the theme or subcategory mix.
func InvestmentMixWindowClause(datedByEnd bool) string {
	return InvestmentWindowClause(datedByEnd) + "\n  AND " + CategorizedOnlySQL
}

// investmentDateFilter is the window of an investment read. A read that shows the theme or subcategory MIX leaves out
// the gated units; every other dimension counts work units and keeps them.
func investmentDateFilter(dimensions []Dimension) string {
	for _, d := range dimensions {
		if d == DimensionTheme || d == DimensionSubcategory {
			return InvestmentMixWindowClause(true)
		}
	}
	return InvestmentWindowClause(true)
}
