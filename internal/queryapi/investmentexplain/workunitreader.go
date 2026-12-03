package investmentexplain

import (
	"context"
	"fmt"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/teamscope"
	"sort"
	"strings"
	"time"

	dhclickhouse "github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/analytics"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/chpairliteral"
)

// lookupChunkSize ports work_unit_investments.py's _LOOKUP_CHUNK_SIZE.
const lookupChunkSize = 250

func chunkStrings(values []string, size int) [][]string {
	var chunks [][]string
	for start := 0; start < len(values); start += size {
		end := start + size
		if end > len(values) {
			end = len(values)
		}
		chunks = append(chunks, values[start:end])
	}
	return chunks
}

// uniqueNonEmpty ports work_unit_investments.py's _unique_non_empty.
func uniqueNonEmpty(values []string) []string {
	out := make([]string, 0, len(values))
	for _, v := range values {
		if v != "" {
			out = append(out, v)
		}
	}
	return dedupeStrings(out)
}

// WorkUnitInvestmentRow is one fetch_work_unit_investments result row
// (work_unit_investments.py:26-79).
//
// Nullable-column shape confirmed against the real schema (live-schema
// verification, CHAOS-4977 step 7): matches CHAOS-4547's four Nullable
// columns on this exact CTE (Nullable(Float64)/Nullable(String) scan
// cleanly into *float64/*string with clickhouse-go v2).
//
// ThemeDistribution{Keys,Values}/SubcategoryDistribution{Keys,Values} are
// NOT *string despite the "_json" suffix on the underlying columns
// (theme_distribution_json/subcategory_distribution_json) -- that suffix
// is a legacy naming artifact from an earlier schema. The REAL columns
// are Map(String, Float64) (internal/chmigrate/history/017_investment_
// materialize_tables.sql:11-12), and clickhouse-go refuses to scan a Map
// into a *string outright ("converting Map(String, Float64) to
// **string is unsupported"). A first draft here assumed a JSON-string
// column (matching the misleading name, and matching an untested-against-
// real-ClickHouse code path) -- every golden/fixture test in this
// package used a fake RowScanner handing back whatever shape the test
// author declared, so none of them ever exercised the real driver's
// type-conversion path against the real column type, and this shipped
// undetected until CHAOS-4977 step 7's live differential ran
// FetchWorkUnitInvestments against a real, migrated ClickHouse and it
// failed outright on every row. See the query below (mapKeys/mapValues)
// and zipDistributionOrdered/zipDistribution (attribution.go) for the
// fix: read the Map's own key/value arrays directly, in the Map's own
// storage order (the order Python's own driver ALSO decodes into its
// dict -- work_units.py's _parse_distribution already branches on
// isinstance(value, dict) for exactly this real column, never
// isinstance(value, str)), rather than pretending it's JSON text.
type WorkUnitInvestmentRow struct {
	WorkUnitID                    string
	WorkUnitType                  *string
	WorkUnitName                  *string
	FromTS                        time.Time
	ToTS                          time.Time
	RepoID                        *string
	Provider                      *string
	EffortMetric                  *string
	EffortValue                   *float64
	WorkUnitCount                 float64
	ThemeDistributionKeys         []string
	ThemeDistributionValues       []float64
	SubcategoryDistributionKeys   []string
	SubcategoryDistributionValues []float64
	StructuralEvidenceJSON        *string
	EvidenceQuality               *float64
	EvidenceQualityBand           *string
	CategorizationStatus          *string
	CategorizationModelVersion    *string
	CategorizationRunID           *string
	ComputedAt                    time.Time
}

// WorkUnitInvestmentsFilter is fetch_work_unit_investments' filter
// parameter set (work_unit_investments.py:26-35). RepoIDs carries the
// bounded, request-sized explicit refs; TeamScopeCondition/
// TeamScopeBindings carry the repositories a team owns as a pushed-down
// SQL condition instead of a second materialized id list -- see
// internal/queryapi/teamscope's own doc comment, and BreakdownFilters'
// copy of this same shape (reader.go).
type WorkUnitInvestmentsFilter struct {
	OrgID              string
	StartTS            time.Time
	EndTS              time.Time
	RepoIDs            []string
	TeamScopeCondition string
	// ReposNamed: see BreakdownFilters.ReposNamed.
	ReposNamed        bool
	TeamScopeBindings []dhclickhouse.Binding
	Limit             int
	WorkUnitID        string
}

// FetchWorkUnitInvestments ports fetch_work_unit_investments
// (work_unit_investments.py:26-79). Matches FetchInvestmentBreakdown's
// FROM %s AS work_unit_investments convention (reader.go) rather than
// Python's WITH-clause form -- same reasoning, same source.
func (reader *Reader) FetchWorkUnitInvestments(ctx context.Context, filter WorkUnitInvestmentsFilter) ([]WorkUnitInvestmentRow, error) {
	rows, _, err := reader.fetchWorkUnitInvestmentsPage(ctx, filter)
	return rows, err
}

// cutOnUnitBoundary cuts rows, read one past limit and ordered so that the rows of one unit are adjacent, to at most
// limit rows without splitting a unit: the unit the cap falls inside is left out whole (CHAOS-9257). A first unit that
// alone holds more rows than the cap is kept cut to the cap, so a read of one unit at Limit 1 still answers.
func cutOnUnitBoundary(rows []WorkUnitInvestmentRow, limit int) ([]WorkUnitInvestmentRow, bool) {
	if len(rows) <= limit {
		return rows, false
	}
	kept := rows[:limit]
	end := len(kept)
	for end > 0 && kept[end-1].WorkUnitID == rows[limit].WorkUnitID {
		end--
	}
	if end == 0 {
		end = limit
	}
	return kept[:end], true
}

// fetchWorkUnitInvestmentsPage is FetchWorkUnitInvestments plus whether the cap left rows out.
func (reader *Reader) fetchWorkUnitInvestmentsPage(ctx context.Context, filter WorkUnitInvestmentsFilter) ([]WorkUnitInvestmentRow, bool, error) {
	if reader == nil || reader.client == nil {
		return nil, false, ErrUnavailable
	}

	var scopeSQL string
	var scopeBindings []dhclickhouse.Binding
	var explicitCondition string
	var explicitBindings []dhclickhouse.Binding
	if len(filter.RepoIDs) > 0 {
		explicitCondition = "repo_id IN {repo_ids:Array(String)}"
		explicitBindings = []dhclickhouse.Binding{{Name: "repo_ids", Value: dedupeStrings(filter.RepoIDs)}}
	}
	explicitSQL := ""
	if explicitCondition != "" {
		explicitSQL = " AND " + explicitCondition
	}
	scopeSQL, scopeBindings = teamscope.NarrowRepoScope(filter.ReposNamed, explicitSQL, explicitBindings, filter.TeamScopeCondition, filter.TeamScopeBindings)
	// A REPOSITORY scope (explicit repositories) reads one row per (unit, repository the unit touches): the row's
	// repository and the unit's ALLOCATED effort there, so the list rows of a repository scope sum to that scope's
	// allocation total (CHAOS-9248). Team and org scope read the whole unit, once, as before; a team scope still
	// admits a unit through any of its repository rows (CHAOS-9221).
	source := analytics.LatestWorkUnitInvestmentsSource()
	// The row's work-unit count (CHAOS-9695, D5999): 1 for a whole unit, its allocation_weight (its share of the unit)
	// in a repository scope, so the rows of a repository scope sum to the COUNT of that scope.
	countSQL := "1.0"
	orderSQL := "work_unit_count DESC, to_ts DESC, work_unit_id ASC"
	if len(filter.RepoIDs) > 0 {
		source = analytics.RepoAllocationInvestmentSource()
		countSQL = "allocation_weight"
		// The cap cuts whole units: a unit's rows sort together, by its total share in the scope (CHAOS-9257).
		orderSQL = "sum(allocation_weight) OVER (PARTITION BY work_unit_id) DESC, to_ts DESC, work_unit_id ASC, work_unit_count DESC, repo_id ASC"
	} else {
		scopeSQL = teamscope.UnitScope(scopeSQL, analytics.LatestWorkUnitRepoEffortSource())
	}
	var workUnitSQL string
	if filter.WorkUnitID != "" {
		workUnitSQL = " AND work_unit_investments.work_unit_id = {work_unit_id:String}"
		scopeBindings = append(scopeBindings, dhclickhouse.Binding{Name: "work_unit_id", Value: filter.WorkUnitID})
	}

	limit := filter.Limit
	if limit < 1 {
		limit = 1
	}

	bindings := []dhclickhouse.Binding{
		{Name: "start_date", Value: dateBindingValue(filter.StartTS)},
		{Name: "end_date", Value: dateBindingValue(filter.EndTS)},
		{Name: "org_id", Value: filter.OrgID},
		{Name: "limit_n", Value: uint64(limit) + 1},
	}
	bindings = append(bindings, scopeBindings...)

	query := fmt.Sprintf(`
SELECT
    work_unit_id,
    work_unit_type,
    work_unit_name,
    from_ts,
    to_ts,
    repo_id,
    provider,
    effort_metric,
    effort_value,
    toFloat64(%s) AS work_unit_count,
    mapKeys(theme_distribution_json) AS theme_distribution_keys,
    mapValues(theme_distribution_json) AS theme_distribution_values,
    mapKeys(subcategory_distribution_json) AS subcategory_distribution_keys,
    mapValues(subcategory_distribution_json) AS subcategory_distribution_values,
    structural_evidence_json,
    evidence_quality,
    evidence_quality_band,
    categorization_status,
    categorization_model_version,
    categorization_run_id,
    latest_computed_at AS computed_at
FROM %s%s
WHERE work_unit_investments.to_ts >= {start_date:Date}
  AND work_unit_investments.to_ts < {end_date:Date}
  AND work_unit_investments.org_id = {org_id:String}
%s
%s
ORDER BY %s
LIMIT {limit_n:UInt64}
%s
`, countSQL, source, aliasIfPlain(source), scopeSQL, workUnitSQL, orderSQL, settingsMaxExecutionTime())

	rows, err := reader.client.Query(ctx, query, bindings)
	if err != nil {
		return nil, false, fmt.Errorf("query work unit investments: %w", err)
	}
	defer rows.Close()

	results := make([]WorkUnitInvestmentRow, 0)
	for rows.Next() {
		var row WorkUnitInvestmentRow
		if err := rows.Scan(
			&row.WorkUnitID, &row.WorkUnitType, &row.WorkUnitName,
			&row.FromTS, &row.ToTS, &row.RepoID, &row.Provider,
			&row.EffortMetric, &row.EffortValue, &row.WorkUnitCount,
			&row.ThemeDistributionKeys, &row.ThemeDistributionValues,
			&row.SubcategoryDistributionKeys, &row.SubcategoryDistributionValues,
			&row.StructuralEvidenceJSON,
			&row.EvidenceQuality, &row.EvidenceQualityBand,
			&row.CategorizationStatus, &row.CategorizationModelVersion, &row.CategorizationRunID,
			&row.ComputedAt,
		); err != nil {
			return nil, false, fmt.Errorf("scan work unit investment row: %w", err)
		}
		results = append(results, row)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("iterate work unit investment rows: %w", err)
	}
	results, truncated := cutOnUnitBoundary(results, limit)
	if len(filter.RepoIDs) > 0 {
		// Back to the order the list always had; only the cut above needed the unit-adjacent order.
		sort.SliceStable(results, func(i, j int) bool {
			if results[i].WorkUnitCount != results[j].WorkUnitCount {
				return results[i].WorkUnitCount > results[j].WorkUnitCount
			}
			if !results[i].ToTS.Equal(results[j].ToTS) {
				return results[i].ToTS.After(results[j].ToTS)
			}
			return results[i].WorkUnitID < results[j].WorkUnitID
		})
	}
	return results, truncated, nil
}

// FetchRepoScopes ports fetch_repo_scopes (work_unit_investments.py:82-108).
// repos is ReplacingMergeTree(last_synced) (org_id added migration 024,
// sorting key (org_id, id) since 027) -- read FINAL so an un-merged
// duplicate id never lets a stale repo slug win the result map's
// last-write-wins assignment; org_id sits in the same WHERE as the FINAL
// source.
func (reader *Reader) FetchRepoScopes(ctx context.Context, orgID string, repoIDs []string) (map[string]string, error) {
	if reader == nil || reader.client == nil {
		return nil, ErrUnavailable
	}
	ids := uniqueNonEmpty(repoIDs)
	if len(ids) == 0 {
		return map[string]string{}, nil
	}

	query := fmt.Sprintf(`
SELECT
    toString(id) AS repo_id,
    repo
FROM repos FINAL
WHERE id IN {repo_ids:Array(String)}
  AND org_id = {org_id:String}
%s
`, settingsMaxExecutionTime())

	result := map[string]string{}
	for _, chunk := range chunkStrings(ids, lookupChunkSize) {
		bindings := []dhclickhouse.Binding{
			{Name: "repo_ids", Value: chunk},
			{Name: "org_id", Value: orgID},
		}
		rows, err := reader.client.Query(ctx, query, bindings)
		if err != nil {
			return nil, fmt.Errorf("query repo scopes: %w", err)
		}
		for rows.Next() {
			var repoID, repo string
			if err := rows.Scan(&repoID, &repo); err != nil {
				rows.Close()
				return nil, fmt.Errorf("scan repo scope row: %w", err)
			}
			if repoID != "" {
				result[repoID] = repo
			}
		}
		rowsErr := rows.Err()
		rows.Close()
		if rowsErr != nil {
			return nil, fmt.Errorf("iterate repo scope rows: %w", rowsErr)
		}
	}
	return result, nil
}

// FetchRepoIdentities ports fetch_repo_identities
// (work_unit_investments.py:111-172). A GitLab or GitHub slug is repos.identity_path,
// the name its pull-request ids carry (CHAOS-3383, CHAOS-9879); a row with none uses its repo.
func (reader *Reader) FetchRepoIdentities(ctx context.Context, orgID string, repoIDs []string) (map[string]repoIdentity, error) {
	if reader == nil || reader.client == nil {
		return nil, ErrUnavailable
	}
	ids := uniqueNonEmpty(repoIDs)
	if len(ids) == 0 {
		return map[string]repoIdentity{}, nil
	}

	query := fmt.Sprintf(`
SELECT
    toString(id) AS repo_id,
    argMax(if(repos.provider IN ('gitlab', 'github') AND identity_path != '', identity_path, repos.repo), last_synced) AS repo_slug,
    if(uniqExact(provider) = 1, argMax(provider, last_synced), '') AS provider
FROM repos
WHERE id IN {repo_ids:Array(String)}
  AND org_id = {org_id:String}
GROUP BY org_id, id
%s
`, settingsMaxExecutionTime())

	result := map[string]repoIdentity{}
	for _, chunk := range chunkStrings(ids, lookupChunkSize) {
		bindings := []dhclickhouse.Binding{
			{Name: "repo_ids", Value: chunk},
			{Name: "org_id", Value: orgID},
		}
		rows, err := reader.client.Query(ctx, query, bindings)
		if err != nil {
			return nil, fmt.Errorf("query repo identities: %w", err)
		}
		for rows.Next() {
			var repoID, repo, provider string
			if err := rows.Scan(&repoID, &repo, &provider); err != nil {
				rows.Close()
				return nil, fmt.Errorf("scan repo identity row: %w", err)
			}
			if repoID != "" && repo != "" && provider != "" {
				result[repoID] = repoIdentity{Slug: repo, Provider: provider}
			}
		}
		rowsErr := rows.Err()
		rows.Close()
		if rowsErr != nil {
			return nil, fmt.Errorf("iterate repo identity rows: %w", rowsErr)
		}
	}
	return result, nil
}

// FetchWorkItemTeamAssignments ports fetch_work_item_team_assignments
// (work_unit_investments.py:175-214). An evidence ref names an item by id
// only, so the primary rows are read per id over the newest snapshot of each
// (repository, item): an id whose rows span more than one repository and more
// than one team gets no assignment (fail closed, as dev-health-go
// ReadTeamThemeMix); a copy with no team gives way to a copy that names one.
func (reader *Reader) FetchWorkItemTeamAssignments(ctx context.Context, orgID string, workItemIDs []string) (map[string]teamAssignment, error) {
	if reader == nil || reader.client == nil {
		return nil, ErrUnavailable
	}
	ids := uniqueNonEmpty(workItemIDs)
	if len(ids) == 0 {
		return map[string]teamAssignment{}, nil
	}

	query := fmt.Sprintf(`
SELECT
    work_item_id,
    team_id,
    team_name
FROM (
    SELECT
        work_item_id,
        team_id,
        team_name,
        min(repo_id) OVER item != max(repo_id) OVER item
            AND ifNull(min(nullIf(team_id, '')) OVER item != max(nullIf(team_id, '')) OVER item, 0) AS ambiguous_item,
        nullIf(team_id, '') IS NULL
            AND max(nullIf(team_id, '')) OVER item IS NOT NULL AS shadowed_unassigned
    FROM work_item_team_attributions FINAL
    WHERE work_item_id IN {work_item_ids:Array(String)}
      AND org_id = {org_id:String}
      AND is_primary = 1
      AND (repo_id, work_item_id, computed_at) IN (
          SELECT repo_id, work_item_id, max(computed_at)
          FROM work_item_team_attributions
          WHERE work_item_id IN {work_item_ids:Array(String)}
            AND org_id = {org_id:String}
          GROUP BY repo_id, work_item_id
      )
    WINDOW item AS (PARTITION BY work_item_id)
)
WHERE NOT ambiguous_item
  AND NOT shadowed_unassigned
LIMIT 1 BY work_item_id
%s
`, settingsMaxExecutionTime())

	result := map[string]teamAssignment{}
	for _, chunk := range chunkStrings(ids, lookupChunkSize) {
		bindings := []dhclickhouse.Binding{
			{Name: "work_item_ids", Value: chunk},
			{Name: "org_id", Value: orgID},
		}
		rows, err := reader.client.Query(ctx, query, bindings)
		if err != nil {
			return nil, fmt.Errorf("query work item team assignments: %w", err)
		}
		for rows.Next() {
			var workItemID string
			var teamID, teamName *string
			if err := rows.Scan(&workItemID, &teamID, &teamName); err != nil {
				rows.Close()
				return nil, fmt.Errorf("scan work item team assignment row: %w", err)
			}
			if workItemID != "" {
				result[workItemID] = teamAssignment{TeamID: teamID, TeamName: teamName}
			}
		}
		rowsErr := rows.Err()
		rows.Close()
		if rowsErr != nil {
			return nil, fmt.Errorf("iterate work item team assignment rows: %w", rowsErr)
		}
	}
	return result, nil
}

// WorkUnitRunPair is one (work_unit_id, categorization_run_id) lookup key
// for FetchWorkUnitInvestmentQuotes.
type WorkUnitRunPair struct {
	WorkUnitID string
	RunID      string
}

// WorkUnitInvestmentQuoteRow is one fetch_work_unit_investment_quotes
// result row.
type WorkUnitInvestmentQuoteRow struct {
	WorkUnitID          string
	Quote               string
	SourceType          string
	SourceID            string
	CategorizationRunID string
}

// FetchWorkUnitInvestmentQuotes ports fetch_work_unit_investment_quotes
// (work_unit_investments.py:217-244), with one deliberate correction:
// work_unit_investment_quotes is a ReplacingMergeTree(computed_at) keyed
// on (org_id, work_unit_id, source_id, quote) (017_investment_materialize_
// tables.sql + 027_add_org_id_to_sorting_keys.py); the Python source this
// ports reads it raw, with no argMax/FINAL dedup at all, so an unmerged
// physical duplicate of a quote row can surface twice in that plane's own
// textual-evidence list. This read GROUPs BY the table's own dedup key
// and argMax's every other selected column by computed_at, so an unmerged
// duplicate collapses to its latest version here regardless of physical
// merge state -- Go's own list never carries the duplicate Python's list
// can. work_unit_id/quote/source_id are the GROUP BY key itself (never
// argMax'd, since they define the row's own identity); source_type and
// categorization_run_id are the columns argMax'd. computed_at is read
// only as the version column and is not part of this function's return
// type.
//
// TABLE ALIAS + QUALIFIED WHERE (confirmed live against a real 26.7
// container while adding this dedup): the WHERE clause's own
// categorization_run_id reference must be qualified to the table
// (wuiq.categorization_run_id), never bare -- ClickHouse resolves a bare
// WHERE column name against the SELECT list first, and this SELECT
// projects an aggregate alias of the SAME name
// (argMax(categorization_run_id, computed_at) AS categorization_run_id),
// which errors "Aggregate function ... is found in WHERE" outright. The
// same class of alias-shadowing trap LatestWorkUnitInvestmentsSource's own
// doc comment (investment.go) already documents for `computed_at`.
//
// CHAOS-4977 step 7's live-ClickHouse differential found the original
// `{pairs:Array(Tuple(String, String))}` binding of a `[][2]string` fails
// against the real driver outright ("binding value: clickhouse runtime:
// invalid binding") -- dev-health-go@v0.6.2's clickhouse.Binding wire
// format has no tuple-array encoding at all (confirmed directly against
// the pinned module's clickHouseParameter: it handles only
// string/[]string/time.Time/ints, and falls through to ErrInvalidBinding
// for anything else). This is the exact gap
// workgraph.batchResolveMembership already hit and fixed (CHAOS-4745): no
// fixture-based test exercises the real driver's binding-encoding path,
// only a live differential run does. Ported that fix's shape here via the
// shared chpairliteral.Encode helper rather than a second hand copy of the
// hex+concat encoder -- see chpairliteral's package doc for the mechanism.
func (reader *Reader) FetchWorkUnitInvestmentQuotes(ctx context.Context, orgID string, unitRuns []WorkUnitRunPair) ([]WorkUnitInvestmentQuoteRow, error) {
	if reader == nil || reader.client == nil {
		return nil, ErrUnavailable
	}

	seen := map[WorkUnitRunPair]bool{}
	pairs := make([]WorkUnitRunPair, 0, len(unitRuns))
	for _, pair := range unitRuns {
		if pair.WorkUnitID == "" || pair.RunID == "" {
			continue
		}
		if seen[pair] {
			continue
		}
		seen[pair] = true
		pairs = append(pairs, pair)
	}
	if len(pairs) == 0 {
		return nil, nil
	}

	query := fmt.Sprintf(`
SELECT
    work_unit_id,
    quote,
    argMax(source_type, computed_at) AS source_type,
    source_id,
    argMax(categorization_run_id, computed_at) AS categorization_run_id
FROM work_unit_investment_quotes AS wuiq
WHERE wuiq.org_id = {org_id:String}
  AND (wuiq.work_unit_id, wuiq.categorization_run_id) IN (
      SELECT unhex(splitByChar(':', p)[1]), unhex(splitByChar(':', p)[2])
      FROM (SELECT arrayJoin({pairs:Array(String)}) AS p)
  )
GROUP BY work_unit_id, quote, source_id
%s
`, settingsMaxExecutionTime())

	var results []WorkUnitInvestmentQuoteRow
	for _, chunk := range chunkPairs(pairs, lookupChunkSize) {
		tuples := make([][2]string, len(chunk))
		for i, pair := range chunk {
			tuples[i] = [2]string{pair.WorkUnitID, pair.RunID}
		}
		bindings := []dhclickhouse.Binding{
			{Name: "pairs", Value: chpairliteral.Encode(tuples)},
			{Name: "org_id", Value: orgID},
		}
		rows, err := reader.client.Query(ctx, query, bindings)
		if err != nil {
			return nil, fmt.Errorf("query work unit investment quotes: %w", err)
		}
		for rows.Next() {
			var row WorkUnitInvestmentQuoteRow
			if err := rows.Scan(&row.WorkUnitID, &row.Quote, &row.SourceType, &row.SourceID, &row.CategorizationRunID); err != nil {
				rows.Close()
				return nil, fmt.Errorf("scan work unit investment quote row: %w", err)
			}
			results = append(results, row)
		}
		rowsErr := rows.Err()
		rows.Close()
		if rowsErr != nil {
			return nil, fmt.Errorf("iterate work unit investment quote rows: %w", rowsErr)
		}
	}
	return results, nil
}

func chunkPairs(pairs []WorkUnitRunPair, size int) [][]WorkUnitRunPair {
	var chunks [][]WorkUnitRunPair
	for start := 0; start < len(pairs); start += size {
		end := start + size
		if end > len(pairs) {
			end = len(pairs)
		}
		chunks = append(chunks, pairs[start:end])
	}
	return chunks
}

// aliasIfPlain names the plain latest-units source work_unit_investments; the allocation source already carries
// that alias in its own text.
func aliasIfPlain(source string) string {
	if strings.HasSuffix(strings.TrimSpace(source), "AS work_unit_investments") {
		return ""
	}
	return " AS work_unit_investments"
}
