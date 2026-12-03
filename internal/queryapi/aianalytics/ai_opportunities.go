package aianalytics

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/prrootid"
	"github.com/full-chaos/dev-health-ops/internal/pythonparity"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/scopelabel"
	"github.com/full-chaos/dev-health-ops/internal/storage/clickhouse/liverow"
)

const (
	minPRs                  = 10
	repetitiveClusterMinPRs = 5
	maxOpportunityLimit     = 100
	testGenGapThreshold     = 0.50
	depUpdateMinPRs         = 5
	migrationMinPRs         = 5
	docDriftMinCodeCommits  = 20
	flakyMinCases           = 50
	flakyRateThreshold      = 0.05
)

// opportunityKinds maps a kind to its stored spelling (the text its stable id
// is hashed from) and its GraphQL enum value.
var opportunityKinds = map[model.AIOpportunityKind]string{
	model.AIOpportunityKindRepetitiveChange:     "repetitive_change",
	model.AIOpportunityKindHighReviewLoad:       "high_review_load",
	model.AIOpportunityKindHighRework:           "high_rework",
	model.AIOpportunityKindSlowCycle:            "slow_cycle",
	model.AIOpportunityKindUncoveredTestArea:    "uncovered_test_area",
	model.AIOpportunityKindTestGeneration:       "test_gen",
	model.AIOpportunityKindDependencyUpdates:    "dep_updates",
	model.AIOpportunityKindMechanicalMigrations: "migrations",
	model.AIOpportunityKindDocumentationDrift:   "doc_drift",
	model.AIOpportunityKindFlakyTestTriage:      "flaky_triage",
}

// impactRow is one deduplicated rollup row the metric rules read.
type impactRow struct {
	RepoID     string
	TeamID     string
	Bucket     string
	PrsTotal   float64
	ReviewsPer *float64
	CycleHours *float64
	ReworkPrs  float64
	TestGapPrs float64
}

// bucketAgg accumulates one bucket group's inputs.
type bucketAgg struct {
	prsTotal        float64
	reviewsWeighted float64
	reviewsWeight   float64
	cycleWeighted   float64
	cycleWeight     float64
	reworkPrs       float64
	testGapPrs      float64
}

func (a *bucketAgg) add(r impactRow) {
	a.prsTotal = a.prsTotal + r.PrsTotal
	if r.ReviewsPer != nil && r.PrsTotal > 0 {
		a.reviewsWeighted = a.reviewsWeighted + float64((*r.ReviewsPer)*r.PrsTotal)
		a.reviewsWeight = a.reviewsWeight + r.PrsTotal
	}
	if r.CycleHours != nil && r.PrsTotal > 0 {
		a.cycleWeighted = a.cycleWeighted + float64((*r.CycleHours)*r.PrsTotal)
		a.cycleWeight = a.cycleWeight + r.PrsTotal
	}
	a.reworkPrs = a.reworkPrs + r.ReworkPrs
	a.testGapPrs = a.testGapPrs + r.TestGapPrs
}

func (a *bucketAgg) reviewsPerPr() *float64 {
	return ratioOrNil(a.reviewsWeighted, a.reviewsWeight)
}
func (a *bucketAgg) cycleHours() *float64 { return ratioOrNil(a.cycleWeighted, a.cycleWeight) }
func (a *bucketAgg) reworkRate() *float64 {
	return ratioOrNil(a.reworkPrs, a.prsTotal)
}
func (a *bucketAgg) testGapRate() *float64 { return ratioOrNil(a.testGapPrs, a.prsTotal) }

type repoAgg struct {
	repoID string
	teamID *string
	ai     bucketAgg
	human  bucketAgg
}

// opportunity is one detected opportunity before projection.
type opportunity struct {
	kind   model.AIOpportunityKind
	repoID string
	teamID *string
	title  string
	why    string
	score  float64
	raw    float64
	refs   []string
	// key is the rule's own sort key after its count or share (value): the terms its read orders by after the
	// count, so opportunityLess and the read's ORDER BY ... LIMIT 100 agree. Never served, logged or put in an error.
	value float64
	key   []string
	// idKey, when set, is the secondary part of the stable id in place of the team.
	idKey string
}

// anchorOrderKey pads the anchor to the uint64 width so the string compare of opportunityLess is the numeric order of the read's ORDER BY.
func anchorOrderKey(anchor uint32) string { return fmt.Sprintf("%020d", uint64(anchor)) }

// repetitiveClusterKey is the id key of one repetitive-change cluster past its repository: the title prefix, the
// work type and the cluster's anchor, the number of its oldest pull request. A repository has one cluster per
// author, work type and prefix (CHAOS-14266); two authors' clusters hold disjoint pull requests, so the anchor tells
// them apart. The author is never id input: a served id must not let a reader test a guessed author. JSON keeps the
// parts apart whatever characters they hold.
func repetitiveClusterKey(prefix, workType string, anchor uint32) string {
	key, _ := json.Marshal([]string{prefix, workType, strconv.FormatUint(uint64(anchor), 10)})
	return string(key)
}

// newOpportunity takes the unclamped score: the served score is clamped, the raw one orders equal served scores.
func newOpportunity(kind model.AIOpportunityKind, repoID string, teamID *string, title, why string, raw float64, refs []string) opportunity {
	return opportunity{kind: kind, repoID: repoID, teamID: teamID, title: title, why: why, score: clamp01(raw), raw: raw, refs: refs}
}

// metricOpportunities groups rollup rows by (repository, team) in first-seen
// order and applies the metric rules to each group.
func metricOpportunities(rows []impactRow) []opportunity {
	groups := map[string]*repoAgg{}
	var order []string
	for _, r := range rows {
		repo, ok := canonicalRepo(r.RepoID)
		if !ok {
			continue
		}
		r.RepoID = repo
		key := r.RepoID + "\x00" + r.TeamID
		g, ok := groups[key]
		if !ok {
			var team *string
			if r.TeamID != "" {
				t := r.TeamID
				team = &t
			}
			g = &repoAgg{repoID: r.RepoID, teamID: team}
			groups[key] = g
			order = append(order, key)
		}
		switch {
		case aiBuckets[r.Bucket]:
			g.ai.add(r)
		case r.Bucket == bucketHuman:
			g.human.add(r)
		}
	}
	out := []opportunity{}
	for _, key := range order {
		out = append(out, metricRules(groups[key])...)
	}
	return out
}

func metricRules(a *repoAgg) []opportunity {
	var out []opportunity
	humanGap := a.human.testGapRate()
	if a.human.prsTotal >= minPRs && humanGap != nil && *humanGap >= testGenGapThreshold {
		out = append(out, newOpportunity(model.AIOpportunityKindTestGeneration, a.repoID, a.teamID,
			"Test generation candidate in "+a.repoID,
			"Human-authored PRs had a "+pct(*humanGap, 0)+" test gap rate across "+strconv.FormatFloat(a.human.prsTotal, 'f', -1, 64)+" PRs over the last 30 days.",
			scoreDeltaRaw(*humanGap, testGenGapThreshold),
			[]string{"ai_impact_metrics_daily:test_gap_rate:" + a.repoID}))
	}
	if a.ai.prsTotal < minPRs {
		return out
	}
	aiReviews, humanReviews := a.ai.reviewsPerPr(), a.human.reviewsPerPr()
	if aiReviews != nil && humanReviews != nil && *humanReviews > 0 && *aiReviews >= float64(*humanReviews*1.5) {
		ratio := *aiReviews / *humanReviews
		out = append(out, newOpportunity(model.AIOpportunityKindHighReviewLoad, a.repoID, a.teamID,
			"High AI review load in "+a.repoID,
			"AI-assisted PRs averaged "+fixed(*aiReviews, 1)+" reviews vs "+fixed(*humanReviews, 1)+" for human PRs over the last 30 days.",
			scoreRatioRaw(ratio, 1.5),
			[]string{"ai_impact_metrics_daily:reviews_per_pr:" + a.repoID}))
	}
	aiRework, humanRework := a.ai.reworkRate(), a.human.reworkRate()
	if aiRework != nil && humanRework != nil && *aiRework >= 0.25 && *aiRework-*humanRework >= 0.10 {
		out = append(out, newOpportunity(model.AIOpportunityKindHighRework, a.repoID, a.teamID,
			"High AI rework in "+a.repoID,
			"AI-assisted PRs had a "+pct(*aiRework, 0)+" rework rate vs "+pct(*humanRework, 0)+" for human PRs over the last 30 days.",
			scoreDeltaRaw(*aiRework-*humanRework, 0.10),
			[]string{"ai_impact_metrics_daily:rework_rate:" + a.repoID}))
	}
	aiCycle, humanCycle := a.ai.cycleHours(), a.human.cycleHours()
	if aiCycle != nil && humanCycle != nil && *humanCycle > 0 && *aiCycle >= float64(*humanCycle*1.25) {
		ratio := *aiCycle / *humanCycle
		out = append(out, newOpportunity(model.AIOpportunityKindSlowCycle, a.repoID, a.teamID,
			"Slow AI cycle time in "+a.repoID,
			"AI-assisted PRs averaged "+fixed(*aiCycle, 1)+" cycle hours vs "+fixed(*humanCycle, 1)+" for human PRs over the last 30 days.",
			scoreRatioRaw(ratio, 1.25),
			[]string{"ai_impact_metrics_daily:cycle_time_avg_hours:" + a.repoID}))
	}
	aiGap := a.ai.testGapRate()
	if aiGap != nil && *aiGap >= 0.50 {
		out = append(out, newOpportunity(model.AIOpportunityKindUncoveredTestArea, a.repoID, a.teamID,
			"Uncovered AI test area in "+a.repoID,
			"AI-assisted PRs had a "+pct(*aiGap, 0)+" test gap rate over the last 30 days.",
			scoreDeltaRaw(*aiGap, 0.50),
			[]string{"ai_impact_metrics_daily:test_gap_rate:" + a.repoID}))
	}
	return out
}

// project renders an opportunity as its response object, with the catalogue
// names of its repository and team (CHAOS-8114; nil = no name). The names are
// set in the literal: the registered-document gate
// (TestRegisteredDocumentFieldsArePopulatable) reads a field as served only when
// a literal sets it.
func (o opportunity) project(repoName, teamName *string) model.AIOpportunity {
	drill := []model.AIWorkGraphDrilldownRef{}
	for _, ref := range o.refs {
		// CHAOS-9225: git_pull_requests:<repository uuid>:<number> is a pull request; the toil rules'
		// metric refs (git_pull_requests:migration_prs:<repository uuid>) have the same three parts and
		// are keys of evidenceRefs, never drilldowns. The root id is the one the edge tables store.
		table, id, found := strings.Cut(ref, ":")
		if !found || table != "git_pull_requests" {
			continue
		}
		repo, number, ok := prrootid.Parse(id)
		if !ok {
			continue
		}
		drill = append(drill, model.AIWorkGraphDrilldownRef{RootType: "pr", RootID: prrootid.Format(repo, number), Label: "PR " + number})
	}
	repo := o.repoID
	return model.AIOpportunity{
		OpportunityID:       o.servedID(),
		Kind:                o.kind,
		RepoID:              &repo,
		TeamID:              o.teamID,
		Title:               nameTitle(o.title, o.repoID, repoName, scopelabel.UnnamedRepository),
		Rationale:           o.why,
		Score:               o.score,
		EvidenceRefs:        o.refs,
		WorkGraphDrilldowns: drill,
		RepoName:            repoName,
		TeamName:            teamName,
	}
}

// ---- readers --------------------------------------------------------------

func opportunityBindings(orgID string, repoID string, extra ...clickhouse.Binding) []clickhouse.Binding {
	b := []clickhouse.Binding{{Name: "org_id", Value: orgID}}
	if repoID != "" {
		b = append(b, clickhouse.Binding{Name: "repo_id", Value: repoID})
	}
	return append(b, extra...)
}

// The columns come from one version, picked as dailyStatement picks it (impactNewestOrder).
func loadImpactRowsForOpportunities(ctx context.Context, client QueryClient, orgID, repoID, teamID string) ([]impactRow, error) {
	filters := []string{"day >= today() - 30"}
	bindings := opportunityBindings(orgID, repoID)
	if repoID != "" {
		filters = append(filters, "repo_id = {repo_id:UUID}")
	}
	if teamID != "" {
		bindings = append(bindings, clickhouse.Binding{Name: "team_id", Value: teamID})
		filters = append(filters, "team_id = {team_id:String}")
	}
	filters = append(filters, "org_id = {org_id:String}")
	rs, err := client.Query(ctx, `SELECT
    team_id,
    toString(repo_id) AS repo_id_str,
    attribution_bucket,
    newest.1 AS prs_total,
    newest.2 AS reviews_per_pr,
    newest.3 AS cycle_time_avg_hours,
    newest.4 AS rework_prs,
    newest.5 AS test_gap_prs
FROM (
    SELECT
        org_id,
        team_id,
        repo_id,
        work_type,
        day,
        attribution_bucket,
        argMax(tuple(
            metrics.prs_total, metrics.reviews_per_pr, metrics.cycle_time_avg_hours, metrics.rework_prs, metrics.test_gap_prs
        ), `+impactNewestOrder+`) AS newest
    FROM ai_impact_metrics_daily AS metrics
    WHERE `+strings.Join(filters, " AND ")+`
    GROUP BY org_id, team_id, repo_id, work_type, day, attribution_bucket
)
ORDER BY org_id, team_id, repo_id, work_type, day, attribution_bucket`, bindings)
	if err != nil {
		return nil, fmt.Errorf("aianalytics: opportunity impact query: %w", err)
	}
	defer rs.Close()
	var out []impactRow
	for rs.Next() {
		var (
			r                    impactRow
			prs, rework, testGap float64
		)
		if err := rs.Scan(&r.TeamID, &r.RepoID, &r.Bucket, &prs, &r.ReviewsPer, &r.CycleHours, &rework, &testGap); err != nil {
			return nil, fmt.Errorf("aianalytics: opportunity impact scan: %w", err)
		}
		r.PrsTotal, r.ReworkPrs, r.TestGapPrs = prs, rework, testGap
		out = append(out, r)
	}
	if err := rs.Err(); err != nil {
		return nil, fmt.Errorf("aianalytics: opportunity impact rows: %w", err)
	}
	return out, nil
}

// clusterRow is one grouped row of a cluster read.
type clusterRow struct {
	RepoID   string
	Count    int64
	Prefix   string
	WorkType string
	Refs     []string
	Anchor   uint32
}

func loadClusters(ctx context.Context, client QueryClient, statement string, bindings []clickhouse.Binding, withPrefix bool) ([]clusterRow, error) {
	rs, err := client.Query(ctx, statement, bindings)
	if err != nil {
		return nil, fmt.Errorf("aianalytics: opportunity cluster query: %w", err)
	}
	defer rs.Close()
	var out []clusterRow
	for rs.Next() {
		var (
			r clusterRow
			n uint64
		)
		if withPrefix {
			if err := rs.Scan(&r.RepoID, &r.Prefix, &n, &r.Refs, &r.WorkType, &r.Anchor); err != nil {
				return nil, fmt.Errorf("aianalytics: opportunity cluster scan: %w", err)
			}
		} else if err := rs.Scan(&r.RepoID, &n, &r.Refs); err != nil {
			return nil, fmt.Errorf("aianalytics: opportunity cluster scan: %w", err)
		}
		r.Count = int64(n)
		sortPRRefs(r.Refs)
		out = append(out, r)
	}
	if err := rs.Err(); err != nil {
		return nil, fmt.Errorf("aianalytics: opportunity cluster rows: %w", err)
	}
	return out, nil
}

func firstFive(refs []string) []string {
	if len(refs) > 5 {
		return refs[:5]
	}
	return refs
}

// ORDER BY ends with the anchor: within one prefix and work type two author clusters hold disjoint PRs, so their anchors differ (the statement takes no SQL comments).
const repetitiveStatement = `SELECT
    toString(pr.repo_id) AS repo_id,
    lower(arrayStringConcat(arraySlice(splitByChar(' ', coalesce(pr.title, '')), 1, 3), ' ')) AS title_prefix,
    uniqExact(pr.number) AS prs_total,
    groupUniqArray(concat('git_pull_requests:', toString(pr.repo_id), ':', toString(pr.number))) AS pr_refs,
    coalesce(nullIf(wi.type, ''), 'pull_request') AS cluster_work_type,
    argMin(pr.number, (pr.created_at, pr.number)) AS cluster_anchor
FROM git_pull_requests AS pr FINAL
LEFT JOIN work_graph_issue_pr AS link FINAL
    ON link.repo_id = pr.repo_id AND link.pr_number = pr.number
    AND link.org_id = {org_id:String}
INNER JOIN ai_attribution_resolved AS attr
    ON attr.repo_id = pr.repo_id
    AND attr.subject_type = 'pull_request'
    AND (attr.subject_id = toString(pr.number) OR attr.subject_id = link.work_item_id)
    AND toString(attr.org_id) = {org_id:String}
LEFT JOIN work_items AS wi FINAL
    ON wi.repo_id = link.repo_id AND wi.work_item_id = link.work_item_id
    AND wi.org_id = {org_id:String}
WHERE pr.created_at >= now() - INTERVAL 30 DAY@@REPO@@
  AND toString(attr.org_id) = {org_id:String}
  AND pr.org_id = {org_id:String}
  AND attr.kind IN ('ai_assisted', 'agent_created', 'ai_review')
  AND coalesce(pr.title, '') != ''
GROUP BY repo_id, coalesce(pr.author_email, pr.author_name, ''), coalesce(nullIf(wi.type, ''), 'pull_request'), title_prefix
HAVING prs_total >= {cluster_min:UInt32}
ORDER BY prs_total DESC, repo_id ASC, title_prefix ASC, cluster_work_type ASC, cluster_anchor ASC
LIMIT 100`

type titleRule struct {
	kind      model.AIOpportunityKind
	minPRs    int
	titleExpr string
	title     string
	why       string
	metricRef string
}

var titlePatternRules = []titleRule{
	{
		kind:   model.AIOpportunityKindDependencyUpdates,
		minPRs: depUpdateMinPRs,
		titleExpr: "match(lower(coalesce(pr.title, '')), '^(bump|update|upgrade|chore\\\\(deps\\\\)|build\\\\(deps\\\\))')" +
			" AND match(lower(coalesce(pr.title, '')), '(depend|deps|version|package|requirement|lockfile| from .* to )')",
		title:     "Manual dependency updates in %s",
		why:       "%d dependency-update PRs were authored by humans in the last 30 days; dependency bumps are a documented AI automation target.",
		metricRef: "git_pull_requests:dependency_update_prs",
	},
	{
		kind:      model.AIOpportunityKindMechanicalMigrations,
		minPRs:    migrationMinPRs,
		titleExpr: "match(lower(coalesce(pr.title, '')), '(migrat|mass rename|codemod|deprecat.* api|bulk (rename|move))')",
		title:     "Mechanical migration toil in %s",
		why:       "%d migration-style PRs were authored by humans in the last 30 days; mechanical migrations are a documented AI automation target.",
		metricRef: "git_pull_requests:migration_prs",
	},
}

const titleToilStatement = `SELECT
    toString(pr.repo_id) AS repo_id,
    count() AS prs_total,
    groupArray(concat('git_pull_requests:', toString(pr.repo_id), ':', toString(pr.number))) AS pr_refs
FROM git_pull_requests AS pr FINAL
LEFT ANTI JOIN ai_attribution_resolved AS attr
    ON attr.repo_id = pr.repo_id
    AND attr.subject_type = 'pull_request'
    AND attr.subject_id = toString(pr.number)
    AND attr.kind IN ('ai_assisted', 'agent_created')
    AND toString(attr.org_id) = {org_id:String}
WHERE pr.created_at >= now() - INTERVAL 30 DAY
  AND @@TITLE@@
  AND lower(coalesce(pr.author_name, '')) NOT LIKE '%bot%'
  AND lower(coalesce(pr.author_name, '')) NOT LIKE '%renovate%'@@REPO@@
  AND pr.org_id = {org_id:String}
GROUP BY repo_id
HAVING prs_total >= {min_prs:UInt32}
ORDER BY prs_total DESC, repo_id ASC
LIMIT 100`

const docFileExpr = "(file_path LIKE '%.md' OR file_path LIKE '%.rst' OR file_path LIKE '%.adoc'" +
	" OR file_path LIKE 'docs/%' OR file_path LIKE '%/docs/%')"

const docDriftStatement = `SELECT
    toString(c.repo_id) AS repo_id,
    uniqExactIf(c.hash, NOT ` + docFileExpr + `) AS code_commits,
    countIf(` + docFileExpr + `) AS doc_changes
FROM git_commits AS c
INNER JOIN git_commit_stats AS s
    ON s.repo_id = c.repo_id
    AND s.commit_hash = c.hash
    AND s.org_id = c.org_id
WHERE c.committer_when >= now() - INTERVAL 30 DAY@@REPO@@
  AND c.org_id = {org_id:String}
GROUP BY repo_id
HAVING code_commits >= {min_commits:UInt32} AND doc_changes = 0
ORDER BY code_commits DESC, repo_id ASC
LIMIT 100`

// flakyStatement is the share of DISTINCT test cases that flaked over the window: the summed flake cases over the
// summed distinct cases, the same rate as the TestOps Tests tab (analytics orgRateTerms), never the stored daily
// rate weighted by executions. A day that measured no case stores 0/0 and adds nothing to either side. A repository
// with a day that has no counts (rows written before they were stored) has NO rate, like the series: all or
// nothing, never a rate over a subset of its days. cases_total is the executions of the days that measured cases.
// A day whose newest row retires it (package liverow) is not a day of the window: its NULL counts would blank the rate.
// The report completeness counts of the same days name the partial and unmarked runs; a day with any NULL count has no
// completeness record and adds nothing to the sums. The sums carry aliases of their own: ClickHouse resolves a column
// name to a same-named alias, so sum(report_runs) AS report_runs is an aggregate inside an aggregate.
var flakyStatement = `SELECT
    toString(repo_id) AS repo_id,
    sumIf(total_cases, distinct_cases > 0) AS cases_total,
    if(countIf(flake_cases IS NULL OR distinct_cases IS NULL) > 0, NULL,
       toFloat64(sum(flake_cases)) / nullIf(sum(distinct_cases), 0)) AS flake_share,
    toUInt64(ifNull(sum(report_runs), 0)) AS runs_sum,
    toUInt64(ifNull(sum(partial_report_runs), 0)) AS partial_runs_sum,
    toUInt64(ifNull(sum(unmarked_report_runs), 0)) AS unmarked_runs_sum,
    toUInt64(countIf(report_runs IS NULL OR partial_report_runs IS NULL OR unmarked_report_runs IS NULL)) AS unmeasured_days
FROM (
    SELECT *
    FROM testops_test_metrics_daily
    WHERE org_id = {org_id:String}
    ORDER BY computed_at DESC, cityHash64(tuple(*)) DESC
    LIMIT 1 BY org_id, repo_id, day
) AS testops_test_metrics_daily
WHERE day >= today() - 30@@REPO@@
  AND org_id = {org_id:String}
  AND ` + liverow.Predicate("testops_test_metrics_daily", "") + `
GROUP BY repo_id
HAVING cases_total >= {min_cases:UInt64}
   AND flake_share >= {flake_threshold:Float64}
ORDER BY flake_share DESC, repo_id ASC
LIMIT 100`

// withRepo splices the optional repository predicate into a statement.
func withRepo(statement, predicate string) string {
	return strings.ReplaceAll(statement, "@@REPO@@", predicate)
}

func repoFilter(repoID, column string) string {
	if repoID == "" {
		return ""
	}
	return "\n  AND " + column + " = {repo_id:UUID}"
}

// boundedOpportunityLimit is the response size: absent or non-positive means
// the default of 25, and no request exceeds 100.
func boundedOpportunityLimit(limit int) int {
	if limit <= 0 {
		return 25
	}
	if limit > maxOpportunityLimit {
		return maxOpportunityLimit
	}
	return limit
}

// AiOpportunities answers aiOpportunities.
func AiOpportunities(ctx context.Context, client QueryClient, orgID string, in *model.AIScopeInput, limit int) (*model.AIOpportunitiesResult, error) {
	if client == nil {
		return nil, fmt.Errorf("aianalytics: clickhouse client is required")
	}
	sc, err := normalizeScope(ctx, client, orgID, in)
	if err != nil {
		return nil, err
	}
	if sc.unresolved {
		return &model.AIOpportunitiesResult{OrgID: orgID, Recommendations: []model.AIOpportunity{}, DetectorReady: true}, nil
	}
	bounded := boundedOpportunityLimit(limit)

	impact, err := loadImpactRowsForOpportunities(ctx, client, orgID, sc.repoID, sc.teamID)
	if err != nil {
		return nil, err
	}
	opps := metricOpportunities(impact)
	if sc.teamID == "" {
		more, err := workflowOpportunities(ctx, client, orgID, sc.repoID)
		if err != nil {
			return nil, err
		}
		opps = append(opps, more...)
	}
	sort.SliceStable(opps, func(i, j int) bool { return opportunityLess(opps[i], opps[j]) })
	if len(opps) > bounded {
		opps = opps[:bounded]
	}
	// CHAOS-8114: the display names of the returned page, read once, after the
	// limit cut. A name is never needed to decide what is returned.
	catalogue := loadRepoCatalogue(ctx, client, orgID, opportunityRepoIDs(opps), "aiOpportunities")
	recs := make([]model.AIOpportunity, 0, len(opps))
	for _, o := range opps {
		recs = append(recs, o.project(catalogue.repoName(o.repoID), catalogue.teamName(o.teamID)))
	}
	if err := hideUnlinkedPullRequestChips(ctx, client, orgID, recs); err != nil {
		return nil, err
	}
	return &model.AIOpportunitiesResult{OrgID: orgID, Recommendations: recs, DetectorReady: true}, nil
}

// linkedPullRequestsStatement reads which of a page's pull requests have an issue link: any work_graph_issue_pr
// row of the organization, whatever its provenance tier. The id is the edge-table spelling of prrootid.Format.
const linkedPullRequestsStatement = `SELECT DISTINCT concat(toString(repo_id), ':', toString(pr_number)) AS pr_id
FROM work_graph_issue_pr FINAL
WHERE org_id = {org_id:String}
  AND concat(toString(repo_id), ':', toString(pr_number)) IN {pr_ids:Array(String)}`

// hideUnlinkedPullRequestChips drops, from each opportunity's work-graph drilldowns, the pull request chips whose
// pull request has no issue link (CHAOS-10608, D6167: bot and dependency-bump pull requests have none, and their
// graph walk is empty). Evidence refs, scores and the opportunity list are not touched. One read serves the whole
// page, and none is made when the page has no pull request chip.
func hideUnlinkedPullRequestChips(ctx context.Context, client QueryClient, orgID string, recs []model.AIOpportunity) error {
	seen := map[string]bool{}
	var ids []string
	for _, rec := range recs {
		for _, ref := range rec.WorkGraphDrilldowns {
			if id, ok := pullRequestChipID(ref); ok && !seen[id] {
				seen[id] = true
				ids = append(ids, id)
			}
		}
	}
	if len(ids) == 0 {
		return nil
	}
	sort.Strings(ids)
	rs, err := client.Query(ctx, linkedPullRequestsStatement, []clickhouse.Binding{
		{Name: "org_id", Value: orgID}, {Name: "pr_ids", Value: ids},
	})
	if err != nil {
		return fmt.Errorf("aianalytics: opportunity linked pull request query: %w", err)
	}
	defer rs.Close()
	linked := make(map[string]bool, len(ids))
	for rs.Next() {
		var id string
		if err := rs.Scan(&id); err != nil {
			return fmt.Errorf("aianalytics: opportunity linked pull request scan: %w", err)
		}
		linked[id] = true
	}
	if err := rs.Err(); err != nil {
		return fmt.Errorf("aianalytics: opportunity linked pull request rows: %w", err)
	}
	for i := range recs {
		kept := make([]model.AIWorkGraphDrilldownRef, 0, len(recs[i].WorkGraphDrilldowns))
		for _, ref := range recs[i].WorkGraphDrilldowns {
			if ref.RootType == "pr" {
				if id, ok := pullRequestChipID(ref); !ok || !linked[id] {
					continue
				}
			}
			kept = append(kept, ref)
		}
		recs[i].WorkGraphDrilldowns = kept
	}
	return nil
}

// pullRequestChipID is the id a pull request chip is looked up by: the lower-case repository uuid and the number
// in the canonical decimal spelling of the UInt32 column. A chip whose number is not a UInt32 has no id and no
// row can link it.
func pullRequestChipID(ref model.AIWorkGraphDrilldownRef) (string, bool) {
	if ref.RootType != "pr" {
		return "", false
	}
	repo, number, ok := strings.Cut(ref.RootID, prrootid.Separator)
	if !ok {
		return "", false
	}
	n, err := strconv.ParseUint(number, 10, 32)
	if err != nil {
		return "", false
	}
	return prrootid.FormatNumber(strings.ToLower(repo), int64(n)), true
}

// opportunityRepoIDs lists the distinct repositories of a page of opportunities
// in first-seen order, so the name read binds the same ids on every call.
func opportunityRepoIDs(opps []opportunity) []string {
	seen := make(map[string]bool, len(opps))
	var out []string
	for _, o := range opps {
		if o.repoID == "" || seen[o.repoID] {
			continue
		}
		seen[o.repoID] = true
		out = append(out, o.repoID)
	}
	return out
}

// workflowOpportunities runs the repetitive-change, title-pattern,
// documentation-drift and flaky-test rules, none of which carries a team scope.
func workflowOpportunities(ctx context.Context, client QueryClient, orgID, repoID string) ([]opportunity, error) {
	var out []opportunity

	rep, err := loadClusters(ctx, client, withRepo(repetitiveStatement, repoFilter(repoID, "pr.repo_id")),
		opportunityBindings(orgID, repoID, clickhouse.Binding{Name: "cluster_min", Value: uint32(repetitiveClusterMinPRs)}), true)
	if err != nil {
		return nil, err
	}
	for _, r := range rep {
		refs := firstFive(r.Refs)
		if len(refs) == 0 {
			continue
		}
		prefix := r.Prefix
		if prefix == "" {
			prefix = "similar"
		}
		repo, ok := canonicalRepo(r.RepoID)
		if !ok {
			continue
		}
		o := newOpportunity(model.AIOpportunityKindRepetitiveChange, repo, nil,
			"Repetitive AI change pattern in "+repo,
			strconv.FormatInt(r.Count, 10)+" AI-assisted PRs shared the title prefix '"+prefix+"' with the same author/work type over the last 30 days.",
			scoreDeltaRaw(float64(r.Count)/float64(repetitiveClusterMinPRs), 1.0), refs).
			sortedBy(float64(r.Count), r.Prefix, r.WorkType, anchorOrderKey(r.Anchor))
		o.idKey = repetitiveClusterKey(r.Prefix, r.WorkType, r.Anchor)
		out = append(out, o)
	}

	for _, rule := range titlePatternRules {
		st := strings.Replace(withRepo(titleToilStatement, repoFilter(repoID, "pr.repo_id")), "@@TITLE@@", rule.titleExpr, 1)
		rows, err := loadClusters(ctx, client, st,
			opportunityBindings(orgID, repoID, clickhouse.Binding{Name: "min_prs", Value: uint32(rule.minPRs)}), false)
		if err != nil {
			return nil, err
		}
		for _, r := range rows {
			repo, ok := canonicalRepo(r.RepoID)
			if !ok {
				continue
			}
			refs := firstFive(r.Refs)
			if len(refs) == 0 {
				continue
			}
			refs = append(append([]string(nil), refs...), rule.metricRef+":"+repo)
			out = append(out, newOpportunity(rule.kind, repo, nil,
				fmt.Sprintf(rule.title, repo), fmt.Sprintf(rule.why, r.Count),
				scoreDeltaRaw(float64(r.Count)/float64(rule.minPRs), 1.0), refs).
				sortedBy(float64(r.Count)))
		}
	}

	drift, err := loadDocDrift(ctx, client, orgID, repoID)
	if err != nil {
		return nil, err
	}
	out = append(out, drift...)
	flaky, err := loadFlaky(ctx, client, orgID, repoID)
	if err != nil {
		return nil, err
	}
	return append(out, flaky...), nil
}

// canonicalRepo re-renders a repository id the way a UUID constructor does.
func canonicalRepo(raw string) (string, bool) {
	u, err := pythonparity.ParseUUID(raw)
	if err != nil {
		return "", false
	}
	return u.String(), true
}

func loadDocDrift(ctx context.Context, client QueryClient, orgID, repoID string) ([]opportunity, error) {
	rs, err := client.Query(ctx, withRepo(docDriftStatement, repoFilter(repoID, "c.repo_id")),
		opportunityBindings(orgID, repoID, clickhouse.Binding{Name: "min_commits", Value: uint32(docDriftMinCodeCommits)}))
	if err != nil {
		return nil, fmt.Errorf("aianalytics: documentation drift query: %w", err)
	}
	defer rs.Close()
	var out []opportunity
	for rs.Next() {
		var (
			id            string
			commits, docs uint64
		)
		if err := rs.Scan(&id, &commits, &docs); err != nil {
			return nil, fmt.Errorf("aianalytics: documentation drift scan: %w", err)
		}
		repo, ok := canonicalRepo(id)
		if !ok {
			continue
		}
		out = append(out, newOpportunity(model.AIOpportunityKindDocumentationDrift, repo, nil,
			"Documentation drift in "+repo,
			strconv.FormatUint(commits, 10)+" code commits landed in the last 30 days with zero documentation-file changes.",
			scoreDeltaRaw(float64(commits)/float64(docDriftMinCodeCommits), 1.0),
			[]string{"git_commit_stats:doc_changes:" + repo}).
			sortedBy(float64(commits)))
	}
	if err := rs.Err(); err != nil {
		return nil, fmt.Errorf("aianalytics: documentation drift rows: %w", err)
	}
	return out, nil
}

// reportCompletenessSentence names the partial runs, the unmarked runs and the repository days with no completeness
// record, with a leading space. It is empty when every counted run is complete on a measured day: missing is not complete.
func reportCompletenessSentence(runs, partial, unmarked, unmeasuredDays uint64) string {
	var parts []string
	if partial > 0 {
		parts = append(parts, fmt.Sprintf(
			"%d of %d counted runs partial (a test report was lost, so some cases are not counted)", partial, runs))
	}
	if unmarked > 0 {
		parts = append(parts, fmt.Sprintf("%d of %d counted runs unmarked (not known to be complete)", unmarked, runs))
	}
	if unmeasuredDays > 0 {
		noun := "repository days"
		if unmeasuredDays == 1 {
			noun = "repository day"
		}
		parts = append(parts, fmt.Sprintf(
			"%d %s with no completeness record (not measured, not complete)", unmeasuredDays, noun))
	}
	if len(parts) == 0 {
		return ""
	}
	return " Report completeness: " + strings.Join(parts, "; ") + "."
}

func loadFlaky(ctx context.Context, client QueryClient, orgID, repoID string) ([]opportunity, error) {
	rs, err := client.Query(ctx, withRepo(flakyStatement, repoFilter(repoID, "testops_test_metrics_daily.repo_id")),
		opportunityBindings(orgID, repoID,
			clickhouse.Binding{Name: "min_cases", Value: uint64(flakyMinCases)},
			clickhouse.Binding{Name: "flake_threshold", Value: strconv.FormatFloat(flakyRateThreshold, 'g', -1, 64)}))
	if err != nil {
		return nil, fmt.Errorf("aianalytics: flaky test query: %w", err)
	}
	defer rs.Close()
	var out []opportunity
	for rs.Next() {
		var (
			id                                         string
			cases, runs, partial, unmarked, unmeasured uint64
			rate                                       *float64
		)
		// flake_share is Nullable: a repository with a day without counts, or without a distinct case, has no rate.
		if err := rs.Scan(&id, &cases, &rate, &runs, &partial, &unmarked, &unmeasured); err != nil {
			return nil, fmt.Errorf("aianalytics: flaky test scan: %w", err)
		}
		repo, ok := canonicalRepo(id)
		if !ok || rate == nil {
			continue
		}
		out = append(out, newOpportunity(model.AIOpportunityKindFlakyTestTriage, repo, nil,
			"Flaky test triage candidate in "+repo,
			"Test cases appear to flake at "+pct(*rate, 1)+" of distinct cases across "+strconv.FormatUint(cases, 10)+" executions over the last 30 days."+
				reportCompletenessSentence(runs, partial, unmarked, unmeasured),
			scoreDeltaRaw(*rate, flakyRateThreshold),
			[]string{"testops_test_metrics_daily:flake_rate:" + repo}).
			sortedBy(*rate))
	}
	if err := rs.Err(); err != nil {
		return nil, fmt.Errorf("aianalytics: flaky test rows: %w", err)
	}
	return out, nil
}
