package providersync

// Jira's atlassian-client path is deliberately kept beside the legacy JQL
// route.  The two clients do not have the same fetch contract: the Atlassian
// path pages the REST search endpoint by startAt, fetches changelogs as a
// second resource, optionally enriches worklogs through GraphQL with a REST
// fallback, and can enumerate board sprints.  Keeping that contract explicit
// prevents a compatibility alias from silently dropping the worklog and
// reference surfaces.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/projectmembership"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/google/uuid"
)

const (
	jiraAtlassianMaxPages = 1_000
	jiraAtlassianMaxRows  = 100_000
	jiraAtlassianPerPage  = 50
	// jiraAtlassianDefaultCommentsLimit is the per-issue comment cap used when
	// the dataset options carry no comments_limit (CHAOS-8806).
	jiraAtlassianDefaultCommentsLimit = 500
	jiraAtlassianWorklogPerPage       = 100
	// POST /rest/api/3/changelog/bulkfetch: issueIdsOrKeys is 1..1000;
	// maxResults is 1..10000 (default 1000) and counts history entries; 100
	// is the page size of the per-issue route this replaced.
	jiraAtlassianBulkChangelogIssues  = 1000
	jiraAtlassianBulkChangelogPerPage = 100
	// jiraAtlassianDefaultCommentsRowBudget is the most interaction rows one
	// unit collects (CHAOS-8806). It must stay well under the 100,000 rows
	// per table the effect ledger accepts: past that bound the whole unit
	// fails and every work-item effect is lost. The dataset option
	// comments_row_budget may only LOWER it.
	jiraAtlassianDefaultCommentsRowBudget = 50_000
	// jiraAtlassianCommentsTimeShareDivisor sets the TIME budget of comment
	// reads (CHAOS-8806): they run in phase 2, after every comments-off step,
	// and stop when 1/N of the time left to the unit deadline at the start of
	// phase 2 is used. The rest is the reserve for validation, the effect
	// build, derive, the comparator and the ledger commit.
	jiraAtlassianCommentsTimeShareDivisor = 2
)

// jiraAtlassianCommentsRowBudget is the per-unit interaction row budget: the
// default, lowered (never raised) by the comments_row_budget dataset option.
func jiraAtlassianCommentsRowBudget(claim Claim) int {
	budget := jiraOptionInt(claim, "comments_row_budget", jiraAtlassianDefaultCommentsRowBudget)
	if budget <= 0 || budget > jiraAtlassianDefaultCommentsRowBudget {
		return jiraAtlassianDefaultCommentsRowBudget
	}
	return budget
}

// jiraAtlassianCountingDoer observes actual wire attempts, including
// transport failures and retries the wrapped HTTPClient makes internally --
// unlike a decoded-page or logical-fetch-loop tally, it increments once per
// Doer.Do call regardless of whether that call ever produced a usable
// response. It is the single source of truth for this Collect run's
// FetchEvidence.Requests; every helper below (search, changelog, comments,
// worklogs, boards, sprints, dev-status, project-catalog resolution) shares
// one instance via the *HTTPClient(s) reassigned at the top of Collect, so no
// caller adds its own per-page or per-loop count on top of it.
type jiraAtlassianCountingDoer struct {
	delegate providerfoundation.HTTPDoer
	attempts *int
}

func (doer jiraAtlassianCountingDoer) Do(request *http.Request) (*http.Response, error) {
	*doer.attempts++
	return doer.delegate.Do(request)
}

// jiraWorklogRow mirrors models.work_items.Worklog and the worklogs sink
// projection.  Unlike the six direct work-item tables, worklogs are
// DateTime64(6); the adapter below therefore preserves microsecond precision.
type jiraWorklogRow struct {
	WorkItemID       string    `json:"work_item_id"`
	Provider         string    `json:"provider"`
	WorklogID        string    `json:"worklog_id"`
	Author           *string   `json:"author"`
	StartedAt        time.Time `json:"started_at"`
	TimeSpentSeconds int64     `json:"time_spent_seconds"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
	LastSynced       time.Time `json:"last_synced"`
	OrgID            string    `json:"org_id"`
}

type jiraAtlassianRows struct {
	jiraWorkItemRows
	Worklogs []jiraWorklogRow
	// LinkReads are the work_item_link_reads markers of the issues whose dev-status links were read in full.
	LinkReads []jiraWorkItemLinkReadRow
}

// JiraWorklogFetchObservation records both sides of the optional GraphQL
// worklog route. It is returned as typed fetch evidence so a GraphQL failure
// followed by a successful REST read cannot look like an uninstrumented REST
// fetch.
type JiraWorklogFetchObservation struct {
	IssueKey         string
	GraphQLAttempted bool
	GraphQLRequests  int
	GraphQLSucceeded bool
	RESTFallbackUsed bool
	RESTRequests     int
}

var jiraAtlassianRawDestinations = JiraAtlassianEffectDestinations()

// JiraAtlassianWorkItemsResult keeps route breadth and readiness explicit even
// though CompleteRouteBatch predates provider-specific result types. Worklogs
// are a Jira-only extra and do not replace any of the canonical sixteen.
type JiraAtlassianWorkItemsResult struct {
	WorkItemsSynced            int      `json:"work_items_synced"`
	TransitionsSynced          int      `json:"transitions_synced"`
	DependenciesSynced         int      `json:"dependencies_synced"`
	ReopenEventsSynced         int      `json:"reopen_events_synced"`
	InteractionsSynced         int      `json:"interactions_synced"`
	SprintsSynced              int      `json:"sprints_synced"`
	WorklogsSynced             int      `json:"worklogs_synced"`
	RawDestinations            []string `json:"raw_destinations"`
	WatermarkHeldForIncomplete bool     `json:"watermark_held_for_incomplete"`
}

// JiraSprintReferenceSink is the narrow reference-cache boundary used by the
// provider path.  It is intentionally not a registry or activation hook.
type JiraSprintReferenceSink func([]jiraSprintRow) error

// JiraAtlassianRouteHandler is Jira's WIRED work-items route.
//
// WIRING: internal/workerservice/provider_sync.go's
// `provider == "jira" && dataset == "work-items"` case constructs this handler
// and assigns it to routeHandler, with NewJiraWorkItemCompositeClickHouseEffects
// as sink and readback. The unit writes raw rows only; the daily job writes
// every table computed from them. Note this is the handler jira actually runs -- JiraWorkItemsRouteHandler
// (jira_work_items_route.go) is the one that is genuinely unconstructed, and
// its own non-registration claim is TRUE and must stay. (Phrased without
// quoting that claim verbatim on purpose: the drift guard treats an unmarked
// quotation as an assertion, correctly, since scare quotes are how a live
// falsehood would otherwise hide. It caught this very sentence.)
//
// WIRED IS NOT EXECUTING, and this comment claims only the former. Planning
// admits a canonical work-items unit only when the descriptor satisfies
// RouteReady AND Plannable AND ExecutedProofSatisfied. The canonical
// work-items claim carries the one work-item family executed-proof waiver
// (workItemFamilyExecutedProofWaiver, ruling D7011), so an
// attempted-but-unproven ledger row no longer vetoes it the way it vetoed
// github/work-items for two months under CHAOS-4060/CHAOS-4731.
//
// SUPERSEDED: "JiraAtlassianRouteHandler is intentionally unregistered. It is
// SUPERSEDED: a complete provider-local route for parity and recovery tests;
// SUPERSEDED: registry/activation is a separate migration slice."
//
// Kept visible as a correction rather than deleted (CHAOS-4848).
type JiraAtlassianRouteHandler struct {
	StatusMapping *StatusMapping
	Identity      jiraIdentityResolver
	CloudID       string
	// GraphQLClient may target api.atlassian.com while client targets the Jira
	// Cloud REST origin. When nil, the REST client is used for tests and for
	// same-origin deployments that expose /graphql.
	GraphQLClient    *providerfoundation.HTTPClient
	MaxPages         int
	MaxRows          int
	PerPage          int
	ReferenceSprints []jiraSprintRow
	ReferenceSink    JiraSprintReferenceSink
}

func (handler JiraAtlassianRouteHandler) limits() (int, int, int, error) {
	pages, rows, perPage := handler.MaxPages, handler.MaxRows, handler.PerPage
	if pages == 0 {
		pages = jiraAtlassianMaxPages
	}
	if rows == 0 {
		rows = jiraAtlassianMaxRows
	}
	if perPage == 0 {
		perPage = jiraAtlassianPerPage
	}
	if pages < 1 || pages > jiraAtlassianMaxPages || rows < 1 || rows > jiraAtlassianMaxRows || perPage < 1 || perPage > jiraAtlassianPerPage {
		return 0, 0, 0, ErrInvalidConfiguration
	}
	return pages, rows, perPage, nil
}

func (handler JiraAtlassianRouteHandler) Collect(
	ctx context.Context,
	claim Claim,
	credential providerfoundation.Credential,
	client *providerfoundation.HTTPClient,
	normalizedAt time.Time,
) (CompleteRouteBatch, error) {
	if ctx == nil || claim.Validate() != nil || claim.Provider != "jira" ||
		!isWorkItemFamilyDataset(claim.Dataset) || client == nil || client.Provider != "jira" ||
		client.BaseURL == nil || normalizedAt.IsZero() || claim.SinceAt == nil ||
		claim.BeforeAt == nil || !claim.SinceAt.Before(*claim.BeforeAt) || handler.StatusMapping == nil ||
		(handler.GraphQLClient != nil && (handler.GraphQLClient.Provider != "jira" || handler.GraphQLClient.BaseURL == nil)) {
		return CompleteRouteBatch{}, ErrInvalidConfiguration
	}
	if _, err := workItemsUnitWindowDays(claim, normalizedAt); err != nil {
		return CompleteRouteBatch{}, err
	}
	_ = credential // Authentication is sealed into providerfoundation.HTTPClient.
	maxPages, maxRows, perPage, err := handler.limits()
	if err != nil {
		return CompleteRouteBatch{}, err
	}
	projectKey := strings.TrimSpace(claim.SourceExternalID)
	if projectKey == "" || strings.ContainsAny(projectKey, "'(),\"\r\n") {
		return CompleteRouteBatch{}, providerfoundation.ErrInvalidScope
	}

	requests := 0
	counted := *client
	counted.Doer = jiraAtlassianCountingDoer{delegate: client.Doer, attempts: &requests}
	client = &counted
	// As in the legacy JQL route: enrichment unless a request says otherwise.
	ctx = budgetAccount(ctx, "jira_issue_enrichment")
	if handler.GraphQLClient != nil {
		countedGraphQL := *handler.GraphQLClient
		countedGraphQL.Doer = jiraAtlassianCountingDoer{delegate: handler.GraphQLClient.Doer, attempts: &requests}
		countedGraphQL.Ledger = client.Ledger
		handler.GraphQLClient = &countedGraphQL
	}

	jql := jiraWorkItemsJQL(claim, projectKey)
	issues, searchPages, err := collectJiraAtlassianIssues(ctx, client, jql, maxPages, maxRows, perPage, jiraIssueInWindow(claim))
	logJiraWorkItemsWindow(ctx, claim, projectKey, jql, len(issues), searchPages, err)
	if err != nil {
		return CompleteRouteBatch{}, err
	}
	issues = dropJiraIssuesOutsideWindow(ctx, client.Metrics, claim, issues)

	rows := jiraAtlassianRows{jiraWorkItemRows: jiraWorkItemRows{
		WorkItems:          make([]jiraWorkItemRow, 0, len(issues)),
		Transitions:        make([]jiraWorkItemTransitionRow, 0),
		Dependencies:       make([]jiraWorkItemDependencyRow, 0),
		ReopenEvents:       make([]jiraWorkItemReopenRow, 0),
		Interactions:       make([]jiraWorkItemInteractionRow, 0),
		Sprints:            cloneJiraSprintRows(handler.ReferenceSprints),
		ProjectMemberships: make([]projectmembership.Row, 0),
		Projects:           make([]projectmembership.CatalogRow, 0),
	}, Worklogs: make([]jiraWorklogRow, 0), LinkReads: make([]jiraWorkItemLinkReadRow, 0)}
	optionalIncomplete := make([]string, 0)
	worklogObservations := make([]JiraWorklogFetchObservation, 0)
	// CHAOS-8806: issue comments are collected by default. An ABSENT option
	// means ON (new and existing configurations alike); an explicit false
	// stays off and an explicit comments_limit stays. The default per-issue
	// cap is the same as GitHub's (500), so no issue reads an unbounded
	// number of comments.
	fetchComments := jiraOptionBool(claim, "fetch_comments", true)
	commentsLimit := jiraOptionInt(claim, "comments_limit", jiraAtlassianDefaultCommentsLimit)
	commentsBudget := jiraAtlassianCommentsRowBudget(claim)
	commentsBudgetSkipped, commentsTimeSkipped := 0, 0
	var commentsPermanent jiraCommentPermanentSample
	fetchWorklogs := jiraOptionBool(claim, "fetch_worklogs", false)
	useGraphQL := jiraOptionBool(claim, "atlassian_gql_enabled", false)
	fetchBoardSprints := jiraOptionBool(claim, "fetch_board_sprints", false)
	// CHAOS-4757: dev-status (GitHub-for-Jira panel) is the PRIMARY
	// provider-attached PR<->issue mapping for Jira -- default false since it
	// is an extra REST call per issue (N+1) that most orgs without the app
	// configured would pay for nothing. codex round 1 (P1) found this wired
	// only into JiraWorkItemsRouteHandler, which the worker never constructs
	// (provider_sync.go builds JiraAtlassianRouteHandler for Jira work-items)
	// -- moved here, the actually-active route.
	fetchDevStatus := jiraOptionBool(claim, "fetch_dev_status", false)
	devStatusMaxRequests := jiraOptionInt(claim, "dev_status_max_requests", jiraDevStatusMaxRequestsPerRun)
	// devStatusRequestsIssued counts REAL wire attempts (via
	// fetchJiraDevStatusPullRequestsCountingAttempts), including internal
	// HTTPClient.Do retries -- codex round 1 (P2) found a first version that
	// counted one logical fetch per issue permitted up to RetryPolicy.MaxAttempts
	// times as many actual requests during an outage, unobserved.
	devStatusRequestsIssued := 0
	devStatusCapSkipped := 0
	devStatusByType := map[string]map[string]int{}
	devStatusUnavailableCount := 0
	devStatusPullRequestsSynced := 0
	devStatusReadMarked := 0
	// CHAOS-4193: same project-membership resolution cache/counter as
	// jira_work_items_route.go's Collect -- see resolveJiraProjectCatalog's
	// own doc comment.
	jiraProjectCache := make(map[string]jiraProjectCatalogEntry)
	unresolvedProjectMemberships := 0

	var pointsFields []string
	if jiraStoryPointsDiscoveryNeeded(claim) {
		discovered, discoverErr := discoverJiraStoryPointsFields(ctx, client)
		if discoverErr != nil {
			return CompleteRouteBatch{}, discoverErr
		}
		pointsFields = discovered
	}
	var pointsStats jiraStoryPointsStats
	defer func() { pointsStats.log(ctx) }()
	// Changelog is part of the required canonical transition boundary: a
	// failed bulk read fails the unit.
	changelogs, _, changelogErr := collectJiraAtlassianChangelogs(ctx, client, issues, maxPages)
	if changelogErr != nil {
		return CompleteRouteBatch{}, changelogErr
	}
	for _, issue := range issues {
		key := stringFrom(issue["key"])
		if key == "" {
			return CompleteRouteBatch{}, providerfoundation.ErrNormalizationInvalid
		}
		changelog := changelogs[strings.TrimSpace(stringFrom(issue["id"]))]
		if changelog == nil {
			changelog = []any{}
		}
		issue["changelog"] = map[string]any{"histories": changelog}
		item, transitions, normalizeErr := normalizeJiraWorkItem(
			claim, jiraWorkItemFixtureInput{Raw: issue, AtlassianShape: true, PointsFields: pointsFields}, handler.StatusMapping,
			handler.Identity, normalizedAt,
		)
		if normalizeErr != nil {
			return CompleteRouteBatch{}, normalizeErr
		}
		rows.WorkItems = append(rows.WorkItems, item)
		pointsStats.observe(item)
		rows.Transitions = append(rows.Transitions, transitions...)
		rows.Dependencies = append(rows.Dependencies,
			normalizeJiraDependencies(claim, item.WorkItemID, issue, normalizedAt)...)
		rows.ReopenEvents = append(rows.ReopenEvents,
			jiraReopenEvents(claim, transitions, normalizedAt)...)

		if fetchDevStatus {
			issueID := strings.TrimSpace(stringFrom(issue["id"]))
			if issueID == "" {
				optionalIncomplete = append(optionalIncomplete, "dev_status:"+item.WorkItemID)
			} else if devStatusRequestsIssued >= devStatusMaxRequests {
				devStatusCapSkipped++
				client.Metrics.RecordJiraDevStatus("cap_skipped")
			} else {
				// codex round 2 (P2): cap this call's OWN retry policy to the
				// remaining budget, not just count attempts after the fact --
				// counting alone still let one issue's retries exceed the cap
				// (dev_status_max_requests=1 permitted 3 real requests under
				// sustained 503s, since nothing stopped HTTPClient.Do's
				// internal retry loop mid-flight).
				devStatusPayload, devStatusAvailable, devStatusAttempts, devStatusOutcomes, devStatusErr := fetchJiraDevStatusPullRequestsCountingAttempts(
					ctx, client, issueID, devStatusMaxRequests-devStatusRequestsIssued,
				)
				devStatusRequestsIssued += devStatusAttempts
				for _, outcome := range devStatusOutcomes {
					recordJiraDevStatusTypeOutcome(client, claim, item.WorkItemID, outcome)
					if devStatusByType[outcome.ApplicationType] == nil {
						devStatusByType[outcome.ApplicationType] = map[string]int{}
					}
					devStatusByType[outcome.ApplicationType][outcome.Outcome]++
				}
				// CHAOS-14835: the marker says this issue's dev-status links were re-read in this run. A cap-skipped or
				// failed type writes none, so a reader never takes a skipped read for "the links are gone".
				if jiraDevStatusReadComplete(devStatusOutcomes) {
					rows.LinkReads = append(rows.LinkReads, jiraWorkItemLinkReadRow{
						OrgID: claim.OrgID, Provider: "jira", WorkItemID: item.WorkItemID,
						LinkKind: jiraDevStatusLinkKind, ReadAt: normalizedAt.UTC(),
					})
					devStatusReadMarked++
				}
				if devStatusErr != nil {
					optionalIncomplete = append(optionalIncomplete, "dev_status:"+item.WorkItemID)
					client.Metrics.RecordJiraDevStatus("failed")
				}
				switch {
				case devStatusErr != nil && !devStatusAvailable:
				case !devStatusAvailable:
					devStatusUnavailableCount++
					client.Metrics.RecordJiraDevStatus(jiraDevStatusUnavailableCause)
				default:
					devStatusDependencies := extractJiraDevStatusDependencies(
						claim, item.WorkItemID, devStatusPayload, normalizedAt,
					)
					rows.Dependencies = append(rows.Dependencies, devStatusDependencies...)
					devStatusPullRequestsSynced += len(devStatusDependencies)
					if devStatusErr == nil {
						client.Metrics.RecordJiraDevStatus("synced")
					}
				}
			}
		}

		itemMemberships := make([]projectmembership.Row, 0)
		for _, move := range jiraIssueProjectMoves(jiraWorkItemFixtureInput{Raw: issue, AtlassianShape: true}, handler.Identity) {
			if move.OccurredAt.IsZero() {
				unresolvedProjectMemberships++
				continue
			}
			toEntry, ok := resolveJiraProjectCatalog(
				ctx, client, jiraProjectCache, move.ToProjectID, move.ToProjectName,
				derefString(item.ProjectID), derefString(item.ProjectKey),
			)
			if !ok {
				unresolvedProjectMemberships++
				continue
			}
			rows.Projects = append(rows.Projects, jiraEnsureProjectsRow(claim.OrgID, move.ToProjectID, toEntry.Key, toEntry.Name, toEntry.Status, normalizedAt))
			fromProjectID, fromProjectKey := "", ""
			if move.FromProjectID != "" {
				if fromEntry, ok := resolveJiraProjectCatalog(
					ctx, client, jiraProjectCache, move.FromProjectID, move.FromProjectName,
					derefString(item.ProjectID), derefString(item.ProjectKey),
				); ok {
					rows.Projects = append(rows.Projects, jiraEnsureProjectsRow(claim.OrgID, move.FromProjectID, fromEntry.Key, fromEntry.Name, fromEntry.Status, normalizedAt))
					fromProjectID, fromProjectKey = move.FromProjectID, fromEntry.Key
				}
			}
			membership := projectmembership.Row{
				OrgID: claim.OrgID, RepoID: uuid.Nil, SubjectKind: projectmembership.SubjectWorkItem,
				SubjectID: item.WorkItemID, Provider: "jira",
				FromProjectID: fromProjectID, ToProjectID: move.ToProjectID,
				FromProjectKey: fromProjectKey, ToProjectKey: toEntry.Key,
				Actor: move.Actor, OccurredAt: move.OccurredAt.UTC(), LastSynced: normalizedAt.UTC(),
			}
			if move.EventID != "" {
				membership.EventID = move.EventID
			} else {
				membership.EventID = projectmembership.EventID(membership)
			}
			itemMemberships = append(itemMemberships, membership)
		}
		// CHAOS-7361: the changelog above is the FULL paged history
		// (collectJiraAtlassianChangelogs), so "no project rows" and "first
		// project row" are provable.
		rows.MembershipCreation.observeHistoryEnd(itemMemberships, derefString(item.ProjectID))
		if creation, added := jiraCreationMembership(
			claim, item, jiraWorkItemFixtureInput{Raw: issue, AtlassianShape: true},
			itemMemberships, &rows.MembershipCreation, normalizedAt,
		); added {
			itemMemberships = append(itemMemberships, creation)
			rows.Projects = append(rows.Projects, jiraEnsureProjectsRow(
				claim.OrgID, creation.ToProjectID, creation.ToProjectKey,
				jiraCreationProjectName(item, creation.ToProjectID),
				jiraProjectCache[creation.ToProjectID].Status, normalizedAt,
			))
		}
		rows.ProjectMemberships = append(rows.ProjectMemberships, itemMemberships...)

		if fetchWorklogs {
			worklogClient := client
			if handler.GraphQLClient != nil {
				worklogClient = handler.GraphQLClient
			}
			worklogs, _, worklogObservation, worklogErr := collectJiraAtlassianWorklogs(
				ctx, client, worklogClient, key, useGraphQL, maxPages, handler.CloudID,
			)
			worklogObservations = append(worklogObservations, worklogObservation)
			if worklogErr != nil {
				optionalIncomplete = append(optionalIncomplete, "worklogs:"+item.WorkItemID)
			} else {
				for _, raw := range worklogs {
					row, rowErr := normalizeJiraWorklog(claim, item.WorkItemID, raw, handler.Identity, normalizedAt)
					if rowErr != nil {
						return CompleteRouteBatch{}, rowErr
					}
					rows.Worklogs = append(rows.Worklogs, row)
				}
			}
		}
	}

	// The Atlassian path deliberately does not issue per-issue sprint reads:
	// reference rows are authoritative for known IDs, and board enumeration is
	// the only source for new sprint rows. This mirrors the Python producer's
	// `reference_sprints` guard and keeps cache behavior tenant-scoped.
	if fetchBoardSprints && len(rows.Sprints) == 0 {
		boards, _, boardErr := collectJiraBoards(ctx, client, maxPages, perPage)
		if boardErr != nil {
			optionalIncomplete = append(optionalIncomplete, "boards")
		} else {
			fetched := make([]jiraSprintRow, 0)
			for _, board := range boards {
				sprints, _, sprintErr := collectJiraBoardSprints(ctx, client, board.ID, maxPages, perPage)
				if sprintErr != nil {
					optionalIncomplete = append(optionalIncomplete, "board_sprints:"+strconv.FormatInt(board.ID, 10))
					continue
				}
				for _, payload := range sprints {
					sprint, sprintErr := normalizeJiraSprint(claim, payload, normalizedAt)
					if sprintErr != nil {
						return CompleteRouteBatch{}, sprintErr
					}
					if err := validateJiraSprint(sprint, claim); err != nil {
						return CompleteRouteBatch{}, err
					}
					fetched = append(fetched, sprint)
				}
			}
			rows.Sprints = append(rows.Sprints, fetched...)
			if len(fetched) > 0 && handler.ReferenceSink != nil {
				if err := handler.ReferenceSink(fetched); err != nil {
					optionalIncomplete = append(optionalIncomplete, "reference_sink")
				}
			}
		}
	}
	// CHAOS-8806: PHASE 2 = comment reads. Phase 1 above is byte-for-byte the
	// comments-off path (search, changelogs, every work-item row, worklogs,
	// dev-status, sprints), so a unit that ends OK with comments off reaches
	// this point with the same rows. Comment reads then use at most half of
	// the time left to the unit deadline; the other half is the reserve for
	// what follows (validation, effect build, derive, comparator, ledger
	// commit): that tail is of the order of the rows written, is not
	// measurable inside Collect, and comments add rows to it, so it keeps at
	// least what was left at the end of phase 1 divided by the divisor. With
	// no deadline on the context there is no time budget. Issues arrive ORDER
	// BY updated DESC, so the newest issues get their comments first.
	if fetchComments {
		commentsStopAt, commentsHaveDeadline := time.Time{}, false
		if deadline, ok := ctx.Deadline(); ok {
			now := time.Now()
			commentsStopAt = now.Add(deadline.Sub(now) / jiraAtlassianCommentsTimeShareDivisor)
			commentsHaveDeadline = true
		}
		for _, item := range rows.WorkItems {
			// The TIME budget is checked first: skip the read and count it.
			// The row budget is checked BEFORE the fetch, so the rows slice
			// never grows past it: the issue limit is the smaller of
			// comments_limit and what is left of the budget.
			if commentsHaveDeadline && time.Now().After(commentsStopAt) {
				commentsTimeSkipped++
			} else if remaining := commentsBudget - len(rows.Interactions); remaining <= 0 {
				commentsBudgetSkipped++
			} else {
				issueLimit := commentsLimit
				// A budget cut is detected EXACTLY: read one more than the
				// slots left; an extra row means the budget cuts this issue.
				budgetCut := false
				if issueLimit <= 0 || issueLimit > remaining {
					issueLimit = remaining + 1
					budgetCut = true
				}
				// The read gets its own deadline at stopAt, so one slow comment
				// fetch that starts before stopAt can never use time after it
				// (the unit deadline is terminal and loses every work item).
				commentCtx, cancelComments := ctx, context.CancelFunc(func() {})
				if commentsHaveDeadline {
					commentCtx, cancelComments = context.WithDeadline(ctx, commentsStopAt)
				}
				comments, _, commentErr := collectJiraIssueComments(
					budgetAccount(commentCtx, jiraCommentsFamily(claim)), client, item.WorkItemID, maxPages, perPage, issueLimit,
				)
				innerDeadline := commentsHaveDeadline && ctx.Err() == nil &&
					errors.Is(commentCtx.Err(), context.DeadlineExceeded)
				cancelComments()
				if commentErr != nil && innerDeadline {
					// The time budget ended this read, not a provider failure:
					// the issue's partial comments are dropped (the collector
					// returns none on an error) and the issue is counted.
					commentsTimeSkipped++
				} else if commentErr != nil && ctx.Err() == nil && jiraCommentReadPermanent(commentErr) {
					// CHAOS-8854: a re-read of the same window fails the same way; the
					// issue is counted, not held.
					commentsPermanent.add(commentErr)
				} else if commentErr != nil {
					optionalIncomplete = append(optionalIncomplete, "comments:"+item.WorkItemID)
					if ctx.Err() != nil {
						// The unit context itself ended (not our stop time):
						// no further reads; what follows fails or not on its
						// own, exactly as a cancel in the work loop does.
						break
					}
				} else if budgetCut && len(comments) > remaining {
					// The row budget cuts this issue's comments. None of them
					// land: a re-read replaces an issue's whole set, so
					// none + marker is the state a later run or backfill
					// completes, the same as a wholly skipped issue.
					commentsBudgetSkipped++
				} else {
					rows.Interactions = append(rows.Interactions,
						normalizeJiraInteractions(claim, item.WorkItemID, comments, handler.Identity, normalizedAt)...,
					)
				}
			}
		}
	}
	for _, row := range rows.Transitions {
		if err := validateJiraTransition(row, claim); err != nil {
			return CompleteRouteBatch{}, err
		}
	}
	for _, row := range rows.Dependencies {
		if err := validateJiraDependency(row, claim); err != nil {
			return CompleteRouteBatch{}, err
		}
	}
	for _, row := range rows.ReopenEvents {
		if err := validateJiraReopen(row, claim); err != nil {
			return CompleteRouteBatch{}, err
		}
	}
	for _, row := range rows.Interactions {
		if err := validateJiraInteraction(row, claim); err != nil {
			return CompleteRouteBatch{}, err
		}
	}
	for _, row := range rows.Sprints {
		if err := validateJiraSprint(row, claim); err != nil {
			return CompleteRouteBatch{}, err
		}
	}
	for _, row := range rows.Worklogs {
		if err := validateJiraWorklog(row, claim); err != nil {
			return CompleteRouteBatch{}, err
		}
	}
	for _, row := range rows.ProjectMemberships {
		if err := validateJiraProjectMembership(row, claim); err != nil {
			return CompleteRouteBatch{}, err
		}
	}
	for _, row := range rows.LinkReads {
		if err := validateJiraLinkRead(row, claim); err != nil {
			return CompleteRouteBatch{}, err
		}
	}

	effects, err := BuildJiraAtlassianEffects(rows)
	if err != nil {
		return CompleteRouteBatch{}, err
	}
	// The unit stores raw rows only. ai_attribution stays as its explicit
	// evaluated-empty effect; every table computed from stored work-item rows
	// is left to the daily job.
	aiAttribution, err := BuildEffectBatch("ai_attribution", EffectReadbackRequired, []json.RawMessage{})
	if err != nil {
		return CompleteRouteBatch{}, err
	}
	effects = append(effects, aiAttribution)
	observeWorkItemDerivedTablesLeftToDailyJob(client.Metrics, claim, len(rows.WorkItems))
	summary := JiraAtlassianWorkItemsResult{
		WorkItemsSynced: len(rows.WorkItems), TransitionsSynced: len(rows.Transitions),
		DependenciesSynced: len(rows.Dependencies), ReopenEventsSynced: len(rows.ReopenEvents),
		InteractionsSynced: len(rows.Interactions), SprintsSynced: len(rows.Sprints),
		WorklogsSynced:             len(rows.Worklogs),
		RawDestinations:            append([]string(nil), jiraAtlassianRawDestinations...),
		WatermarkHeldForIncomplete: len(optionalIncomplete) > 0,
	}
	blockerLinks, blockerLinksWithoutStart := 0, 0
	for _, dependency := range rows.Dependencies {
		if dependency.RelationshipType == "blocks" {
			blockerLinks++
			if dependency.RelationStartedAt == nil {
				blockerLinksWithoutStart++
			}
		}
	}
	result := map[string]any{
		"work_items_synced": len(rows.WorkItems), "transitions_synced": len(rows.Transitions),
		"dependencies_synced": len(rows.Dependencies), "reopen_events_synced": len(rows.ReopenEvents),
		// The blocked-age readers use the link's start; a blocker without one falls back to the first sync.
		"blocker_links_synced": blockerLinks, "blocker_links_without_start": blockerLinksWithoutStart,
		"interactions_synced": len(rows.Interactions), "sprints_synced": len(rows.Sprints),
		"worklogs_synced": len(rows.Worklogs), "project_key": projectKey,
		"project_memberships_synced":     len(rows.ProjectMemberships),
		"unresolved_project_memberships": unresolvedProjectMemberships,
		"raw_destinations":               append([]string(nil), jiraAtlassianRawDestinations...),
		"watermark_held_for_incomplete":  summary.WatermarkHeldForIncomplete,
		"jira_work_items":                summary,
		// CHAOS-4757 telemetry: PRIMARY dev-status rows synced, orgs with no
		// GitHub-for-Jira app configured (clean no-op, not an error), and any
		// issue skipped because dev_status_max_requests was reached this run.
		"dev_status_pull_requests_synced": devStatusPullRequestsSynced,
		"dev_status_unavailable_count":    devStatusUnavailableCount,
		"dev_status_cap_skipped":          devStatusCapSkipped,
		// CHAOS-14835: issues whose dev-status links were read in full (a work_item_link_reads marker each).
		"dev_status_read_marked": devStatusReadMarked,
		// CHAOS-8526: per application type (GitHub, GitLab), outcome -> issues, so a type that never answers shows as a
		// count of empty / dev_status_unavailable, not as nothing.
		"dev_status_by_application_type": devStatusByType,
	}
	if len(optionalIncomplete) > 0 {
		result["incomplete"] = optionalIncomplete
	}
	if commentsBudgetSkipped > 0 || commentsTimeSkipped > 0 || commentsPermanent.Count > 0 {
		// CHAOS-8806: NOT part of "incomplete": a held watermark would re-read the
		// same window, reach the same budget and never move. Counts only.
		markers := make([]string, 0, 3)
		cause := ""
		if commentsBudgetSkipped > 0 {
			markers = append(markers, "comments:budget:"+strconv.Itoa(commentsBudgetSkipped))
			cause = "rows"
		}
		if commentsTimeSkipped > 0 {
			markers = append(markers, "comments:time:"+strconv.Itoa(commentsTimeSkipped))
			if cause != "" {
				cause += "+"
			}
			cause += "time"
		}
		if commentsPermanent.Count > 0 {
			markers = append(markers, "comments:permanent:"+strconv.Itoa(commentsPermanent.Count))
			result["comments_permanent_skipped_issues"] = commentsPermanent.Count
			commentsPermanent.log(claim)
		}
		result["incomplete_nonholding"] = markers
		if commentsBudgetSkipped > 0 || commentsTimeSkipped > 0 {
			result["comments_budget_skipped_issues"] = commentsBudgetSkipped
			result["comments_time_skipped_issues"] = commentsTimeSkipped
			slog.Warn("providersync.jira.comments_budget_reached",
				"org_id", claim.OrgID, "unit_id", claim.ID, "cause", cause, "row_budget", commentsBudget,
				"interaction_rows", len(rows.Interactions), "skipped_issues_rows", commentsBudgetSkipped,
				"skipped_issues_time", commentsTimeSkipped)
		}
	}
	rows.MembershipCreation.result("jira", result)
	// The watermark is the end of the window whose raw rows this unit stored
	// (BeforeAt is required above). It is held while an optional fetch is
	// incomplete.
	var watermark *time.Time
	if len(optionalIncomplete) == 0 {
		value := claim.BeforeAt.UTC()
		watermark = &value
	}
	return CompleteRouteBatch{
		Effects: effects, Result: result, Watermark: watermark,
		Evidence: FetchEvidence{Provider: claim.Provider, Dataset: claim.Dataset,
			Requests: requests, Pages: searchPages, Records: len(rows.WorkItems)},
		WorklogObservations: worklogObservations,
	}, nil
}

func cloneJiraSprintRows(rows []jiraSprintRow) []jiraSprintRow {
	result := make([]jiraSprintRow, len(rows))
	copy(result, rows)
	return result
}

// collectJiraAtlassianIssues used to page GET /rest/api/3/search by
// startAt/total. Atlassian retired that endpoint outright (410 Gone --
// CHAOS-4585); the replacement, /rest/api/3/search/jql, pages by cursor
// (nextPageToken/isLast) instead, so the request builder and the response
// parser had to change together, not incrementally (a startAt-shaped request
// against the new path 404s, and a total-based stop condition against a
// response that no longer carries `total` never terminates). Rather than
// keep two Jira issue-search implementations that could drift again the same
// way this one drifted from Python's, this now delegates to
// collectJiraWorkItemIssues (jira_work_items_route.go), which already
// targets /search/jql with cursor paging and is the one this repo's live
// proof confirmed against real Jira (org 70d529e0, project SUP) -- see
// CHAOS-4585. expandChangelog=false: this route's own Collect loop fetches
// the changelogs in bulk (collectJiraAtlassianChangelogs) and
// overwrites issue["changelog"] with it, so an inlined changelog from the
// search response would be wasted bytes the caller never reads -- and could
// trip jiraFetchObject's 2MiB per-object cap on a history-heavy page,
// failing an otherwise-healthy sync (caught in codex review).
func collectJiraAtlassianIssues(ctx context.Context, client *providerfoundation.HTTPClient, jql string, maxPages, maxRows, perPage int, inWindow func(map[string]any) bool) ([]map[string]any, int, error) {
	return collectJiraWorkItemIssues(ctx, client, jql, maxPages, maxRows, perPage, false, inWindow)
}

// collectJiraAtlassianChangelogs reads the full changelog of every issue with
// POST /rest/api/3/changelog/bulkfetch: at most jiraAtlassianBulkChangelogIssues
// issues per request, paged by nextPageToken. The endpoint sorts by changelog
// date then issue id, so one issue's histories can span pages and an issueId
// can repeat across pages; histories are merged per issue id in arrival order
// (oldest first, the order of the per-issue endpoint). An issue with no entry
// after the last page has an empty history; a missing page, a repeated token
// or an unknown issueId is an error. The result is keyed by issue id.
// maxResults bounds history entries, not bytes: a page the object cap refuses
// restarts that chunk at half the page size, down to one entry. The page cap
// is maxPages per issue of the chunk, the budget the per-issue route had.
func collectJiraAtlassianChangelogs(ctx context.Context, client *providerfoundation.HTTPClient, issues []map[string]any, maxPages int) (map[string][]any, int, error) {
	result := make(map[string][]any, len(issues))
	ids := make([]string, 0, len(issues))
	for _, issue := range issues {
		id := strings.TrimSpace(stringFrom(issue["id"]))
		if id == "" {
			return nil, 0, providerfoundation.ErrNormalizationInvalid
		}
		if _, dup := result[id]; dup {
			continue
		}
		result[id] = []any{}
		ids = append(ids, id)
	}
	totalPages := 0
	for start := 0; start < len(ids); start += jiraAtlassianBulkChangelogIssues {
		chunk := ids[start:min(start+jiraAtlassianBulkChangelogIssues, len(ids))]
		perPage := jiraAtlassianBulkChangelogPerPage
		for {
			histories, pages, err := collectJiraAtlassianChangelogChunk(ctx, client, chunk, maxPages, perPage)
			totalPages += pages
			var providerErr *providerfoundation.ProviderError
			if err != nil && perPage > 1 && errors.As(err, &providerErr) && providerErr.Reason == providerfoundation.ReasonBodyTooLarge {
				perPage /= 2
				continue
			}
			if err != nil {
				return nil, totalPages, err
			}
			for id, values := range histories {
				result[id] = values
			}
			break
		}
	}
	return result, totalPages, nil
}

func collectJiraAtlassianChangelogChunk(ctx context.Context, client *providerfoundation.HTTPClient, chunk []string, maxPages, perPage int) (map[string][]any, int, error) {
	histories := make(map[string][]any, len(chunk))
	for _, id := range chunk {
		histories[id] = []any{}
	}
	token := ""
	seenTokens := make(map[string]struct{})
	pageCap := maxPages * len(chunk)
	for pages := 0; ; pages++ {
		if pages >= pageCap {
			return nil, pages, ErrPaginationCapExceeded
		}
		request := map[string]any{"issueIdsOrKeys": chunk, "maxResults": perPage}
		if token != "" {
			request["nextPageToken"] = token
		}
		body, err := json.Marshal(request)
		if err != nil {
			return nil, pages, providerfoundation.ErrNormalizationInvalid
		}
		var page struct {
			IssueChangeLogs []struct {
				IssueID         string            `json:"issueId"`
				ChangeHistories []json.RawMessage `json:"changeHistories"`
			} `json:"issueChangeLogs"`
			NextPageToken *string `json:"nextPageToken"`
		}
		if err := jiraFetchObject(ctx, client, http.MethodPost, jiraChangelogBulkRoute, "/rest/api/3/changelog/bulkfetch", bytes.NewReader(body), &page); err != nil {
			return nil, pages + 1, err
		}
		if page.IssueChangeLogs == nil {
			return nil, pages + 1, providerfoundation.ErrNormalizationInvalid
		}
		for _, entry := range page.IssueChangeLogs {
			if _, ok := histories[entry.IssueID]; !ok || entry.ChangeHistories == nil {
				return nil, pages + 1, providerfoundation.ErrNormalizationInvalid
			}
			for _, raw := range entry.ChangeHistories {
				var value any
				if err := decodeJiraJSON(raw, &value); err != nil {
					return nil, pages + 1, providerfoundation.RouteFailure(jiraChangelogBulkRoute, providerfoundation.ReasonBodyDecode, err)
				}
				histories[entry.IssueID] = append(histories[entry.IssueID], value)
			}
		}
		if page.NextPageToken == nil || *page.NextPageToken == "" {
			return histories, pages + 1, nil
		}
		if _, dup := seenTokens[*page.NextPageToken]; dup {
			return nil, pages + 1, ErrPaginationCapExceeded
		}
		seenTokens[*page.NextPageToken] = struct{}{}
		token = *page.NextPageToken
	}
}

func normalizeJiraWorklog(claim Claim, workItemID string, raw map[string]any, resolveIdentity jiraIdentityResolver, normalizedAt time.Time) (jiraWorklogRow, error) {
	if claim.Validate() != nil || claim.Provider != "jira" || workItemID == "" || normalizedAt.IsZero() {
		return jiraWorklogRow{}, ErrInvalidConfiguration
	}
	id := stringFrom(firstJiraValue(raw, "id", "worklogId"))
	started, created, updated := jiraTime(firstJiraValue(raw, "started", "startDate")), jiraTime(raw["created"]), jiraTime(raw["updated"])
	if id == "" || started == nil {
		return jiraWorklogRow{}, providerfoundation.ErrNormalizationInvalid
	}
	if created == nil {
		created = started
	}
	if updated == nil {
		updated = created
	}
	seconds := int64(0)
	value := firstJiraValue(raw, "timeSpentSeconds", "timeInSeconds")
	if nested, ok := jiraMapValue(raw["timeSpent"]); ok {
		value = firstJiraValue(nested, "timeInSeconds", "seconds")
	}
	switch number := value.(type) {
	case json.Number:
		parsed, err := strconv.ParseInt(string(number), 10, 64)
		if err != nil || parsed < 0 {
			return jiraWorklogRow{}, providerfoundation.ErrNormalizationInvalid
		}
		seconds = parsed
	case float64:
		if number < 0 || number != float64(int64(number)) {
			return jiraWorklogRow{}, providerfoundation.ErrNormalizationInvalid
		}
		seconds = int64(number)
	case int64:
		if number < 0 {
			return jiraWorklogRow{}, providerfoundation.ErrNormalizationInvalid
		}
		seconds = number
	case int:
		if number < 0 {
			return jiraWorklogRow{}, providerfoundation.ErrNormalizationInvalid
		}
		seconds = int64(number)
	default:
		return jiraWorklogRow{}, providerfoundation.ErrNormalizationInvalid
	}
	author := (*string)(nil)
	if value := raw["author"]; value != nil {
		if resolved := jiraResolveMapUser(value, resolveIdentity); resolved != "" && resolved != "unknown" {
			author = &resolved
		}
	}
	return jiraWorklogRow{WorkItemID: workItemID, Provider: "jira", WorklogID: id, Author: author, StartedAt: started.UTC(), TimeSpentSeconds: seconds, CreatedAt: created.UTC(), UpdatedAt: updated.UTC(), LastSynced: normalizedAt.UTC(), OrgID: claim.OrgID}, nil
}

func firstJiraValue(values map[string]any, names ...string) any {
	for _, name := range names {
		if value, ok := values[name]; ok {
			return value
		}
	}
	return nil
}

type jiraAtlassianBoard struct{ ID int64 }

func collectJiraBoards(ctx context.Context, client *providerfoundation.HTTPClient, maxPages, perPage int) ([]jiraAtlassianBoard, int, error) {
	boards := make([]jiraAtlassianBoard, 0)
	start, requests := 0, 0
	seen := make(map[int]struct{})
	for pages := 0; ; pages++ {
		if pages >= maxPages {
			return nil, requests, ErrPaginationCapExceeded
		}
		if _, ok := seen[start]; ok {
			return nil, requests, ErrPaginationCapExceeded
		}
		seen[start] = struct{}{}
		query := url.Values{"startAt": {strconv.Itoa(start)}, "maxResults": {strconv.Itoa(perPage)}}
		var page struct {
			Values []struct {
				ID json.Number `json:"id"`
			} `json:"values"`
			IsLast *bool `json:"isLast"`
		}
		if err := jiraFetchObject(ctx, client, http.MethodGet, "/rest/agile/1.0/board", "/rest/agile/1.0/board?"+query.Encode(), nil, &page); err != nil {
			return nil, requests + 1, err
		}
		requests++
		for _, value := range page.Values {
			id, err := strconv.ParseInt(string(value.ID), 10, 64)
			if err != nil || id <= 0 {
				return nil, requests, providerfoundation.ErrNormalizationInvalid
			}
			boards = append(boards, jiraAtlassianBoard{ID: id})
		}
		if (page.IsLast != nil && *page.IsLast) || len(page.Values) < perPage {
			return boards, requests, nil
		}
		if len(page.Values) == 0 {
			return nil, requests, ErrPaginationCapExceeded
		}
		start += len(page.Values)
	}
}

func collectJiraBoardSprints(ctx context.Context, client *providerfoundation.HTTPClient, boardID int64, maxPages, perPage int) ([]map[string]any, int, error) {
	if boardID <= 0 {
		return nil, 0, providerfoundation.ErrNormalizationInvalid
	}
	sprints := make([]map[string]any, 0)
	start, requests := 0, 0
	seen := make(map[int]struct{})
	for pages := 0; ; pages++ {
		if pages >= maxPages {
			return nil, requests, ErrPaginationCapExceeded
		}
		if _, ok := seen[start]; ok {
			return nil, requests, ErrPaginationCapExceeded
		}
		seen[start] = struct{}{}
		query := url.Values{"startAt": {strconv.Itoa(start)}, "maxResults": {strconv.Itoa(perPage)}}
		var page struct {
			Values []json.RawMessage `json:"values"`
			IsLast *bool             `json:"isLast"`
		}
		if err := jiraFetchObject(ctx, client, http.MethodGet, jiraBoardSprintRoute, "/rest/agile/1.0/board/"+strconv.FormatInt(boardID, 10)+"/sprint?"+query.Encode(), nil, &page); err != nil {
			return nil, requests + 1, err
		}
		requests++
		if page.Values == nil {
			return nil, requests, providerfoundation.ErrNormalizationInvalid
		}
		for _, raw := range page.Values {
			var value map[string]any
			if err := decodeJiraJSON(raw, &value); err != nil {
				return nil, requests, providerfoundation.RouteFailure(jiraBoardSprintRoute, providerfoundation.ReasonBodyDecode, err)
			}
			sprints = append(sprints, value)
		}
		if (page.IsLast != nil && *page.IsLast) || len(page.Values) < perPage {
			return sprints, requests, nil
		}
		if len(page.Values) == 0 {
			return nil, requests, ErrPaginationCapExceeded
		}
		start += len(page.Values)
	}
}

func collectJiraAtlassianWorklogs(ctx context.Context, client, graphqlClient *providerfoundation.HTTPClient, issueKey string, graphql bool, maxPages int, cloudID string) ([]map[string]any, int, JiraWorklogFetchObservation, error) {
	observation := JiraWorklogFetchObservation{IssueKey: issueKey}
	graphqlRequests := 0
	if graphql && strings.TrimSpace(cloudID) != "" {
		observation.GraphQLAttempted = true
		if values, requests, err := collectJiraGraphQLWorklogs(budgetAccount(ctx, "jira_gql_enrichment"), graphqlClient, issueKey, maxPages, cloudID); err == nil {
			observation.GraphQLRequests = requests
			observation.GraphQLSucceeded = true
			return values, requests, observation, nil
		} else {
			graphqlRequests = requests
			observation.GraphQLRequests = requests
			observation.RESTFallbackUsed = true
		}
	}
	values := make([]map[string]any, 0)
	start, requests := 0, 0
	seen := make(map[int]struct{})
	for pages := 0; ; pages++ {
		if pages >= maxPages {
			return nil, graphqlRequests + requests, observation, ErrPaginationCapExceeded
		}
		if _, ok := seen[start]; ok {
			return nil, graphqlRequests + requests, observation, ErrPaginationCapExceeded
		}
		seen[start] = struct{}{}
		query := url.Values{"startAt": {strconv.Itoa(start)}, "maxResults": {strconv.Itoa(jiraAtlassianWorklogPerPage)}}
		var page struct {
			Worklogs []json.RawMessage `json:"worklogs"`
			Total    *int              `json:"total"`
		}
		if err := jiraFetchObject(budgetAccount(ctx, "jira_worklogs"), client, http.MethodGet, jiraIssueWorklogRoute, "/rest/api/3/issue/"+url.PathEscape(issueKey)+"/worklog?"+query.Encode(), nil, &page); err != nil {
			observation.RESTRequests = requests + 1
			return nil, graphqlRequests + requests + 1, observation, err
		}
		requests++
		observation.RESTRequests = requests
		if page.Worklogs == nil {
			return nil, graphqlRequests + requests, observation, providerfoundation.ErrNormalizationInvalid
		}
		for _, raw := range page.Worklogs {
			var value map[string]any
			if err := decodeJiraJSON(raw, &value); err != nil {
				return nil, graphqlRequests + requests, observation, providerfoundation.RouteFailure(jiraIssueWorklogRoute, providerfoundation.ReasonBodyDecode, err)
			}
			values = append(values, value)
		}
		if page.Total != nil && start+len(page.Worklogs) >= *page.Total {
			return values, graphqlRequests + requests, observation, nil
		}
		if page.Total == nil && len(page.Worklogs) < jiraAtlassianWorklogPerPage {
			return values, graphqlRequests + requests, observation, nil
		}
		if len(page.Worklogs) == 0 {
			return nil, graphqlRequests + requests, observation, ErrPaginationCapExceeded
		}
		start += len(page.Worklogs)
	}
}

const jiraAtlassianWorklogQuery = `query JiraIssueWorklogsPage($cloudId: ID!, $key: String!, $first: Int!, $after: String) { issue: issueByKey(key: $key, cloudId: $cloudId) { worklogs(first: $first, after: $after) { pageInfo { hasNextPage endCursor } edges { cursor node { worklogId author { accountId name } timeSpent { timeInSeconds } created updated startDate } } } } }`

func collectJiraGraphQLWorklogs(ctx context.Context, client *providerfoundation.HTTPClient, issueKey string, maxPages int, cloudID string) ([]map[string]any, int, error) {
	values := make([]map[string]any, 0)
	after := ""
	seen := make(map[string]struct{})
	requests := 0
	for pages := 0; ; pages++ {
		if pages >= maxPages {
			return nil, requests, ErrPaginationCapExceeded
		}
		if _, ok := seen[after]; ok {
			return nil, requests, ErrPaginationCapExceeded
		}
		seen[after] = struct{}{}
		body, err := json.Marshal(map[string]any{"query": jiraAtlassianWorklogQuery, "variables": map[string]any{"cloudId": cloudID, "key": issueKey, "first": jiraAtlassianWorklogPerPage, "after": nilIfEmpty(after)}})
		if err != nil {
			return nil, requests, err
		}
		response, err := client.DoRoute(ctx, http.MethodPost, graphQLRoute, "/graphql", bytes.NewReader(body))
		requests++
		if err != nil {
			return nil, requests, err
		}
		if response.StatusCode != http.StatusOK {
			_ = response.Body.Close()
			return nil, requests, providerfoundation.ResponseInvalid(response, providerfoundation.ReasonStatus)
		}
		raw, err := providerfoundation.ReadResponseBody(response, nativeMaxObjectBytes)
		_ = response.Body.Close()
		if err != nil {
			return nil, requests, err
		}
		if len(raw) > nativeMaxObjectBytes {
			return nil, requests, providerfoundation.ResponseInvalid(response, providerfoundation.ReasonBodyTooLarge)
		}
		var payload struct {
			Data struct {
				Issue struct {
					Worklogs struct {
						Edges []struct {
							Node map[string]any `json:"node"`
						} `json:"edges"`
						PageInfo struct {
							HasNextPage bool   `json:"hasNextPage"`
							EndCursor   string `json:"endCursor"`
						} `json:"pageInfo"`
					} `json:"worklogs"`
				} `json:"issue"`
			} `json:"data"`
			Errors []any `json:"errors"`
		}
		decodeErr := decodeJiraJSON(raw, &payload)
		if decodeErr == nil && len(payload.Errors) > 0 {
			return nil, requests, providerfoundation.ResponseGraphQL(response, providerfoundation.ErrNormalizationInvalid)
		}
		if decodeErr != nil || payload.Data.Issue.Worklogs.Edges == nil {
			return nil, requests, providerfoundation.ResponseInvalid(response, providerfoundation.ReasonBodyDecode)
		}
		for _, edge := range payload.Data.Issue.Worklogs.Edges {
			if edge.Node == nil {
				return nil, requests, providerfoundation.ResponseShape(response, providerfoundation.ErrNormalizationInvalid)
			}
			values = append(values, edge.Node)
		}
		info := payload.Data.Issue.Worklogs.PageInfo
		if !info.HasNextPage {
			return values, requests, nil
		}
		if info.EndCursor == "" {
			return nil, requests, providerfoundation.ResponseShape(response, providerfoundation.ErrNormalizationInvalid)
		}
		after = info.EndCursor
	}
}

func nilIfEmpty(value string) any {
	if value == "" {
		return nil
	}
	return value
}

// recordJiraDevStatusTypeOutcome counts and logs one application type's dev-status result for one issue (CHAOS-8526), so a
// type whose application-type value is wrong shows as gitlab_empty / gitlab_dev_status_unavailable, not as a silent zero.
func recordJiraDevStatusTypeOutcome(client *providerfoundation.HTTPClient, claim Claim, issue string, outcome jiraDevStatusTypeOutcome) {
	client.Metrics.RecordJiraDevStatus(strings.ToLower(outcome.ApplicationType) + "_" + outcome.Outcome)
	if outcome.Err != nil {
		errorClass, errorType := logging.ErrorClass(outcome.Err), logging.ErrorType(outcome.Err) // never the error text (CHAOS-7933)
		slog.Warn("providersync.jira.dev_status_type_failed",
			"org_id", claim.OrgID, "unit_id", claim.ID, "issue", logging.ProviderText(issue), "application_type", outcome.ApplicationType,
			"outcome", outcome.Outcome, "pull_requests", outcome.PullRequests, "error_class", errorClass, "error_type", errorType)
		return
	}
	slog.Info("providersync.jira.dev_status_type",
		"org_id", claim.OrgID, "unit_id", claim.ID, "issue", logging.ProviderText(issue), "application_type", outcome.ApplicationType,
		"outcome", outcome.Outcome, "pull_requests", outcome.PullRequests)
}
