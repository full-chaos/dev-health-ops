package providersync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

// gitHubDeploymentCountingDoer observes actual wire attempts, including
// transport failures and retries the wrapped HTTPClient makes internally --
// unlike a decoded-page tally, it increments once per Doer.Do call
// regardless of whether that call ever produced a usable response.
type gitHubDeploymentCountingDoer struct {
	delegate providerfoundation.HTTPDoer
	attempts *int
}

func (doer gitHubDeploymentCountingDoer) Do(request *http.Request) (*http.Response, error) {
	*doer.attempts++
	return doer.delegate.Do(request)
}

const defaultGitHubDeploymentsMax = 1_000

// maxDeploymentStatusPages bounds the per-deployment statuses lookup the
// same way the existing per-SHA pull-request lookup already bounds itself
// (one deployment, one best-effort enrichment call) -- 100 statuses per page
// at up to 3 pages covers every real deployment's status history without an
// unbounded per-deployment request budget.
const maxDeploymentStatusPages = 3

// maxStatusRateLimitExhaustions is the unit's budget of statuses lookups that
// may exhaust their retry budget on a rate-limited response before the rest of
// the unit's lookups are skipped (CHAOS-9678). Every exhausted lookup pays the
// full backoff, so the budget is small; but one exhausted lookup no longer
// leaves every later deployment of the unit without a status, as it did when
// the first exhaustion stopped them all.
const maxStatusRateLimitExhaustions = 3

// githubDeploymentsListPageBudget is the page cap request_plan.go's
// github/deployments base term assumes for BOTH the releases and the
// deployments-list fetch: Collect (below) derives its own `pages` value from
// `maxDeployments` the same way, `pages := (maxDeployments + nativePerPage -
// 1) / nativePerPage`, and passes that SAME pages value as MaxPages to both
// fetchGitHubDeploymentsPage calls -- so at the domain this term is scoped
// to (handler.MaxDeployments left at its zero value, i.e.
// defaultGitHubDeploymentsMax), this is the true worst case either list
// fetch can cost, not an estimate independent of the loop's own cap. A
// handler constructed with a larger MaxDeployments override raises the
// route's own real pages value past this constant -- the base term does not
// see that override (ProviderRequestPlan takes no MaxDeployments parameter)
// and under-reserves outside this stated domain; see
// TestGitHubDeploymentsOutsideStatedDomainOvershootsWithNoReconciliation.
const githubDeploymentsListPageBudget = (defaultGitHubDeploymentsMax + nativePerPage - 1) / nativePerPage

// githubDeploymentTerminalStates are the states that represent THIS
// deployment's own pipeline actually finishing (docs.github.com/en/rest/
// deployments/statuses, "state" enum): success, failure, error. "inactive"
// and "pending"/"queued"/"in_progress" are deliberately excluded --
// "inactive" fires when a NEWER deployment on the same environment
// supersedes this one, an environment-lifecycle event unrelated to when
// THIS deployment's own work concluded; including it would let a later
// supersession retroactively push finished_at past the real completion a
// success/failure/error entry already recorded.
var githubDeploymentTerminalStates = map[string]struct{}{
	"success": {},
	"failure": {},
	"error":   {},
}

// deploymentRow mirrors Python's build_deployment -> insert_deployments boundary.
type deploymentRow struct {
	RepoID               string     `json:"repo_id"`
	DeploymentID         string     `json:"deployment_id"`
	Status               *string    `json:"status"`
	Environment          *string    `json:"environment"`
	StartedAt            *time.Time `json:"started_at"`
	FinishedAt           *time.Time `json:"finished_at"`
	DeployedAt           *time.Time `json:"deployed_at"`
	MergedAt             *time.Time `json:"merged_at"`
	PullRequestNumber    *int       `json:"pull_request_number"`
	PullRequestTier      string     `json:"pull_request_tier,omitempty"`
	CommitSHA            string     `json:"commit_sha,omitempty"`
	ReleaseRef           string     `json:"release_ref"`
	ReleaseRefConfidence float64    `json:"release_ref_confidence"`
	OrgID                string     `json:"org_id"`
	LastSynced           time.Time  `json:"last_synced"`
	// LifecycleLookupFailed is writer-internal signaling, never an INSERT
	// column: true exactly when this row's StartedAt/FinishedAt are nil
	// because the statuses lookup FAILED or was skipped by the rate-limit
	// path this pass, as opposed to a successful lookup that honestly
	// found no signal. deploymentsContract (stored_version.go) reads this to
	// decide whether the lifecycle columns are unstated, so the held values
	// are kept.
	LifecycleLookupFailed bool `json:"lifecycle_lookup_failed,omitempty"`
	// PullRequestLookupFailed is writer-internal signaling of the same
	// kind: true exactly when MergedAt/PullRequestNumber are nil because
	// the per-SHA pull request lookup FAILED this pass; deploymentsContract
	// then keeps the held pair.
	PullRequestLookupFailed bool `json:"pull_request_lookup_failed,omitempty"`
}

type gitHubDeploymentPayload struct {
	ID          json.Number    `json:"id"`
	State       any            `json:"state"`
	Status      any            `json:"status"`
	Environment any            `json:"environment"`
	CreatedAt   *string        `json:"created_at"`
	SHA         *string        `json:"sha"`
	Ref         any            `json:"ref"`
	Tag         any            `json:"tag"`
	TagName     any            `json:"tag_name"`
	Payload     map[string]any `json:"payload"`
}

type gitHubReleasePayload struct {
	TagName any `json:"tag_name"`
}
type gitHubPullPayload struct {
	Number         any     `json:"number"`
	MergedAt       *string `json:"merged_at"`
	MergeCommitSHA any     `json:"merge_commit_sha"`
}

// gitHubDeploymentStatusPayload mirrors one entry of GitHub's "List
// deployment statuses" response (docs.github.com/en/rest/deployments/
// statuses): only the two fields deploymentLifecycleFromStatuses reads.
type gitHubDeploymentStatusPayload struct {
	State     any     `json:"state"`
	CreatedAt *string `json:"created_at"`
}

// GitHubDeploymentsRouteHandler mirrors _fetch_github_deployments_async. It
// owns only deployments, including Python's release and PR enrichment.
type GitHubDeploymentsRouteHandler struct {
	MaxDeployments int
	RepoIdentity   GitLabRepoIdentityReader
}

func (handler GitHubDeploymentsRouteHandler) Collect(
	ctx context.Context,
	claim Claim,
	_ providerfoundation.Credential,
	client *providerfoundation.HTTPClient,
	normalizedAt time.Time,
) (CompleteRouteBatch, error) {
	if ctx == nil || claim.Validate() != nil || claim.Provider != "github" ||
		claim.Dataset != "deployments" || client == nil || client.Provider != "github" ||
		client.BaseURL == nil || normalizedAt.IsZero() {
		return CompleteRouteBatch{}, ErrInvalidConfiguration
	}
	normalizedAt = normalizedAt.UTC().Truncate(time.Millisecond)
	owner, repository, err := splitGitHubRepository(claim.SourceExternalID)
	if err != nil {
		return CompleteRouteBatch{}, err
	}
	requests := 0
	counted := *client
	counted.Doer = gitHubDeploymentCountingDoer{delegate: client.Doer, attempts: &requests}
	root := providerRelativePath(&counted, "repos", owner, repository)
	var repoPayload gitHubRepositoryPayload
	if err := fetchObjectRoute(ctx, &counted, githubRepoRoute, root, &repoPayload); err != nil {
		return CompleteRouteBatch{}, err
	}
	repoID, err := resolveGitHubRepoID(ctx, handler.RepoIdentity, claim, repoPayload)
	if err != nil {
		return CompleteRouteBatch{}, err
	}
	maxDeployments := handler.MaxDeployments
	if maxDeployments == 0 {
		maxDeployments = defaultGitHubDeploymentsMax
	}
	if maxDeployments < 1 {
		return CompleteRouteBatch{}, ErrInvalidConfiguration
	}
	pages := (maxDeployments + nativePerPage - 1) / nativePerPage
	releases, releasePages, _, err := fetchGitHubDeploymentsPage[gitHubReleasePayload](ctx, &counted, githubReleasesRoute, root+"/releases", pages)
	if err != nil {
		// Python treats release enrichment as best effort, but only an absent
		// source is served empty; a rate limit or a failure defers the unit.
		if serveErr := serveLookupFailure(ctx, client, claim, "releases", err); serveErr != nil {
			return CompleteRouteBatch{}, serveErr
		}
		releases, releasePages = nil, 0
	}
	deployments, deploymentPages, _, err := fetchGitHubDeploymentsPage[gitHubDeploymentPayload](ctx, &counted, githubDeploymentsRoute, root+"/deployments", pages)
	if err != nil {
		// Python logs and returns the successful empty batch for this optional collection:
		// only when the provider says the collection is absent. Any other failure
		// returns, so the window is read again instead of acknowledged empty.
		if serveErr := serveLookupFailure(ctx, client, claim, "deployments", err); serveErr != nil {
			return CompleteRouteBatch{}, serveErr
		}
		effect, effectErr := effectBatchFromValues("deployments", EffectReadbackRequired, []deploymentRow{})
		if effectErr != nil {
			return CompleteRouteBatch{}, effectErr
		}
		return CompleteRouteBatch{Effects: []EffectBatch{effect}, Result: map[string]any{"deployments_synced": 0, "repo": repoPayload.FullName}, Watermark: claim.BeforeAt, Evidence: FetchEvidence{Provider: claim.Provider, Dataset: claim.Dataset, Requests: requests, Pages: releasePages, Records: 0}}, nil
	}
	if len(deployments) > maxDeployments {
		deployments = deployments[:maxDeployments]
	}
	rows := make([]deploymentRow, 0, len(deployments))
	statusRateLimitExhaustions := 0
	statusLookupsSkippedForRateLimit := 0
	var outcomes deploymentStatusLookupOutcomes
	enrichmentPages := 0
	nonFiniteConfidence := 0
	for _, deployment := range deployments {
		row, include, nonFinite := normalizeGitHubDeployment(claim, repoID, deployment, releases, normalizedAt)
		if !include || deploymentOutsideWindow(row.DeployedAt, claim) {
			continue
		}
		if deployment.SHA != nil && strings.TrimSpace(*deployment.SHA) != "" {
			pulls, pullPages, _, pullErr := fetchGitHubDeploymentsPage[gitHubPullPayload](ctx, &counted, githubCommitPullsRoute, root+"/commits/"+url.PathEscape(*deployment.SHA)+"/pulls", 1)
			enrichmentPages += pullPages
			if pullErr != nil {
				// A lookup that failed (rate limited, deadline, 5xx, transport, an answered 401) stops the unit, as a
				// failed releases or deployments read does: the window is read again. Another answered 4xx keeps the
				// deployment unattributed.
				if verdict, _ := classifyLookupFailure(pullErr, nil); verdict == lookupFails {
					return CompleteRouteBatch{}, pullErr
				}
				slog.Warn("github_deployments.pull_request_lookup_failed", logging.ProviderIDAttr("deployment_id", row.DeploymentID), "cause", pullErr.Error())
				row.PullRequestLookupFailed = true
			} else {
				row.PullRequestNumber, row.MergedAt, row.PullRequestTier = chooseDeploymentPullRequest(pulls, *deployment.SHA)
			}
		}
		switch {
		case statusRateLimitExhaustions >= maxStatusRateLimitExhaustions:
			// The statuses endpoint already exhausted its retry budget
			// maxStatusRateLimitExhaustions times in this unit -- each further
			// call would pay the same full backoff again for a deployment
			// count that can run to maxDeployments. Skip the remaining
			// lookups outright rather than multiply that cost; the summary
			// line below reports how many were skipped this way.
			statusLookupsSkippedForRateLimit++
			outcomes.Skipped++
			row.LifecycleLookupFailed = true
		default:
			statuses, statusPages, statusesTruncated, statusErr := fetchGitHubDeploymentsPage[gitHubDeploymentStatusPayload](ctx, &counted, githubStatusesRoute, root+"/deployments/"+stringValue(deployment.ID)+"/statuses", maxDeploymentStatusPages)
			enrichmentPages += statusPages
			switch {
			case statusErr != nil:
				slog.Warn("github_deployments.status_lookup_failed", logging.ProviderIDAttr("deployment_id", row.DeploymentID), "cause", statusErr.Error())
				row.LifecycleLookupFailed = true
				outcomes.Failed++
				if isRateLimitExhausted(statusErr) {
					statusRateLimitExhaustions++
				}
			case len(statuses) == 0:
				outcomes.Empty++
				slog.Warn("github_deployments.status_lookup_empty", logging.ProviderIDAttr("deployment_id", row.DeploymentID), "cause", "no deployment statuses returned")
			default:
				row.StartedAt, row.FinishedAt = deploymentLifecycleFromStatuses(statuses)
				row.Status = deploymentLatestStatus(statuses)
				if row.Status != nil {
					outcomes.Stored++
				} else {
					outcomes.Empty++
				}
				if statusesTruncated {
					// The provider had more status pages than
					// maxDeploymentStatusPages fetched -- an earlier
					// in_progress entry (or a later terminal one) may exist
					// past the budget, so the derived value above is
					// honest but possibly not the true earliest/latest.
					slog.Warn("github_deployments.status_lookup_truncated", logging.ProviderIDAttr("deployment_id", row.DeploymentID), "cause", "statuses page budget exhausted before the provider ran out of pages")
				}
			}
		}
		rows = append(rows, row)
		if nonFinite {
			nonFiniteConfidence++
		}
	}
	recordNonFiniteReleaseRefConfidence(client, claim, repoPayload.FullName, nonFiniteConfidence)
	if statusLookupsSkippedForRateLimit > 0 {
		slog.Warn("github_deployments.status_lookup_rate_limited_skip", "count", statusLookupsSkippedForRateLimit, "cause", "statuses lookup rate limited; remaining deployments in this sync unit skipped")
	}
	logDeploymentPullRequestTiers(claim, rows)
	outcomes.log(claim, len(rows))
	effect, err := effectBatchFromValues("deployments", EffectReadbackRequired, rows)
	if err != nil {
		return CompleteRouteBatch{}, err
	}
	return CompleteRouteBatch{Effects: []EffectBatch{effect}, Result: map[string]any{"deployments_synced": len(rows), "repo": repoPayload.FullName}, Watermark: claim.BeforeAt, Evidence: FetchEvidence{Provider: claim.Provider, Dataset: claim.Dataset, Requests: requests, Pages: releasePages + deploymentPages + enrichmentPages, Records: len(rows)}}, nil
}

// deploymentStatusLookupOutcomes counts what the statuses lookups of one unit
// did (CHAOS-9678), so a status that stays empty can be told apart by its
// cause: Stored (a status was stored), Empty (the lookup succeeded and the
// deployment has no status), Failed (the lookup failed) and Skipped (not tried:
// the unit's rate-limit budget was spent).
type deploymentStatusLookupOutcomes struct {
	Stored, Empty, Failed, Skipped int
}

const deploymentStatusLookupsEvent = "github_deployments.status_lookups"

func (outcomes deploymentStatusLookupOutcomes) log(claim Claim, rows int) {
	slog.Info(deploymentStatusLookupsEvent,
		"org_id", claim.OrgID, "unit_id", claim.ID, "rows", rows,
		"stored", outcomes.Stored, "empty", outcomes.Empty, "failed", outcomes.Failed,
		"skipped", outcomes.Skipped)
}

// fetchGitHubDeploymentsPage's fourth return value reports whether the
// provider had more pages than maxPages allowed to fetch (page.
// PageBudgetExhausted) -- the releases and deployments-list callers don't
// need it and discard it with `_`; the statuses lookup uses it to tell an
// honestly-derived-but-possibly-incomplete lifecycle timestamp from a
// complete one. Its second return value (decoded page count) is folded into
// every caller's own Pages total; Requests instead comes from the shared
// gitHubDeploymentCountingDoer wrapping every call this unit makes, so a
// failed or retried wire attempt (including one that never decoded a page)
// is never dropped from the count.
func fetchGitHubDeploymentsPage[T any](ctx context.Context, client *providerfoundation.HTTPClient, route, path string, maxPages int) ([]T, int, bool, error) {
	page, err := providerfoundation.CollectGitHubLinkPages(ctx, client, providerfoundation.GitHubPageOptions{Path: path, Route: route, Query: url.Values{"per_page": {"100"}}, MaxPages: maxPages})
	if err != nil {
		return nil, 0, false, err
	}
	items := make([]T, 0, len(page.Items))
	for _, raw := range page.Items {
		item, err := decodeGitHubDeploymentsItem[T](raw)
		if err != nil {
			return nil, 0, false, providerfoundation.RouteFailure(route, providerfoundation.ReasonBodyDecode, err)
		}
		items = append(items, item)
	}
	return items, page.Pages, page.PageBudgetExhausted, nil
}

// normalizeGitHubDeployment's own Status candidates (deployment.State,
// deployment.Status) always resolve nil against GitHub's real List
// Deployments response (docs.github.com/en/rest/deployments/deployments):
// that endpoint carries no state/status field on the deployment object
// itself, only a statuses_url -- deploymentLatestStatus, read from the
// separate statuses sub-resource in the Collect loop below, is the only
// source that ever sets a real Status for a GitHub row. This list-level
// read is kept, harmlessly, because it is always overwritten once that
// lookup succeeds, and because it is what this package's own oracle
// parity harness (testdata/oracle_pairs/github_deployments_row.py) relies
// on to match the Python oracle's identical read of its own synthetic
// fixture -- neither side's fixture supplies a statuses history, so both
// read the (equally synthetic) list-level field instead.
func normalizeGitHubDeployment(claim Claim, repoID string, deployment gitHubDeploymentPayload, releases []gitHubReleasePayload, normalizedAt time.Time) (deploymentRow, bool, bool) {
	deployedAt := parseGitHubWorkflowTime(deployment.CreatedAt)
	if deployedAt == nil {
		return deploymentRow{}, false, false
	}
	releaseRef, confidence, nonFinite := deploymentReleaseRef(deployment, releases)
	return deploymentRow{RepoID: repoID, DeploymentID: stringValue(deployment.ID), Status: optionalString(deployment.State, deployment.Status), Environment: optionalString(deployment.Environment), DeployedAt: deployedAt, CommitSHA: deploymentCommitSHA(deployment.SHA), ReleaseRef: releaseRef, ReleaseRefConfidence: confidence, OrgID: claim.OrgID, LastSynced: normalizedAt}, true, nonFinite
}

// deploymentLifecycleFromStatuses derives started_at/finished_at from a
// deployment's status history (docs.github.com/en/rest/deployments/
// statuses). It compares every entry's own created_at rather than relying
// on response order, so a second page or a reversed-order response yields
// the same result: started_at is the earliest "in_progress" entry (the
// first signal that work actually began, distinct from the deployment's
// own creation instant); finished_at is the latest entry in
// githubDeploymentTerminalStates. Either stays nil when no matching entry
// is found -- never a value copied from another column.
func deploymentLifecycleFromStatuses(statuses []gitHubDeploymentStatusPayload) (startedAt, finishedAt *time.Time) {
	for _, status := range statuses {
		at := parseGitHubWorkflowTime(status.CreatedAt)
		if at == nil {
			continue
		}
		state := strings.ToLower(strings.TrimSpace(stringValue(status.State)))
		if state == "in_progress" && (startedAt == nil || at.Before(*startedAt)) {
			startedAt = at
		}
		if _, terminal := githubDeploymentTerminalStates[state]; terminal && (finishedAt == nil || at.After(*finishedAt)) {
			finishedAt = at
		}
	}
	return startedAt, finishedAt
}

// deploymentLatestStatus derives the deployment's own current status from
// the same status history deploymentLifecycleFromStatuses reads --
// GitHub's List Deployments response (docs.github.com/en/rest/deployments/
// deployments) carries no state/status field on the deployment object
// itself, only a statuses_url; the deployment's current status lives on
// its separate statuses sub-resource (docs.github.com/en/rest/deployments/
// statuses), the same one this writer already fetches for started_at/
// finished_at. The latest entry by its own created_at (never response
// order, for the same reordering reasons deploymentLifecycleFromStatuses
// documents) is the deployment's current status; nil when the history is
// empty or every entry's timestamp fails to parse.
func deploymentLatestStatus(statuses []gitHubDeploymentStatusPayload) *string {
	var latestAt *time.Time
	var latestState string
	for _, status := range statuses {
		at := parseGitHubWorkflowTime(status.CreatedAt)
		if at == nil {
			continue
		}
		if latestAt == nil || at.After(*latestAt) {
			latestAt = at
			latestState = strings.TrimSpace(stringValue(status.State))
		}
	}
	if latestAt == nil || latestState == "" {
		return nil
	}
	return &latestState
}

// isRateLimitExhausted reports whether err is the HTTP client's own retry
// budget running out on a rate-limited response (providerfoundation.
// ErrorRateLimited) -- as opposed to any other request failure (network
// error, 404, etc.), which does not trigger the remaining-lookups skip.
func isRateLimitExhausted(err error) bool {
	var providerErr *providerfoundation.ProviderError
	if errors.As(err, &providerErr) {
		return providerErr.Class == providerfoundation.ErrorRateLimited
	}
	return false
}

func deploymentReleaseRef(deployment gitHubDeploymentPayload, releases []gitHubReleasePayload) (string, float64, bool) {
	for _, candidate := range []any{deployment.TagName, deployment.Tag, deployment.Payload["release_ref"], deployment.Payload["release"], deployment.Payload["release_tag"], deployment.Payload["tag_name"], deployment.Payload["tag"], deployment.Payload["version"]} {
		if value := strings.TrimSpace(stringValue(candidate)); value != "" {
			confidence, nonFinite := deploymentExplicitConfidence(deployment)
			return value, confidence, nonFinite
		}
	}
	candidates := map[string]struct{}{}
	for _, candidate := range []any{deployment.Ref, deployment.Tag, deployment.TagName, deployment.Payload["ref"], deployment.Payload["tag"], deployment.Payload["tag_name"], deployment.Payload["release_tag"]} {
		if value := strings.TrimSpace(stringValue(candidate)); value != "" {
			candidates[value] = struct{}{}
		}
	}
	for _, release := range releases {
		if tag := strings.TrimSpace(stringValue(release.TagName)); tag != "" {
			if _, ok := candidates[tag]; ok {
				return tag, 1, false
			}
		}
	}
	return stringValue(deployment.ID), 0.3, false
}

func deploymentExplicitConfidence(deployment gitHubDeploymentPayload) (float64, bool) {
	value, ok := deployment.Payload["release_ref_confidence"]
	if !ok {
		return 1, false
	}
	return parseReleaseRefConfidence(stringValue(value))
}

// parseReleaseRefConfidence is the one rule for an explicit release_ref_confidence (GitHub and GitLab): an unreadable
// value, NaN included, is 1; a readable value is clamped to [0, 1]. nonFinite is true for NaN, an infinity or a value
// past float64 range, so the callers can count it. An overflow (ErrRange) takes the unreadable branch, so -1e999 is 1.
func parseReleaseRefConfidence(raw string) (confidence float64, nonFinite bool) {
	parsed, err := json.Number(raw).Float64()
	nonFinite = math.IsNaN(parsed) || math.IsInf(parsed, 0)
	if err != nil || math.IsNaN(parsed) {
		return 1, nonFinite
	}
	if parsed < 0 {
		return 0, nonFinite
	}
	if parsed > 1 {
		return 1, nonFinite
	}
	return parsed, nonFinite
}

// recordNonFiniteReleaseRefConfidence counts deployments rows whose explicit release_ref_confidence was non-finite
// (CHAOS-13897). repo is deliberately not a label; the log line names it.
func recordNonFiniteReleaseRefConfidence(client *providerfoundation.HTTPClient, claim Claim, repository string, count int) {
	if count <= 0 {
		return
	}
	client.Metrics.RecordNonFiniteReleaseRefConfidence(claim.Provider, claim.Dataset, count)
	slog.Info(
		"non-finite release_ref_confidence stored as the unreadable-value rule",
		"provider", claim.Provider, "dataset", claim.Dataset, "unit", claim.ID,
		"repository", logging.ProviderText(repository), "count", count,
	)
}

func optionalString(values ...any) *string {
	for _, value := range values {
		if text := strings.TrimSpace(stringValue(value)); text != "" {
			return &text
		}
	}
	return nil
}
func deploymentOutsideWindow(deployedAt *time.Time, claim Claim) bool {
	return deployedAt == nil || (claim.SinceAt != nil && deployedAt.Before(claim.SinceAt.UTC())) || (claim.BeforeAt != nil && deployedAt.After(claim.BeforeAt.UTC()))
}

// Match tiers of a deployment's pull request link, stored beside the number.
// An empty tier means no link (or a row written before the column existed).
const (
	pullRequestTierExactMergeSHA = "exact_merge_sha"
	pullRequestTierMergedPR      = "merged_pr"
	pullRequestTierFirstListed   = "first_listed"
	pullRequestTierPushed        = "pushed"
)

const deploymentPullRequestTiersEvent = "providersync.deployment.pull_request_tiers"

// logDeploymentPullRequestTiers emits one DEBUG line per sync run: how many
// rows landed in each tier. Counts only; no ids or text.
func logDeploymentPullRequestTiers(claim Claim, rows []deploymentRow) {
	counts := map[string]int{}
	lookupFailed := 0
	for _, row := range rows {
		counts[row.PullRequestTier]++
		if row.PullRequestLookupFailed {
			lookupFailed++
		}
	}
	slog.Debug(deploymentPullRequestTiersEvent,
		"org_id", claim.OrgID, "provider", claim.Provider, "unit_id", claim.ID, "rows", len(rows),
		pullRequestTierExactMergeSHA, counts[pullRequestTierExactMergeSHA],
		pullRequestTierMergedPR, counts[pullRequestTierMergedPR],
		pullRequestTierFirstListed, counts[pullRequestTierFirstListed],
		"no_link", counts[""], "lookup_failed", lookupFailed)
}

func chooseDeploymentPullRequest(pulls []gitHubPullPayload, sha string) (*int, *time.Time, string) {
	var chosen *gitHubPullPayload
	tier := ""
	for i := range pulls {
		if parseGitHubWorkflowTime(pulls[i].MergedAt) != nil && stringValue(pulls[i].MergeCommitSHA) == sha {
			chosen, tier = &pulls[i], pullRequestTierExactMergeSHA
			break
		}
	}
	if chosen == nil {
		for i := range pulls {
			if parseGitHubWorkflowTime(pulls[i].MergedAt) != nil {
				chosen, tier = &pulls[i], pullRequestTierMergedPR
				break
			}
		}
	}
	if chosen == nil && len(pulls) > 0 {
		chosen, tier = &pulls[0], pullRequestTierFirstListed
	}
	if chosen == nil {
		return nil, nil, ""
	}
	number, err := json.Number(stringValue(chosen.Number)).Int64()
	if err != nil {
		return nil, parseGitHubWorkflowTime(chosen.MergedAt), ""
	}
	value := int(number)
	return &value, parseGitHubWorkflowTime(chosen.MergedAt), tier
}

// deploymentCommitSHA is the sha a provider states for a deployment, trimmed; "" when it states none.
func deploymentCommitSHA(sha *string) string {
	if sha == nil {
		return ""
	}
	return strings.TrimSpace(*sha)
}

func (row deploymentRow) validate(claim Claim) error {
	if row.OrgID == "" || row.OrgID != claim.OrgID || row.RepoID == "" || len(row.RepoID) != 36 || row.DeploymentID == "" || row.DeployedAt == nil || row.LastSynced.IsZero() {
		return providerfoundation.ErrInvalidScope
	}
	if row.PullRequestNumber != nil && uint64(*row.PullRequestNumber) > math.MaxUint32 {
		return providerfoundation.ErrInvalidScope
	}
	return nil
}

var _ CompleteRouteHandler = GitHubDeploymentsRouteHandler{}

func decodeGitHubDeploymentsItem[T any](raw json.RawMessage) (T, error) {
	var item T
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if decoder.Decode(&item) != nil {
		return item, providerfoundation.ErrNormalizationInvalid
	}
	return item, nil
}
