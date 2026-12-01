package providersync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

const (
	// Python calls _fetch_gitlab_deployments_sync with processors.gitlab's
	// BATCH_SIZE (1,000). get_deployments intentionally requests only one
	// 100-record GitLab page, however; do not turn this into a multi-page
	// traversal without a separately approved Python-boundary change.
	defaultGitLabDeploymentsMax     = 1_000
	gitLabDeploymentsMaximumPerPage = 100
)

// GitLabDeploymentsRouteHandler mirrors Python's
// _fetch_gitlab_deployments_sync -> build_deployment boundary. Releases and
// per-SHA MR enrichment are deliberately best effort, and a deployments-list
// error produces Python's accepted empty successful batch rather than a
// partial/fail-closed effect.
type GitLabDeploymentsRouteHandler struct {
	MaxDeployments int
	// RepoIdentity reads the project's stored repository identity (CHAOS-3383).
	RepoIdentity GitLabRepoIdentityReader
}

type gitLabDeploymentCountingDoer struct {
	delegate providerfoundation.HTTPDoer
	attempts *int
}

func (doer gitLabDeploymentCountingDoer) Do(request *http.Request) (*http.Response, error) {
	*doer.attempts = *doer.attempts + 1
	return doer.delegate.Do(request)
}

func (handler GitLabDeploymentsRouteHandler) Collect(
	ctx context.Context,
	claim Claim,
	_ providerfoundation.Credential,
	client *providerfoundation.HTTPClient,
	normalizedAt time.Time,
) (CompleteRouteBatch, error) {
	if ctx == nil || claim.Validate() != nil || claim.Provider != "gitlab" ||
		claim.Dataset != "deployments" || client == nil || client.Provider != "gitlab" ||
		client.BaseURL == nil || normalizedAt.IsZero() {
		return CompleteRouteBatch{}, ErrInvalidConfiguration
	}
	maxDeployments := handler.MaxDeployments
	if maxDeployments == 0 {
		maxDeployments = defaultGitLabDeploymentsMax
	}
	if maxDeployments < 1 {
		return CompleteRouteBatch{}, ErrInvalidConfiguration
	}
	projectID, err := gitLabProjectID(claim.SourceExternalID)
	if err != nil {
		return CompleteRouteBatch{}, err
	}
	requests := 0
	counted := *client
	counted.Doer = gitLabDeploymentCountingDoer{delegate: client.Doer, attempts: &requests}
	root := providerRelativePath(&counted, "api", "v4", "projects", projectID)
	var project repositoryPayload
	if err := fetchObjectRoute(ctx, &counted, gitlabProjectRoute, root, &project); err != nil {
		return CompleteRouteBatch{}, err
	}
	parsedProjectID, err := project.ID.Int64()
	if err != nil || parsedProjectID < 1 || strconv.FormatInt(parsedProjectID, 10) != projectID {
		return CompleteRouteBatch{}, providerfoundation.ErrNormalizationInvalid
	}
	fullName := gitLabProjectFullName(project)
	repoID, err := resolveGitLabRepoID(ctx, handler.RepoIdentity, claim, parsedProjectID, fullName)
	if err != nil {
		return CompleteRouteBatch{}, err
	}
	normalizedAt = normalizedAt.UTC().Truncate(time.Millisecond)
	perPage := min(maxDeployments, gitLabDeploymentsMaximumPerPage)

	releases, releasePages, releaseErr := fetchGitLabDeploymentObjects(
		ctx, &counted, gitlabReleasesRoute, root+"/releases", url.Values{}, perPage,
	)
	if controlErr := gitLabDeploymentControlError(ctx, releaseErr); controlErr != nil {
		return CompleteRouteBatch{}, controlErr
	}
	if releaseErr != nil {
		if serveErr := serveLookupFailure(ctx, client, claim, "releases", releaseErr); serveErr != nil {
			return CompleteRouteBatch{}, serveErr
		}
		// Python logs and discards only this release-ref enrichment input.
		releases = nil
		releasePages = 0
	}

	deployments, deploymentPages, deploymentsErr := fetchGitLabDeploymentObjects(
		ctx,
		&counted,
		gitlabDeploymentsRoute,
		root+"/deployments",
		url.Values{"order_by": {"created_at"}, "sort": {"desc"}},
		perPage,
	)
	if controlErr := gitLabDeploymentControlError(ctx, deploymentsErr); controlErr != nil {
		return CompleteRouteBatch{}, controlErr
	}
	if deploymentsErr != nil {
		if serveErr := serveLookupFailure(ctx, client, claim, "deployments", deploymentsErr); serveErr != nil {
			return CompleteRouteBatch{}, serveErr
		}
		// D16: the Python producer catches an error spanning the deployments
		// collection and returns the successful empty list. It must not retain
		// release-derived partial state or manufacture partial deployment rows.
		return gitLabDeploymentsBatch(
			claim, fullName, parsedProjectID, normalizedAt, nil, requests, releasePages,
		)
	}
	if len(deployments) > maxDeployments {
		deployments = deployments[:maxDeployments]
	}
	mergeRequestsByDeploymentID := make(map[string][]map[string]any, len(deployments))
	mergeRequestLookupFailed := make(map[string]bool, len(deployments))
	inWindow := gitLabDeploymentsInWindow(claim, deployments)
	pages := releasePages + deploymentPages
	for _, deployment := range deployments {
		sha := stringValue(deployment["sha"])
		if sha == "" {
			continue
		}
		mergeRequests, mergeRequestPages, mergeRequestErr := fetchGitLabDeploymentObjects(
			ctx,
			&counted,
			gitlabProjectRoute+"/repository/commits/{sha}/merge_requests",
			root+"/repository/commits/"+url.PathEscape(sha)+"/merge_requests",
			url.Values{},
			gitLabDeploymentsMaximumPerPage,
		)
		if controlErr := gitLabDeploymentControlError(ctx, mergeRequestErr); controlErr != nil {
			return CompleteRouteBatch{}, controlErr
		}
		if mergeRequestErr != nil {
			// A failed lookup (rate limited, 5xx, transport, an answered 401) of a deployment this batch keeps stops
			// the unit, so the window is read again (Python kept the deployment unattributed and acknowledged the
			// window). Every listed deployment is still looked up, as Python does; a failed lookup of one outside the
			// window, or another answered 4xx, leaves only that deployment unattributed; the effects sink carries a
			// stored attribution forward over it.
			if verdict, _ := classifyLookupFailure(mergeRequestErr, nil); verdict == lookupFails && inWindow[stringValue(deployment["id"])] {
				return CompleteRouteBatch{}, mergeRequestErr
			}
			slog.Warn("gitlab_deployments.merge_request_lookup_failed", logging.ProviderIDAttr("deployment_id", stringValue(deployment["id"])), "cause", mergeRequestErr.Error())
			mergeRequestLookupFailed[stringValue(deployment["id"])] = true
			continue
		}
		pages += mergeRequestPages
		mergeRequestsByDeploymentID[stringValue(deployment["id"])] = mergeRequests
	}

	rows := make([]deploymentRow, 0, len(deployments))
	nonFiniteConfidence := 0
	for _, deployment := range deployments {
		row, include, nonFinite, normalizeErr := normalizeGitLabDeployment(
			claim, repoID, deployment, releases, normalizedAt,
		)
		if normalizeErr != nil {
			return CompleteRouteBatch{}, normalizeErr
		}
		if !include {
			continue
		}
		// The Python collector is ordered newest-created first. It breaks at
		// the first item before since, but filters an item after until while
		// continuing to inspect the accepted one-page response.
		if claim.SinceAt != nil && row.DeployedAt.Before(claim.SinceAt.UTC()) {
			break
		}
		if claim.BeforeAt != nil && row.DeployedAt.After(claim.BeforeAt.UTC()) {
			continue
		}
		row.PullRequestNumber, row.MergedAt, row.PullRequestTier = resolveGitLabDeploymentMergeRequest(
			mergeRequestsByDeploymentID[row.DeploymentID],
		)
		row.PullRequestLookupFailed = mergeRequestLookupFailed[row.DeploymentID]
		rows = append(rows, row)
		if nonFinite {
			nonFiniteConfidence++
		}
	}
	recordNonFiniteReleaseRefConfidence(client, claim, fullName, nonFiniteConfidence)
	return gitLabDeploymentsBatch(
		claim, fullName, parsedProjectID, normalizedAt, rows, requests, pages,
	)
}

// gitLabDeploymentsInWindow is the set of deployment ids the batch keeps: the row loop's window rules on created_at
// (newest first; it stops at the first deployment before since), read without normalizing a row.
func gitLabDeploymentsInWindow(claim Claim, deployments []map[string]any) map[string]bool {
	kept := make(map[string]bool, len(deployments))
	for _, deployment := range deployments {
		createdAt, id := parseGitLabDeploymentTime(deployment["created_at"]), stringValue(deployment["id"])
		if createdAt == nil || id == "" {
			continue
		}
		if claim.SinceAt != nil && createdAt.Before(claim.SinceAt.UTC()) {
			break
		}
		if claim.BeforeAt != nil && createdAt.After(claim.BeforeAt.UTC()) {
			continue
		}
		kept[id] = true
	}
	return kept
}

func gitLabDeploymentControlError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return nil
}

func gitLabDeploymentsBatch(
	claim Claim,
	fullName string,
	projectID int64,
	normalizedAt time.Time,
	rows []deploymentRow,
	requests int,
	pages int,
) (CompleteRouteBatch, error) {
	logDeploymentPullRequestTiers(claim, rows)
	effect, err := effectBatchFromValues("deployments", EffectReadbackRequired, rows)
	if err != nil {
		return CompleteRouteBatch{}, err
	}
	return CompleteRouteBatch{
		Effects: []EffectBatch{effect},
		Result: map[string]any{
			"deployments_synced": len(rows),
			"repo":               fullName,
			"project_id":         projectID,
		},
		Watermark: claim.BeforeAt,
		Evidence: FetchEvidence{
			Provider: claim.Provider, Dataset: claim.Dataset,
			Requests: requests, Pages: pages, Records: len(rows),
		},
	}, nil
}

func fetchGitLabDeploymentObjects(
	ctx context.Context,
	client *providerfoundation.HTTPClient,
	route, path string,
	query url.Values,
	perPage int,
) ([]map[string]any, int, error) {
	page, err := providerfoundation.CollectGitLabPageParamPages(
		ctx,
		client,
		providerfoundation.GitLabPageOptions{
			Path: path, Route: route, Query: query, PerPage: perPage, MaxPages: 1, SinglePage: true,
		},
	)
	if err != nil {
		return nil, 0, err
	}
	objects := make([]map[string]any, 0, len(page.Items))
	for _, raw := range page.Items {
		object, include, decodeErr := decodeGitLabDeploymentObject(raw)
		if decodeErr != nil {
			return nil, 0, providerfoundation.RouteFailure(route, providerfoundation.ReasonBodyDecode, decodeErr)
		}
		if include {
			objects = append(objects, object)
		}
	}
	return objects, page.Pages, nil
}

func decodeGitLabDeploymentObject(raw json.RawMessage) (map[string]any, bool, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, false, providerfoundation.ErrNormalizationInvalid
	}
	object, ok := value.(map[string]any)
	return object, ok, nil
}

func normalizeGitLabDeployment(
	claim Claim,
	repoID string,
	payload map[string]any,
	releases []map[string]any,
	normalizedAt time.Time,
) (deploymentRow, bool, bool, error) {
	createdAt := parseGitLabDeploymentTime(payload["created_at"])
	if createdAt == nil {
		return deploymentRow{}, false, false, nil
	}
	deploymentID := stringValue(payload["id"])
	if deploymentID == "" {
		return deploymentRow{}, false, false, providerfoundation.ErrNormalizationInvalid
	}
	var environment any
	if rawEnvironment, ok := payload["environment"].(map[string]any); ok {
		environment = rawEnvironment["name"]
	}
	releaseRef, confidence, nonFinite := gitLabDeploymentReleaseRef(payload, deploymentID, releases)
	startedAt, finishedAt := gitLabDeploymentLifecycle(deploymentID, payload)
	row := deploymentRow{
		RepoID:               repoID,
		DeploymentID:         deploymentID,
		Status:               optionalString(payload["status"]),
		Environment:          optionalString(environment),
		StartedAt:            startedAt,
		FinishedAt:           finishedAt,
		DeployedAt:           createdAt,
		CommitSHA:            strings.TrimSpace(stringValue(payload["sha"])),
		ReleaseRef:           releaseRef,
		ReleaseRefConfidence: confidence,
		OrgID:                claim.OrgID,
		LastSynced:           normalizedAt,
	}
	if err := row.validate(claim); err != nil {
		return deploymentRow{}, false, false, err
	}
	return row, true, nonFinite, nil
}

// gitLabDeploymentLifecycle reads started_at/finished_at from the
// deployment's own CI job (docs.gitlab.com/api/deployments/, "List project
// deployments" example response: the "deployable" nested object carries
// created_at/started_at/finished_at/status for the job that ran the
// deployment -- the deployment object itself has no top-level
// started_at/finished_at). A deployment created without a CI job (a manual
// API-triggered deployment) carries no "deployable" at all; that is a
// legitimate absence, not a lookup failure, so nothing is invented for it
// and nothing is logged. A "deployable" key that IS present but is not an
// object (a shape GitLab's own API never documents) is a distinct,
// worth-logging case -- the deployment's lifecycle stays nil either way.
func gitLabDeploymentLifecycle(deploymentID string, payload map[string]any) (startedAt, finishedAt *time.Time) {
	raw, present := payload["deployable"]
	if !present {
		return nil, nil
	}
	deployable, ok := raw.(map[string]any)
	if !ok {
		slog.Warn("gitlab_deployments.deployable_shape_unexpected", logging.ProviderIDAttr("deployment_id", deploymentID), "cause", fmt.Sprintf("deployable is %T, want an object", raw))
		return nil, nil
	}
	return parseGitLabDeploymentTime(deployable["started_at"]), parseGitLabDeploymentTime(deployable["finished_at"])
}

func parseGitLabDeploymentTime(value any) *time.Time {
	text, ok := value.(string)
	if !ok || text == "" {
		return nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return nil
	}
	parsed = parsed.UTC().Truncate(time.Millisecond)
	return &parsed
}

func gitLabDeploymentReleaseRef(
	payload map[string]any,
	deploymentID string,
	releases []map[string]any,
) (string, float64, bool) {
	if explicit := gitLabDeploymentExplicitReleaseRef(payload); explicit != "" {
		confidence, nonFinite := gitLabDeploymentExplicitConfidence(payload)
		return explicit, confidence, nonFinite
	}
	candidates := map[string]struct{}{}
	for _, key := range []string{"ref", "tag", "tag_name"} {
		if candidate := strings.TrimSpace(stringValue(payload[key])); candidate != "" {
			candidates[candidate] = struct{}{}
		}
	}
	for _, release := range releases {
		if tag := strings.TrimSpace(stringValue(release["tag_name"])); tag != "" {
			if _, ok := candidates[tag]; ok {
				return tag, 1, false
			}
		}
	}
	for _, candidate := range []any{payload["iid"], deploymentID, payload["id"]} {
		if value := strings.TrimSpace(stringValue(candidate)); value != "" {
			return value, 0.3, false
		}
	}
	return "", 0.3, false
}

func gitLabDeploymentExplicitReleaseRef(payload map[string]any) string {
	for _, key := range []string{"release_ref", "release", "release_tag", "tag_name", "tag", "version"} {
		if value := strings.TrimSpace(stringValue(payload[key])); value != "" {
			return value
		}
	}
	nested, _ := payload["payload"].(map[string]any)
	for _, key := range []string{"release_ref", "release", "release_tag", "tag_name", "tag", "version"} {
		if value := strings.TrimSpace(stringValue(nested[key])); value != "" {
			return value
		}
	}
	return ""
}

func gitLabDeploymentExplicitConfidence(payload map[string]any) (float64, bool) {
	value, ok := payload["release_ref_confidence"]
	if !ok {
		if nested, nestedOK := payload["payload"].(map[string]any); nestedOK {
			value, ok = nested["release_ref_confidence"]
		}
	}
	if !ok {
		return 1, false
	}
	return parseReleaseRefConfidence(strings.TrimSpace(stringValue(value)))
}

func resolveGitLabDeploymentMergeRequest(
	mergeRequests []map[string]any,
) (*int, *time.Time, string) {
	var chosen map[string]any
	for _, mergeRequest := range mergeRequests {
		if stringValue(mergeRequest["state"]) == "merged" {
			chosen = mergeRequest
			break
		}
	}
	if chosen == nil {
		return nil, nil, ""
	}
	var number *int
	tier := ""
	if parsed, err := strconv.Atoi(strings.TrimSpace(stringValue(chosen["iid"]))); err == nil {
		number = &parsed
		tier = pullRequestTierMergedPR
	}
	return number, parseGitLabDeploymentTime(chosen["merged_at"]), tier
}

var _ CompleteRouteHandler = GitLabDeploymentsRouteHandler{}
