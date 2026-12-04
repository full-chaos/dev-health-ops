package providersync

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

// gitLabRepositoryCountingDoer observes actual wire attempts, including
// transport failures and retries the wrapped HTTPClient makes internally --
// unlike a hardcoded single-request assumption, it increments once per
// Doer.Do call regardless of whether that call ever produced a response.
type gitLabRepositoryCountingDoer struct {
	delegate providerfoundation.HTTPDoer
	attempts *int
}

func (doer gitLabRepositoryCountingDoer) Do(request *http.Request) (*http.Response, error) {
	*doer.attempts++
	return doer.delegate.Do(request)
}

// gitLabRepositorySettings defines the GitLab repository settings fields. The
// shared encoder canonicalizes their persisted order across runtimes.
type gitLabRepositorySettings struct {
	Source            string  `json:"source"`
	ProjectID         int64   `json:"project_id"`
	URL               *string `json:"url"`
	DefaultBranch     string  `json:"default_branch"`
	GitLabInstanceURL string  `json:"gitlab_instance_url"`
}

// GitLabRepositoryRouteHandler owns the complete native
// (gitlab, repo-metadata) route. It mirrors the Python dataset adapter's
// unconditional project fetch and repository write while retaining Go's
// authoritative lease/effect lifecycle.
type GitLabRepositoryRouteHandler struct {
	// RepoIdentity reads the project's stored repository identity (CHAOS-3383).
	RepoIdentity GitLabRepoIdentityReader
}

func (handler GitLabRepositoryRouteHandler) Collect(
	ctx context.Context,
	claim Claim,
	_ providerfoundation.Credential,
	client *providerfoundation.HTTPClient,
	normalizedAt time.Time,
) (CompleteRouteBatch, error) {
	if ctx == nil || claim.Validate() != nil || claim.Provider != "gitlab" ||
		claim.Dataset != "repo-metadata" || client == nil ||
		client.Provider != "gitlab" || client.BaseURL == nil ||
		normalizedAt.IsZero() {
		return CompleteRouteBatch{}, ErrInvalidConfiguration
	}
	projectID, err := gitLabProjectID(claim.SourceExternalID)
	if err != nil {
		return CompleteRouteBatch{}, err
	}
	requests := 0
	counted := *client
	counted.Doer = gitLabRepositoryCountingDoer{delegate: client.Doer, attempts: &requests}
	var payload repositoryPayload
	path := providerRelativePath(&counted, "api", "v4", "projects", projectID)
	if err := fetchObjectRoute(ctx, &counted, gitlabProjectRoute, path, &payload); err != nil {
		numericID, _ := strconv.ParseInt(projectID, 10, 64)
		if batch, tombstoned := gitlabRepositoryTombstone(ctx, handler.RepoIdentity, claim, numericID, &counted, err, normalizedAt, &requests); tombstoned {
			return batch, nil
		}
		return CompleteRouteBatch{}, err
	}
	parsedProjectID, err := payload.ID.Int64()
	if err != nil || parsedProjectID < 1 || strconv.FormatInt(parsedProjectID, 10) != projectID {
		return CompleteRouteBatch{}, providerfoundation.ErrNormalizationInvalid
	}
	fullName := gitLabProjectFullName(payload)
	identity, err := resolveGitLabRepoIdentity(ctx, handler.RepoIdentity, claim, parsedProjectID, fullName)
	if err != nil {
		return CompleteRouteBatch{}, err
	}
	instance, ok := normalizedGitLabInstance(client.BaseURL)
	if !ok {
		return CompleteRouteBatch{}, ErrInvalidConfiguration
	}
	defaultBranch := payload.DefaultBranch
	if defaultBranch == "" {
		defaultBranch = "main"
	}
	var webURL *string
	if payload.WebURL != "" {
		value := payload.WebURL
		webURL = &value
	}
	settings, err := marshalRepositoryJSON(gitLabRepositorySettings{
		Source:            "gitlab",
		ProjectID:         parsedProjectID,
		URL:               webURL,
		DefaultBranch:     defaultBranch,
		GitLabInstanceURL: instance,
	})
	if err != nil {
		return CompleteRouteBatch{}, providerfoundation.ErrNormalizationInvalid
	}
	tags, err := marshalRepositoryJSON([]string{"gitlab"})
	if err != nil {
		return CompleteRouteBatch{}, providerfoundation.ErrNormalizationInvalid
	}
	normalizedAt = normalizedAt.UTC().Truncate(time.Millisecond)
	row := repositoryRow{
		ID: identity.RepoID, OrgID: claim.OrgID, Repo: fullName,
		CreatedAt: normalizedAt, Settings: string(settings), Tags: string(tags),
		Provider: "gitlab", LastSynced: normalizedAt,
		ProviderRepoID: strconv.FormatInt(parsedProjectID, 10),
		// repo is the current path; identity_path is the path the id was minted from.
		IdentityPath: identity.Path,
	}
	if err := row.validate(claim); err != nil {
		return CompleteRouteBatch{}, err
	}
	effect, err := effectBatchFromValues(
		"repos", EffectReadbackRequired, []repositoryRow{row},
	)
	if err != nil {
		return CompleteRouteBatch{}, err
	}
	return CompleteRouteBatch{
		Effects: []EffectBatch{effect},
		Result: map[string]any{
			"repos_synced": 1, "repo": fullName, "project_id": parsedProjectID,
			"default_branch": defaultBranch, "archived": payload.Archived,
		},
		Watermark: nil,
		Evidence: FetchEvidence{
			Provider: claim.Provider, Dataset: claim.Dataset,
			Requests: requests, Pages: 1, Records: 1,
		},
	}, nil
}

// normalizedGitLabInstance mirrors providers/gitlab/instance.py. Unlike the
// operational identity normalizer used by GitHub, this persisted discriminator
// includes the scheme because Python's GitLab work-item scope does too.
func normalizedGitLabInstance(base *url.URL) (string, bool) {
	if base == nil {
		return "", false
	}
	host := strings.ToLower(strings.TrimSpace(base.Hostname()))
	if host == "" {
		return "", false
	}
	scheme := strings.ToLower(strings.TrimSpace(base.Scheme))
	if scheme == "" {
		scheme = "https"
	}
	port := base.Port()
	if (scheme == "https" && port == "443") || (scheme == "http" && port == "80") {
		port = ""
	}
	if port != "" {
		value, err := strconv.Atoi(port)
		if err != nil || value < 1 || value > 65535 {
			return "", false
		}
		host += ":" + port
	}
	return scheme + "://" + host, true
}

var _ CompleteRouteHandler = GitLabRepositoryRouteHandler{}

// gitLabProjectFullName mirrors providers/gitlab/code_client.py::_map_project:
// GitLab's canonical namespaced path wins, then its path fallback, then the
// display name. The path fallback is identity-bearing: two groups may contain
// projects with the same display name and must never collapse to one repo_id.
func gitLabProjectFullName(payload repositoryPayload) string {
	if payload.PathWithNS != "" {
		return payload.PathWithNS
	}
	if payload.Path != "" {
		return payload.Path
	}
	return payload.Name
}
