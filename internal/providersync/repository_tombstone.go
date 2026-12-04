package providersync

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

// A repository the provider no longer shows to the integration (CHAOS-9235).
//
// The repository fetch of a configured repository answers 404 when the repository was deleted AND when the
// integration lost access to it (GitHub answers 404 for both). That answer writes a TOMBSTONE version of the stored
// repository (repos.is_deleted = 1, repos.deleted_at, a strictly newer last_synced) only when all of this holds:
//
//   - the provider's own answer says "not found" (its own error body, not a gateway's);
//   - the store holds the repository, so its id is known;
//   - the repository is not found by its stable provider id either: a rename or a transfer finds it again and is no
//     tombstone;
//   - the same run proved the credential is live: one authenticated read of the integration answered 2xx. A token
//     that is dead, revoked or not allowed that read proves nothing.
//
// Every other answer (401, 403, 429, 5xx, a timeout, a body the run cannot read) writes nothing and the run fails as
// before. The next good fetch writes is_deleted = 0 and clears deleted_at.

// RepositoryNotVisibleReason is the reason of the run's degraded leg for a tombstone.
const RepositoryNotVisibleReason = "repository_not_visible_to_integration"

const repositoryAbsenceLeg = "repository_absence"

// heldRepositoryReader reads the stored repos rows that name a provider repository id.
type heldRepositoryReader interface {
	HeldRepositoryRows(ctx context.Context, claim Claim, providerRepoID int64) ([]GitLabStoredRepoIdentity, error)
	// RepositoryTombstoned says whether the newest stored version of the repository is a tombstone.
	RepositoryTombstoned(ctx context.Context, claim Claim, repoID string) (bool, error)
}

// providerReadSucceeded sends one GET and reports whether the provider answered 2xx. Any error is "not proven".
func providerReadSucceeded(ctx context.Context, client *providerfoundation.HTTPClient, route, path string) bool {
	response, err := client.DoRoute(ctx, http.MethodGet, route, path, nil)
	if err != nil || response == nil {
		return false
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 1<<16))
	return response.StatusCode >= 200 && response.StatusCode < 300
}

// githubCredentialLive: a token (personal or fine-grained) reads GET /user; an App installation token is refused
// there (403) and reads GET /installation/repositories instead. GET /rate_limit answers 200 for a dead token and
// proves nothing.
func githubCredentialLive(ctx context.Context, client *providerfoundation.HTTPClient, credential providerfoundation.Credential) bool {
	if token, ok := credential.Secret("token"); ok && token.Configured() {
		return providerReadSucceeded(ctx, client, githubUserRoute, providerRelativePath(client, "user"))
	}
	return providerReadSucceeded(ctx, client, githubInstallationRoute, providerRelativePath(client, "installation", "repositories")+"?per_page=1")
}

// gitlabCredentialLive: GET /user answers 2xx for a live personal, project or group access token with the read_user
// or api scope; a token without either is refused, which proves nothing, and no tombstone is written.
func gitlabCredentialLive(ctx context.Context, client *providerfoundation.HTTPClient) bool {
	return providerReadSucceeded(ctx, client, gitlabUserRoute, providerRelativePath(client, "api", "v4", "user"))
}

// tombstoneRow is the new version of a held repository: it states the key and the tombstone, and keeps the held
// repo, created_at, settings and tags (the contract, repositoryTombstoneKept). Its last_synced is strictly newer
// than the held version, so it wins the ReplacingMergeTree merge.
func tombstoneRow(claim Claim, held GitLabStoredRepoIdentity, providerRepoID string, normalizedAt time.Time) repositoryRow {
	at := normalizedAt.UTC().Truncate(time.Millisecond)
	if !at.After(held.LastSynced.UTC()) {
		at = held.LastSynced.UTC().Add(time.Millisecond)
	}
	return repositoryRow{
		ID: held.ID, OrgID: claim.OrgID, Repo: held.Repo, CreatedAt: at,
		Provider: claim.Provider, LastSynced: at,
		ProviderRepoID: providerRepoID, IdentityPath: held.IdentityPath,
		IsDeleted: 1, DeletedAt: &at,
	}
}

// tombstoneBatch is the unit's result for a proven absence. already is true when the newest stored version is a
// tombstone: the effect then holds no row, so a repository that stays absent writes no new version per schedule.
func tombstoneBatch(claim Claim, row repositoryRow, already bool, requests int) (CompleteRouteBatch, error) {
	if err := row.validate(claim); err != nil {
		return CompleteRouteBatch{}, err
	}
	rows, outcome, tombstoned := []repositoryRow{row}, "tombstoned", 1
	if already {
		rows, outcome, tombstoned = nil, "already_tombstoned", 0
	}
	effect, err := effectBatchFromValues("repos", EffectReadbackRequired, rows)
	if err != nil {
		return CompleteRouteBatch{}, err
	}
	return CompleteRouteBatch{
		Effects: []EffectBatch{effect},
		Result: map[string]any{
			"repos_synced": 0, "repos_tombstoned": tombstoned, "repo": row.Repo,
			// The category the units list shows and the run finalizer counts as degraded.
			"error_category": RepositoryNotVisibleReason,
			"degraded_legs": []DegradedLeg{{
				Dataset: claim.Dataset, Leg: repositoryAbsenceLeg, Outcome: outcome, Reason: RepositoryNotVisibleReason,
			}},
		},
		Watermark: nil,
		Evidence:  FetchEvidence{Provider: claim.Provider, Dataset: claim.Dataset, Requests: requests, Pages: 1, Records: 0},
	}, nil
}

// heldRepositoryAt returns the one stored GitHub repository at the claimed path, or false.
func heldGitHubRepository(ctx context.Context, reader GitLabRepoIdentityReader, claim Claim) (GitLabStoredRepoIdentity, int64, bool) {
	if reader == nil {
		return GitLabStoredRepoIdentity{}, 0, false
	}
	rows, err := reader.StoredRepoIdentitiesAtPaths(ctx, claim, []string{claim.SourceExternalID})
	if err != nil {
		return GitLabStoredRepoIdentity{}, 0, false
	}
	var found *GitLabStoredRepoIdentity
	for i := range rows {
		if rows[i].heldBy() == "" {
			continue
		}
		if found != nil && found.ID != rows[i].ID {
			return GitLabStoredRepoIdentity{}, 0, false
		}
		found = &rows[i]
	}
	if found == nil {
		return GitLabStoredRepoIdentity{}, 0, false
	}
	id, err := strconv.ParseInt(found.heldBy(), 10, 64)
	if err != nil || id < 1 {
		return GitLabStoredRepoIdentity{}, 0, false
	}
	return *found, id, true
}

func repositoryAlreadyTombstoned(ctx context.Context, reader GitLabRepoIdentityReader, claim Claim, repoID string) bool {
	held, ok := reader.(heldRepositoryReader)
	if !ok {
		return false
	}
	tombstoned, err := held.RepositoryTombstoned(ctx, claim, repoID)
	return err == nil && tombstoned
}

// githubRepositoryTombstone decides the tombstone after a repository fetch answered an error.
func githubRepositoryTombstone(
	ctx context.Context, reader GitLabRepoIdentityReader, claim Claim,
	credential providerfoundation.Credential, client *providerfoundation.HTTPClient,
	fetchErr error, normalizedAt time.Time, requests *int,
) (CompleteRouteBatch, bool) {
	if !githubLookupNotFound(fetchErr) {
		return CompleteRouteBatch{}, false
	}
	held, id, ok := heldGitHubRepository(ctx, reader, claim)
	if !ok {
		return CompleteRouteBatch{}, false
	}
	var byID gitHubRepositoryPayload
	idErr := fetchObjectRoute(ctx, client, githubRepoByIDRoute, providerRelativePath(client, "repositories", strconv.FormatInt(id, 10)), &byID)
	if !githubLookupNotFound(idErr) || !githubCredentialLive(ctx, client, credential) {
		return CompleteRouteBatch{}, false
	}
	batch, err := tombstoneBatch(claim, tombstoneRow(claim, held, strconv.FormatInt(id, 10), normalizedAt), repositoryAlreadyTombstoned(ctx, reader, claim, held.ID), *requests)
	return batch, err == nil
}

// gitlabRepositoryTombstone decides the tombstone after a project fetch by its stable id answered an error.
func gitlabRepositoryTombstone(
	ctx context.Context, reader GitLabRepoIdentityReader, claim Claim, projectID int64,
	client *providerfoundation.HTTPClient, fetchErr error, normalizedAt time.Time, requests *int,
) (CompleteRouteBatch, bool) {
	if !gitlabLookupNotFound(fetchErr, "404 Project Not Found") {
		return CompleteRouteBatch{}, false
	}
	held, ok := reader.(heldRepositoryReader)
	if !ok {
		return CompleteRouteBatch{}, false
	}
	rows, err := held.HeldRepositoryRows(ctx, claim, projectID)
	if err != nil {
		return CompleteRouteBatch{}, false
	}
	var found *GitLabStoredRepoIdentity
	for i := range rows {
		if rows[i].heldBy() != strconv.FormatInt(projectID, 10) {
			continue
		}
		if found != nil && found.ID != rows[i].ID {
			return CompleteRouteBatch{}, false
		}
		found = &rows[i]
	}
	if found == nil || !gitlabCredentialLive(ctx, client) {
		return CompleteRouteBatch{}, false
	}
	batch, err := tombstoneBatch(claim, tombstoneRow(claim, *found, strconv.FormatInt(projectID, 10), normalizedAt), repositoryAlreadyTombstoned(ctx, reader, claim, found.ID), *requests)
	return batch, err == nil
}
