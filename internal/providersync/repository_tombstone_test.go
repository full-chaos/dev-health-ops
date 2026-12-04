package providersync

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

const (
	tombstoneHeldID = "c7198fbc-1945-3717-05d8-eb78866b4e79"
	githubNotFound  = `{"message":"Not Found","documentation_url":"https://docs.example/rest"}`
	gitlabNotFound  = `{"message":"404 Project Not Found"}`
)

var tombstoneHeldAt = time.Date(2026, 7, 1, 9, 0, 0, 0, time.UTC)

type tombstoneAnswer struct {
	status int
	body   string
}

// tombstoneDoer answers by request path and records the order of the paths it served.
type tombstoneDoer struct {
	t       *testing.T
	mu      sync.Mutex
	answers map[string]tombstoneAnswer
	paths   []string
}

func (doer *tombstoneDoer) Do(request *http.Request) (*http.Response, error) {
	doer.mu.Lock()
	defer doer.mu.Unlock()
	doer.paths = append(doer.paths, request.URL.Path)
	answer, ok := doer.answers[request.URL.Path]
	if !ok {
		doer.t.Errorf("unexpected request %s", request.URL.Path)
		answer = tombstoneAnswer{status: http.StatusTeapot, body: "{}"}
	}
	return &http.Response{
		StatusCode: answer.status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(answer.body)),
		Request:    request,
	}, nil
}

func tombstoneClient(t *testing.T, provider string, doer providerfoundation.HTTPDoer) *providerfoundation.HTTPClient {
	t.Helper()
	if provider == "github" {
		return gitHubRepositoryClient(t, doer, "https://api.github.example")
	}
	return gitLabRepositoryClient(t, doer, "https://gitlab.example")
}

// tombstoneReader is the stored-identity reader of a store that holds the repository once.
type tombstoneReader struct{ rows []GitLabStoredRepoIdentity }

func (reader tombstoneReader) StoredRepoIdentities(context.Context, Claim, int64, string) ([]GitLabStoredRepoIdentity, error) {
	return reader.rows, nil
}

func (reader tombstoneReader) StoredRepoIdentitiesAtPaths(context.Context, Claim, []string) ([]GitLabStoredRepoIdentity, error) {
	return reader.rows, nil
}

func (reader tombstoneReader) HeldRepositoryRows(context.Context, Claim, int64) ([]GitLabStoredRepoIdentity, error) {
	return reader.rows, nil
}

func heldTombstoneReader(providerRepoID string) tombstoneReader {
	return tombstoneReader{rows: []GitLabStoredRepoIdentity{{
		ID: tombstoneHeldID, Repo: "Acme/API", IdentityPath: "Acme/API",
		ProviderRepoID: providerRepoID, LastSynced: tombstoneHeldAt,
	}}}
}

func githubPATCredential() providerfoundation.Credential {
	return providerfoundation.NewCredential("github", "pat", nil, map[string]secrets.Value{"token": secrets.NewValue("pat-value")})
}

func githubAppCredential() providerfoundation.Credential {
	return providerfoundation.NewCredential("github", "app", nil, map[string]secrets.Value{
		"app_id": secrets.NewValue("1"), "installation_id": secrets.NewValue("2"), "private_key": secrets.NewValue("key"),
	})
}

func gitlabTokenCredential() providerfoundation.Credential {
	return providerfoundation.NewCredential("gitlab", "pat", nil, map[string]secrets.Value{"token": secrets.NewValue("glpat-value")})
}

const (
	okBody = `{"id":4567,"full_name":"Acme/API"}`
)

func githubTombstoneAnswers(repo, byID, probePath string, probe tombstoneAnswer) map[string]tombstoneAnswer {
	return map[string]tombstoneAnswer{
		"/repos/acme/api":       {status: http.StatusNotFound, body: repo},
		"/repositories/4567":    {status: http.StatusNotFound, body: byID},
		probePath:               probe,
		"/never/asked/this/one": {status: http.StatusTeapot, body: "{}"},
	}
}

func collectGitHubTombstone(t *testing.T, credential providerfoundation.Credential, answers map[string]tombstoneAnswer, reader GitLabRepoIdentityReader) (CompleteRouteBatch, error, []string) {
	t.Helper()
	doer := &tombstoneDoer{t: t, answers: answers}
	now := time.Date(2026, 7, 23, 12, 30, 0, 0, time.UTC)
	batch, err := (GitHubRepositoryRouteHandler{RepoIdentity: reader}).Collect(
		context.Background(), nativeTestClaim("github", "repo-metadata"), credential, tombstoneClient(t, "github", doer), now,
	)
	return batch, err, doer.paths
}

func requireTombstoneBatch(t *testing.T, batch CompleteRouteBatch, provider, providerRepoID string) {
	t.Helper()
	descriptor, ok := Descriptor(provider, "repo-metadata")
	if !ok {
		t.Fatalf("%s/repo-metadata has no descriptor", provider)
	}
	if err := batch.validate(descriptor); err != nil {
		t.Fatalf("batch is not valid for the descriptor: %v", err)
	}
	if len(batch.Effects) != 1 || batch.Effects[0].Destination != "repos" || len(batch.Effects[0].Rows) != 1 {
		t.Fatalf("effects=%+v, want one repos row", batch.Effects)
	}
	var row map[string]any
	if err := json.Unmarshal(batch.Effects[0].Rows[0], &row); err != nil {
		t.Fatal(err)
	}
	if row["id"] != tombstoneHeldID || row["repo"] != "Acme/API" || row["provider_repo_id"] != providerRepoID {
		t.Fatalf("row keys id=%v repo=%v provider_repo_id=%v, want the held repository", row["id"], row["repo"], row["provider_repo_id"])
	}
	if row["is_deleted"] != float64(1) {
		t.Fatalf("is_deleted=%v, want 1", row["is_deleted"])
	}
	deletedAt, _ := row["deleted_at"].(string)
	lastSynced, _ := row["last_synced"].(string)
	parsedDeleted, deletedErr := time.Parse(time.RFC3339Nano, deletedAt)
	parsedSynced, syncedErr := time.Parse(time.RFC3339Nano, lastSynced)
	if deletedErr != nil || syncedErr != nil || !parsedSynced.After(tombstoneHeldAt) || !parsedDeleted.Equal(parsedSynced) {
		t.Fatalf("deleted_at=%q last_synced=%q, want equal and strictly after the held version %s", deletedAt, lastSynced, tombstoneHeldAt)
	}
	legs, _ := batch.Result["degraded_legs"].([]DegradedLeg)
	if len(legs) != 1 || legs[0].Reason != "repository_not_visible_to_integration" {
		t.Fatalf("degraded_legs=%+v, want the repository_not_visible_to_integration leg", batch.Result["degraded_legs"])
	}
}

func requirePaths(t *testing.T, got []string, want ...string) {
	t.Helper()
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("requests %v, want %v", got, want)
	}
}

func TestRepositoryTombstoneWrittenOnGitHub404WithLivePersonalToken(t *testing.T) {
	t.Parallel()
	answers := githubTombstoneAnswers(githubNotFound, githubNotFound, "/user", tombstoneAnswer{status: http.StatusOK, body: `{"login":"u"}`})
	batch, err, paths := collectGitHubTombstone(t, githubPATCredential(), answers, heldTombstoneReader("4567"))
	if err != nil {
		t.Fatalf("a proven 404 writes a tombstone and does not fail the run: %v", err)
	}
	requireTombstoneBatch(t, batch, "github", "4567")
	requirePaths(t, paths, "/repos/acme/api", "/repositories/4567", "/user")
}

func TestRepositoryTombstoneWrittenOnGitHub404WithLiveAppInstallation(t *testing.T) {
	t.Parallel()
	answers := githubTombstoneAnswers(githubNotFound, githubNotFound, "/installation/repositories", tombstoneAnswer{status: http.StatusOK, body: `{"total_count":0,"repositories":[]}`})
	batch, err, paths := collectGitHubTombstone(t, githubAppCredential(), answers, heldTombstoneReader("4567"))
	if err != nil {
		t.Fatalf("a proven 404 writes a tombstone and does not fail the run: %v", err)
	}
	requireTombstoneBatch(t, batch, "github", "4567")
	requirePaths(t, paths, "/repos/acme/api", "/repositories/4567", "/installation/repositories")
}

func TestRepositoryTombstoneWrittenOnGitLab404WithLiveToken(t *testing.T) {
	t.Parallel()
	doer := &tombstoneDoer{t: t, answers: map[string]tombstoneAnswer{
		"/api/v4/projects/123": {status: http.StatusNotFound, body: gitlabNotFound},
		"/api/v4/user":         {status: http.StatusOK, body: `{"id":1}`},
	}}
	now := time.Date(2026, 7, 23, 12, 30, 0, 0, time.UTC)
	batch, err := (GitLabRepositoryRouteHandler{RepoIdentity: heldTombstoneReader("123")}).Collect(
		context.Background(), nativeTestClaim("gitlab", "repo-metadata"), gitlabTokenCredential(), tombstoneClient(t, "gitlab", doer), now,
	)
	if err != nil {
		t.Fatalf("a proven 404 writes a tombstone and does not fail the run: %v", err)
	}
	requireTombstoneBatch(t, batch, "gitlab", "123")
	requirePaths(t, doer.paths, "/api/v4/projects/123", "/api/v4/user")
}

func TestRepositoryTombstoneNotWrittenWhenAGitHubTokenIsDead(t *testing.T) {
	t.Parallel()
	for name, credential := range map[string]providerfoundation.Credential{"personal token": githubPATCredential(), "app installation": githubAppCredential()} {
		credential := credential
		probe := "/user"
		if name == "app installation" {
			probe = "/installation/repositories"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			answers := githubTombstoneAnswers(githubNotFound, githubNotFound, probe, tombstoneAnswer{status: http.StatusUnauthorized, body: `{"message":"Bad credentials"}`})
			batch, err, _ := collectGitHubTombstone(t, credential, answers, heldTombstoneReader("4567"))
			if err == nil || len(batch.Effects) != 0 {
				t.Fatalf("a dead token proves nothing: err=%v effects=%d, want the original not-found error and no effect", err, len(batch.Effects))
			}
		})
	}
}

func TestRepositoryTombstoneNotWrittenWhenAGitLabTokenIsDead(t *testing.T) {
	t.Parallel()
	doer := &tombstoneDoer{t: t, answers: map[string]tombstoneAnswer{
		"/api/v4/projects/123": {status: http.StatusNotFound, body: gitlabNotFound},
		"/api/v4/user":         {status: http.StatusUnauthorized, body: `{"message":"401 Unauthorized"}`},
	}}
	batch, err := (GitLabRepositoryRouteHandler{RepoIdentity: heldTombstoneReader("123")}).Collect(
		context.Background(), nativeTestClaim("gitlab", "repo-metadata"), gitlabTokenCredential(), tombstoneClient(t, "gitlab", doer), time.Now(),
	)
	if err == nil || len(batch.Effects) != 0 {
		t.Fatalf("a dead token proves nothing: err=%v effects=%d", err, len(batch.Effects))
	}
}

func TestRepositoryTombstoneNotWrittenWhenTheStableIDStillFindsTheRepository(t *testing.T) {
	t.Parallel()
	answers := githubTombstoneAnswers(githubNotFound, "", "/user", tombstoneAnswer{status: http.StatusOK, body: `{"login":"u"}`})
	answers["/repositories/4567"] = tombstoneAnswer{status: http.StatusOK, body: okBody}
	batch, err, paths := collectGitHubTombstone(t, githubPATCredential(), answers, heldTombstoneReader("4567"))
	if err == nil || len(batch.Effects) != 0 {
		t.Fatalf("a renamed or transferred repository is no tombstone: err=%v effects=%d", err, len(batch.Effects))
	}
	requirePaths(t, paths, "/repos/acme/api", "/repositories/4567")
}

func TestRepositoryTombstoneNotWrittenOnAnswersThatAreNotTheProvidersNotFound(t *testing.T) {
	t.Parallel()
	cases := map[string]tombstoneAnswer{
		"forbidden":          {status: http.StatusForbidden, body: `{"message":"Resource not accessible by integration"}`},
		"server error":       {status: http.StatusInternalServerError, body: `{"message":"boom"}`},
		"gateway not found":  {status: http.StatusNotFound, body: `<html>not found</html>`},
		"unauthorized":       {status: http.StatusUnauthorized, body: `{"message":"Bad credentials"}`},
		"gone, not asserted": {status: http.StatusGone, body: `{"message":"Gone"}`},
	}
	for name, answer := range cases {
		answer := answer
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			answers := map[string]tombstoneAnswer{"/repos/acme/api": answer}
			batch, err, paths := collectGitHubTombstone(t, githubPATCredential(), answers, heldTombstoneReader("4567"))
			if err == nil || len(batch.Effects) != 0 {
				t.Fatalf("err=%v effects=%d, want the original error and no effect", err, len(batch.Effects))
			}
			requirePaths(t, paths, "/repos/acme/api")
		})
	}
}

func TestRepositoryTombstoneNotWrittenWhenTheStoreHoldsNoSuchRepository(t *testing.T) {
	t.Parallel()
	answers := githubTombstoneAnswers(githubNotFound, githubNotFound, "/user", tombstoneAnswer{status: http.StatusOK, body: `{"login":"u"}`})
	batch, err, paths := collectGitHubTombstone(t, githubPATCredential(), answers, tombstoneReader{})
	if err == nil || len(batch.Effects) != 0 {
		t.Fatalf("a repository never stored has nothing to tombstone: err=%v effects=%d", err, len(batch.Effects))
	}
	requirePaths(t, paths, "/repos/acme/api")
}
