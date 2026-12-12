package providersync

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/fakehttp"
)

// CHAOS-15383: CollectChunks refuses a call it cannot serve before it sends a request or emits a chunk.
func TestGitHubTestsCollectChunksRefusesAnInvalidCall(t *testing.T) {
	t.Parallel()
	var noContext context.Context
	rows := []struct {
		name   string
		claim  Claim
		client func(*providerfoundation.HTTPClient) *providerfoundation.HTTPClient
		resume string
		reason string
		noCtx  bool
		zero   bool
		noEmit bool
		want   error
	}{
		{name: "nil context", claim: nativeTestClaim("github", "tests"), noCtx: true, want: ErrInvalidConfiguration},
		{name: "empty claim", claim: Claim{}, want: ErrInvalidConfiguration},
		{name: "provider is not github", claim: func() Claim {
			claim := nativeTestClaim("github", "tests")
			claim.Provider = "gitlab"
			return claim
		}(), want: ErrInvalidConfiguration},
		{name: "dataset is not tests or cicd", claim: nativeTestClaim("github", "prs"), want: ErrInvalidConfiguration},
		{name: "nil client", claim: nativeTestClaim("github", "tests"), want: ErrInvalidConfiguration,
			client: func(*providerfoundation.HTTPClient) *providerfoundation.HTTPClient {
				return nil
			}},
		{name: "client is not github", claim: nativeTestClaim("github", "tests"), want: ErrInvalidConfiguration,
			client: func(client *providerfoundation.HTTPClient) *providerfoundation.HTTPClient {
				other := *client
				other.Provider = "gitlab"
				return &other
			}},
		{name: "client without a base URL", claim: nativeTestClaim("github", "tests"), want: ErrInvalidConfiguration,
			client: func(client *providerfoundation.HTTPClient) *providerfoundation.HTTPClient {
				other := *client
				other.BaseURL = nil
				return &other
			}},
		{name: "zero time", claim: nativeTestClaim("github", "tests"), zero: true, want: ErrInvalidConfiguration},
		{name: "nil emit", claim: nativeTestClaim("github", "tests"), noEmit: true, want: ErrInvalidConfiguration},
		{name: "repository id without an owner", claim: func() Claim {
			claim := nativeTestClaim("github", "tests")
			claim.SourceExternalID = "acme"
			return claim
		}(), want: ErrInvalidConfiguration},
		{name: "resume cursor is not JSON", claim: nativeTestClaim("github", "tests"), resume: "{", want: ErrChunkCheckpointConflict},
		{name: "resume cursor names no phase", claim: nativeTestClaim("github", "tests"), resume: "{}", want: ErrChunkCheckpointConflict},
		{name: "resume cursor with a negative index", claim: nativeTestClaim("github", "tests"),
			resume: `{"phase":"runs","index":-1}`, want: ErrChunkCheckpointConflict},
		{name: "resume cursor breaks the cut-runs invariant", claim: nativeTestClaim("github", "tests"),
			resume: `{"phase":"artifacts","next_url":"","index":0,"run_pages":1,"artifact_pages":1,"repo":"acme/api",` +
				`"archives_seen":0,"archives_unreadable":0,"ro":"2026-07-20T06:30:00Z","ak":"x"}`,
			reason: "github_tests_cut_runs", want: ErrChunkCheckpointConflict},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			doer, _ := collectChunksListingDoer(t, nil)
			client := githubTestsClient(t, fakehttp.Client(doer))
			if row.client != nil {
				client = row.client(client)
			}
			ctx := context.Background()
			if row.noCtx {
				ctx = noContext
			}
			normalizedAt := time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC)
			if row.zero {
				normalizedAt = time.Time{}
			}
			emitted := 0
			emit := func(ChunkRouteEmission) error {
				emitted++
				return nil
			}
			if row.noEmit {
				emit = nil
			}
			err := (GitHubTestsRouteHandler{}).CollectChunks(ctx, row.claim, providerfoundation.Credential{}, client, normalizedAt, row.resume, emit)
			if row.reason != "" {
				if want := row.want.Error() + " (" + row.reason + ")"; !errors.Is(err, row.want) || err.Error() != want {
					t.Errorf("err=%v, want %v with the reason %q", err, row.want, row.reason)
				}
			} else if err != row.want {
				t.Errorf("err=%v, want exactly %v", err, row.want)
			}
			if doer.requests() != 0 || emitted != 0 {
				t.Errorf("requests=%d emissions=%d, want none of either", doer.requests(), emitted)
			}
		})
	}
}

// CHAOS-15383: a handler bound out of range is refused before the repository read, with the sentinel and no request.
func TestGitHubTestsCollectChunksRefusesEveryBoundBeforeAnyRequest(t *testing.T) {
	t.Parallel()
	rows := []struct {
		name    string
		handler GitHubTestsRouteHandler
		want    string
	}{
		{"MaxRuns over the ceiling", GitHubTestsRouteHandler{MaxRuns: githubTestsMaxRuns + 1}, ErrInvalidConfiguration.Error()},
		{"MaxRuns negative", GitHubTestsRouteHandler{MaxRuns: -1}, ErrInvalidConfiguration.Error()},
		{"MaxArtifactsPerRun over the ceiling", GitHubTestsRouteHandler{MaxArtifactsPerRun: githubTestsMaxArtifacts + 1}, ErrInvalidConfiguration.Error()},
		{"MaxArtifactsPerRun negative", GitHubTestsRouteHandler{MaxArtifactsPerRun: -1}, ErrInvalidConfiguration.Error()},
		{"MaxJobPages over the ceiling", GitHubTestsRouteHandler{MaxJobPages: nativeMaxPages + 1}, ErrInvalidConfiguration.Error()},
		{"MaxJobPages negative", GitHubTestsRouteHandler{MaxJobPages: -1}, ErrInvalidConfiguration.Error()},
		{"MaxWalkRecords over the ceiling", GitHubTestsRouteHandler{MaxWalkRecords: githubTestsMaxWalkRecords + 1}, ErrInvalidConfiguration.Error()},
		{"MaxWalkRecords negative", GitHubTestsRouteHandler{MaxWalkRecords: -1}, ErrInvalidConfiguration.Error()},
		{"LateRerunMaxPages over the ceiling", GitHubTestsRouteHandler{LateRerunMaxPages: githubTestsLateRerunMaxPages + 1}, ErrInvalidConfiguration.Error()},
		{"MaxJobPages whose reach does not pass the per-run cap", GitHubTestsRouteHandler{MaxJobPages: 1}, "provider sync configuration is invalid: MaxJobPages=1 x per_page=100 = 100 does not exceed the 500-item per-run cap, so a per-run page budget stop would withhold the watermark on every future window and stall the source permanently; set MaxJobPages to at least 6"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			doer, _ := collectChunksListingDoer(t, makeListingRuns(1, 2, listingSince, time.Minute))
			result := collectChunksRunOf(t, collectChunksSpec{handler: row.handler, claim: openWindowClaim(), doer: doer})
			if result.err == nil || !errors.Is(result.err, ErrInvalidConfiguration) || result.err.Error() != row.want {
				t.Errorf("err=%q, want %q wrapping ErrInvalidConfiguration", result.err, row.want)
			}
			if doer.requests() != 0 || len(result.emissions) != 0 {
				t.Errorf("requests=%d emissions=%d, want none of either", doer.requests(), len(result.emissions))
			}
		})
	}
}

// CHAOS-15383: a repository read that fails ends the call with the provider error of the status and emits nothing.
func TestGitHubTestsCollectChunksRepositoryReadFailureEmitsNothing(t *testing.T) {
	t.Parallel()
	rows := []struct {
		status int
		class  providerfoundation.ErrorClass
		text   string
	}{
		{http.StatusNotFound, providerfoundation.ErrorNotFound, "provider request failed: not_found status=404 route=/repos/{owner}/{repo}"},
		{http.StatusForbidden, providerfoundation.ErrorAuthentication, "provider request failed: authentication status=403 route=/repos/{owner}/{repo}"},
		{http.StatusInternalServerError, providerfoundation.ErrorTransient, "provider request failed: transient status=500 route=/repos/{owner}/{repo}"},
	}
	for _, row := range rows {
		t.Run(http.StatusText(row.status), func(t *testing.T) {
			t.Parallel()
			doer, _ := collectChunksListingDoer(t, makeListingRuns(1, 2, listingSince, time.Minute))
			doer.intercept = func(request *http.Request) (*http.Response, error) {
				if request.URL.Path != "/repos/acme/api" {
					return nil, nil
				}
				return &http.Response{StatusCode: row.status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("{}")), Request: request}, nil
			}
			result := collectChunksRunOf(t, collectChunksSpec{claim: openWindowClaim(), doer: doer})
			var providerErr *providerfoundation.ProviderError
			if !errors.As(result.err, &providerErr) || providerErr.Class != row.class || providerErr.StatusCode != row.status {
				t.Fatalf("err=%v, want a provider error of class %s status %d", result.err, row.class, row.status)
			}
			if result.err.Error() != row.text {
				t.Errorf("err text=%q, want %q", result.err.Error(), row.text)
			}
			if doer.requests() != 1 || len(result.emissions) != 0 {
				t.Errorf("requests=%d emissions=%d, want the one repository read and no emission", doer.requests(), len(result.emissions))
			}
		})
	}
}

type collectChunksIdentityFailure struct {
	err error
}

func (reader collectChunksIdentityFailure) StoredRepoIdentities(context.Context, Claim, int64, string) ([]GitLabStoredRepoIdentity, error) {
	return nil, reader.err
}

func (reader collectChunksIdentityFailure) StoredRepoIdentitiesAtPaths(context.Context, Claim, []string) ([]GitLabStoredRepoIdentity, error) {
	return nil, reader.err
}

// CHAOS-15383: a repository identity that cannot be resolved ends the call with the reader's own error after the one repository read.
func TestGitHubTestsCollectChunksRepoIdentityFailureEmitsNothing(t *testing.T) {
	t.Parallel()
	failure := errors.New("identity store is down")
	doer, _ := collectChunksListingDoer(t, makeListingRuns(1, 2, listingSince, time.Minute))
	handler := GitHubTestsRouteHandler{RepoIdentity: collectChunksIdentityFailure{err: failure}}
	result := collectChunksRunOf(t, collectChunksSpec{handler: handler, claim: openWindowClaim(), doer: doer})
	if result.err != failure {
		t.Errorf("err=%v, want exactly the reader's error", result.err)
	}
	if doer.requests() != 1 || len(result.emissions) != 0 {
		t.Errorf("requests=%d emissions=%d, want the one repository read and no emission", doer.requests(), len(result.emissions))
	}
}
