package providersync

import (
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

// collectChunksArtifactAnswer is the rich fixture with the requests answer takes over answered by answer.
func collectChunksArtifactAnswer(t *testing.T, answer func(*http.Request) *http.Response) (*collectChunksDoer, GitHubTestsRouteHandler) {
	t.Helper()
	doer, handler := collectChunksRichFixture(t, 4, true)
	fixture := doer.intercept
	doer.intercept = func(request *http.Request) (*http.Response, error) {
		if response := answer(request); response != nil {
			return response, nil
		}
		return fixture(request)
	}
	return doer, handler
}

// CHAOS-15383: the artifact listing of a run that cannot be read, or whose items do not decode, fails the unit; no run of
// the artifacts phase is emitted.
func TestGitHubTestsCollectChunksArtifactListingDecodeFailures(t *testing.T) {
	t.Parallel()
	listsArtifacts := func(request *http.Request) bool {
		return strings.HasPrefix(request.URL.Path, "/repos/acme/api/actions/runs/") && strings.HasSuffix(request.URL.Path, "/artifacts")
	}
	rows := []struct {
		name   string
		answer func(*http.Request) *http.Response
		check  func(*testing.T, error)
	}{
		{"listing fails", func(request *http.Request) *http.Response {
			if !listsArtifacts(request) {
				return nil
			}
			return collectChunksStatus(request, http.StatusInternalServerError, "{}")
		}, func(t *testing.T, err error) {
			var providerErr *providerfoundation.ProviderError
			if !errors.As(err, &providerErr) || providerErr.Class != providerfoundation.ErrorTransient || providerErr.StatusCode != 500 {
				t.Errorf("err=%v, want a transient provider error of status 500", err)
			}
			if want := "provider request failed: transient status=500 route=/repos/{owner}/{repo}/actions/runs/{run}/artifacts"; err.Error() != want {
				t.Errorf("err text=%q, want %q", err.Error(), want)
			}
		}},
		{"artifact item does not decode", func(request *http.Request) *http.Response {
			if !listsArtifacts(request) {
				return nil
			}
			return collectChunksStatus(request, http.StatusOK, `{"artifacts":[[]]}`)
		}, func(t *testing.T, err error) {
			requireItemRouteFailure(t, err, githubRunArtifactsRoute)
		}},
		{"artifact without an id", func(request *http.Request) *http.Response {
			if !listsArtifacts(request) {
				return nil
			}
			return collectChunksStatus(request, http.StatusOK, `{"artifacts":[{"name":"x"}]}`)
		}, func(t *testing.T, err error) {
			if err != providerfoundation.ErrNormalizationInvalid {
				t.Errorf("err=%v, want exactly providerfoundation.ErrNormalizationInvalid", err)
			}
		}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			doer, handler := collectChunksArtifactAnswer(t, row.answer)
			result := collectChunksRunOf(t, collectChunksSpec{handler: handler, claim: openWindowClaim(), doer: doer})
			if result.err == nil {
				t.Fatal("err=nil, want the unit to fail")
			}
			row.check(t, result.err)
			if got, want := collectChunksKinds(t, result.emissions), []string{"runs", "runs", "runs", "runs"}; !slices.Equal(got, want) {
				t.Errorf("emissions=%q, want %q: the runs only", got, want)
			}
		})
	}
}

// CHAOS-15383: an archive whose directory cannot be read fails the unit, after the probe and the one failed range read of it,
// and with no run of the artifacts phase emitted.
func TestGitHubTestsCollectChunksAdmissionFailureFailsTheUnit(t *testing.T) {
	t.Parallel()
	admission := newGitHubTestsAdmissionDoer(t, "77", githubTestsAdmissionFixture(t, "shard-a", "shard-b", "race-json-x"))
	admission.direct = true
	doer := &collectChunksDoer{inner: admission}
	doer.intercept = func(request *http.Request) (*http.Response, error) {
		if strings.HasSuffix(request.URL.Path, "/zip") && request.Header.Get("Range") != "" {
			return collectChunksStatus(request, http.StatusInternalServerError, "{}"), nil
		}
		return nil, nil
	}
	result := collectChunksRunOf(t, collectChunksSpec{
		handler: GitHubTestsRouteHandler{MaxArtifactsPerRun: 2}, claim: nativeTestClaim("github", "cicd"), doer: doer,
	})
	var providerErr *providerfoundation.ProviderError
	if !errors.As(result.err, &providerErr) || providerErr.Class != providerfoundation.ErrorTransient || providerErr.StatusCode != 500 {
		t.Fatalf("err=%v, want a transient provider error of status 500", result.err)
	}
	if want := "provider request failed: transient status=500 route=/repos/{owner}/{repo}/actions/artifacts/{artifact}/zip"; result.err.Error() != want {
		t.Errorf("err text=%q, want %q", result.err.Error(), want)
	}
	zips := 0
	for _, path := range doer.paths {
		if strings.HasSuffix(path, "/zip") {
			zips++
		}
	}
	if zips != 2 {
		t.Errorf("zip requests=%d, want the probe and the one failed range read", zips)
	}
	if got, want := collectChunksKinds(t, result.emissions), []string{"runs", "runs"}; !slices.Equal(got, want) {
		t.Errorf("emissions=%q, want %q: the runs only", got, want)
	}
}
