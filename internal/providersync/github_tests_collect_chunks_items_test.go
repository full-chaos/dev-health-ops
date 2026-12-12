package providersync

import (
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

// CHAOS-15383: a run item that does not decode names the runs route, in the runs phase and in the artifacts phase, and the
// run is not emitted.
func TestGitHubTestsCollectChunksRunItemDecodeNamesTheRunsRoute(t *testing.T) {
	t.Parallel()
	t.Run("runs phase", func(t *testing.T) {
		t.Parallel()
		doer, _ := collectChunksListingDoer(t, makeListingRuns(1, 2, listingSince, time.Minute))
		doer.intercept = func(request *http.Request) (*http.Response, error) {
			if request.URL.Path != "/repos/acme/api/actions/runs" {
				return nil, nil
			}
			return collectChunksStatus(request, http.StatusOK, `{"workflow_runs":[[]]}`), nil
		}
		result := collectChunksRunOf(t, collectChunksSpec{claim: openWindowClaim(), doer: doer})
		requireItemRouteFailure(t, result.err, githubRunsRoute)
		if len(result.emissions) != 0 {
			t.Errorf("emissions=%d, want none", len(result.emissions))
		}
	})
	t.Run("artifacts phase", func(t *testing.T) {
		t.Parallel()
		doer, _ := collectChunksListingDoer(t, makeListingRuns(1, 2, listingSince, time.Minute))
		doer.intercept = func(request *http.Request) (*http.Response, error) {
			if !collectChunksIsArtifactRunListing(request) {
				return nil, nil
			}
			return collectChunksStatus(request, http.StatusOK, `{"workflow_runs":[[]]}`), nil
		}
		result := collectChunksRunOf(t, collectChunksSpec{claim: openWindowClaim(), doer: doer})
		requireItemRouteFailure(t, result.err, githubRunsRoute)
		if got, want := collectChunksKinds(t, result.emissions), []string{"runs", "runs"}; !slices.Equal(got, want) {
			t.Errorf("emissions=%q, want %q: the runs only, none from the artifacts phase", got, want)
		}
	})
}

// CHAOS-15383: a job item that does not decode returns the bare normalization sentinel: the open phase compares it by identity.
func TestGitHubTestsCollectChunksJobItemDecodeStaysBare(t *testing.T) {
	t.Parallel()
	doer, _ := collectChunksListingDoer(t, makeListingRuns(1, 2, listingSince, time.Minute))
	doer.intercept = func(request *http.Request) (*http.Response, error) {
		if !strings.HasSuffix(request.URL.Path, "/jobs") {
			return nil, nil
		}
		return collectChunksStatus(request, http.StatusOK, `{"jobs":[[]]}`), nil
	}
	result := collectChunksRunOf(t, collectChunksSpec{claim: openWindowClaim(), doer: doer})
	if result.err != providerfoundation.ErrNormalizationInvalid {
		t.Errorf("err=%v, want exactly providerfoundation.ErrNormalizationInvalid", result.err)
	}
	if len(result.emissions) != 0 {
		t.Errorf("emissions=%d, want none", len(result.emissions))
	}
	if lines := collectChunksMetricLines(result.metrics, "dev_health_provider_per_run_truncation_total"); len(lines) != 0 {
		t.Errorf("truncation metric lines=%q, want none", lines)
	}
}

// CHAOS-15383: a run's jobs past the cap are recorded as a truncation only after the branch policy read succeeded; a policy
// read that fails with no HTTP status ends the call with that error and publishes no truncation (CHAOS-14518).
func TestGitHubTestsCollectChunksRunsPolicyTransportErrorEmitsNoTruncation(t *testing.T) {
	const metricName = "dev_health_provider_per_run_truncation_total"
	pullRequestRun := strings.Replace(githubTestsWorkflowRunsFixture(1, 1), `"pull_requests":[]`,
		`"pull_requests":[{"number":7,"base":{"ref":"main"}}]`, 1)
	newDoer := func(t *testing.T, protection func(*http.Request) (*http.Response, error)) *collectChunksDoer {
		t.Helper()
		inner := &githubTestsOversizedRunDoer{t: t, jobs: githubTestsMaxJobsPerRun + 25}
		doer := &collectChunksDoer{inner: inner}
		doer.intercept = func(request *http.Request) (*http.Response, error) {
			switch {
			case request.URL.Path == "/repos/acme/api/actions/runs":
				return collectChunksStatus(request, http.StatusOK, pullRequestRun), nil
			case strings.HasSuffix(request.URL.Path, "/protection/required_status_checks"):
				return protection(request)
			}
			return nil, nil
		}
		return doer
	}

	t.Run("transport error", func(t *testing.T) {
		doer := newDoer(t, func(*http.Request) (*http.Response, error) {
			return nil, errors.New("connection reset by peer")
		})
		result := collectChunksRunOf(t, collectChunksSpec{claim: nativeTestClaim("github", "cicd"), doer: doer, captureLogs: true})
		if result.err == nil || result.err.Error() != "provider request failed: transient route=/repos/{owner}/{repo}/branches/{branch}/protection/required_status_checks reason=other" {
			t.Errorf("err=%v, want the transport error of the policy read", result.err)
		}
		if len(result.emissions) != 0 {
			t.Errorf("emissions=%d, want none: the run is not emitted", len(result.emissions))
		}
		if lines := collectChunksMetricLines(result.metrics, metricName); len(lines) != 0 {
			t.Errorf("truncation metric lines=%q, want none", lines)
		}
		if got, want := collectChunksMessages(result.logs, slog.LevelWarn), []string{"provider transport error"}; !slices.Equal(got, want) {
			t.Errorf("warn lines=%q, want %q: the client's own line and no per-run cap line", got, want)
		}
	})

	t.Run("policy answered 404", func(t *testing.T) {
		doer := newDoer(t, func(request *http.Request) (*http.Response, error) {
			return collectChunksStatus(request, http.StatusNotFound, `{"message":"Not Found"}`), nil
		})
		result := collectChunksRunOf(t, collectChunksSpec{claim: nativeTestClaim("github", "cicd"), doer: doer, captureLogs: true})
		if result.err != nil {
			t.Fatalf("err=%v", result.err)
		}
		if got, want := collectChunksMetricLines(result.metrics, metricName), []string{
			`dev_health_provider_per_run_truncation_total{provider="github",dataset="cicd",component="run_jobs",cause="per_run_cap"} 1`,
		}; !slices.Equal(got, want) {
			t.Errorf("truncation metric lines=%q, want %q", got, want)
		}
		got := collectChunksLogLines(result.logs, "provider", "dataset", "component", "cause", "kept")
		if want := []string{
			"WARN provider per-run item cap reached; run committed with partial items provider=github dataset=cicd " +
				"component=run_jobs cause=per_run_cap kept=500",
		}; !slices.Equal(got, want) {
			t.Errorf("log lines=%q, want %q", got, want)
		}
	})
}
