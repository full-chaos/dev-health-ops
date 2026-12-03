package providersync

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/fakehttp"
)

func artifactReadsScrape(t *testing.T, metrics *providerfoundation.Metrics) string {
	t.Helper()
	var buffer bytes.Buffer
	if err := metrics.WritePrometheus(&buffer); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	return buffer.String()
}

// The denominator of the artifact-skip ratio: every artifact read attempt is counted, healthy or skipped.
func TestGitHubTestsChunkedWalkCountsArtifactReads(t *testing.T) {
	doer := &githubTestsDownloadFailureDoer{t: t, artifacts: 2, noLocation: map[int]bool{1: true}}
	client := githubTestsClient(t, fakehttp.Client(doer))
	client.Metrics = providerfoundation.NewMetrics()

	if _, err := walkGitHubTestsChunksResult(t, client, 4); err != nil {
		t.Fatalf("walk returned err=%v", err)
	}
	want := `dev_health_provider_artifact_reads_total{provider="github",dataset="cicd"} 2`
	if got := artifactReadsScrape(t, client.Metrics); !strings.Contains(got, want) {
		t.Fatalf("metrics did not carry the reads:\nwant line: %s\ngot:\n%s", want, got)
	}
}

func TestGitHubTestsRouteCountsArtifactReads(t *testing.T) {
	doer := &githubTestsDownloadFailureDoer{t: t, artifacts: 2, noLocation: map[int]bool{1: true}}
	client := githubTestsClient(t, fakehttp.Client(doer))
	client.Metrics = providerfoundation.NewMetrics()

	if _, err := (GitHubTestsRouteHandler{}).Collect(
		context.Background(), nativeTestClaim("github", "cicd"), providerfoundation.Credential{},
		client, time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC),
	); err != nil {
		t.Fatalf("collect returned err=%v", err)
	}
	want := `dev_health_provider_artifact_reads_total{provider="github",dataset="cicd"} 2`
	if got := artifactReadsScrape(t, client.Metrics); !strings.Contains(got, want) {
		t.Fatalf("metrics did not carry the reads:\nwant line: %s\ngot:\n%s", want, got)
	}
}

// One test_report fetch (404) and one job artifact (gone): two read attempts, neither counted as a skip.
func TestGitLabTestsChunkedWalkCountsArtifactReads(t *testing.T) {
	claim := nativeTestClaim("gitlab", "tests")
	pipelines := gitLabAllRefPipelines()[1:2]
	pipelines[0].ReportStatus = http.StatusNotFound
	pipelines[0].ArtifactJobs = []gitLabAllRefArtifactJob{{ID: "21", Gone: true}}
	walk, client := gitLabAllRefCollectChunks(t, &gitLabAllRefDoer{t: t, pipelines: pipelines}, claim)
	if walk.err != nil {
		t.Fatalf("walk err=%v", walk.err)
	}
	want := `dev_health_provider_artifact_reads_total{provider="gitlab",dataset="tests"} 2`
	if got := gitLabAllRefPrometheus(t, client); !strings.Contains(got, want) {
		t.Fatalf("metrics did not carry the reads:\nwant line: %s\ngot:\n%s", want, got)
	}
}
