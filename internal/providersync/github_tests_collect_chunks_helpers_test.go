package providersync

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/fakehttp"
)

// collectChunksDoer counts and records every request, and lets a cell answer a request itself: intercept returns a nil
// response and a nil error to pass the request on to inner.
type collectChunksDoer struct {
	inner     providerfoundation.HTTPDoer
	intercept func(*http.Request) (*http.Response, error)
	mu        sync.Mutex
	paths     []string
	uris      []string
}

func (doer *collectChunksDoer) Do(request *http.Request) (*http.Response, error) {
	doer.mu.Lock()
	doer.paths = append(doer.paths, request.URL.Path)
	doer.uris = append(doer.uris, request.URL.RequestURI())
	intercept := doer.intercept
	doer.mu.Unlock()
	if intercept != nil {
		if response, err := intercept(request); response != nil || err != nil {
			return response, err
		}
	}
	return doer.inner.Do(request)
}

func (doer *collectChunksDoer) requests() int {
	doer.mu.Lock()
	defer doer.mu.Unlock()
	return len(doer.paths)
}

// collectChunksSpec is one CollectChunks call. A zero ctx is context.Background and a nil metrics a new one; emitHook sees
// each emission after it is recorded and its error is what emit returns.
type collectChunksSpec struct {
	handler     GitHubTestsRouteHandler
	claim       Claim
	doer        *collectChunksDoer
	resume      string
	ctx         context.Context
	emitHook    func(count int, emission ChunkRouteEmission) error
	captureLogs bool
	metrics     *providerfoundation.Metrics
	// budget, when set, is the client's budget store under the medium class, whose "-prefetch" row lets the artifact
	// prefetch run (CHAOS-14542); nil leaves the client without a budget, so the walk stays serial.
	budget *prefetchCellStore
}

type collectChunksResult struct {
	err       error
	emissions []ChunkRouteEmission
	metrics   string
	logs      []slog.Record
}

func collectChunksRunOf(t *testing.T, spec collectChunksSpec) collectChunksResult {
	t.Helper()
	result := collectChunksResult{}
	var records *[]slog.Record
	if spec.captureLogs {
		records = captureMembershipLogs(t)
	}
	client := githubTestsClient(t, fakehttp.Client(spec.doer))
	client.Metrics = spec.metrics
	if client.Metrics == nil {
		client.Metrics = providerfoundation.NewMetrics()
	}
	if spec.budget != nil {
		limit, _ := providerfoundation.CostClassBudgetLimit("medium")
		client.Budget = spec.budget
		client.BudgetKey = providerfoundation.BudgetKey{Provider: "github", OrgID: "f0f0f0f0", Host: "api.github.com", CostClass: "medium", Limit: limit, TTL: time.Minute}
	}
	ctx := spec.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	normalizedAt := time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC)
	result.err = spec.handler.CollectChunks(ctx, spec.claim, providerfoundation.Credential{}, client, normalizedAt, spec.resume,
		func(emission ChunkRouteEmission) error {
			result.emissions = append(result.emissions, emission)
			if spec.emitHook != nil {
				return spec.emitHook(len(result.emissions), emission)
			}
			return nil
		})
	var rendered bytes.Buffer
	if err := client.Metrics.WritePrometheus(&rendered); err != nil {
		t.Fatal(err)
	}
	result.metrics = rendered.String()
	if records != nil {
		result.logs = append([]slog.Record(nil), *records...)
	}
	return result
}

// final is the last emission, which must be the one Final emission of the call.
func (result collectChunksResult) final(t *testing.T) ChunkRouteEmission {
	t.Helper()
	if len(result.emissions) == 0 || !result.emissions[len(result.emissions)-1].Final {
		t.Fatalf("emissions=%d, want the last one to be Final (err=%v)", len(result.emissions), result.err)
	}
	for _, emission := range result.emissions[:len(result.emissions)-1] {
		if emission.Final {
			t.Fatal("a Final emission came before the last emission")
		}
	}
	return result.emissions[len(result.emissions)-1]
}

// collectChunksLogLines renders each slog record as "LEVEL message key=value ..." over the keys given, in the order of keys.
func collectChunksLogLines(records []slog.Record, keys ...string) []string {
	lines := make([]string, 0, len(records))
	for _, record := range records {
		line := record.Level.String() + " " + record.Message
		attrs := membershipLogAttrs(record)
		for _, key := range keys {
			if value, found := attrs[key]; found {
				line += fmt.Sprintf(" %s=%v", key, value)
			}
		}
		lines = append(lines, line)
	}
	return lines
}

// collectChunksMessages is the messages of the records at one level, in order.
func collectChunksMessages(records []slog.Record, level slog.Level) []string {
	var messages []string
	for _, record := range records {
		if record.Level == level {
			messages = append(messages, record.Message)
		}
	}
	return messages
}

// collectChunksMetricLines is the lines of a Prometheus text that start with name.
func collectChunksMetricLines(rendered, name string) []string {
	var lines []string
	for _, line := range bytes.Split([]byte(rendered), []byte("\n")) {
		if bytes.HasPrefix(line, []byte(name)) {
			lines = append(lines, string(line))
		}
	}
	return lines
}

// collectChunksListingDoer is the listing fake behind a counting doer, with the repository the route resolves.
func collectChunksListingDoer(t *testing.T, runs []listingRun) (*collectChunksDoer, *listingFake) {
	t.Helper()
	fake := newListingFake(t, runs)
	return &collectChunksDoer{inner: fake}, fake
}

// collectChunksRichFixture is a walk that reaches every phase: completed runs of the midnight window (so the deep range
// runs too), a JUnit report artifact per run, and one stale open row whose run the provider still has. The reader is
// fresh for each call, and the listing is the same for each call. Without artifacts the artifacts phase lists no run, so
// the walk goes from its coalescable run emissions straight to the open phase.
func collectChunksRichFixture(t *testing.T, runs int, artifacts bool) (*collectChunksDoer, GitHubTestsRouteHandler) {
	t.Helper()
	repoID := listingRepoID(t)
	stale := listingSince.Add(-30 * 24 * time.Hour)
	fake := newListingFake(t, makeListingRuns(1, runs, listingSince, time.Minute))
	fake.byID[7001] = listingRun{id: 7001, created: stale, updated: stale.Add(time.Hour), status: "completed", conclusion: "success"}
	reader := &fakeOpenRuns{rows: []githubTestsPipelineRow{openRow(repoID, "7001", stale, "running")}}
	archive := githubTestsZip(t, map[string]string{"junit.xml": completenessJUnit("rich-", 2)})
	const runsPrefix = "/repos/acme/api/actions/runs/"
	const artifactsPrefix = "/repos/acme/api/actions/artifacts/"
	doer := &collectChunksDoer{inner: fake}
	doer.intercept = func(request *http.Request) (*http.Response, error) {
		path := request.URL.Path
		header := http.Header{"Content-Type": {"application/json"}}
		switch {
		case !artifacts && collectChunksIsArtifactRunListing(request):
			return githubTestsHTTPResponse(request, header, `{"workflow_runs":[]}`), nil
		case strings.HasPrefix(path, runsPrefix) && strings.HasSuffix(path, "/artifacts"):
			id, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(path, runsPrefix), "/artifacts"))
			if err != nil {
				t.Errorf("unexpected request %s", path)
			}
			body := fmt.Sprintf(`{"artifacts":[{"id":%d,"name":"report-%d","expired":false,"size_in_bytes":%d}]}`, 1000+id, id, len(archive))
			return githubTestsHTTPResponse(request, header, body), nil
		case strings.HasPrefix(path, artifactsPrefix) && strings.HasSuffix(path, "/zip"):
			return &http.Response{
				StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/zip"}},
				Body: io.NopCloser(bytes.NewReader(archive)), Request: request,
			}, nil
		}
		return nil, nil
	}
	return doer, GitHubTestsRouteHandler{OpenRuns: reader, CoalesceRuns: true}
}

// collectChunksIsArtifactRunListing says a request is the run listing of the artifacts phase of openWindowClaim, which the
// route asks from the artifact lower bound, not from the refresh lookback of the runs phase.
func collectChunksIsArtifactRunListing(request *http.Request) bool {
	created := request.URL.Query().Get("created")
	return request.URL.Path == "/repos/acme/api/actions/runs" &&
		strings.HasPrefix(created, githubTestsArtifactRunsCreatedFrom(openWindowClaim())+"..")
}

// collectChunksStatus answers a request with a status and a JSON body.
func collectChunksStatus(request *http.Request, status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(strings.NewReader(body)), Request: request,
	}
}

// collectChunksKindOf names an emission: final, barrier, or the phase of its cursor before it.
func collectChunksKindOf(t *testing.T, emission ChunkRouteEmission) string {
	t.Helper()
	if emission.Final {
		return "final"
	}
	if emission.Barrier {
		return "barrier"
	}
	cursor, err := decodeGitHubTestsChunkCursor(emission.CursorBefore)
	if err != nil {
		t.Fatal(err)
	}
	return cursor.Phase
}

// collectChunksKinds is collectChunksKindOf of each emission, in order.
func collectChunksKinds(t *testing.T, emissions []ChunkRouteEmission) []string {
	t.Helper()
	kinds := make([]string, 0, len(emissions))
	for _, emission := range emissions {
		kinds = append(kinds, collectChunksKindOf(t, emission))
	}
	return kinds
}

// collectChunksWantExit checks the exact request count of a call and the exact kinds of its emissions, in order.
func collectChunksWantExit(t *testing.T, result collectChunksResult, doer *collectChunksDoer, wantRequests int, wantKinds []string) {
	t.Helper()
	if got := doer.requests(); got != wantRequests {
		t.Errorf("requests=%d, want %d", got, wantRequests)
	}
	if got := collectChunksKinds(t, result.emissions); !slices.Equal(got, wantKinds) {
		t.Errorf("emissions=%q, want %q", got, wantKinds)
	}
}

// collectChunksFullLines renders each record as "LEVEL message key=value ..." with every attribute, in the order it was logged.
func collectChunksFullLines(records []slog.Record) []string {
	lines := make([]string, 0, len(records))
	for _, record := range records {
		line := record.Level.String() + " " + record.Message
		record.Attrs(func(attr slog.Attr) bool {
			line += fmt.Sprintf(" %s=%v", attr.Key, attr.Value.Any())
			return true
		})
		lines = append(lines, line)
	}
	return lines
}
