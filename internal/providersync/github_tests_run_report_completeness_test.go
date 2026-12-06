package providersync

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/fakehttp"
)

// CHAOS-13826: the chunked GitHub tests route writes one testops_run_report_completeness row per walked run that has report
// artifacts: complete, or partial with each loss cause. This file names the destination and its columns as strings, so it builds
// on a tree without the writer: there it is the red cell (no such effect row).

type completenessArtifact struct {
	name     string
	expired  bool
	missing  bool // listed, but the download answers 404
	body     []byte
	listSize int // 0 = len(body)
}

type completenessDoer struct {
	t         *testing.T
	runs      string
	artifacts []completenessArtifact
	// fillers are non-report artifacts (".dockerbuild") listed after artifacts; nextPage adds a Link rel="next" to the listing, so
	// the one page the route reads ends at its page budget.
	fillers  int
	nextPage bool
}

func (doer *completenessDoer) Do(request *http.Request) (*http.Response, error) {
	doer.t.Helper()
	header := http.Header{"Content-Type": {"application/json"}}
	path := request.URL.Path
	switch {
	case path == "/repos/acme/api":
		return githubTestsHTTPResponse(request, header, gitHubRepositoryFixture), nil
	case path == "/repos/acme/api/actions/runs":
		return githubTestsHTTPResponse(request, header, doer.runs), nil
	case strings.HasSuffix(path, "/jobs"):
		return githubTestsHTTPResponse(request, header, `{"jobs":[]}`), nil
	case strings.HasSuffix(path, "/artifacts"):
		items := make([]string, 0, len(doer.artifacts))
		for index, artifact := range doer.artifacts {
			size := artifact.listSize
			if size == 0 {
				size = len(artifact.body)
			}
			items = append(items, fmt.Sprintf(`{"id":%d,"name":%q,"expired":%t,"size_in_bytes":%d}`, index+1, artifact.name, artifact.expired, size))
		}
		for filler := range doer.fillers {
			items = append(items, fmt.Sprintf(`{"id":%d,"name":"image-%d.dockerbuild","expired":false,"size_in_bytes":10}`, 1000+filler, filler))
		}
		if doer.nextPage {
			next := *request.URL
			query := next.Query()
			query.Set("page", "2")
			next.RawQuery = query.Encode()
			header.Set("Link", "<"+next.String()+`>; rel="next"`)
		}
		return githubTestsHTTPResponse(request, header, `{"artifacts":[`+strings.Join(items, ",")+`]}`), nil
	case strings.HasPrefix(path, "/repos/acme/api/actions/artifacts/") && strings.HasSuffix(path, "/zip"):
		id, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(path, "/repos/acme/api/actions/artifacts/"), "/zip"))
		if err != nil || id < 1 || id > len(doer.artifacts) || doer.artifacts[id-1].expired {
			doer.t.Fatalf("unexpected download %s", path)
		}
		if doer.artifacts[id-1].missing {
			return &http.Response{StatusCode: http.StatusNotFound, Header: header, Body: io.NopCloser(strings.NewReader(`{"message":"Not Found"}`)), Request: request}, nil
		}
		return &http.Response{
			StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/zip"}},
			Body: io.NopCloser(bytes.NewReader(doer.artifacts[id-1].body)), Request: request,
		}, nil
	}
	doer.t.Fatalf("unexpected request %s", request.URL.String())
	return nil, nil
}

// completenessRuns lists the given run ids (one item each, so an id given twice is listed twice) at the given attempt.
func completenessRuns(attempt int, ids ...int) string {
	items := make([]string, 0, len(ids))
	for _, id := range ids {
		items = append(items, fmt.Sprintf(`{"id":%d,"name":"CI","status":"completed","conclusion":"success","created_at":"2026-07-22T10:00:00Z",`+
			`"run_started_at":"2026-07-22T10:01:00Z","updated_at":"2026-07-22T10:05:00Z","run_attempt":%d,"event":"push","head_sha":"abc",`+
			`"head_branch":"main","html_url":"https://github.com/acme/api/actions/runs/%d","pull_requests":[]}`, id, attempt, id))
	}
	return `{"workflow_runs":[` + strings.Join(items, ",") + `]}`
}

type completenessRow struct {
	RunID           string   `json:"run_id"`
	RunAttempt      int64    `json:"run_attempt"`
	Provider        string   `json:"provider"`
	Complete        bool     `json:"complete"`
	Reasons         []string `json:"reasons"`
	ReportsExpected int64    `json:"reports_expected"`
	ReportsAdmitted int64    `json:"reports_admitted"`
}

func completenessRows(t *testing.T, handler GitHubTestsRouteHandler, doer *completenessDoer) ([]completenessRow, CompleteRouteBatch) {
	t.Helper()
	final, effects := walkGitHubTestsChunksCapturingEffects(t, handler, nativeTestClaim("github", "cicd"), githubTestsClient(t, fakehttp.Client(doer)), 4)
	var rows []completenessRow
	for _, effect := range effects {
		if effect.Destination != "testops_run_report_completeness" {
			continue
		}
		for _, raw := range effect.Rows {
			var row completenessRow
			if err := json.Unmarshal(raw, &row); err != nil {
				t.Fatal(err)
			}
			rows = append(rows, row)
		}
	}
	return rows, final
}

func completenessJUnit(prefix string, cases int) string {
	var body strings.Builder
	body.WriteString(`<testsuites><testsuite name="` + prefix + `suite" time="1.5">`)
	for index := 1; index <= cases; index++ {
		body.WriteString(`<testcase name="` + prefix + `case-` + strconv.Itoa(index) + `" classname="pkg" time="0.` + strconv.Itoa(index) + `"/>`)
	}
	body.WriteString(`</testsuite></testsuites>`)
	return body.String()
}

func TestGitHubTestsRunReportCompletenessRows(t *testing.T) {
	readable := func(prefix string) []byte {
		return githubTestsZip(t, map[string]string{"junit.xml": completenessJUnit(prefix, 2)})
	}
	copyOf := readable("same-")
	failedCopy := func(message string) []byte {
		return githubTestsZip(t, map[string]string{"junit.xml": `<testsuites><testsuite name="same-suite" time="1.5">` +
			`<testcase name="same-case-1" classname="pkg" time="0.1"><failure message="` + message + `">boom</failure></testcase>` +
			`<testcase name="same-case-2" classname="pkg" time="0.2"/></testsuite></testsuites>`})
	}
	logsOnly := githubTestsZip(t, map[string]string{"output.log": "build log", "manifest.json": "{}"})
	cells := []struct {
		name      string
		handler   GitHubTestsRouteHandler
		attempt   int
		runs      []int
		artifacts []completenessArtifact
		want      []completenessRow
	}{
		{
			name:      "every report read is complete",
			artifacts: []completenessArtifact{{name: "test-results-a", body: readable("a-")}, {name: "test-results-b", body: readable("b-")}},
			want:      []completenessRow{{RunID: "1", RunAttempt: 1, Provider: "github_actions", Complete: true, Reasons: []string{}, ReportsExpected: 2, ReportsAdmitted: 2}},
		},
		{
			name:      "an archive that does not open is partial",
			artifacts: []completenessArtifact{{name: "test-results-a", body: readable("a-")}, {name: "test-results-b", body: []byte("not a zip archive")}},
			want:      []completenessRow{{RunID: "1", RunAttempt: 1, Provider: "github_actions", Reasons: []string{"unreadable_archive"}, ReportsExpected: 2, ReportsAdmitted: 1}},
		},
		{
			name:      "an expired report is partial",
			artifacts: []completenessArtifact{{name: "test-results-a", body: readable("a-")}, {name: "test-results-b", expired: true, body: readable("b-")}},
			want:      []completenessRow{{RunID: "1", RunAttempt: 1, Provider: "github_actions", Reasons: []string{"artifact_expired"}, ReportsExpected: 2, ReportsAdmitted: 1}},
		},
		{
			name:    "a report over the size cap is partial",
			handler: GitHubTestsRouteHandler{MaxArtifactBytes: 4096},
			// The body itself is over the cap and the doer serves no byte ranges, so the over-cap range read cannot run.
			artifacts: []completenessArtifact{{name: "test-results-a", body: readable("a-")}, {name: "test-results-b", body: append(readable("b-"), make([]byte, 5000)...)}},
			want:      []completenessRow{{RunID: "1", RunAttempt: 1, Provider: "github_actions", Reasons: []string{"artifact_oversized"}, ReportsExpected: 2, ReportsAdmitted: 1}},
		},
		{
			name:    "artifacts over the per-run cap are partial",
			handler: GitHubTestsRouteHandler{MaxArtifactsPerRun: 2},
			artifacts: []completenessArtifact{
				{name: "test-results-a", body: readable("a-")}, {name: "test-results-b", body: readable("b-")}, {name: "test-results-c", body: readable("c-")},
			},
			want: []completenessRow{{RunID: "1", RunAttempt: 1, Provider: "github_actions", Reasons: []string{"per_run_cap"}, ReportsExpected: 3, ReportsAdmitted: 2}},
		},
		{
			// acp ruling C7: the producer drops a copy only when it is lossless, so the run stays complete.
			name:      "a lossless dropped copy is complete",
			artifacts: []completenessArtifact{{name: "test-results-a", body: copyOf}, {name: "test-results-b", body: copyOf}},
			want:      []completenessRow{{RunID: "1", RunAttempt: 1, Provider: "github_actions", Complete: true, Reasons: []string{}, ReportsExpected: 2, ReportsAdmitted: 1}},
		},
		{
			// A copy whose failure message differs (same cases, same outcomes) is not lossless: every artifact is kept and the run
			// names the mismatch.
			name:      "a lossy copy is an aggregate mismatch",
			artifacts: []completenessArtifact{{name: "test-results-a", body: failedCopy("a")}, {name: "test-results-b", body: failedCopy("b")}},
			want:      []completenessRow{{RunID: "1", RunAttempt: 1, Provider: "github_actions", Reasons: []string{"aggregate_mismatch"}, ReportsExpected: 2, ReportsAdmitted: 2}},
		},
		{
			name:    "a re-run attempt is its own key",
			attempt: 3,
			artifacts: []completenessArtifact{
				{name: "test-results-a", body: readable("a-")},
			},
			want: []completenessRow{{RunID: "1", RunAttempt: 3, Provider: "github_actions", Complete: true, Reasons: []string{}, ReportsExpected: 1, ReportsAdmitted: 1}},
		},
		{
			// The second walk of the run does not record the expired artifact again (marker dedup); its row still names it.
			name:      "a run walked twice in a unit names its expired report both times",
			runs:      []int{1, 1},
			artifacts: []completenessArtifact{{name: "test-results-a", body: readable("a-")}, {name: "test-results-b", expired: true, body: readable("b-")}},
			want: []completenessRow{
				{RunID: "1", RunAttempt: 1, Provider: "github_actions", Reasons: []string{"artifact_expired"}, ReportsExpected: 2, ReportsAdmitted: 1},
				{RunID: "1", RunAttempt: 1, Provider: "github_actions", Reasons: []string{"artifact_expired"}, ReportsExpected: 2, ReportsAdmitted: 1},
			},
		},
		{
			name:      "a report deleted between listing and download is partial",
			artifacts: []completenessArtifact{{name: "test-results-a", body: readable("a-")}, {name: "test-results-b", missing: true, body: readable("b-")}},
			want:      []completenessRow{{RunID: "1", RunAttempt: 1, Provider: "github_actions", Reasons: []string{"artifact_not_found"}, ReportsExpected: 2, ReportsAdmitted: 1}},
		},
		{
			name:      "an archive with no report file in it is not a report source",
			artifacts: []completenessArtifact{{name: "test-results-a", body: readable("a-")}, {name: "test-results-logs", body: logsOnly}},
			want:      []completenessRow{{RunID: "1", RunAttempt: 1, Provider: "github_actions", Complete: true, Reasons: []string{}, ReportsExpected: 1, ReportsAdmitted: 1}},
		},
		{
			name:      "a run whose only archive holds no report file has no row",
			artifacts: []completenessArtifact{{name: "test-results-logs", body: logsOnly}},
			want:      nil,
		},
		{
			name:      "a run with no report artifact has no row",
			artifacts: nil,
			want:      nil,
		},
	}
	for _, cell := range cells {
		t.Run(cell.name, func(t *testing.T) {
			attempt := cell.attempt
			if attempt == 0 {
				attempt = 1
			}
			runs := cell.runs
			if runs == nil {
				runs = []int{1}
			}
			got, final := completenessRows(t, cell.handler, &completenessDoer{t: t, runs: completenessRuns(attempt, runs...), artifacts: cell.artifacts})
			if !slices.EqualFunc(got, cell.want, func(a, b completenessRow) bool {
				return a.RunID == b.RunID && a.RunAttempt == b.RunAttempt && a.Provider == b.Provider && a.Complete == b.Complete &&
					slices.Equal(a.Reasons, b.Reasons) && a.ReportsExpected == b.ReportsExpected && a.ReportsAdmitted == b.ReportsAdmitted
			}) {
				t.Fatalf("completeness rows %+v, want %+v (unit result reports_complete=%v incomplete=%v)",
					got, cell.want, final.Result["reports_complete"], final.Result["incomplete"])
			}
		})
	}
}

// CHAOS-15031: a run whose one listing page of 100 ends at the page budget while at most 25 of its artifacts are report candidates
// (the rest are .dockerbuild bundles the selection seam drops before the cap) is not capped, so only the page budget is recorded.
// That stop repeats on every walk with the same page, so it advances the watermark like a positively observed bound; the unit
// still says the listing was cut: reports_complete false, the run_artifacts per_run_page_budget observation, and the run's
// completeness reason, on every walk.
func TestGitHubTestsArtifactListingPastTheFirstPageWithFewReportsAdvancesTheWatermark(t *testing.T) {
	artifacts := make([]completenessArtifact, 0, 3)
	for index := 1; index <= 3; index++ {
		prefix := "r" + strconv.Itoa(index) + "-"
		artifacts = append(artifacts, completenessArtifact{
			name: "test-results-" + strconv.Itoa(index),
			body: githubTestsZip(t, map[string]string{"junit.xml": completenessJUnit(prefix, 2)}),
		})
	}
	for walkNumber := 1; walkNumber <= 2; walkNumber++ {
		doer := &completenessDoer{t: t, runs: completenessRuns(1, 1), artifacts: artifacts, fillers: 97, nextPage: true}
		rows, final := completenessRows(t, GitHubTestsRouteHandler{}, doer)
		if final.Watermark == nil {
			t.Fatalf("walk %d: the watermark was withheld for a run whose listing ended at its page budget", walkNumber)
		}
		if complete, ok := final.Result[GitHubTestsResultKeyReportsComplete].(bool); !ok || complete {
			t.Fatalf("walk %d: reports_complete=%#v, want false", walkNumber, final.Result[GitHubTestsResultKeyReportsComplete])
		}
		incomplete, _ := final.Result[GitHubTestsResultKeyIncomplete].([]GitHubTestsIncomplete)
		wantIncomplete := []GitHubTestsIncomplete{{Component: githubTestsRunArtifactsComponent, Cause: githubTestsPerRunPageBudgetCause, Count: 1}}
		if !slices.Equal(incomplete, wantIncomplete) {
			t.Fatalf("walk %d: incomplete %+v, want exactly %+v", walkNumber, incomplete, wantIncomplete)
		}
		if len(rows) != 1 || rows[0].Complete || !slices.Equal(rows[0].Reasons, []string{githubTestsPerRunPageBudgetCause}) ||
			rows[0].ReportsExpected != 3 || rows[0].ReportsAdmitted != 3 {
			t.Fatalf("walk %d: completeness rows %+v, want one partial row, reason per_run_page_budget, 3 expected, 3 admitted", walkNumber, rows)
		}
	}
}

// completenessRowsOf decodes the testops_run_report_completeness rows of a walk's effects.
func completenessRowsOf(t *testing.T, effects []EffectBatch) []completenessRow {
	t.Helper()
	var rows []completenessRow
	for _, effect := range effects {
		if effect.Destination != "testops_run_report_completeness" {
			continue
		}
		for _, raw := range effect.Rows {
			var row completenessRow
			if err := json.Unmarshal(raw, &row); err != nil {
				t.Fatal(err)
			}
			rows = append(rows, row)
		}
	}
	return rows
}

func cappedRunArtifacts(t *testing.T) []completenessArtifact {
	t.Helper()
	readable := func(prefix string) []byte {
		return githubTestsZip(t, map[string]string{"junit.xml": completenessJUnit(prefix, 2)})
	}
	return []completenessArtifact{
		{name: "test-results-a", body: readable("a-")}, {name: "test-results-b", body: readable("b-")}, {name: "test-results-c", body: readable("c-")},
	}
}

// CHAOS-14974: a run whose one listing page holds more report artifacts than the cap AND a next link records both truncations of
// run_artifacts: the cap, with a marker for the refused artifact, and the page budget for the artifacts never listed. Both
// advance the watermark; the run's completeness row names both reasons.
func TestGitHubTestsArtifactPageBudgetPastTheCapIsRecordedOnItsOwn(t *testing.T) {
	doer := &completenessDoer{t: t, runs: completenessRuns(1, 1), artifacts: cappedRunArtifacts(t), nextPage: true}
	client := githubTestsClient(t, fakehttp.Client(doer))
	client.Metrics = providerfoundation.NewMetrics()
	claim := nativeTestClaim("github", "cicd")
	final, effects := walkGitHubTestsChunksCapturingEffects(t, GitHubTestsRouteHandler{MaxArtifactsPerRun: 2}, claim, client, 4)
	incomplete, _ := final.Result[GitHubTestsResultKeyIncomplete].([]GitHubTestsIncomplete)
	wantIncomplete := []GitHubTestsIncomplete{
		{Component: githubTestsRunArtifactsComponent, Cause: githubTestsPerRunCapCause, Count: 1},
		{Component: githubTestsRunArtifactsComponent, Cause: githubTestsPerRunPageBudgetCause, Count: 1},
	}
	if !slices.Equal(incomplete, wantIncomplete) {
		t.Fatalf("incomplete %+v, want exactly %+v", incomplete, wantIncomplete)
	}
	if !sameOptionalTime(final.Watermark, claim.BeforeAt) {
		t.Fatalf("watermark %v, want the window end %v: both run_artifacts truncations advance", final.Watermark, claim.BeforeAt)
	}
	if complete, ok := final.Result[GitHubTestsResultKeyReportsComplete].(bool); !ok || complete {
		t.Fatalf("reports_complete=%#v, want false", final.Result[GitHubTestsResultKeyReportsComplete])
	}
	markers, _ := final.Result["skipped_artifacts"].([]GitHubTestsSkippedArtifact)
	wantMarkers := []GitHubTestsSkippedArtifact{{RunID: "1", ArtifactID: "3", Name: "test-results-c", Cause: githubTestsPerRunCapCause}}
	if !slices.Equal(markers, wantMarkers) {
		t.Fatalf("markers %+v, want exactly %+v", markers, wantMarkers)
	}
	rows := completenessRowsOf(t, effects)
	if len(rows) != 1 || rows[0].Complete || !slices.Equal(rows[0].Reasons, []string{githubTestsPerRunCapCause, githubTestsPerRunPageBudgetCause}) ||
		rows[0].ReportsExpected != 3 || rows[0].ReportsAdmitted != 2 {
		t.Fatalf("completeness rows %+v, want one partial row, reasons per_run_cap and per_run_page_budget, 3 expected, 2 admitted", rows)
	}
	var rendered bytes.Buffer
	if err := client.Metrics.WritePrometheus(&rendered); err != nil {
		t.Fatal(err)
	}
	for _, cause := range []string{githubTestsPerRunCapCause, githubTestsPerRunPageBudgetCause} {
		line := `dev_health_provider_per_run_truncation_total{provider="github",dataset="cicd",component="run_artifacts",cause="` + cause + `"} 1`
		if !strings.Contains(rendered.String(), line) {
			t.Fatalf("metrics lack %s:\n%s", line, rendered.String())
		}
	}
}

// CHAOS-14974: a run listed twice in one unit is read twice. The refused artifact's marker is in the sample after the first read,
// so the second read does not count it again; the run-level observation counts each read.
func TestGitHubTestsArtifactCapMarkerIsNotCountedAgainOnAReplay(t *testing.T) {
	rows, final := completenessRows(t, GitHubTestsRouteHandler{MaxArtifactsPerRun: 2},
		&completenessDoer{t: t, runs: completenessRuns(1, 1, 1), artifacts: cappedRunArtifacts(t)})
	incomplete, _ := final.Result[GitHubTestsResultKeyIncomplete].([]GitHubTestsIncomplete)
	markers, _ := final.Result["skipped_artifacts"].([]GitHubTestsSkippedArtifact)
	causeCount, _ := final.Result["skipped_artifact_cause_count"].(map[string]int)
	wantIncomplete := []GitHubTestsIncomplete{{Component: githubTestsRunArtifactsComponent, Cause: githubTestsPerRunCapCause, Count: 2}}
	wantMarkers := []GitHubTestsSkippedArtifact{{RunID: "1", ArtifactID: "3", Name: "test-results-c", Cause: githubTestsPerRunCapCause}}
	if !slices.Equal(incomplete, wantIncomplete) || !slices.Equal(markers, wantMarkers) || causeCount[githubTestsPerRunCapCause] != 1 {
		t.Fatalf("incomplete %+v, markers %+v, cause count %v; want %+v, %+v and per_run_cap counted once",
			incomplete, markers, causeCount, wantIncomplete, wantMarkers)
	}
	if final.Watermark == nil {
		t.Fatal("the watermark was withheld; per_run_cap advances")
	}
	if len(rows) != 2 {
		t.Fatalf("completeness rows %+v, want one per read (2)", rows)
	}
	for _, row := range rows {
		if row.Complete || !slices.Equal(row.Reasons, []string{githubTestsPerRunCapCause}) {
			t.Fatalf("completeness rows %+v, want each partial with the reason per_run_cap", rows)
		}
	}
}
