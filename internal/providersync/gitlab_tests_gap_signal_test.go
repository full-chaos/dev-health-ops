package providersync

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/fakehttp"
)

type gitLabGapSignalDoer struct {
	t      *testing.T
	report string
}

func (d *gitLabGapSignalDoer) Do(request *http.Request) (*http.Response, error) {
	path := request.URL.Path
	body := ""
	switch {
	case path == "/api/v4/projects/123":
		body = `{"id":123,"path_with_namespace":"acme/api","default_branch":"main","only_allow_merge_if_pipeline_succeeds":true}`
	case path == "/api/v4/projects/123/pipelines":
		body = `[{"id":9000,"name":"CI","ref":"main","status":"success","created_at":"2026-07-22T10:00:00Z","started_at":"2026-07-22T10:01:00Z","finished_at":"2026-07-22T10:05:00Z","source":"push","sha":"abc","web_url":"https://gitlab.example/acme/api/-/pipelines/9000"}]`
	case strings.HasSuffix(path, "/jobs"):
		body = `[]`
	case strings.HasSuffix(path, "/test_report"):
		body = d.report
	default:
		d.t.Fatalf("unexpected request %s", request.URL.String())
	}
	return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
}

func gitLabGapSignalReport(cases int) string {
	one := `{"status":"success","name":"TestSomething/with_a_subcase","classname":"pkg/service","execution_time":0.012}`
	return `{"test_suites":[{"name":"s","total_time":1,"test_cases":[` + strings.TrimSuffix(strings.Repeat(one+",", cases), ",") + `]}]}`
}

func gitLabGapSignalOversize() string {
	one := `{"status":"success","name":"TestSomething/with_a_subcase","classname":"pkg/service","execution_time":0.012}`
	return gitLabGapSignalReport(nativeMaxObjectBytes/(len(one)+1) + 200)
}

func gitLabGapSignalClient(t *testing.T, report string) *providerfoundation.HTTPClient {
	t.Helper()
	return gitLabRepositoryClient(t, fakehttp.Client(&gitLabGapSignalDoer{t: t, report: report}), "https://gitlab.example")
}

func gitLabGapSignalFinal(t *testing.T, report string) CompleteRouteBatch {
	t.Helper()
	var final CompleteRouteBatch
	seen := false
	err := GitLabTestsRouteHandler{}.CollectChunks(context.Background(), nativeTestClaim("gitlab", "tests"), providerfoundation.Credential{},
		gitLabGapSignalClient(t, report), time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC), "",
		func(e ChunkRouteEmission) error {
			if e.Final {
				final, seen = e.Batch, true
			}
			return nil
		})
	if err != nil || !seen {
		t.Fatalf("CollectChunks err=%v final=%v", err, seen)
	}
	return final
}

// The synccoverage reader marks a successful tests unit as a gap when its result carries reports_complete=false
// (load.go, the 13797 rule). A GitLab report over the size cap is skipped with the unit still a success, so the
// unit must say so under that same key.
func TestGitLabTestsSkippedReportSetsTheGapSignal(t *testing.T) {
	final := gitLabGapSignalFinal(t, gitLabGapSignalOversize())
	if got, ok := final.Result["reports_complete"].(bool); !ok || got {
		t.Fatalf("reports_complete = %v (%T), want false for a skipped report", final.Result["reports_complete"], final.Result["reports_complete"])
	}
	if got, ok := final.Result["coverage_complete"].(bool); !ok || got {
		t.Fatalf("coverage_complete = %v, want false", final.Result["coverage_complete"])
	}
	truncated, _ := final.Result["inventory_truncated"].([]string)
	if !slices.Equal(truncated, []string{gitLabReportTooLargeComponent}) {
		t.Fatalf("inventory_truncated = %v, want [%s]", truncated, gitLabReportTooLargeComponent)
	}
}

func TestGitLabTestsCompleteUnitKeepsTheGapSignalTrue(t *testing.T) {
	final := gitLabGapSignalFinal(t, gitLabGapSignalReport(3))
	if got, ok := final.Result["reports_complete"].(bool); !ok || !got {
		t.Fatalf("reports_complete = %v, want true for a complete unit", final.Result["reports_complete"])
	}
	if got, ok := final.Result["coverage_complete"].(bool); !ok || !got {
		t.Fatalf("coverage_complete = %v, want true", final.Result["coverage_complete"])
	}
}

// The non-chunked route has no skip: a report over the cap fails the unit, so there is no success-with-skip result to
// mark (named limit; gitlab_tests_route.go fetchGitLabTestsReport and the artifact download return the error).
func TestGitLabTestsCollectFailsTheUnitOnAnOversizedReport(t *testing.T) {
	batch, err := GitLabTestsRouteHandler{}.Collect(context.Background(), nativeTestClaim("gitlab", "tests"), providerfoundation.Credential{},
		gitLabGapSignalClient(t, gitLabGapSignalOversize()), time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC))
	if !errors.Is(err, errGitLabTestsReportTooLarge) {
		t.Fatalf("err = %v, want errGitLabTestsReportTooLarge", err)
	}
	if batch.Result != nil || len(batch.Effects) != 0 {
		t.Fatalf("a failed unit returned a result: %+v", batch.Result)
	}
}

func gitLabSkippedItemsJSON(t *testing.T, result map[string]any) string {
	t.Helper()
	raw, err := json.Marshal(result["skipped_items"])
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// CHAOS-13790: a size skip names its run in the unit result, so a run without cases is told from a run with no tests.
func TestGitLabTestsSkippedReportPutsOneMarkerWithItsRunID(t *testing.T) {
	final := gitLabGapSignalFinal(t, gitLabGapSignalOversize())
	if got, want := gitLabSkippedItemsJSON(t, final.Result), `[{"cap_bytes":2097152,"component":"report_too_large","run_id":"9000"}]`; got != want {
		t.Fatalf("skipped_items = %s, want %s", got, want)
	}
	if got, ok := final.Result["skipped_items_overflow"].(int); !ok || got != 0 {
		t.Fatalf("skipped_items_overflow = %v (%T), want int 0", final.Result["skipped_items_overflow"], final.Result["skipped_items_overflow"])
	}
}

func TestGitLabTestsCompleteUnitHasEmptySkippedItems(t *testing.T) {
	final := gitLabGapSignalFinal(t, gitLabGapSignalReport(3))
	if got := gitLabSkippedItemsJSON(t, final.Result); got != "[]" {
		t.Fatalf("skipped_items = %s, want [] for a complete unit", got)
	}
	if got, ok := final.Result["skipped_items_overflow"].(int); !ok || got != 0 {
		t.Fatalf("skipped_items_overflow = %v, want int 0", final.Result["skipped_items_overflow"])
	}
}

func TestGitLabTestsSkippedItemsDecodeGuard(t *testing.T) {
	item := func(run, component string) string { return `{"r":"` + run + `","c":"` + component + `","b":2097152}` }
	six := strings.Join([]string{item("1", "report_too_large"), item("2", "report_too_large"), item("3", "report_too_large"),
		item("4", "report_too_large"), item("5", "report_too_large"), item("6", "report_too_large")}, ",")
	for name, raw := range map[string]string{
		"six markers":       `{"phase":"pipelines","si":[` + six + `]}`,
		"unknown component": `{"phase":"pipelines","si":[` + item("1", "run_jobs") + `]}`,
		"dropped member":    `{"phase":"pipelines","si":[` + item("1", "report_member_dropped") + `]}`,
		"empty run id":      `{"phase":"pipelines","si":[` + item("", "report_too_large") + `]}`,
		"duplicate":         `{"phase":"pipelines","si":[` + item("1", "report_too_large") + `,` + item("1", "report_too_large") + `]}`,
		"negative overflow": `{"phase":"pipelines","sio":-1}`,
	} {
		if _, err := decodeGitLabTestsChunkCursor(raw); !errors.Is(err, ErrChunkCheckpointConflict) {
			t.Fatalf("%s decoded: err=%v, want a checkpoint conflict", name, err)
		}
	}
	if _, err := decodeGitLabTestsChunkCursor(`{"phase":"pipelines","truncated":["report_too_large","artifact_oversized"],"si":[` + item("1", "report_too_large") + `,` + item("1", "artifact_oversized") + `]}`); err != nil {
		t.Fatalf("one marker per run and component: err=%v", err)
	}
}

func gitLabRecordSkips(cursor gitLabTestsChunkCursor, component string, runs ...string) gitLabTestsChunkCursor {
	capBytes := nativeMaxObjectBytes
	if component == gitLabArtifactOversizedComponent {
		capBytes = gitLabTestsMaxDownload
	}
	for _, run := range runs {
		cursor = recordGitLabTestsSkippedItem(cursor, nil, nativeTestClaim("gitlab", "tests"), component, run, capBytes)
	}
	return cursor
}

func TestGitLabTestsSkippedItemsOverflowPastTheBound(t *testing.T) {
	cursor := gitLabRecordSkips(gitLabTestsChunkCursor{Phase: "reports"}, gitLabReportTooLargeComponent, "1001", "1002", "1003", "1004", "1005", "1006", "1007")
	if len(cursor.SkippedItems) != gitLabTestsMaxSkippedItems || cursor.SkippedItemsOverflow != 2 {
		t.Fatalf("markers=%d overflow=%d, want %d and 2", len(cursor.SkippedItems), cursor.SkippedItemsOverflow, gitLabTestsMaxSkippedItems)
	}
	if got := cursor.SkippedItems[4].RunID; got != "1005" {
		t.Fatalf("last marker run %q, want 1005 (first five kept)", got)
	}
	if !slices.Equal(cursor.Truncated, []string{gitLabReportTooLargeComponent}) {
		t.Fatalf("truncated = %v", cursor.Truncated)
	}
}

func TestGitLabTestsSkippedArtifactMarkerNamesTheArtifactComponent(t *testing.T) {
	cursor := gitLabRecordSkips(gitLabTestsChunkCursor{Phase: "reports"}, gitLabArtifactOversizedComponent, "1001")
	want := []gitLabTestsSkippedItem{{RunID: "1001", Component: gitLabArtifactOversizedComponent, CapBytes: gitLabTestsMaxDownload}}
	if !slices.Equal(cursor.SkippedItems, want) {
		t.Fatalf("markers = %+v, want %+v", cursor.SkippedItems, want)
	}
}

func TestGitLabTestsReplayedRunAddsNoSecondMarker(t *testing.T) {
	cursor := gitLabRecordSkips(gitLabTestsChunkCursor{Phase: "reports"}, gitLabReportTooLargeComponent, "1001", "1001")
	cursor = gitLabRecordSkips(cursor, gitLabArtifactOversizedComponent, "1001")
	if len(cursor.SkippedItems) != 2 || cursor.SkippedItemsOverflow != 0 {
		t.Fatalf("markers=%+v overflow=%d, want one per run and component", cursor.SkippedItems, cursor.SkippedItemsOverflow)
	}
}

func TestGitLabTestsMemberDroppedLeavesNoSizeMarker(t *testing.T) {
	cursor := gitLabRecordSkips(gitLabTestsChunkCursor{Phase: "reports"}, gitLabReportMemberDroppedComponent, "1001")
	if len(cursor.SkippedItems) != 0 || cursor.SkippedItemsOverflow != 0 {
		t.Fatalf("report_member_dropped made a size marker: %+v", cursor.SkippedItems)
	}
}

// skipped_items_overflow counts skip observations past the bound, not distinct pipelines: a replay (a new pipeline shifts a
// listing page) that re-reads a pipeline whose skip got no marker counts that skip again (acp ruling, CHAOS-13790 round 1).
func TestGitLabTestsReplayOfAnUnsampledRunCountsEachObservation(t *testing.T) {
	cursor := gitLabRecordSkips(gitLabTestsChunkCursor{Phase: "reports"}, gitLabReportTooLargeComponent, "1001", "1002", "1003", "1004", "1005", "1006")
	cursor = gitLabRecordSkips(cursor, gitLabReportTooLargeComponent, "1006")
	if cursor.SkippedItemsOverflow != 2 {
		t.Fatalf("overflow = %d after one unsampled run was read twice, want 2 (observations)", cursor.SkippedItemsOverflow)
	}
}

// The wire shape of skip evidence in a stored cursor: anything the writer cannot have written is a checkpoint conflict.
func TestGitLabTestsSkippedItemsDecodeRejectsMalformedEvidence(t *testing.T) {
	const marker = `{"r":"1001","c":"report_too_large","b":2097152}`
	five := strings.Join([]string{
		`{"r":"1001","c":"report_too_large","b":2097152}`, `{"r":"1002","c":"report_too_large","b":2097152}`, `{"r":"1003","c":"report_too_large","b":2097152}`,
		`{"r":"1004","c":"report_too_large","b":2097152}`, `{"r":"1005","c":"report_too_large","b":2097152}`}, ",")
	for name, raw := range map[string]string{
		"si null":                    `{"phase":"pipelines","truncated":["report_too_large"],"si":null}`,
		"sio null":                   `{"phase":"pipelines","truncated":["report_too_large"],"sio":null}`,
		"non-numeric run id":         `{"phase":"pipelines","truncated":["report_too_large"],"si":[{"r":"abc","c":"report_too_large","b":2097152}]}`,
		"zero run id":                `{"phase":"pipelines","truncated":["report_too_large"],"si":[{"r":"0","c":"report_too_large","b":2097152}]}`,
		"zero cap":                   `{"phase":"pipelines","truncated":["report_too_large"],"si":[{"r":"1001","c":"report_too_large","b":0}]}`,
		"missing cap":                `{"phase":"pipelines","truncated":["report_too_large"],"si":[{"r":"1001","c":"report_too_large"}]}`,
		"overflow with empty sample": `{"phase":"pipelines","truncated":["report_too_large"],"sio":1}`,
		"marker without its component in truncated": `{"phase":"pipelines","si":[` + marker + `]}`,
		"overflow without truncated":                `{"phase":"pipelines","si":[` + five + `],"sio":1}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeGitLabTestsChunkCursor(raw); !errors.Is(err, ErrChunkCheckpointConflict) {
				t.Fatalf("decoded: err=%v, want a checkpoint conflict", err)
			}
		})
	}
}

func TestGitLabTestsLegacyCursorWithoutSkippedItemsStillDecodes(t *testing.T) {
	for _, raw := range []string{
		`{"phase":"pipelines"}`,
		`{"phase":"reports","truncated":["report_too_large","artifact_oversized"],"ws":1700000000}`,
		`{"phase":"done","truncated":["report_too_large"],"si":[{"r":"1001","c":"report_too_large","b":2097152}]}`,
	} {
		cursor, err := decodeGitLabTestsChunkCursor(raw)
		if err != nil {
			t.Fatalf("%s: err=%v", raw, err)
		}
		if again, err := encodeGitLabTestsChunkCursor(cursor); err != nil || again == "" {
			t.Fatalf("%s: re-encode err=%v", raw, err)
		}
	}
}
