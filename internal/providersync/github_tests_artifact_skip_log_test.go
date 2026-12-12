package providersync

import (
	"bytes"
	"fmt"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/fakehttp"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// RED on main (CHAOS-4588). Before this fix, recordGitHubTestsSkippedArtifact
// emitted "provider artifact skipped; inventory continued" once PER SKIPPED
// ARTIFACT -- for full-chaos/dev-health-ops, ~14 times per unit attempt at
// ~300ms intervals (297 lines/30min locally). This test drives two genuinely
// unreadable artifacts (a 2xx non-zip body, the corrupt-artifact fixture
// shape) alongside one healthy one through the SAME unit, and asserts the
// unit logs exactly ONE record, carrying the total and the per-cause counts
// as structured attrs -- not two, and not a message string an operator would
// have to parse counts out of.
func TestGitHubTestsArtifactSkipsLogOncePerUnitWithCountsByCause(t *testing.T) {
	records := captureMembershipLogs(t)
	doer := &githubTestsCorruptArtifactDoer{t: t, artifacts: 3, corrupt: map[int]bool{1: true, 2: true}}

	walk, err := walkGitHubTestsChunksResult(t, githubTestsClient(t, fakehttp.Client(doer)), 4)
	if err != nil {
		t.Fatalf("walk returned err=%v, want the unit to finalize with two skips recorded", err)
	}
	if walk.cursor.Suites != 1 {
		t.Fatalf("premise failed: committed %d suites, want 1 (the one healthy artifact)", walk.cursor.Suites)
	}

	var summaries []slog.Record
	for _, record := range *records {
		if record.Message == "provider artifacts skipped this unit; inventory continued" {
			summaries = append(summaries, record)
		}
	}
	if len(summaries) != 1 {
		t.Fatalf(
			"got %d skip-summary log records, want exactly 1 for the whole unit (all records: %+v)",
			len(summaries), *records,
		)
	}
	record := summaries[0]
	if record.Level != slog.LevelWarn {
		t.Fatalf("level=%s, want WARN", record.Level)
	}
	attrs := membershipLogAttrs(record)
	if attrs["artifact_skip_total"] != int64(2) {
		t.Fatalf("artifact_skip_total=%v, want 2", attrs["artifact_skip_total"])
	}
	if attrs["incomplete_total"] != int64(2) {
		t.Fatalf("incomplete_total=%v, want 2", attrs["incomplete_total"])
	}
	if attrs["report_member_unreadable_archive"] != int64(2) {
		t.Fatalf("report_member_unreadable_archive=%v, want 2 (both corrupt artifacts, one cause, one counted line)", attrs["report_member_unreadable_archive"])
	}
	if attrs["repository"] != "Acme/API" {
		t.Fatalf("repository=%v, want Acme/API", attrs["repository"])
	}
}

// TestGitHubTestsSkipSummaryLogsOverflowedCauses pins the CHAOS-4592 gate
// round 2, P2 fix. Per-cause marker overflow (SkippedArtifactCauseOverflow)
// was durably tracked on the cursor since round 2, but the ONE line an
// operator actually reads (githubTestsLogArtifactSkipSummary) never
// mentioned it -- an operator would see the sample's counts and have no way
// to know a cause's markers were also being dropped past the cap without
// separately inspecting completion JSON. This drives the summary logger
// directly (unit-level, not through a full HTTP-mocked walk) with a
// causeOverflow map and asserts the line surfaces it, sorted and excluding
// the internal legacy sentinel.
func TestGitHubTestsSkipSummaryLogsOverflowedCauses(t *testing.T) {
	records := captureMembershipLogs(t)
	claim := nativeTestClaim("github", "cicd")
	incomplete := []GitHubTestsIncomplete{
		{Component: githubTestsReportMemberComponent, Cause: githubTestsUnreadableArchiveCause, Count: 9},
	}
	causeOverflow := map[string]bool{
		githubTestsUnreadableArchiveCause:       true,
		githubTestsLegacyReportOverflowSentinel: true, // must NOT appear in the surfaced list
	}
	githubTestsLogArtifactSkipSummary(claim, "acme/api", incomplete, nil, causeOverflow, 0, 0, 0, nil, 0)

	var summaries []slog.Record
	for _, record := range *records {
		if record.Message == "provider artifacts skipped this unit; inventory continued" {
			summaries = append(summaries, record)
		}
	}
	if len(summaries) != 1 {
		t.Fatalf("got %d skip-summary log records, want exactly 1", len(summaries))
	}
	attrs := membershipLogAttrs(summaries[0])
	overflowed, ok := attrs["skipped_sample_cause_overflow"].([]string)
	if !ok || len(overflowed) != 1 || overflowed[0] != githubTestsUnreadableArchiveCause {
		t.Fatalf(
			"skipped_sample_cause_overflow=%v (ok=%t), want exactly [%s], sentinel excluded",
			attrs["skipped_sample_cause_overflow"], ok, githubTestsUnreadableArchiveCause,
		)
	}
}

// TestGitHubTestsSkipSummaryLogsOverflowThroughRealRoute pins the CHAOS-4592
// gate round 3, P3 fix. TestGitHubTestsSkipSummaryLogsOverflowedCauses calls
// githubTestsLogArtifactSkipSummary directly with a handcrafted causeOverflow
// map -- it proves the logger CAN render overflow, but not that the real
// route (githubTestsFinalMetadataBatch) actually FORWARDS its own
// causeOverflow into that call. A regression dropping that one argument
// (e.g. passing nil, as the pre-round-2 code always did) would silently omit
// skipped_sample_cause_overflow in production while that test stayed green,
// since it never exercises the wiring at all.
//
// This drives 10 genuinely unreadable artifacts (exceeding
// githubTestsMaxSkippedArtifactRecords=5) alongside one healthy one (so the
// totality-unreadable gate does not trip and short-circuit before the
// summary log is ever reached) through the real chunked route via
// walkGitHubTestsChunksResult, so the unit's own overflow tracking actually
// triggers, and asserts the resulting log line carries it.
func TestGitHubTestsSkipSummaryLogsOverflowThroughRealRoute(t *testing.T) {
	records := captureMembershipLogs(t)
	corrupt := map[int]bool{}
	for i := 1; i <= 10; i++ {
		corrupt[i] = true
	}
	doer := &githubTestsCorruptArtifactDoer{t: t, artifacts: 11, corrupt: corrupt}

	if _, err := walkGitHubTestsChunksResult(t, githubTestsClient(t, fakehttp.Client(doer)), 4); err != nil {
		t.Fatalf("walk returned err=%v", err)
	}

	var summary slog.Record
	found := false
	for _, record := range *records {
		if record.Message == "provider artifacts skipped this unit; inventory continued" {
			summary, found = record, true
		}
	}
	if !found {
		t.Fatalf("no skip-summary log record, want one for 10 unreadable artifacts (all records: %+v)", *records)
	}
	attrs := membershipLogAttrs(summary)
	overflowed, ok := attrs["skipped_sample_cause_overflow"].([]string)
	if !ok || len(overflowed) != 1 || overflowed[0] != githubTestsUnreadableArchiveCause {
		t.Fatalf(
			"premise/wiring failed: skipped_sample_cause_overflow=%v (ok=%t), want exactly [%s] -- "+
				"10 skips of one cause must both trigger real overflow AND reach the log line through the route",
			attrs["skipped_sample_cause_overflow"], ok, githubTestsUnreadableArchiveCause,
		)
	}
}

// The other half: a fully healthy unit must log nothing about skips. A line
// on every sync regardless of content is noise operators learn to filter,
// which is the same reasoning githubProjectV2's membership_skips log follows
// (github_project_membership_log_test.go).
func TestGitHubTestsHealthyUnitLogsNoSkipSummary(t *testing.T) {
	records := captureMembershipLogs(t)
	doer := &githubTestsCorruptArtifactDoer{t: t, artifacts: 2, corrupt: map[int]bool{}}

	if _, err := walkGitHubTestsChunksResult(t, githubTestsClient(t, fakehttp.Client(doer)), 4); err != nil {
		t.Fatalf("healthy walk returned err=%v", err)
	}
	for _, record := range *records {
		if record.Message == "provider artifacts skipped this unit; inventory continued" {
			t.Fatalf("a fully healthy unit logged a skip summary: %+v", record)
		}
	}
}

// githubTestsMixedMemberArtifactDoer serves ONE artifact whose archive OPENS
// successfully and contains one valid JUnit member alongside one malformed
// one -- a member-level skip, not a whole-artifact one.
type githubTestsMixedMemberArtifactDoer struct{ t *testing.T }

func (doer *githubTestsMixedMemberArtifactDoer) Do(request *http.Request) (*http.Response, error) {
	doer.t.Helper()
	header := http.Header{"Content-Type": {"application/json"}}
	path := request.URL.Path
	switch {
	case path == "/repos/acme/api":
		return githubTestsHTTPResponse(request, header, gitHubRepositoryFixture), nil
	case path == "/repos/acme/api/actions/runs":
		return githubTestsHTTPResponse(request, header, githubTestsWorkflowRunsFixture(1, 1)), nil
	case strings.HasSuffix(path, "/jobs"):
		return githubTestsHTTPResponse(request, header, `{"jobs":[]}`), nil
	case strings.HasSuffix(path, "/artifacts"):
		return githubTestsHTTPResponse(request, header, githubTestsArtifactsFixture(1)), nil
	case strings.HasPrefix(path, "/repos/acme/api/actions/artifacts/") && strings.HasSuffix(path, "/zip"):
		archive := githubTestsZip(doer.t, map[string]string{
			"good.xml": githubTestsMultiSuiteJUnit(1),
			"bad.xml":  `<testsuite><testcase></testsuite>`,
		})
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/zip"}},
			Body:       io.NopCloser(bytes.NewReader(archive)),
			Request:    request,
		}, nil
	default:
		doer.t.Fatalf("unexpected request %s", request.URL.String())
		return nil, nil
	}
}

// RED on the pre-fix version of this summary (codex round 2, P2). An
// artifact that opens fine but has one malformed MEMBER is a report_member
// skip in the closed vocabulary, but the artifact itself was not skipped --
// the healthy member's rows still land. artifact_skip_total (which an
// operator reads as "how many whole artifacts were skipped") must stay 0;
// only incomplete_total (the full closed-vocabulary count) reflects it.
func TestGitHubTestsMemberLevelSkipDoesNotCountAsAnArtifactSkip(t *testing.T) {
	records := captureMembershipLogs(t)
	doer := &githubTestsMixedMemberArtifactDoer{t: t}

	walk, err := walkGitHubTestsChunksResult(t, githubTestsClient(t, fakehttp.Client(doer)), 4)
	if err != nil {
		t.Fatalf("walk returned err=%v", err)
	}
	if walk.cursor.Suites != 1 {
		t.Fatalf("committed %d suites, want 1 from the healthy member", walk.cursor.Suites)
	}

	var summary slog.Record
	found := false
	for _, record := range *records {
		if record.Message == "provider artifacts skipped this unit; inventory continued" {
			summary, found = record, true
		}
	}
	if !found {
		t.Fatalf("no skip-summary log record, want one for the malformed member (all records: %+v)", *records)
	}
	attrs := membershipLogAttrs(summary)
	if attrs["artifact_skip_total"] != int64(0) {
		t.Fatalf("artifact_skip_total=%v, want 0: the artifact was not skipped, only one member inside it", attrs["artifact_skip_total"])
	}
	if attrs["incomplete_total"] != int64(1) {
		t.Fatalf("incomplete_total=%v, want 1 (the malformed member)", attrs["incomplete_total"])
	}
	if attrs["report_member_malformed"] != int64(1) {
		t.Fatalf("report_member_malformed=%v, want 1", attrs["report_member_malformed"])
	}
}

// TestGitHubTestsMemberLevelSkipAdvancesWatermarkThroughRealRoute pins the
// CHAOS-4592 gate round 2, P2 fix. The earlier
// TestGitHubTestsMalformedAndUnreadableReportsAdvanceWatermarkEndToEnd
// (complete_route_comparator_decoded_test.go) drives the real parser but
// REIMPLEMENTS the post-parse forwarding loop of parseGitHubTestsRunArtifact
// (mergeGitHubTestsIncomplete + appendGitHubTestsSkippedArtifact) inline --
// a regression that broke or deleted the ACTUAL loop in the production route
// would leave that test green, since it never calls into that code at all.
// This test closes that gap: walkGitHubTestsChunksResult drives the real,
// unmodified chunked route (HTTP mocked, everything downstream of the
// transport is production code) against githubTestsMixedMemberArtifactDoer's
// one-malformed-one-healthy artifact, and asserts the FINAL watermark this
// real walk emits -- through githubTestsFinalMetadataBatch, the same
// function production calls -- actually advances. Deleting the forwarding
// loop in parseGitHubTestsRunArtifact fails THIS test (nil watermark,
// since the marker never reaches the cursor) while leaving the reimplemented
// test green, proving the two are complementary, not redundant.
func TestGitHubTestsMemberLevelSkipAdvancesWatermarkThroughRealRoute(t *testing.T) {
	doer := &githubTestsMixedMemberArtifactDoer{t: t}

	walk, err := walkGitHubTestsChunksResult(t, githubTestsClient(t, fakehttp.Client(doer)), 4)
	if err != nil {
		t.Fatalf("walk returned err=%v", err)
	}
	if walk.cursor.Suites != 1 {
		t.Fatalf("premise failed: committed %d suites, want 1 from the healthy member", walk.cursor.Suites)
	}
	observation := githubTestsSkipObservation(t, walk.cursor.Incomplete, githubTestsReportMemberComponent)
	if observation.Cause != githubTestsMalformedCause || observation.Count != 1 {
		t.Fatalf("premise failed: observation=%+v, want cause=%s count=1", observation, githubTestsMalformedCause)
	}
	skippedArtifacts, ok := walk.final.Result["skipped_artifacts"].([]GitHubTestsSkippedArtifact)
	if !ok || len(skippedArtifacts) != 1 || skippedArtifacts[0].Cause != githubTestsMalformedCause {
		t.Fatalf(
			"premise failed: the real route's own forwarding loop did not carry the parser's marker onto the final batch: skipped_artifacts=%#v",
			walk.final.Result["skipped_artifacts"],
		)
	}
	want := nativeTestClaim("github", "cicd").BeforeAt
	if walk.final.Watermark == nil || !walk.final.Watermark.Equal(*want) {
		t.Fatalf(
			"watermark=%v, want %v -- a malformed report member must advance the watermark end-to-end through the real route (CHAOS-4592)",
			walk.final.Watermark, want,
		)
	}
}

// RED before this fix (CHAOS-4592 codex review, on merged CHAOS-4588 code):
// githubTestsLogArtifactSkipSummary's gate was `len(incomplete) == 0`, but
// incomplete ALSO carries run-level page-budget truncations that never
// skipped a single artifact or report member. A unit whose run-listing hits
// its cumulative page budget -- with the artifacts endpoint returning
// nothing to skip at all -- must not log "provider artifacts skipped this
// unit": that line already fired, correctly, at the truncation site
// (recordGitHubTestsInventoryTruncation's "provider inventory page budget
// exhausted"), and the summary line repeating it with a misleading
// artifact_skip_total=0 right next to the claim is not a second useful
// signal, it is noise that teaches operators to distrust the message.
func TestGitHubTestsRunLevelTruncationDoesNotLogArtifactSkipSummary(t *testing.T) {
	records := captureMembershipLogs(t)
	doer := &githubTestsPagedDoer{t: t, pages: 3, perPage: 2}
	claim := nativeTestClaim("github", "tests")

	walk := walkGitHubTestsChunks(t, GitHubTestsRouteHandler{MaxRuns: 100}, claim, githubTestsClient(t, fakehttp.Client(doer)), 2)
	if !githubTestsBlocksWatermark(
		walk.cursor.Incomplete, walk.cursor.SkippedArtifacts,
		walk.cursor.SkippedArtifactsOverflow, walk.cursor.SkippedArtifactCauseOverflow, walk.cursor.SkippedArtifactCauseCount,
	) {
		t.Fatalf("premise failed: want an inventory truncation, incomplete=%+v", walk.cursor.Incomplete)
	}
	observation := githubTestsSkipObservation(t, walk.cursor.Incomplete, githubTestsRunInventoryComponent)
	if observation.Cause != githubTestsPageBudgetCause {
		t.Fatalf("premise failed: cause=%s, want %s", observation.Cause, githubTestsPageBudgetCause)
	}

	for _, record := range *records {
		if record.Message == "provider artifacts skipped this unit; inventory continued" {
			t.Fatalf(
				"a unit with zero artifact/member skips logged the artifact-skip summary: %+v",
				record,
			)
		}
	}
}

// RED before this fix (CHAOS-4592 codex review, on merged CHAOS-4588 code):
// the oversized-artifact branch in CollectChunks kept its own direct
// slog.Warn("provider artifact skipped: oversized", ...) from before
// CHAOS-4588 collapsed every OTHER report_member skip cause onto one
// per-unit summary line. A unit with an oversized artifact therefore logged
// TWO records -- the per-artifact line here and the summary line at
// finalization -- violating the at-most-one-line-per-unit contract
// TestGitHubTestsArtifactSkipsLogOncePerUnitWithCountsByCause already pins
// for every other cause, and duplicating the summary's skipped_sample.
func TestGitHubTestsOversizedArtifactLogsExactlyOneLine(t *testing.T) {
	records := captureMembershipLogs(t)
	doer := &githubTestsDownloadFailureDoer{t: t, artifacts: 2, oversized: map[int]bool{1: true}}

	walk, err := walkGitHubTestsChunksResult(t, githubTestsClient(t, fakehttp.Client(doer)), 4)
	if err != nil {
		t.Fatalf("walk returned err=%v, want the unit to finalize with the oversized artifact skipped", err)
	}
	if walk.cursor.Suites != 1 {
		t.Fatalf("premise failed: committed %d suites, want 1 (the one healthy artifact)", walk.cursor.Suites)
	}

	for _, record := range *records {
		if record.Message == "provider artifact skipped: oversized" {
			t.Fatalf(
				"the per-artifact oversized line still fires; want it folded into the unit summary only: %+v",
				record,
			)
		}
	}
	var summaries []slog.Record
	for _, record := range *records {
		if record.Message == "provider artifacts skipped this unit; inventory continued" {
			summaries = append(summaries, record)
		}
	}
	if len(summaries) != 1 {
		t.Fatalf(
			"got %d skip-summary log records, want exactly 1 for the whole unit (all records: %+v)",
			len(summaries), *records,
		)
	}
	attrs := membershipLogAttrs(summaries[0])
	if attrs["artifact_skip_total"] != int64(1) {
		t.Fatalf("artifact_skip_total=%v, want 1", attrs["artifact_skip_total"])
	}
	if attrs["report_member_artifact_oversized"] != int64(1) {
		t.Fatalf("report_member_artifact_oversized=%v, want 1", attrs["report_member_artifact_oversized"])
	}
}

// artifactSkipSummaries returns the unit's artifact-skip summary records.
func artifactSkipSummaries(records []slog.Record) []slog.Record {
	var summaries []slog.Record
	for _, record := range records {
		if record.Message == "provider artifacts skipped this unit; inventory continued" {
			summaries = append(summaries, record)
		}
	}
	return summaries
}

// readableRunArtifacts returns count distinct readable JUnit artifacts.
func readableRunArtifacts(t *testing.T, count int) []completenessArtifact {
	t.Helper()
	artifacts := make([]completenessArtifact, 0, count)
	for index := 1; index <= count; index++ {
		artifacts = append(artifacts, completenessArtifact{
			name: fmt.Sprintf("test-results-%02d", index),
			body: githubTestsZip(t, map[string]string{"junit.xml": completenessJUnit(fmt.Sprintf("r%02d-", index), 2)}),
		})
	}
	return artifacts
}

// assertCapRefusalSummary checks the one summary line of a unit whose run refused artifacts at the per-run artifact cap: it
// counts every refused artifact, samples the markers and says the per_run_cap sample overflowed.
func assertCapRefusalSummary(t *testing.T, records []slog.Record, wantTotal int64) {
	t.Helper()
	summaries := artifactSkipSummaries(records)
	if len(summaries) != 1 {
		t.Fatalf("got %d skip-summary log records, want exactly 1 for the unit's cap-refused artifacts", len(summaries))
	}
	attrs := membershipLogAttrs(summaries[0])
	if attrs["artifact_skip_total"] != wantTotal {
		t.Fatalf("artifact_skip_total=%v, want %d (attrs %v)", attrs["artifact_skip_total"], wantTotal, attrs)
	}
	sample, ok := attrs["skipped_sample"].([]string)
	refusals := 0
	for _, entry := range sample {
		if strings.Contains(entry, "("+githubTestsPerRunCapCause) {
			refusals++
		}
	}
	if !ok || len(sample) != githubTestsMaxExcludedArtifactSampleRecords || refusals == 0 {
		t.Fatalf("skipped_sample=%#v, want %d entries with the per_run_cap markers", attrs["skipped_sample"], githubTestsMaxExcludedArtifactSampleRecords)
	}
	overflowed, ok := attrs["skipped_sample_cause_overflow"].([]string)
	if !ok || len(overflowed) != 1 || overflowed[0] != githubTestsPerRunCapCause {
		t.Fatalf("skipped_sample_cause_overflow=%#v, want exactly [%s]", attrs["skipped_sample_cause_overflow"], githubTestsPerRunCapCause)
	}
}

// CHAOS-14974: one run lists 32 readable report artifacts on one page and nothing else is skipped: 25 are admitted and 7 refused
// at the per-run artifact cap (5 markers in the sample, 2 in the overflow). The unit's artifact-skip summary opens for them and
// counts all 7.
func TestGitHubTestsArtifactSkipSummaryCountsCapRefusals(t *testing.T) {
	records := captureMembershipLogs(t)
	_, final := completenessRows(t, GitHubTestsRouteHandler{}, &completenessDoer{t: t, runs: completenessRuns(1, 1), artifacts: readableRunArtifacts(t, 32)})
	if overflow, _ := final.Result["skipped_artifacts_overflow"].(int); overflow != 2 {
		t.Fatalf("premise: skipped_artifacts_overflow=%v, want 2", final.Result["skipped_artifacts_overflow"])
	}
	assertCapRefusalSummary(t, *records, 7)
}

// CHAOS-14974: the same run plus one expired artifact: the summary counts the expired artifact and the 7 refused ones.
func TestGitHubTestsArtifactSkipSummaryCountsCapRefusalsBesideAnExpiredArtifact(t *testing.T) {
	records := captureMembershipLogs(t)
	artifacts := append(readableRunArtifacts(t, 32), completenessArtifact{name: "test-results-expired", expired: true, body: []byte("gone")})
	completenessRows(t, GitHubTestsRouteHandler{}, &completenessDoer{t: t, runs: completenessRuns(1, 1), artifacts: artifacts})
	assertCapRefusalSummary(t, *records, 8)
}

// CHAOS-14974: a run whose only truncation is a second artifact page (no cap, nothing skipped) records no per-artifact marker, so
// the artifact-skip summary stays closed.
func TestGitHubTestsArtifactPageBudgetAloneKeepsTheSkipSummaryClosed(t *testing.T) {
	records := captureMembershipLogs(t)
	_, final := completenessRows(t, GitHubTestsRouteHandler{}, &completenessDoer{t: t, runs: completenessRuns(1, 1), artifacts: readableRunArtifacts(t, 3), nextPage: true})
	incomplete, _ := final.Result[GitHubTestsResultKeyIncomplete].([]GitHubTestsIncomplete)
	want := []GitHubTestsIncomplete{{Component: githubTestsRunArtifactsComponent, Cause: githubTestsPerRunPageBudgetCause, Count: 1}}
	if !slices.Equal(incomplete, want) {
		t.Fatalf("premise: incomplete %+v, want exactly %+v", incomplete, want)
	}
	if summaries := artifactSkipSummaries(*records); len(summaries) != 0 {
		t.Fatalf("a page-budget-only unit logged the artifact-skip summary: %+v", summaries)
	}
}

// heldBoundRunArtifacts is one page of 26 readable JUnit artifacts in ID order: 24 and 25 hold 119,984 distinct rows each, the
// others 2. The per-run artifact cap refuses 26, and the held-row bound refuses 25 (24 is held first).
func heldBoundRunArtifacts(t *testing.T) []completenessArtifact {
	t.Helper()
	artifacts := make([]completenessArtifact, 0, githubTestsMaxArtifacts+1)
	for id := 1; id <= githubTestsMaxArtifacts+1; id++ {
		suites := 1
		if id == 24 || id == 25 {
			suites = 59_992
		}
		artifacts = append(artifacts, completenessArtifact{
			name: fmt.Sprintf("test-results-%d", id),
			body: githubTestsZip(t, map[string]string{"junit.xml": githubTestsNamedMultiSuiteJUnit(fmt.Sprintf("r%02d-", id), suites)}),
		})
	}
	return artifacts
}

// skipSummaryWalk walks one unit and returns its final batch and the artifact_skip_total of its one skip-summary line.
func skipSummaryWalk(t *testing.T, handler GitHubTestsRouteHandler, doer *completenessDoer) (CompleteRouteBatch, any) {
	t.Helper()
	records := captureMembershipLogs(t)
	_, final := completenessRows(t, handler, doer)
	summaries := artifactSkipSummaries(*records)
	if len(summaries) != 1 {
		t.Fatalf("got %d skip-summary log records, want exactly 1", len(summaries))
	}
	return final, membershipLogAttrs(summaries[0])["artifact_skip_total"]
}

// assertRefusalCount checks the per_run_cap evidence of a unit: the summary total, the exact cause count, the sample and the
// run-level observations.
func assertRefusalCount(t *testing.T, final CompleteRouteBatch, total any, want int, markers []GitHubTestsSkippedArtifact, incomplete []GitHubTestsIncomplete) {
	t.Helper()
	causeCount, _ := final.Result["skipped_artifact_cause_count"].(map[string]int)
	sample, _ := final.Result["skipped_artifacts"].([]GitHubTestsSkippedArtifact)
	got, _ := final.Result[GitHubTestsResultKeyIncomplete].([]GitHubTestsIncomplete)
	if total != int64(want) || causeCount[githubTestsPerRunCapCause] != want || !slices.Equal(sample, markers) || !slices.Equal(got, incomplete) {
		t.Fatalf("artifact_skip_total=%v, per_run_cap count %d, markers %+v, incomplete %+v; want %d, %d, %+v, %+v",
			total, causeCount[githubTestsPerRunCapCause], sample, got, want, want, markers, incomplete)
	}
	if final.Watermark == nil {
		t.Fatal("the watermark was withheld; per_run_cap advances")
	}
}

// CHAOS-15081: the run is listed twice in one unit, so the partial run is read again. The listing-cap refusal (26) and the
// held-row refusal (25) are already in the sample after the first read: the second read does not count them again, while the
// run-level observations count each read.
func TestGitHubTestsArtifactSkipCountHoldsAcrossAReReadOfARefusedReport(t *testing.T) {
	final, total := skipSummaryWalk(t, GitHubTestsRouteHandler{}, &completenessDoer{t: t, runs: completenessRuns(1, 1, 1), artifacts: heldBoundRunArtifacts(t)})
	assertRefusalCount(t, final, total, 2,
		[]GitHubTestsSkippedArtifact{
			{RunID: "1", ArtifactID: "26", Name: "test-results-26", Cause: githubTestsPerRunCapCause},
			{RunID: "1", ArtifactID: "25", Name: "test-results-25", Cause: githubTestsPerRunCapCause},
		},
		[]GitHubTestsIncomplete{
			{Component: githubTestsRunArtifactsComponent, Cause: githubTestsPerRunCapCause, Count: 2},
			{Component: githubTestsRunReportsComponent, Cause: githubTestsPerRunCapCause, Count: 2},
		})
}

// CHAOS-15081 pin: a run read once counts each refusal once.
func TestGitHubTestsArtifactSkipCountOfAFirstReadCountsEachRefusalOnce(t *testing.T) {
	final, total := skipSummaryWalk(t, GitHubTestsRouteHandler{}, &completenessDoer{t: t, runs: completenessRuns(1, 1), artifacts: heldBoundRunArtifacts(t)})
	assertRefusalCount(t, final, total, 2,
		[]GitHubTestsSkippedArtifact{
			{RunID: "1", ArtifactID: "26", Name: "test-results-26", Cause: githubTestsPerRunCapCause},
			{RunID: "1", ArtifactID: "25", Name: "test-results-25", Cause: githubTestsPerRunCapCause},
		},
		[]GitHubTestsIncomplete{
			{Component: githubTestsRunArtifactsComponent, Cause: githubTestsPerRunCapCause, Count: 1},
			{Component: githubTestsRunReportsComponent, Cause: githubTestsPerRunCapCause, Count: 1},
		})
}

// CHAOS-15081, the planner arm: the run's report rows bound refuses the late mismatched total after the drops (the fixture of
// TestGitHubTestsRunReportsAdmitOnTheFinalKeptSet), and the run is read twice. The refusal counts once.
func TestGitHubTestsArtifactSkipCountHoldsAcrossAReReadOfAPlannerRefusal(t *testing.T) {
	legs, late, _ := matrixLegs(matrixLegsLayout{shards: 2}, true, false)
	legs = append(legs, rowsArtifact{id: "7", body: githubTestsNamedMultiSuiteJUnit("unrelated-", (githubTestsMaxReportRowsPerRun-9)/2)})
	artifacts := make([]completenessArtifact, 0, len(legs))
	for index, artifact := range legs {
		if artifact.id != strconv.Itoa(index+1) {
			t.Fatalf("fixture: artifact %d has id %s, want ids in listing order", index+1, artifact.id)
		}
		members := map[string]string{"junit.xml": artifact.body}
		if artifact.id == late {
			members["test.log"] = matrixJobLog()
		}
		artifacts = append(artifacts, completenessArtifact{name: "test-results-" + artifact.id, body: githubTestsZip(t, members)})
	}
	final, total := skipSummaryWalk(t, GitHubTestsRouteHandler{}, &completenessDoer{t: t, runs: completenessRuns(1, 1, 1), artifacts: artifacts})
	causeCount, _ := final.Result["skipped_artifact_cause_count"].(map[string]int)
	if total != int64(1) || causeCount[githubTestsPerRunCapCause] != 1 || !slices.Contains(markersOf(githubTestsWalk{final: final}, late), githubTestsPerRunCapCause) {
		t.Fatalf("artifact_skip_total=%v, per_run_cap count %d, markers of %s %v; want 1, 1 and a per_run_cap marker (incomplete %+v)",
			total, causeCount[githubTestsPerRunCapCause], late, markersOf(githubTestsWalk{final: final}, late), final.Result[GitHubTestsResultKeyIncomplete])
	}
}
