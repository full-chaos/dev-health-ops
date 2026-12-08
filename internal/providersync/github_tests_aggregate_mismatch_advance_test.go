package providersync

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

// CHAOS-14927: an aggregate whose cases match its parts but whose outcomes differ keeps every artifact (nothing is lost) and
// reads the same way on every walk of the window, so holding the watermark recovers nothing and the window is walked again
// on every cycle. The unit must advance the watermark like aggregate_of_parts, and still report the disagreement: the
// aggregate keeps its aggregate_mismatch marker and observation, reports_complete stays false, and one WARN line names the run
// and the artifacts; it makes no watermark claim (the unit decides that at finalization, CHAOS-14953).

// aggregateMismatchArtifacts is two parts and an aggregate of them that disagrees on one outcome. Every id is synthetic.
func aggregateMismatchArtifacts() (first, second, aggregate []fxSuite, artifacts []rowsArtifact) {
	first, second = part("u", 2, 100), part("v", 2, 100)
	all := append(append([]fxSuite(nil), first...), second...)
	aggregate = make([]fxSuite, len(all))
	for index, suite := range all {
		aggregate[index] = fxSuite{name: suite.name, cases: append([]fxCase(nil), suite.cases...)}
	}
	aggregate[0].cases[1].status = "failed"
	artifacts = []rowsArtifact{
		{id: "61", size: 10, body: fxJUnit(first)},
		{id: "62", size: 20, body: fxJUnit(second)},
		{id: "63", size: 30, body: fxJUnit(aggregate)},
	}
	return first, second, aggregate, artifacts
}

func TestGitHubTestsAggregateMismatchAdvancesTheWatermarkAndKeepsItsMarkers(t *testing.T) {
	first, second, aggregate, artifacts := aggregateMismatchArtifacts()
	var logged bytes.Buffer
	swapDefaultLogger(t, slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelWarn})))
	walk, _, rendered := rowsWalk(t, 1, artifacts...)
	var warnings []string
	for _, line := range strings.Split(logged.String(), "\n") {
		if strings.Contains(line, "fail the lossless check") {
			warnings = append(warnings, line)
		}
	}
	if len(warnings) != 1 || strings.Contains(warnings[0], "watermark") || !strings.Contains(warnings[0], "run=") ||
		!strings.Contains(warnings[0], "61") || !strings.Contains(warnings[0], "62") || !strings.Contains(warnings[0], "63") {
		t.Fatalf("warnings %q, want one line with the run id and artifact ids 61, 62 and 63, and no watermark claim", warnings)
	}
	if got, want := committedReportRows(walk), rowsOfSuites(first)+rowsOfSuites(second)+rowsOfSuites(aggregate); got != want {
		t.Fatalf("committed %d rows, want all three artifacts (%d)", got, want)
	}
	if causes := markerCauses(walk); len(causes) != 1 || causes["63"] != githubTestsAggregateMismatchCause {
		t.Fatalf("markers %v, want only the aggregate 63 as aggregate_mismatch", causes)
	}
	if observed(walk, githubTestsAggregateMismatchCause) != 1 {
		t.Fatalf("observations %+v, want aggregate_mismatch x1", walk.cursor.Incomplete)
	}
	if !strings.Contains(rendered, `component="run_reports",cause="aggregate_mismatch"} 1`) {
		t.Fatalf("metric missing in:\n%s", rendered)
	}
	if complete, _ := walk.final.Result[GitHubTestsResultKeyReportsComplete].(bool); complete {
		t.Fatalf("reports_complete true, want false: the disagreement stays reported")
	}
	before := nativeTestClaim("github", "cicd").BeforeAt
	if walk.cursor.Phase != "done" || walk.final.Watermark == nil || !walk.final.Watermark.Equal(*before) {
		t.Fatalf("phase %q watermark %s, want done and BeforeAt %s: a lossless mismatch must advance",
			walk.cursor.Phase, finalWatermarkText(walk.final.Watermark), finalWatermarkText(before))
	}
}

// The recovered final: a final chunk read back from its durable sidecar (its Result decoded from JSON, as
// PostgresRepository.LoadPreparedChunk returns it) is published through the route's rule (publishedFinalWatermark), so the
// rule must advance on the same evidence the emitter advances on.
func TestGitHubTestsRecoveredFinalWithAnAggregateMismatchPublishesBeforeAt(t *testing.T) {
	claim := nativeTestClaim("github", "cicd")
	cursor := githubTestsChunkCursor{Phase: "done", Repo: "acme/api"}
	cursor.Incomplete = []GitHubTestsIncomplete{{Component: githubTestsRunReportsComponent, Cause: githubTestsAggregateMismatchCause, Count: 1}}
	cursor.SkippedArtifacts = []GitHubTestsSkippedArtifact{{RunID: "71", ArtifactID: "73", Cause: githubTestsAggregateMismatchCause}}
	cursor.SkippedArtifactCauseCount = map[string]int{githubTestsAggregateMismatchCause: 1}
	batch, err := githubTestsFinalMetadataBatch(claim, cursor)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(batch.Result)
	if err != nil {
		t.Fatal(err)
	}
	var stored map[string]any
	if err := json.Unmarshal(encoded, &stored); err != nil {
		t.Fatal(err)
	}
	final := PreparedProviderChunk{Result: stored, Watermark: claim.BeforeAt}
	derived, err := (GitHubTestsRouteHandler{}).FinalWatermark(claim, final)
	if err != nil {
		t.Fatalf("rule error: %v", err)
	}
	if derived == nil || !derived.Equal(*claim.BeforeAt) {
		t.Fatalf("rule gave %s on the recovered final, want BeforeAt %s", finalWatermarkText(derived), finalWatermarkText(claim.BeforeAt))
	}
	if published := publishedFinalWatermark(claim, GitHubTestsRouteHandler{}, final); published == nil || !published.Equal(*claim.BeforeAt) {
		t.Fatalf("published %s on the recovered final, want BeforeAt %s", finalWatermarkText(published), finalWatermarkText(claim.BeforeAt))
	}
}
