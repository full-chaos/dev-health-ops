package providersync

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

// CHAOS-15383: the telemetry of a parsed report artifact: four INFO lines and their four counters, once per artifact read.
func TestGitHubTestsCollectChunksReportTelemetryLines(t *testing.T) {
	const junit = `<testsuites>` +
		`<testsuite name="pytest"><testcase name="test_a" classname="pkg" time="1"/><testcase name="test_a" classname="pkg" time="1"/></testsuite>` +
		`<testsuite name="pytest"><testcase name="test_b" classname="pkg" time="NaN"/></testsuite>` +
		`</testsuites>`
	archive := githubTestsZip(t, map[string]string{"reports/junit.xml": junit, "reports/notes.json": "{}", "reports/readme.txt": "text"})
	doer, handler := collectChunksRichFixture(t, 1, true)
	fixture := doer.intercept
	doer.intercept = func(request *http.Request) (*http.Response, error) {
		if strings.HasSuffix(request.URL.Path, "/zip") {
			return &http.Response{
				StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/zip"}},
				Body: io.NopCloser(bytes.NewReader(archive)), Request: request,
			}, nil
		}
		return fixture(request)
	}
	result := collectChunksRunOf(t, collectChunksSpec{handler: handler, claim: openWindowClaim(), doer: doer, captureLogs: true})
	if result.err != nil {
		t.Fatalf("err=%v", result.err)
	}
	var infos []string
	for _, record := range result.logs {
		if record.Level == slog.LevelInfo && record.Message != "open phase finished" {
			infos = append(infos, collectChunksLogLines([]slog.Record{record}, "provider", "dataset", "run", "count", "reports_parsed", "skipped_json", "skipped_other", "suites")...)
		}
	}
	if want := []string{
		"INFO artifact members that are not test reports were skipped provider=github dataset=tests " +
			"reports_parsed=1 skipped_json=1 skipped_other=1 suites=2",
		"INFO within-suite duplicate test-case names disambiguated with an ordinal suffix provider=github dataset=tests run=1 count=1",
		"INFO non-finite test time stored as NULL provider=github dataset=tests run=1 count=1",
		"INFO sibling suite collision resolved: same-named suite objects disambiguated with an ordinal suffix " +
			"provider=github dataset=tests run=1 count=1",
	}; !slices.Equal(infos, want) {
		t.Errorf("info lines=%q, want %q", infos, want)
	}
	want := map[string][]string{
		"dev_health_provider_non_report_members_skipped_total": {
			`dev_health_provider_non_report_members_skipped_total{provider="github",dataset="tests",class="json"} 1`,
			`dev_health_provider_non_report_members_skipped_total{provider="github",dataset="tests",class="other"} 1`,
		},
		"dev_health_cicd_duplicate_test_case_total":  {`dev_health_cicd_duplicate_test_case_total{provider="github",dataset="tests"} 1`},
		"dev_health_cicd_nonfinite_test_time_total":  {`dev_health_cicd_nonfinite_test_time_total{provider="github",dataset="tests"} 1`},
		"dev_health_cicd_duplicate_test_suite_total": {`dev_health_cicd_duplicate_test_suite_total{provider="github",dataset="tests"} 1`},
	}
	for name, lines := range want {
		if got := collectChunksMetricLines(result.metrics, name); !slices.Equal(got, lines) {
			t.Errorf("%s lines=%q, want %q", name, got, lines)
		}
	}
}

// collectChunksWarnLines is the WARN and ERROR lines of the records, with the keys that name the stop.
func collectChunksWarnLines(records []slog.Record) []string {
	var kept []slog.Record
	for _, record := range records {
		if record.Level >= slog.LevelWarn {
			kept = append(kept, record)
		}
	}
	return collectChunksLogLines(kept, "component", "cause", "listing", "pages", "budget")
}

// CHAOS-15383: each stop of the walk (a page budget, a record bound, a saturated second, report artifacts that overlap)
// logs its own WARN line, in order, with the component and cause that name it.
func TestGitHubTestsCollectChunksWarnTextOfEachStop(t *testing.T) {
	midnight := lateRerunMidnightClaim("incremental")
	inWindow := listingRun{id: 9000, created: midnight.SinceAt.Add(10 * time.Minute), updated: midnight.SinceAt.Add(15 * time.Minute),
		status: "completed", conclusion: "success"}
	sameSecondLate := lateRerunRuns(1, 1001, midnight.SinceAt.UTC())
	for index := range sameSecondLate {
		sameSecondLate[index].created = sameSecondLate[0].created
	}
	sameSecond := make([]listingRun, 0, 1100)
	for index := range 1100 {
		sameSecond = append(sameSecond, listingRun{id: 1 + index, created: listingSince.Add(time.Hour), updated: listingSince.Add(time.Hour + time.Minute),
			status: "completed", conclusion: "success"})
	}
	afternoon := listingClaim(listingSince.Add(time.Hour), listingSince.Add(3*time.Hour))
	wants := map[string][]string{
		"deep ranges over their page budget": {
			"WARN deep listing stop: page budget reached listing=runs pages=1 budget=1",
			"WARN late re-run relist of the runs stopped before its end; older re-runs keep their stored row component=late_rerun_runs cause=page_budget_exhausted pages=1",
			"WARN deep listing stop: page budget reached listing=reports pages=1 budget=1",
			"WARN late re-run re-list stopped before its oldest runs; the watermark advances component=late_rerun_reports cause=page_budget_exhausted pages=1",
		},
		"deep range at a saturated second": {
			"WARN late re-run relist of the runs stopped before its end; older re-runs keep their stored row component=late_rerun_runs cause=listing_saturated pages=10",
			"WARN late re-run re-list stopped before its oldest runs; the watermark advances component=late_rerun_reports cause=listing_saturated pages=20",
		},
		"listings over the page budget": {
			"WARN provider inventory page budget exhausted component=run_inventory pages=1",
			"WARN provider inventory page budget exhausted component=artifact_inventory pages=1",
		},
		"walk over the record bound": {
			"WARN provider walk record bound reached component=run_inventory",
			"WARN provider walk record bound reached component=artifact_inventory",
		},
		"saturated second": {
			"WARN provider listing saturated: the created range cannot be walked past the result cap component=run_inventory_saturated",
			"WARN provider listing saturated: the created range cannot be walked past the result cap component=artifact_inventory_saturated",
		},
		"report artifacts that overlap by content": {
			"WARN provider run report artifacts overlap by content; see the artifact markers component=run_reports cause=aggregate_of_parts",
		},
		"report artifacts that match by case identity but lose rows": {
			"WARN provider run report artifacts overlap by content; see the artifact markers component=run_reports cause=aggregate_mismatch",
			"WARN provider run report artifacts match by case identity but fail the lossless check",
		},
	}
	rows := []struct {
		name    string
		handler GitHubTestsRouteHandler
		claim   Claim
		runs    []listingRun
	}{
		{"deep ranges over their page budget", GitHubTestsRouteHandler{LateRerunMaxPages: 1}, midnight,
			append(lateRerunRuns(1, 150, midnight.SinceAt.UTC()), inWindow)},
		{"deep range at a saturated second", GitHubTestsRouteHandler{}, midnight, append(sameSecondLate, inWindow)},
		{"listings over the page budget", GitHubTestsRouteHandler{MaxRuns: 100}, afternoon,
			makeListingRuns(1, 150, listingSince.Add(time.Hour), time.Minute)},
		{"walk over the record bound", GitHubTestsRouteHandler{MaxWalkRecords: 3}, afternoon,
			makeListingRuns(1, 10, listingSince.Add(time.Hour), time.Minute)},
		{"saturated second", GitHubTestsRouteHandler{}, listingClaim(listingSince, listingSince.Add(24*time.Hour)), sameSecond},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			doer, fake := collectChunksListingDoer(t, row.runs)
			fake.requestCeiling = 6000
			result := collectChunksRunOf(t, collectChunksSpec{handler: row.handler, claim: row.claim, doer: doer, captureLogs: true})
			if result.err != nil {
				t.Fatalf("err=%v", result.err)
			}
			if got := collectChunksWarnLines(result.logs); !slices.Equal(got, wants[row.name]) {
				t.Errorf("warn lines=%q, want %q", got, wants[row.name])
			}
		})
	}

	t.Run("report artifacts that overlap by content", func(t *testing.T) {
		records := captureMembershipLogs(t)
		parts, aggregate, _ := acrRun()
		rowsWalk(t, 1, append([]rowsArtifact{aggregate}, parts...)...)
		if got, want := collectChunksWarnLines(*records), wants["report artifacts that overlap by content"]; !slices.Equal(got, want) {
			t.Errorf("warn lines=%q, want %q", got, want)
		}
	})
	t.Run("report artifacts that match by case identity but lose rows", func(t *testing.T) {
		records := captureMembershipLogs(t)
		first, second := part("x", 2, 100), part("y", 2, 100)
		all := append(append([]fxSuite(nil), first...), second...)
		aggregate := make([]fxSuite, len(all))
		for index, suite := range all {
			aggregate[index] = fxSuite{name: suite.name, cases: append([]fxCase(nil), suite.cases...)}
		}
		aggregate[0].cases[1].status = "failed"
		rowsWalk(t, 1, rowsArtifact{id: "51", size: 10, body: fxJUnit(first)}, rowsArtifact{id: "52", size: 20, body: fxJUnit(second)},
			rowsArtifact{id: "53", size: 30, body: fxJUnit(aggregate)})
		if got, want := collectChunksWarnLines(*records), wants["report artifacts that match by case identity but lose rows"]; !slices.Equal(got, want) {
			t.Errorf("warn lines=%q, want %q", got, want)
		}
	})
}
