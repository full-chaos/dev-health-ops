package providersync

import (
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/fakehttp"
)

const collectChunksWalkBoundMessage = "provider walk record bound reached"
const collectChunksRunsStopMessage = "late re-run relist of the runs stopped before its end; older re-runs keep their stored row"
const collectChunksReportsStopMessage = "late re-run re-list stopped before its oldest runs; the watermark advances"
const collectChunksReanchorMessage = "provider page moved under a resume; seeking the listing again from its oldest listed created second, or re-walking a positional page"
const collectChunksCutListMessage = "github tests chunk cursor over the byte budget; cut lists dropped, the revisit of the cut second reads its runs again"
const collectChunksKeptMessage = "provider run report artifacts kept beside their parts: rows are stored twice"

// collectChunksWantSite says the records of one message are exactly the lines wanted, in order, over the keys given.
func collectChunksWantSite(t *testing.T, records []slog.Record, message string, want []string, keys ...string) {
	t.Helper()
	var kept []slog.Record
	for _, record := range records {
		if record.Message == message {
			kept = append(kept, record)
		}
	}
	if got := collectChunksLogLines(kept, keys...); !slices.Equal(got, want) {
		t.Errorf("%q lines=%q, want %q", message, got, want)
	}
}

func collectChunksBoundSuite(name string, cases int) fxSuite {
	suite := fxSuite{name: name}
	for index := range cases {
		suite.cases = append(suite.cases, fxCase{name: name + "-" + strconv.Itoa(index), status: "passed"})
	}
	return suite
}

// CHAOS-15383: the log records written at the call sites inside CollectChunks (the walk bounds, the reanchor, the cut lists,
// the kept report artifacts) are each seen once on the path that writes them, so a dropped or reordered call site fails.
func TestGitHubTestsCollectChunksLogsTheCallSiteRecords(t *testing.T) {
	t.Run("deep runs range at the walk bound", func(t *testing.T) {
		claim := lateRerunMidnightClaim("incremental")
		runs := append(lateRerunRuns(1, 3, claim.SinceAt.UTC()), makeListingRuns(9000, 1, claim.SinceAt.Add(5*time.Minute), time.Second)...)
		walk := walkDeepStop(t, GitHubTestsRouteHandler{MaxWalkRecords: 2, OpenRuns: &fakeOpenRuns{}}, claim, runs)
		collectChunksWantSite(t, walk.records, collectChunksWalkBoundMessage,
			[]string{"WARN " + collectChunksWalkBoundMessage + " component=late_rerun_runs bound=2"}, "component", "bound")
		collectChunksWantSite(t, walk.records, collectChunksRunsStopMessage,
			[]string{"WARN " + collectChunksRunsStopMessage + " component=late_rerun_runs cause=page_budget_exhausted pages=1"},
			"component", "cause", "pages")
	})

	t.Run("deep reports range at the walk bound", func(t *testing.T) {
		chargedR1RaceSkip(t)
		listing := deletionShiftListings()[3]
		if listing.name != "deep_reports" {
			t.Fatalf("premise: listing %q, want deep_reports", listing.name)
		}
		bound := 100 * deletionShiftReportRecords(t, listing)
		walk := walkDeepStopReports(t, GitHubTestsRouteHandler{MaxWalkRecords: bound}, listing.claim, listing.runs(1, 140), true)
		collectChunksWantSite(t, walk.records, collectChunksWalkBoundMessage,
			[]string{fmt.Sprintf("WARN %s component=late_rerun_reports bound=%d", collectChunksWalkBoundMessage, bound)}, "component", "bound")
		collectChunksWantSite(t, walk.records, collectChunksReportsStopMessage,
			[]string{"WARN " + collectChunksReportsStopMessage + " component=late_rerun_reports cause=page_budget_exhausted"},
			"component", "cause")
	})

	t.Run("open phase at the walk bound", func(t *testing.T) {
		repoID := listingRepoID(t)
		stale := listingSince.Add(-30 * 24 * time.Hour)
		setup := func() (*listingFake, *fakeOpenRuns) {
			fake := newListingFake(t, makeListingRuns(1, 2, listingSince, time.Minute))
			fake.byID[7001] = listingRun{id: 7001, created: stale, updated: stale.Add(time.Hour), status: "completed", conclusion: "success"}
			fake.byID[7002] = listingRun{id: 7002, created: stale.Add(time.Minute), updated: stale.Add(time.Hour), status: "completed", conclusion: "success"}
			return fake, &fakeOpenRuns{rows: []githubTestsPipelineRow{
				openRow(repoID, "7001", stale, "running"), openRow(repoID, "7002", stale.Add(time.Minute), "running"),
			}}
		}
		fake, _ := setup()
		inventory := githubTestsResultRecords(t, walkListing(t, GitHubTestsRouteHandler{}, openWindowClaim(), fake, 0).final.Result)
		fake, reader := setup()
		all := githubTestsResultRecords(t, walkListing(t, GitHubTestsRouteHandler{OpenRuns: reader}, openWindowClaim(), fake, 0).final.Result)
		perOpenRun := (all - inventory) / 2
		if perOpenRun == 0 || inventory+2*perOpenRun != all {
			t.Fatalf("premise broken: inventory=%d all=%d", inventory, all)
		}
		fake, reader = setup()
		records := captureMembershipLogs(t)
		bound := inventory + perOpenRun
		walkListing(t, GitHubTestsRouteHandler{OpenRuns: reader, MaxWalkRecords: bound}, openWindowClaim(), fake, 0)
		collectChunksWantSite(t, *records, collectChunksWalkBoundMessage,
			[]string{fmt.Sprintf("WARN %s component=open_runs bound=%d", collectChunksWalkBoundMessage, bound)}, "component", "bound")
		if len(fake.runGets) != 1 {
			t.Errorf("by-id reads=%v, want one", fake.runGets)
		}
	})

	t.Run("open phase resumed at the walk bound", func(t *testing.T) {
		fake := newListingFake(t, makeListingRuns(1, 2, listingSince, time.Minute))
		reader := &fakeOpenRuns{}
		resume, err := encodeGitHubTestsChunkCursor(githubTestsChunkCursor{Phase: githubTestsOpenPhase, Pipelines: 5, Repo: "acme/api", OpenCap: 10})
		if err != nil {
			t.Fatal(err)
		}
		result := collectChunksRunOf(t, collectChunksSpec{handler: GitHubTestsRouteHandler{OpenRuns: reader, MaxWalkRecords: 5}, claim: openWindowClaim(),
			doer: &collectChunksDoer{inner: fake}, resume: resume, captureLogs: true})
		if result.err != nil {
			t.Fatalf("err=%v", result.err)
		}
		collectChunksWantSite(t, result.logs, collectChunksWalkBoundMessage,
			[]string{"WARN " + collectChunksWalkBoundMessage + " component=open_runs bound=5"}, "component", "bound")
	})

	t.Run("reanchor of the runs phase", func(t *testing.T) {
		records := captureMembershipLogs(t)
		client := githubTestsClient(t, fakehttp.Client(&githubTestsShrinkingRunsDoer{t: t, items: 2}))
		client.Metrics = providerfoundation.NewMetrics()
		if _, _, err := githubTestsResumeCollect(t, client, githubTestsRunsResumeCursor(4)); err != nil {
			t.Fatalf("collect: %v", err)
		}
		collectChunksWantSite(t, *records, collectChunksReanchorMessage,
			[]string{"WARN " + collectChunksReanchorMessage + " phase=runs"}, "phase")
	})

	t.Run("reanchor of the artifacts phase", func(t *testing.T) {
		discover := &githubTestsShrinkingRunsDoer{t: t, items: 5}
		if _, _, err := githubTestsResumeCollect(t, githubTestsClient(t, fakehttp.Client(discover)), ""); err != nil {
			t.Fatalf("discovery pass: %v", err)
		}
		if discover.artifactPhaseURL == "" {
			t.Fatal("discovery pass never reached the artifacts phase")
		}
		resume := `{"phase":"artifacts","next_url":` + strconv.Quote(discover.artifactPhaseURL) +
			`,"index":4,"run_pages":1,"artifact_pages":1,"repo":"acme/api"}`
		records := captureMembershipLogs(t)
		client := githubTestsClient(t, fakehttp.Client(&githubTestsShrinkingRunsDoer{t: t, items: 2}))
		client.Metrics = providerfoundation.NewMetrics()
		if _, _, err := githubTestsResumeCollect(t, client, resume); err != nil {
			t.Fatalf("collect: %v", err)
		}
		collectChunksWantSite(t, *records, collectChunksReanchorMessage,
			[]string{"WARN " + collectChunksReanchorMessage + " phase=artifacts"}, "phase")
	})

	t.Run("cut lists dropped to fit the cursor", func(t *testing.T) {
		records := captureMembershipLogs(t)
		err, _, _, metrics := runLongContinuationFrom(t, longContinuationURLBytes, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		var dropped []slog.Record
		for _, record := range *records {
			if record.Message == collectChunksCutListMessage {
				dropped = append(dropped, record)
			}
		}
		if len(dropped) == 0 {
			t.Fatal("no cut-list record was logged")
		}
		if got := cutListDroppedMetric(t, metrics, "active"); got != strconv.Itoa(len(dropped)) {
			t.Errorf("active counter=%q, want %d (one per record)", got, len(dropped))
		}
		for _, line := range collectChunksLogLines(dropped, "dropped") {
			if want := "WARN " + collectChunksCutListMessage + " dropped=active"; line != want {
				t.Errorf("line=%q, want %q", line, want)
			}
		}
		for _, record := range dropped {
			attrs := membershipLogAttrs(record)
			before, _ := attrs["bytes_before"].(int64)
			after, _ := attrs["bytes_after"].(int64)
			if record.Level != slog.LevelWarn || before <= after || after <= 0 {
				t.Errorf("level=%v bytes_before=%v bytes_after=%v, want WARN and a smaller positive after", record.Level, attrs["bytes_before"], attrs["bytes_after"])
			}
		}
	})

	t.Run("aggregate kept beside its parts at the partition bound", func(t *testing.T) {
		reports := []githubTestsParsedReport{
			boundReport("1", boundSuite{"a", 10, 0}), boundReport("2", boundSuite{"b", 10, 0}),
			boundReport("3", boundSuite{"a", 10, 0}, boundSuite{"b", 10, 0}),
		}
		free := mustPlanWithin(t, githubTestsDefaultPartitionBound, reports...)
		previous := githubTestsDefaultPartitionBound
		githubTestsDefaultPartitionBound = githubTestsPartitionBound{Work: free.PartitionWork - 1}
		t.Cleanup(func() { githubTestsDefaultPartitionBound = previous })
		first, second := collectChunksBoundSuite("a", 10), collectChunksBoundSuite("b", 10)
		records := captureMembershipLogs(t)
		rowsWalk(t, 1, rowsArtifact{id: "1", size: 10, body: fxJUnit([]fxSuite{first})}, rowsArtifact{id: "2", size: 20, body: fxJUnit([]fxSuite{second})},
			rowsArtifact{id: "3", size: 30, body: fxJUnit([]fxSuite{first, second})})
		var kept []string
		for _, line := range collectChunksFullLines(*records) {
			if strings.Contains(line, collectChunksKeptMessage) {
				kept = append(kept, line)
			}
		}
		if len(kept) != 1 {
			t.Fatalf("kept lines=%q, want one", kept)
		}
		for _, want := range []string{"WARN " + collectChunksKeptMessage, " outcome=partition_bound_exhausted", " artifact_ids=3"} {
			if !strings.Contains(kept[0], want) {
				t.Errorf("kept line %q lacks %q", kept[0], want)
			}
		}
	})
}
