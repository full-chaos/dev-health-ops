package providersync

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

// runs_in_group is ONE quantity on every path: the ci_pipeline_runs rows of the committed group, the same rows the sink
// receives. On the real tests route some emissions carry no run row: an artifacts-phase report page, an open-phase skip,
// a run listed but not read (outside the window, closed). Their lines count 0 runs, so the runs_in_group of all
// committed lines add up to the ci_pipeline_runs rows written.
func TestChunkGroupFlushLogRunsEqualThePipelineRowsOfTheRealRoute(t *testing.T) {
	for _, on := range []bool{false, true} {
		name := "flag unset"
		if on {
			name = "flag on"
		}
		t.Run(name, func(t *testing.T) {
			since, before := listingSince, listingSince.Add(2*time.Hour)
			now := before.Add(time.Hour)
			claim, session := runsGroupWindowSession(t, now, since, before)
			runs := makeListingRuns(100, 3, since, time.Second)
			unreadRun := listingRun{id: 90, created: since.Add(-time.Hour), updated: since.Add(-30 * time.Minute), status: "completed", conclusion: "success"}
			fake := newListingFake(t, append(runs, unreadRun))
			reader := &fakeOpenRuns{rows: []githubTestsPipelineRow{openRow(listingRepoID(t), "50", since.Add(-48*time.Hour), "running")}}
			artifacts := &githubTestsRowsDoer{t: t, artifacts: []rowsArtifact{{id: "1", size: 10, rows: 4}}}
			openByID := 0
			sink := newRunsGroupSink()
			executor := runsGroupExecutor(now, GitHubTestsRouteHandler{OpenRuns: reader, CoalesceRuns: on}, NewInProcessChunkLedger(claim), sink,
				coalesceDoerFunc(func(request *http.Request) (*http.Response, error) {
					path := request.URL.Path
					switch {
					case path == "/repos/acme/api/actions/runs/50":
						openByID++
						return fake.respond(request, http.Header{}, `{"message":"Gone"}`, http.StatusGone), nil
					case strings.HasSuffix(path, "/artifacts") || strings.HasSuffix(path, "/zip"):
						return artifacts.Do(request)
					}
					return fake.Do(request)
				}), nil)
			executor.Committer.Sink = openBarrierSink{sink, reader}
			lines := flushLogRun(t, func() { runUntilDone(t, executor, session, cicdDescriptor(t)) })

			if len(sink.rows["test_suite_results"]) == 0 || openByID == 0 || fake.jobGets[90] != 0 || fake.jobGets[100] == 0 {
				t.Fatalf("the cell does not reach the three run-less emissions: report rows %d, open-run by-id reads %d, jobs reads of the unread run %d and of a read run %d; want rows, a read, 0 and more than 0",
					len(sink.rows["test_suite_results"]), openByID, fake.jobGets[90], fake.jobGets[100])
			}
			written := 0
			for _, count := range sink.pipelineRows {
				written += count
			}
			committed := 0
			for _, line := range flushLines(lines) {
				if runs, _ := line["runs_in_group"].(float64); line["outcome"] == "committed" {
					committed += int(runs)
				}
			}
			if written != 3 || committed != written {
				t.Fatalf("committed runs_in_group over all lines = %d, ci_pipeline_runs rows written = %d, want 3 and 3 (lines %v)",
					committed, written, flushSummary(lines))
			}
		})
	}
}
