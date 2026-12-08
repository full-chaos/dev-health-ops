package providersync

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/fakehttp"
)

// The oracle (Collect) and CollectChunks read the same records at the same peel points (CHAOS-14361): a newer attempt or an
// incomplete jobs read at a cut second, the attempt each record sees, a repeat inside one range, the report planner's
// verdict, and a cut second whose key list overflows.

type oracleReplayRows struct {
	pipelines []githubTestsPipelineRow
	jobs      []githubTestsJobRow
	suites    []testSuiteResultRow
}

func (rows *oracleReplayRows) add(t *testing.T, effects []EffectBatch) {
	t.Helper()
	for _, effect := range effects {
		var err error
		switch effect.Destination {
		case "ci_pipeline_runs":
			var decoded []githubTestsPipelineRow
			decoded, err = decodeEffectRows[githubTestsPipelineRow](effect)
			rows.pipelines = append(rows.pipelines, decoded...)
		case "ci_job_runs":
			var decoded []githubTestsJobRow
			decoded, err = decodeEffectRows[githubTestsJobRow](effect)
			rows.jobs = append(rows.jobs, decoded...)
		case "test_suite_results":
			var decoded []testSuiteResultRow
			decoded, err = decodeEffectRows[testSuiteResultRow](effect)
			rows.suites = append(rows.suites, decoded...)
		}
		if err != nil {
			t.Fatalf("decode %s: %v", effect.Destination, err)
		}
	}
}

// oracleReplayRead runs one route to its end and returns the rows it wrote.
func oracleReplayRead(t *testing.T, route string, handler GitHubTestsRouteHandler, claim Claim, doer providerfoundation.HTTPDoer, normalizedAt time.Time) oracleReplayRows {
	t.Helper()
	client := githubTestsClient(t, fakehttp.Client(doer))
	var rows oracleReplayRows
	if route == "Collect" {
		batch, err := handler.Collect(t.Context(), claim, providerfoundation.Credential{}, client, normalizedAt)
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		rows.add(t, batch.Effects)
		return rows
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	final := false
	err := handler.CollectChunks(ctx, claim, providerfoundation.Credential{}, client, normalizedAt, "", func(emission ChunkRouteEmission) error {
		rows.add(t, emission.Batch.Effects)
		final = final || emission.Final
		return nil
	})
	if err != nil || !final {
		t.Fatalf("CollectChunks: err=%v final=%v", err, final)
	}
	return rows
}

func oracleReplayAttempts(rows oracleReplayRows, runID string) []uint32 {
	var attempts []uint32
	for _, row := range rows.pipelines {
		if row.RunID == runID {
			attempts = append(attempts, row.RetryCount+1)
		}
	}
	return attempts
}

// oracleReplayCutRuns is the runs-phase layout of the cut second (runsTwice, 1,001 runs, six in the oldest second, ids of
// 11 digits): the first range ends inside the cut second, so the peeled range lists run 13000000002 (attempt 2) again.
type oracleReplayCutRuns struct {
	claim   Claim
	handler GitHubTestsRouteHandler
	fake    *listingFake
	runs    []listingRun
	id      string
	peeled  string
}

func newOracleReplayCutRuns(t *testing.T, rangeName string, cell runsTwiceCell) oracleReplayCutRuns {
	claim, handler := runsTwiceClaim(rangeName), runsTwiceHandler(rangeName)
	runs, _ := runsTwiceRuns(cell, rangeName, claim.SinceAt.UTC())
	at := runs[1].created.UTC().Format(time.RFC3339)
	peeled := githubTestsRunsQuery(claim, handler.refreshLookback(), at).Get("created")
	if rangeName == "deep" {
		peeled = githubTestsLateRerunRunsQuery(claim, handler.refreshLookback(), handler.lateRerunLookback(), at).Get("created")
	}
	return oracleReplayCutRuns{claim: claim, handler: handler, fake: newListingFake(t, runs), runs: runs, id: strconv.Itoa(runs[1].id), peeled: peeled}
}

// Finding 0 (the ticket's table): a newer attempt on the peeled listing, and a first jobs read that declares two jobs and
// returns one, are read again by CollectChunks.
func oracleReplayCutAttemptRead(t *testing.T, rangeName, route, change string) (attempts []uint32, jobGets int) {
	t.Helper()
	layout := newOracleReplayCutRuns(t, rangeName, runsTwiceCell{count: 1001, ties: 6, long: true})
	fake, id := layout.fake, layout.id
	doer := jiraWorkItemsDoerFunc(func(req *http.Request) (*http.Response, error) {
		if change == "new_attempt" && req.URL.Path == "/repos/acme/api/actions/runs" && req.URL.Query().Get("created") == layout.peeled {
			fake.runs[1].attempt = 3
			fake.runs[1].updated = layout.claim.SinceAt.UTC().Add(time.Minute)
		}
		if change == "incomplete_jobs" && strings.HasSuffix(req.URL.Path, "/"+id+"/jobs") {
			fake.jobGets[layout.runs[1].id]++
			body := `{"total_count":2,"jobs":[{"id":50,"name":"test","status":"completed","conclusion":"success"}`
			if fake.jobGets[layout.runs[1].id] > 1 {
				body += `,{"id":51,"name":"test2","status":"completed","conclusion":"success"}`
			}
			return fake.respond(req, http.Header{"Content-Type": {"application/json"}}, body+"]}", 200), nil
		}
		return fake.Do(req)
	})
	rows := oracleReplayRead(t, route, layout.handler, layout.claim, doer, layout.claim.BeforeAt.Add(time.Hour))
	return oracleReplayAttempts(rows, id), fake.jobGets[layout.runs[1].id]
}

func oracleReplayCutAttemptCells(t *testing.T, rangeName string) {
	for _, change := range []string{"stable", "new_attempt", "incomplete_jobs"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()
			oracle, oracleGets := oracleReplayCutAttemptRead(t, rangeName, "Collect", change)
			chunked, chunkedGets := oracleReplayCutAttemptRead(t, rangeName, "CollectChunks", change)
			if !slices.Equal(oracle, chunked) || oracleGets != chunkedGets {
				t.Errorf("Collect: attempts=%v jobs reads=%d; CollectChunks: attempts=%v jobs reads=%d", oracle, oracleGets, chunked, chunkedGets)
			}
		})
	}
}

func TestGitHubTestsOracleReplayCutAttemptRegular(t *testing.T) {
	oracleReplayCutAttemptCells(t, "regular")
}

func TestGitHubTestsOracleReplayCutAttemptDeep(t *testing.T) { oracleReplayCutAttemptCells(t, "deep") }

// Finding 1: each record's detail read sees the attempt GitHub shows when the route reads it. The jobs of run 13000000002
// carry job id 50 + the attempt the fake holds at the read; attempt 3 appears with the peeled listing.
func oracleReplaySnapshotJobs(t *testing.T, rangeName, route string) []string {
	t.Helper()
	layout := newOracleReplayCutRuns(t, rangeName, runsTwiceCell{count: 1001, ties: 6, long: true})
	fake, id := layout.fake, layout.id
	doer := jiraWorkItemsDoerFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/repos/acme/api/actions/runs" && req.URL.Query().Get("created") == layout.peeled {
			fake.runs[1].attempt = 3
			fake.runs[1].updated = layout.claim.SinceAt.UTC().Add(time.Minute)
		}
		if strings.HasSuffix(req.URL.Path, "/"+id+"/jobs") {
			fake.jobGets[layout.runs[1].id]++
			body := fmt.Sprintf(`{"total_count":1,"jobs":[{"id":%d,"name":"test","status":"completed","conclusion":"success"}]}`, 50+fake.runs[1].attempt)
			return fake.respond(req, http.Header{"Content-Type": {"application/json"}}, body, 200), nil
		}
		return fake.Do(req)
	})
	rows := oracleReplayRead(t, route, layout.handler, layout.claim, doer, layout.claim.BeforeAt.Add(time.Hour))
	var pairs []string
	for _, job := range rows.jobs {
		if job.RunID == id {
			pairs = append(pairs, fmt.Sprintf("attempt%d:job%s", job.RetryAttempt+1, job.JobID))
		}
	}
	slices.Sort(pairs)
	return pairs
}

// oracleReplaySnapshotArtifacts: run 5004 of the cutDedup layout lists artifact 5004 until the peeled listing shows its
// attempt 2 (the peeled artifacts listing), then artifact 95004. It returns the downloads per artifact id.
func oracleReplaySnapshotArtifacts(t *testing.T, route string) map[int]int {
	t.Helper()
	doer := newCutDedupDoer(t, cutDedupRuns(cutDedupBefore.Add(-time.Hour))).withReports(cutDedupIDs...)
	doer.attemptAt[5004] = cutDedupSecond.Format(time.RFC3339)
	peeled := githubTestsArtifactRunQueryAt(cutDedupClaim(false), cutDedupSecond.Format(time.RFC3339)).Get("created")
	var mu sync.Mutex
	flipped, downloads := false, map[int]int{}
	served := jiraWorkItemsDoerFunc(func(req *http.Request) (*http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		path := req.URL.Path
		switch {
		case path == "/repos/acme/api/actions/runs" && req.URL.Query().Get("created") == peeled:
			flipped = true
		case path == "/repos/acme/api/actions/runs/5004/artifacts":
			doer.lists[5004]++
			id := 5004
			if flipped {
				id = 95004
			}
			return githubTestsHTTPResponse(req, http.Header{"Content-Type": {"application/json"}},
				fmt.Sprintf(`{"artifacts":[{"id":%d,"name":"test-results-5004","expired":false}]}`, id)), nil
		case strings.HasPrefix(path, "/repos/acme/api/actions/artifacts/") && strings.HasSuffix(path, "/zip"):
			downloads[githubTestsArtifactIDFromPath(t, path)]++
		}
		return doer.Do(req)
	})
	oracleReplayRead(t, route, GitHubTestsRouteHandler{}, cutDedupClaim(false), served, time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC))
	return map[int]int{5004: downloads[5004], 95004: downloads[95004]}
}

func TestGitHubTestsOracleReplayAttemptSnapshot(t *testing.T) {
	for _, rangeName := range []string{"regular", "deep"} {
		t.Run("jobs_"+rangeName, func(t *testing.T) {
			t.Parallel()
			oracle, chunked := oracleReplaySnapshotJobs(t, rangeName, "Collect"), oracleReplaySnapshotJobs(t, rangeName, "CollectChunks")
			if !slices.Equal(oracle, chunked) {
				t.Errorf("job rows of the cut run: Collect %v, CollectChunks %v", oracle, chunked)
			}
		})
	}
	t.Run("artifacts_regular", func(t *testing.T) {
		t.Parallel()
		oracle, chunked := oracleReplaySnapshotArtifacts(t, "Collect"), oracleReplaySnapshotArtifacts(t, "CollectChunks")
		if !reflect.DeepEqual(oracle, chunked) {
			t.Errorf("downloads per artifact: Collect %v, CollectChunks %v", oracle, chunked)
		}
	})
}

// Finding 2: one range lists a run again after an offset shift (a new run is created between its first and second
// page). Only a previous range's carried keys skip a run; a repeat inside the same range is read again.
func oracleReplayOffsetShift(t *testing.T, route string) (jobGets, artifactGets int) {
	t.Helper()
	since := time.Date(2026, 7, 20, 6, 0, 0, 0, time.UTC)
	before := since.Add(12 * time.Hour)
	fake := newListingFake(t, makeListingRuns(1, 150, since.Add(time.Hour), time.Minute))
	shifted := map[string]bool{}
	next := 1000
	doer := jiraWorkItemsDoerFunc(func(req *http.Request) (*http.Response, error) {
		query := req.URL.Query()
		if req.URL.Path == "/repos/acme/api/actions/runs" && query.Get("page") == "2" && !shifted[query.Get("created")] {
			shifted[query.Get("created")] = true
			created := before.Add(-time.Duration(next) * time.Second)
			fake.runs = append(fake.runs, listingRun{id: next, created: created, updated: created.Add(time.Minute), status: "completed", conclusion: "success"})
			next++
		}
		return fake.Do(req)
	})
	oracleReplayRead(t, route, GitHubTestsRouteHandler{}, listingClaim(since, before), doer, before.Add(time.Hour))
	// Each listing lists the run that ended its page 1 again on page 2.
	for _, gets := range fake.jobGets {
		jobGets += gets
	}
	for _, gets := range fake.artifactGets {
		artifactGets += gets
	}
	return jobGets, artifactGets
}

func TestGitHubTestsOracleReplayOffsetShift(t *testing.T) {
	oracleJobs, oracleArtifacts := oracleReplayOffsetShift(t, "Collect")
	chunkedJobs, chunkedArtifacts := oracleReplayOffsetShift(t, "CollectChunks")
	if oracleJobs != chunkedJobs || oracleArtifacts != chunkedArtifacts {
		t.Errorf("detail reads: Collect jobs=%d artifacts=%d, CollectChunks jobs=%d artifacts=%d", oracleJobs, oracleArtifacts, chunkedJobs, chunkedArtifacts)
	}
}

// Finding 3: the run's report planner decides a whole read. Run 5004 of the cutDedup layout holds two parts and an
// aggregate that matches them by case but not by outcome (aggregate_mismatch): not a whole read, so the peeled range reads
// it again.
func oracleReplayPlanner(t *testing.T, route string) []int {
	t.Helper()
	doer := newCutDedupDoer(t, cutDedupRuns(cutDedupBefore.Add(-time.Hour))).withReports(cutDedupIDs...)
	first, second := part("x", 2, 100), part("y", 2, 100)
	all := append(append([]fxSuite(nil), first...), second...)
	aggregate := make([]fxSuite, len(all))
	for index, suite := range all {
		aggregate[index] = fxSuite{name: suite.name, cases: append([]fxCase(nil), suite.cases...)}
	}
	aggregate[0].cases[1].status = "failed"
	archives := map[int][]byte{}
	for id, suites := range map[int][]fxSuite{51: first, 52: second, 53: aggregate} {
		archives[id] = githubTestsZip(t, map[string]string{"junit.xml": fxJUnit(suites)})
	}
	var mu sync.Mutex
	served := jiraWorkItemsDoerFunc(func(req *http.Request) (*http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		path := req.URL.Path
		switch {
		case path == "/repos/acme/api/actions/runs/5004/artifacts":
			doer.lists[5004]++
			return githubTestsHTTPResponse(req, http.Header{"Content-Type": {"application/json"}},
				`{"artifacts":[{"id":51,"name":"test-results-51","expired":false},{"id":52,"name":"test-results-52","expired":false},{"id":53,"name":"test-results-53","expired":false}]}`), nil
		case strings.HasPrefix(path, "/repos/acme/api/actions/artifacts/") && strings.HasSuffix(path, "/zip"):
			if archive, ok := archives[githubTestsArtifactIDFromPath(t, path)]; ok {
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/zip"}}, Body: oracleReplayBody(archive), Request: req}, nil
			}
		}
		return doer.Do(req)
	})
	oracleReplayRead(t, route, GitHubTestsRouteHandler{}, cutDedupClaim(false), served, time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC))
	return doer.reads(cutDedupIDs)
}

func TestGitHubTestsOracleReplayReportPlanner(t *testing.T) {
	oracle, chunked := oracleReplayPlanner(t, "Collect"), oracleReplayPlanner(t, "CollectChunks")
	if !reflect.DeepEqual(oracle, chunked) {
		t.Errorf("artifact lists of %v: Collect %v, CollectChunks %v", cutDedupIDs, oracle, chunked)
	}
}

// A run with an aggregate_mismatch is not read whole, so the unit reads it again and logs the mismatch warning on each read
// (the ops guide says so). The warning holds only the keys its site writes.
func TestGitHubTestsAggregateMismatchWarnsOnEachReadOfTheRun(t *testing.T) {
	var logged bytes.Buffer
	swapDefaultLogger(t, slog.New(slog.NewJSONHandler(&logged, &slog.HandlerOptions{Level: slog.LevelWarn})))
	reads := oracleReplayPlanner(t, "CollectChunks")[slices.Index(cutDedupIDs, 5004)]
	if reads < 2 {
		t.Fatalf("run 5004 listed %d times, want at least 2: the layout must read the mismatch run again", reads)
	}
	wantKeys := []string{"artifact_ids", "dataset", "level", "msg", "provider", "repository", "run", "time", "unit"}
	warnings := 0
	for _, line := range strings.Split(strings.TrimSpace(logged.String()), "\n") {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		if record["msg"] != "provider run report artifacts match by case identity but fail the lossless check" {
			continue
		}
		warnings++
		keys := make([]string, 0, len(record))
		for key := range record {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		if !slices.Equal(keys, wantKeys) || record["level"] != "WARN" || fmt.Sprint(record["run"]) != "5004" || record["artifact_ids"] != "53,51,52" {
			t.Fatalf("warning %q: want keys %v, level WARN, run 5004 and artifact ids 53,51,52", line, wantKeys)
		}
	}
	t.Logf("run 5004: %d reads, %d mismatch warnings", reads, warnings)
	if warnings != reads {
		t.Fatalf("%d mismatch warnings for run 5004, want one per read (%d reads)", warnings, reads)
	}
}

// Finding 4: a cut second whose key list does not fit the cursor carries no keys, so the peeled range reads every run of
// it again. Runs: 80 runs of 11-digit ids in the oldest second (79 read whole in the first range: past 882 bytes).
// Artifacts: 1,000 runs, the last seven of 11-digit ids in the cut second (past 52 bytes).
func oracleReplayOverflowRuns(t *testing.T, route string) int {
	t.Helper()
	layout := newOracleReplayCutRuns(t, "regular", runsTwiceCell{count: 1001, ties: 80, long: true})
	oracleReplayRead(t, route, layout.handler, layout.claim, layout.fake, layout.claim.BeforeAt.Add(time.Hour))
	total := 0
	for _, run := range layout.runs[:80] {
		total += layout.fake.jobGets[run.id]
	}
	return total
}

func oracleReplayOverflowArtifacts(t *testing.T, route string) []int {
	t.Helper()
	runs := makeListingRuns(1, 993, cutDedupSince.Add(time.Hour), 30*time.Second)
	ids := make([]int, 0, 7)
	for index := range 7 {
		id := 13_000_000_001 + index
		ids = append(ids, id)
		runs = append(runs, listingRun{id: id, created: cutDedupSecond, updated: cutDedupBefore.Add(-time.Hour), status: "completed", conclusion: "success"})
	}
	doer := newCutDedupDoer(t, runs).withReports(ids...)
	oracleReplayRead(t, route, GitHubTestsRouteHandler{}, cutDedupClaim(false), doer, time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC))
	return doer.reads(ids)
}

func TestGitHubTestsOracleReplayCutKeysOverflow(t *testing.T) {
	t.Run("runs", func(t *testing.T) {
		t.Parallel()
		if oracle, chunked := oracleReplayOverflowRuns(t, "Collect"), oracleReplayOverflowRuns(t, "CollectChunks"); oracle != chunked {
			t.Errorf("jobs reads of the 80 cut-second runs: Collect %d, CollectChunks %d", oracle, chunked)
		}
	})
	t.Run("artifacts", func(t *testing.T) {
		t.Parallel()
		if oracle, chunked := oracleReplayOverflowArtifacts(t, "Collect"), oracleReplayOverflowArtifacts(t, "CollectChunks"); !reflect.DeepEqual(oracle, chunked) {
			t.Errorf("artifact lists of the seven cut-second runs: Collect %v, CollectChunks %v", oracle, chunked)
		}
	})
}

func oracleReplayBody(body []byte) io.ReadCloser { return io.NopCloser(bytes.NewReader(body)) }

// Collect stays the oracle only while production never dispatches it: github cicd and tests are Chunked, and the handler is a
// ChunkedCompleteRouteHandler, so executeChunked streams CollectChunks.
func TestGitHubTestsOracleCollectIsNeverDispatched(t *testing.T) {
	for _, dataset := range []string{"cicd", "tests"} {
		if descriptor, ok := Descriptor("github", dataset); !ok || !descriptor.Chunked {
			t.Errorf("github %s: descriptor found=%v Chunked=%v, want a chunked route", dataset, ok, descriptor.Chunked)
		}
	}
	var handler CompleteRouteHandler = GitHubTestsRouteHandler{}
	if _, ok := handler.(ChunkedCompleteRouteHandler); !ok {
		t.Error("GitHubTestsRouteHandler is not a ChunkedCompleteRouteHandler: executeChunked would not stream CollectChunks")
	}
}
