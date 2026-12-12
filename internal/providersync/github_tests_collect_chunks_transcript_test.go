package providersync

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

var updateCollectChunksTranscript = flag.Bool("update-collect-chunks-transcript", false,
	"rewrite testdata/github_tests_collect_chunks_transcript.golden from this walk")

const (
	collectChunksTranscriptGolden = "testdata/github_tests_collect_chunks_transcript.golden"
	collectChunksTranscriptHeader = "# Re-record with: go test -count=1 -run '^(TestGitHubTestsCollectChunksTranscriptIsStable)$' " +
		"./internal/providersync -update-collect-chunks-transcript"
)

// collectChunksTranscriptFixture is one walk over every phase and every stop of the artifacts: a midnight claim (so the deep
// range runs) with five runs on two listing pages and two late re-runs; per run, report artifacts that are read and that
// are expired, excluded by name, gone, unavailable, empty and over the size cap; and two stale open rows, one finished at the
// provider and one gone.
func collectChunksTranscriptFixture(t *testing.T) (*collectChunksDoer, GitHubTestsRouteHandler, Claim) {
	t.Helper()
	claim := lateRerunMidnightClaim("incremental")
	since := claim.SinceAt.UTC()
	runs := append(makeListingRuns(1, 5, since, time.Minute), lateRerunRuns(90, 2, since)...)
	repoID := listingRepoID(t)
	stale := since.Add(-30 * 24 * time.Hour)
	fake := newListingFake(t, runs)
	fake.perPage = 3
	reader := &fakeOpenRuns{}
	for index, id := range []int{7001, 7002} {
		started := stale.Add(time.Duration(index) * time.Minute)
		fake.byID[id] = listingRun{id: id, created: started, updated: started.Add(time.Hour), status: "completed", conclusion: "success"}
		reader.rows = append(reader.rows, openRow(repoID, strconv.Itoa(id), started, "running"))
	}
	fake.gone[7002] = true
	archive := githubTestsZip(t, map[string]string{"junit.xml": completenessJUnit("transcript-", 2)})
	const runsPrefix = "/repos/acme/api/actions/runs/"
	const artifactsPrefix = "/repos/acme/api/actions/artifacts/"
	listing := map[int]string{
		1:  `[{"id":101,"name":"report-1","expired":false,"size_in_bytes":SIZE},{"id":102,"name":"report-old","expired":true,"size_in_bytes":10},{"id":103,"name":"layer.dockerbuild","expired":false,"size_in_bytes":10}]`,
		2:  `[{"id":201,"name":"gone","expired":false,"size_in_bytes":10},{"id":202,"name":"unavailable","expired":false,"size_in_bytes":10},{"id":203,"name":"empty","expired":false,"size_in_bytes":10}]`,
		3:  `[{"id":301,"name":"huge","expired":false,"size_in_bytes":10000000}]`,
		4:  `[{"id":401,"name":"report-4","expired":false,"size_in_bytes":SIZE}]`,
		90: `[{"id":9001,"name":"report-late","expired":false,"size_in_bytes":SIZE}]`,
	}
	doer := &collectChunksDoer{inner: fake}
	doer.intercept = func(request *http.Request) (*http.Response, error) {
		path := request.URL.Path
		header := http.Header{"Content-Type": {"application/json"}}
		switch {
		case strings.HasPrefix(path, runsPrefix) && strings.HasSuffix(path, "/artifacts"):
			id, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(path, runsPrefix), "/artifacts"))
			if err != nil {
				t.Errorf("unexpected request %s", path)
			}
			items := "[]"
			if known, found := listing[id]; found {
				items = strings.ReplaceAll(known, "SIZE", strconv.Itoa(len(archive)))
			}
			return githubTestsHTTPResponse(request, header, `{"artifacts":`+items+`}`), nil
		case strings.HasPrefix(path, artifactsPrefix) && strings.HasSuffix(path, "/zip"):
			switch strings.TrimSuffix(strings.TrimPrefix(path, artifactsPrefix), "/zip") {
			case "201":
				return collectChunksStatus(request, http.StatusNotFound, `{"message":"Not Found"}`), nil
			case "202":
				return &http.Response{StatusCode: http.StatusFound, Header: http.Header{}, Body: http.NoBody, Request: request}, nil
			case "203":
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/zip"}}, Body: http.NoBody, Request: request}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/zip"}},
				Body: io.NopCloser(bytes.NewReader(archive)), Request: request,
			}, nil
		}
		return nil, nil
	}
	return doer, GitHubTestsRouteHandler{OpenRuns: reader, CoalesceRuns: true, MaxArtifactBytes: 100_000}, claim
}

// collectChunksTranscriptWalk walks the fixture to its final emission, yielding after every yieldEvery emissions (never when
// zero), and writes what the walk did: the emissions, the log records, the counters and the requests. Nothing in it depends on
// the clock or on the order the prefetch sends its requests in. With prefetch the client has a budget store that never blocks
// and the medium class, so the artifact prefetch runs, and the walk also writes how many prefetch slots it took.
func collectChunksTranscriptWalk(t *testing.T, name string, yieldEvery int, prefetch bool) string {
	t.Helper()
	doer, handler, claim := collectChunksTranscriptFixture(t)
	var budget *prefetchCellStore
	if prefetch {
		budget = newPrefetchCellStore()
	}
	records := captureMembershipLogs(t)
	metrics := providerfoundation.NewMetrics()
	yield := errors.New("yield")
	var out strings.Builder
	resume, emissions, passes := "", 0, 0
	for {
		passes++
		if passes > 1000 {
			t.Fatalf("%s: the walk never reached its final emission", name)
		}
		last, finished := resume, false
		result := collectChunksRunOf(t, collectChunksSpec{
			handler: handler, claim: claim, doer: doer, resume: resume, metrics: metrics, budget: budget,
			emitHook: func(count int, emission ChunkRouteEmission) error {
				emissions++
				last = emission.CursorAfter
				fmt.Fprintf(&out, "emission %d final=%t coalescable=%t barrier=%t\n", emissions, emission.Final, emission.Coalescable, emission.Barrier)
				fmt.Fprintf(&out, "  before %s\n  after %s\n", emission.CursorBefore, emission.CursorAfter)
				out.WriteString("  effects")
				for _, effect := range emission.Batch.Effects {
					fmt.Fprintf(&out, " %s=%d", effect.Destination, len(effect.Rows))
					if len(effect.Rows) == 0 {
						continue
					}
					digest := sha256.New()
					for _, row := range effect.Rows {
						digest.Write(row)
						digest.Write([]byte("\n"))
					}
					fmt.Fprintf(&out, ":%s", hex.EncodeToString(digest.Sum(nil))[:16])
				}
				out.WriteString("\n")
				if emission.Final {
					finished = true
					return nil
				}
				if yieldEvery > 0 && count%yieldEvery == 0 {
					return yield
				}
				return nil
			},
		})
		if finished {
			if result.err != nil {
				t.Fatalf("%s: final emission err=%v", name, result.err)
			}
			break
		}
		if result.err != yield {
			t.Fatalf("%s: pass %d err=%v, want a yield", name, passes, result.err)
		}
		resume = last
	}
	fmt.Fprintf(&out, "passes %d\nlogs\n", passes)
	for _, line := range collectChunksFullLines(*records) {
		fmt.Fprintf(&out, "  %s\n", line)
	}
	var rendered bytes.Buffer
	if err := metrics.WritePrometheus(&rendered); err != nil {
		t.Fatal(err)
	}
	out.WriteString("metrics\n")
	for line := range strings.SplitSeq(strings.TrimSpace(rendered.String()), "\n") {
		if strings.HasPrefix(line, "#") || strings.Contains(line, "_bucket{") || strings.Contains(line, "_sum{") || strings.Contains(line, "_seconds") {
			continue
		}
		fmt.Fprintf(&out, "  %s\n", line)
	}
	uris := slices.Clone(doer.uris)
	slices.Sort(uris)
	fmt.Fprintf(&out, "requests %d\n", len(uris))
	for _, uri := range uris {
		fmt.Fprintf(&out, "  %s\n", uri)
	}
	if prefetch {
		_, _, _, acquired := budget.snapshot()
		fmt.Fprintf(&out, "prefetches %d\n", acquired[prefetchCellPrefetchKey])
	}
	return "== walk " + name + " ==\n" + out.String()
}

// CHAOS-15383: the walk of the rich fixture is the same before and after the CollectChunks split: its emissions, logs, counters
// and requests are held to a golden recorded at main. Without the flag the cell only compares. A fourth walk runs with the
// artifact prefetch live and must be the serial walk of the same yields, held to the same golden, plus the one prefetch slot
// it takes (run 2's second artifact): a prefetch request the walk does not count shows in its cursors.
func TestGitHubTestsCollectChunksTranscriptIsStable(t *testing.T) {
	withoutYield := collectChunksTranscriptWalk(t, "without a yield", 0, false)
	everyThree := collectChunksTranscriptWalk(t, "yield after every 3 emissions", 3, false)
	everyEmission := collectChunksTranscriptWalk(t, "yield after every emission", 1, false)
	got := collectChunksTranscriptHeader + "\n" + withoutYield + everyThree + everyEmission
	prefetched := collectChunksTranscriptWalk(t, "yield after every emission", 1, true)
	if want := everyEmission + "prefetches 1\n"; prefetched != want {
		line := collectChunksFirstDifference(want, prefetched)
		t.Errorf("the walk with the artifact prefetch differs from the serial walk at line %d:\nwant %s\n got %s",
			line, collectChunksLine(want, line), collectChunksLine(prefetched, line))
	}
	if *updateCollectChunksTranscript {
		if err := os.WriteFile(collectChunksTranscriptGolden, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(collectChunksTranscriptGolden)
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != got {
		t.Errorf("the walk differs from %s; first difference at line %d (re-record only for a change of behaviour):\n%s",
			collectChunksTranscriptGolden, collectChunksFirstDifference(string(want), got), collectChunksTranscriptHeader)
	}
}

// collectChunksFirstDifference is the 1-based number of the first line where two texts differ.
func collectChunksFirstDifference(want, got string) int {
	wantLines, gotLines := strings.Split(want, "\n"), strings.Split(got, "\n")
	for index := range min(len(wantLines), len(gotLines)) {
		if wantLines[index] != gotLines[index] {
			return index + 1
		}
	}
	return min(len(wantLines), len(gotLines)) + 1
}

// collectChunksLine is the line of a text at a 1-based number, or "" past its end.
func collectChunksLine(text string, number int) string {
	lines := strings.Split(text, "\n")
	if number < 1 || number > len(lines) {
		return ""
	}
	return lines[number-1]
}
