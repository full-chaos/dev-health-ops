package providersync

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/fakehttp"
)

// The scheduled walk record bound per claim: an incremental cicd claim walks up to 8,200,000 records; a full_resync claim
// and every tests claim keep 4,100,000; a backfill claim keeps 40,000,000. The ceiling is read through the handler: a
// configured MaxWalkRecords equal to it is accepted and one above it is refused.
func TestGitHubTestsScheduledWalkBoundIsRaisedForIncrementalCicdOnly(t *testing.T) {
	for _, arm := range []struct {
		name    string
		claim   Claim
		ceiling int
	}{
		{"incremental/cicd", boundsClaim("incremental"), 8_200_000},
		{"full_resync/cicd", boundsClaim("full_resync"), 4_100_000},
		{"incremental/tests", boundsDatasetClaim("incremental", "tests"), 4_100_000},
		{"full_resync/tests", boundsDatasetClaim("full_resync", "tests"), 4_100_000},
		{"backfill/cicd", boundsClaim("backfill"), 40_000_000},
	} {
		if err := boundsConfigErrClaim(t, GitHubTestsRouteHandler{MaxWalkRecords: arm.ceiling}, arm.claim); err != nil {
			t.Errorf("%s MaxWalkRecords=%d: err=%v, want accepted (the ceiling)", arm.name, arm.ceiling, err)
		}
		if err := boundsConfigErrClaim(t, GitHubTestsRouteHandler{MaxWalkRecords: arm.ceiling + 1}, arm.claim); !errors.Is(err, ErrInvalidConfiguration) {
			t.Errorf("%s MaxWalkRecords=%d: err=%v, want ErrInvalidConfiguration (one above the ceiling)", arm.name, arm.ceiling+1, err)
		}
	}
}

// A stored cursor whose records sit between the old scheduled bound (4,100,000) and the raised one: an incremental cicd claim
// lists on with no truncation; a full_resync cicd claim and an incremental tests claim still stop without listing and record
// the artifact inventory truncated, as they do at their unchanged bound.
func TestGitHubTestsWalkOverTheOldBoundKeepsWalking(t *testing.T) {
	const records = 4_150_000
	for _, phase := range []string{githubTestsArtifactsPhase, githubTestsRunsPhase} {
		walked := boundsCollectClaim(t, GitHubTestsRouteHandler{}, boundsClaim("incremental"), boundsStoredCursor(t, phase, records, nil))
		t.Logf("CELL raised/incremental/cicd/%s listed=%v final=%v incomplete=%+v", phase, walked.listed(), walked.final != nil, walked.cursor.Incomplete)
		if walked.final != nil || !walked.listed() || len(walked.cursor.Incomplete) != 0 {
			t.Errorf("incremental cicd %s at %d records: final=%v listed=%v incomplete=%+v; want it to list on with no truncation",
				phase, records, walked.final != nil, walked.listed(), walked.cursor.Incomplete)
		}
		for name, claim := range map[string]Claim{
			"full_resync/cicd":  boundsClaim("full_resync"),
			"incremental/tests": boundsDatasetClaim("incremental", "tests"),
		} {
			stopped := boundsCollectClaim(t, GitHubTestsRouteHandler{}, claim, boundsStoredCursor(t, phase, records, nil))
			t.Logf("CELL kept/%s/%s listed=%v final=%v incomplete=%+v", name, phase, stopped.listed(), stopped.final != nil, stopped.cursor.Incomplete)
			if stopped.final == nil || stopped.listed() || !githubTestsHasPageBudgetObservation(stopped.cursor, githubTestsArtifactInventoryComponent) {
				t.Errorf("%s %s at %d records: final=%v listed=%v incomplete=%+v; want a stop without listing",
					name, phase, records, stopped.final != nil, stopped.listed(), stopped.cursor.Incomplete)
			}
		}
	}
}

// githubTestsHeapJUnit is a JUnit report of n passing cases with distinct names.
func githubTestsHeapJUnit(n int) string {
	var body strings.Builder
	body.WriteString(`<testsuites><testsuite name="heap" time="1">`)
	for index := 0; index < n; index++ {
		fmt.Fprintf(&body, `<testcase name="case-%05d" classname="heap.Suite" file="heap/suite_test.go" time="0.01"/>`, index)
	}
	body.WriteString(`</testsuite></testsuites>`)
	return body.String()
}

// githubTestsHeapWalk drives CollectChunks from resume to the final emission, yielding after every emission as the
// executor's continuation does. At every emission it collects garbage and reads runtime.ReadMemStats, so the sample is the
// live heap while that emission's rows are held. plant keeps a per-record structure alive for the rest of the walk (8 bytes
// per counted record of the emission's cursor): the defect the heap cell must catch. It returns the terminal cursor, the
// peak HeapInuse, and the first CursorAfter that is in the artifacts phase.
func githubTestsHeapWalk(t *testing.T, claim Claim, archive []byte, resume string, plant bool) (githubTestsChunkCursor, uint64, string) {
	t.Helper()
	doer := githubTestsPagedReportDoer{githubTestsPagedDoer: &githubTestsPagedDoer{t: t, pages: 2, perPage: 5}, archive: archive}
	client := githubTestsClient(t, fakehttp.Client(doer))
	runtime.GC()
	var stats runtime.MemStats
	var planted []byte
	peak, artifactsStart := uint64(0), ""
	for passes := 1; ; passes++ {
		if passes > 2000 {
			t.Fatal("heap walk never reached a final emission")
		}
		last, final := resume, false
		err := (GitHubTestsRouteHandler{}).CollectChunks(
			context.Background(), claim, providerfoundation.Credential{}, client,
			time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC), resume,
			func(emission ChunkRouteEmission) error {
				last = emission.CursorAfter
				cursor, decodeErr := decodeGitHubTestsChunkCursor(last)
				if decodeErr != nil {
					return decodeErr
				}
				if need := 8 * githubTestsWalkRecords(cursor); plant && len(planted) < need {
					planted = make([]byte, need)
				}
				runtime.GC()
				runtime.ReadMemStats(&stats)
				if stats.HeapInuse > peak {
					peak = stats.HeapInuse
				}
				if artifactsStart == "" && cursor.Phase == githubTestsArtifactsPhase {
					artifactsStart = last
				}
				if emission.Final {
					final = true
					return nil
				}
				return errGitHubTestsWalkContinuation
			},
		)
		if final {
			if err != nil {
				t.Fatalf("heap walk final emission: err=%v", err)
			}
			cursor, decodeErr := decodeGitHubTestsChunkCursor(last)
			if decodeErr != nil {
				t.Fatal(decodeErr)
			}
			runtime.KeepAlive(planted)
			return cursor, peak, artifactsStart
		}
		if !errors.Is(err, errGitHubTestsWalkContinuation) {
			t.Fatalf("heap walk pass %d: err=%v, want a continuation yield", passes, err)
		}
		resume = last
	}
}

// The walk record bound is a counter, not a buffer. An incremental cicd walk is resumed from its first artifacts-phase cursor
// with its counted cases preset to two sizes, 4,150,000 (past the old bound) and 8,150,000 (just under the raised one). Every
// run serves one JUnit report of 2,000 cases; the live heap is read after a collection at every emission. WANT per arm: each
// walk writes the same rows as the unchanged walk on top of its preset, with no truncation, and the peak HeapInuse grows by
// at most 16 MiB from the 4,150,000 walk to the 8,150,000 walk. The arm "planted per-record structure" keeps 8 bytes per
// counted record (about 32 MiB more at 8,150,000): the negative control, it must show growth over the bound, so the cell
// can fail when a walk holds a structure that grows with its records.
func TestGitHubTestsWalkPastTheOldBoundHoldsTheSameHeap(t *testing.T) {
	const growthBound = 16 << 20
	archive := githubTestsZip(t, map[string]string{"junit.xml": githubTestsHeapJUnit(2000)})
	claim := boundsClaim("incremental")
	_, _, start := githubTestsHeapWalk(t, claim, archive, "", false)
	if start == "" {
		t.Fatal("premise broken: the walk never reached the artifacts phase")
	}
	startCursor, err := decodeGitHubTestsChunkCursor(start)
	if err != nil {
		t.Fatal(err)
	}
	base, _, _ := githubTestsHeapWalk(t, claim, archive, start, false)
	walked := githubTestsWalkRecords(base) - githubTestsWalkRecords(startCursor)
	if walked < 2000 || len(base.Incomplete) != 0 {
		t.Fatalf("premise broken: the unchanged walk wrote %d records after the artifacts start, incomplete=%+v; want >= one report run and no truncation", walked, base.Incomplete)
	}
	presetStart := func(preset int) string {
		cursor := startCursor
		cursor.Cases += preset
		raw, err := encodeGitHubTestsChunkCursor(cursor)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	for _, arm := range []struct {
		name  string
		plant bool
	}{{"measured", false}, {"planted per-record structure", true}} {
		t.Run(arm.name, func(t *testing.T) {
			peaks := map[int]uint64{}
			for _, preset := range []int{4_150_000, 8_150_000} {
				past, peak, _ := githubTestsHeapWalk(t, claim, archive, presetStart(preset), arm.plant)
				peaks[preset] = peak
				t.Logf("CELL heap %s preset=%d records=%d peak HeapInuse=%d incomplete=%+v", arm.name, preset, githubTestsWalkRecords(past), peak, past.Incomplete)
				if got := githubTestsWalkRecords(past); got != githubTestsWalkRecords(base)+preset || len(past.Incomplete) != 0 {
					t.Errorf("%s preset %d: records=%d incomplete=%+v; want %d (the same %d walked records on top of the preset) and no truncation",
						arm.name, preset, got, past.Incomplete, githubTestsWalkRecords(base)+preset, walked)
				}
			}
			growth := int64(peaks[8_150_000]) - int64(peaks[4_150_000])
			if arm.plant {
				if growth <= growthBound {
					t.Errorf("%s: growth %d <= %d (16 MiB): the cell does not see a structure that grows with the records", arm.name, growth, growthBound)
				}
				return
			}
			if growth > growthBound {
				t.Errorf("%s: peak HeapInuse %d at 4,150,000 counted records, %d at 8,150,000: growth %d > %d (16 MiB); the walk holds a structure that grows with its records",
					arm.name, peaks[4_150_000], peaks[8_150_000], growth, growthBound)
			}
		})
	}
}
