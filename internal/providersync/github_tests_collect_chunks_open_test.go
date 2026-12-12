package providersync

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// collectChunksOpenFixture is one completed run of the window and the stale open rows the reader holds: the runs read 7001 and
// up, each of which the provider has finished. mutate edits the provider before the walk.
func collectChunksOpenFixture(t *testing.T, stale int, mutate func(*listingFake)) (*collectChunksDoer, *fakeOpenRuns) {
	t.Helper()
	repoID := listingRepoID(t)
	fake := newListingFake(t, makeListingRuns(1, 1, listingSince, time.Minute))
	reader := &fakeOpenRuns{}
	for index := range stale {
		started := listingSince.Add(-30*24*time.Hour + time.Duration(index)*time.Minute)
		id := 7001 + index
		fake.byID[id] = listingRun{id: id, created: started, updated: started.Add(time.Hour), status: "completed", conclusion: "success"}
		reader.rows = append(reader.rows, openRow(repoID, strconv.Itoa(id), started, "running"))
	}
	if mutate != nil {
		mutate(fake)
	}
	return &collectChunksDoer{inner: fake}, reader
}

// collectChunksOpenCursor is the resume cursor of the open phase, with mutate applied.
func collectChunksOpenCursor(t *testing.T, mutate func(*githubTestsChunkCursor)) string {
	t.Helper()
	cursor, err := decodeGitHubTestsChunkCursor("")
	if err != nil {
		t.Fatal(err)
	}
	cursor.Phase = githubTestsOpenPhase
	mutate(&cursor)
	raw, err := encodeGitHubTestsChunkCursor(cursor)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// collectChunksOpenFailure is the reader with an error to give from either of its two calls.
type collectChunksOpenFailure struct {
	*fakeOpenRuns
	backlogErr error
	runsErr    error
}

func (reader collectChunksOpenFailure) OpenRunBacklog(ctx context.Context, claim Claim, repoID string, before time.Time, limit int) (int, error) {
	if reader.backlogErr != nil {
		return 0, reader.backlogErr
	}
	return reader.fakeOpenRuns.OpenRunBacklog(ctx, claim, repoID, before, limit)
}

func (reader collectChunksOpenFailure) OpenRuns(
	ctx context.Context, claim Claim, repoID string, before, afterStarted time.Time, afterRunID string, limit int,
) ([]githubTestsPipelineRow, error) {
	if reader.runsErr != nil {
		return nil, reader.runsErr
	}
	return reader.fakeOpenRuns.OpenRuns(ctx, claim, repoID, before, afterStarted, afterRunID, limit)
}

// CHAOS-15383: a claim with no lower bound has no open phase: the reader is not asked, no run is read by id, and the phase
// says so in its one INFO line.
func TestGitHubTestsCollectChunksOpenPhaseWithoutSinceAt(t *testing.T) {
	doer, reader := collectChunksOpenFixture(t, 1, nil)
	claim := openWindowClaim()
	claim.SinceAt = nil
	result := collectChunksRunOf(t, collectChunksSpec{handler: GitHubTestsRouteHandler{OpenRuns: reader}, claim: claim, doer: doer, captureLogs: true})
	if result.err != nil {
		t.Fatalf("err=%v", result.err)
	}
	if reader.calls != 0 || reader.backlogs != 0 {
		t.Errorf("reader calls=%d backlogs=%d, want neither", reader.calls, reader.backlogs)
	}
	for _, path := range doer.paths {
		if strings.HasPrefix(path, "/repos/acme/api/actions/runs/7") {
			t.Errorf("run read by id: %s", path)
		}
	}
	final := result.final(t)
	if final.Batch.Result["open_runs_reread"] != 0 {
		t.Errorf("open_runs_reread=%v, want 0", final.Batch.Result["open_runs_reread"])
	}
	var infos []slog.Record
	for _, record := range result.logs {
		if record.Message == "open phase finished" {
			infos = append(infos, record)
		}
	}
	want := []string{
		"INFO open phase finished provider=github dataset=tests unit=11111111-1111-4111-8111-111111111111 repository=Acme/API " +
			"reread=0 cap=0 cap_reached=false floor_hit=false skipped=0 skip_limit_hit=false " +
			"rate_limit_remaining=4000 rate_limit_limit=5000 rate_limit_floor=1000",
	}
	if got := collectChunksFullLines(infos); !slices.Equal(got, want) {
		t.Errorf("open phase lines=%q, want %q", got, want)
	}
}

// CHAOS-15383: an error of either open reader call fails the unit as it is; the cap read comes once, from a cursor that has no cap.
func TestGitHubTestsCollectChunksOpenReaderErrorsFailTheUnit(t *testing.T) {
	t.Parallel()
	backlogFailure := errors.New("backlog store is down")
	runsFailure := errors.New("open rows store is down")
	t.Run("cap read fails", func(t *testing.T) {
		t.Parallel()
		doer, reader := collectChunksOpenFixture(t, 1, nil)
		handler := GitHubTestsRouteHandler{OpenRuns: collectChunksOpenFailure{fakeOpenRuns: reader, backlogErr: backlogFailure}}
		result := collectChunksRunOf(t, collectChunksSpec{handler: handler, claim: openWindowClaim(), doer: doer})
		if result.err != backlogFailure || reader.calls != 0 {
			t.Errorf("err=%v reads=%d, want exactly the backlog error and no row read", result.err, reader.calls)
		}
		if slices.Contains(collectChunksKinds(t, result.emissions), "final") {
			t.Error("a final emission came after the failed cap read")
		}
	})
	t.Run("rows read fails", func(t *testing.T) {
		t.Parallel()
		doer, reader := collectChunksOpenFixture(t, 1, nil)
		handler := GitHubTestsRouteHandler{OpenRuns: collectChunksOpenFailure{fakeOpenRuns: reader, runsErr: runsFailure}}
		result := collectChunksRunOf(t, collectChunksSpec{handler: handler, claim: openWindowClaim(), doer: doer})
		if result.err != runsFailure || reader.backlogs != 1 {
			t.Errorf("err=%v cap reads=%d, want exactly the rows error after one cap read", result.err, reader.backlogs)
		}
		if slices.Contains(collectChunksKinds(t, result.emissions), "final") {
			t.Error("a final emission came after the failed rows read")
		}
	})
	t.Run("cursor with a cap does not read it again", func(t *testing.T) {
		t.Parallel()
		doer, reader := collectChunksOpenFixture(t, 1, nil)
		handler := GitHubTestsRouteHandler{OpenRuns: collectChunksOpenFailure{fakeOpenRuns: reader, backlogErr: backlogFailure, runsErr: runsFailure}}
		resume := collectChunksOpenCursor(t, func(cursor *githubTestsChunkCursor) {
			cursor.OpenCap = 5
		})
		result := collectChunksRunOf(t, collectChunksSpec{handler: handler, claim: openWindowClaim(), doer: doer, resume: resume})
		if result.err != runsFailure || reader.backlogs != 0 {
			t.Errorf("err=%v cap reads=%d, want the rows error and no cap read", result.err, reader.backlogs)
		}
	})
}

// CHAOS-15383: an open cursor whose resume point is not a time is a conflict, found before the reader is asked.
func TestGitHubTestsCollectChunksOpenCursorWithBadAfterStartedConflicts(t *testing.T) {
	t.Parallel()
	doer, reader := collectChunksOpenFixture(t, 1, nil)
	resume := collectChunksOpenCursor(t, func(cursor *githubTestsChunkCursor) {
		cursor.OpenCap = 5
		cursor.OpenAfterStarted = "x"
	})
	result := collectChunksRunOf(t, collectChunksSpec{handler: GitHubTestsRouteHandler{OpenRuns: reader}, claim: openWindowClaim(), doer: doer, resume: resume})
	if result.err != ErrChunkCheckpointConflict {
		t.Errorf("err=%v, want exactly ErrChunkCheckpointConflict", result.err)
	}
	if reader.calls != 0 || len(result.emissions) != 0 {
		t.Errorf("reads=%d emissions=%d, want none of either", reader.calls, len(result.emissions))
	}
}

// CHAOS-15383: the open phase logs a run that is gone, a stop at the rate floor, and its own end, each with its attributes.
func TestGitHubTestsCollectChunksOpenPhaseLogLines(t *testing.T) {
	openLines := func(records []slog.Record) []string {
		var kept []slog.Record
		for _, record := range records {
			if strings.HasPrefix(record.Message, "open ") {
				kept = append(kept, record)
			}
		}
		return collectChunksFullLines(kept)
	}
	t.Run("run gone at the provider", func(t *testing.T) {
		doer, reader := collectChunksOpenFixture(t, 1, func(fake *listingFake) {
			fake.gone[7001] = true
		})
		result := collectChunksRunOf(t, collectChunksSpec{handler: GitHubTestsRouteHandler{OpenRuns: reader}, claim: openWindowClaim(), doer: doer, captureLogs: true})
		if result.err != nil {
			t.Fatalf("err=%v", result.err)
		}
		want := []string{
			"INFO open run no longer exists at the provider; its row is marked deleted provider=github dataset=tests unit=11111111-1111-4111-8111-111111111111 repository=Acme/API run=7001",
			"INFO open phase finished provider=github dataset=tests unit=11111111-1111-4111-8111-111111111111 repository=Acme/API " +
				"reread=1 cap=100 cap_reached=false floor_hit=false skipped=0 skip_limit_hit=false " +
				"rate_limit_remaining=4000 rate_limit_limit=5000 rate_limit_floor=1000",
		}
		if got := openLines(result.logs); !slices.Equal(got, want) {
			t.Errorf("open lines=%q, want %q", got, want)
		}
	})
	t.Run("rate headroom under the floor", func(t *testing.T) {
		doer, reader := collectChunksOpenFixture(t, 2, func(fake *listingFake) {
			fake.remaining = 500
		})
		result := collectChunksRunOf(t, collectChunksSpec{handler: GitHubTestsRouteHandler{OpenRuns: reader}, claim: openWindowClaim(), doer: doer, captureLogs: true})
		if result.err != nil {
			t.Fatalf("err=%v", result.err)
		}
		want := []string{
			"WARN open phase stopped: the installation's rate-limit headroom is under the floor, or its headers are missing " +
				"provider=github dataset=tests unit=11111111-1111-4111-8111-111111111111 repository=Acme/API remaining=500 limit=5000 floor=1000 reread=0",
			"INFO open phase finished provider=github dataset=tests unit=11111111-1111-4111-8111-111111111111 repository=Acme/API " +
				"reread=0 cap=100 cap_reached=false floor_hit=true skipped=0 skip_limit_hit=false " +
				"rate_limit_remaining=500 rate_limit_limit=5000 rate_limit_floor=1000",
		}
		if got := openLines(result.logs); !slices.Equal(got, want) {
			t.Errorf("open lines=%q, want %q", got, want)
		}
	})
}

// CHAOS-15383: a canceled context ends the call with the cancellation, and the run it cut is not emitted, nor skipped.
func TestGitHubTestsCollectChunksCanceledContextEmitsNoPartialRun(t *testing.T) {
	t.Run("jobs read of a run", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		doer, _ := collectChunksListingDoer(t, makeListingRuns(1, 2, listingSince, time.Minute))
		doer.intercept = func(request *http.Request) (*http.Response, error) {
			if !strings.HasSuffix(request.URL.Path, "/jobs") {
				return nil, nil
			}
			cancel()
			return nil, ctx.Err()
		}
		result := collectChunksRunOf(t, collectChunksSpec{claim: openWindowClaim(), doer: doer, ctx: ctx})
		if want := "provider request failed: transient route=/repos/{owner}/{repo}/actions/runs/{run}/jobs reason=canceled"; result.err == nil || result.err.Error() != want {
			t.Errorf("err=%v, want %q", result.err, want)
		}
		if len(result.emissions) != 0 {
			t.Errorf("emissions=%d, want none: the run whose jobs read was cut is not emitted", len(result.emissions))
		}
	})
	t.Run("by-id read of an open run", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		doer, reader := collectChunksOpenFixture(t, 1, nil)
		doer.intercept = func(request *http.Request) (*http.Response, error) {
			if request.URL.Path != "/repos/acme/api/actions/runs/7001" {
				return nil, nil
			}
			cancel()
			return nil, ctx.Err()
		}
		result := collectChunksRunOf(t, collectChunksSpec{handler: GitHubTestsRouteHandler{OpenRuns: reader}, claim: openWindowClaim(), doer: doer, ctx: ctx})
		if want := "provider request failed: transient route=/repos/{owner}/{repo}/actions/runs/{run} reason=canceled"; result.err == nil || result.err.Error() != want {
			t.Errorf("err=%v, want %q", result.err, want)
		}
		for _, kind := range collectChunksKinds(t, result.emissions) {
			if kind == "open" || kind == "final" {
				t.Errorf("emission of kind %q after the cancellation, want none", kind)
			}
		}
	})
}
