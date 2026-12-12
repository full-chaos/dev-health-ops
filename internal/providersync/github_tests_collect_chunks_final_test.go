package providersync

import (
	"errors"
	"net/http"
	"reflect"
	"slices"
	"testing"
)

// CHAOS-15383: a done cursor republishes the final emission of the first walk, before the bounds and the repository read.
func TestGitHubTestsCollectChunksDoneResumeRepublishesTheSameFinal(t *testing.T) {
	t.Parallel()
	doer, handler := collectChunksRichFixture(t, 4, true)
	first := collectChunksRunOf(t, collectChunksSpec{handler: handler, claim: openWindowClaim(), doer: doer})
	if first.err != nil {
		t.Fatalf("first walk err=%v", first.err)
	}
	final := first.final(t)
	done, err := decodeGitHubTestsChunkCursor(final.CursorAfter)
	if err != nil || done.Phase != "done" {
		t.Fatalf("final cursor phase=%q err=%v, want done", done.Phase, err)
	}

	silent, _ := collectChunksListingDoer(t, nil)
	silent.intercept = func(request *http.Request) (*http.Response, error) {
		return nil, errors.New("a done resume sent a request: " + request.URL.Path)
	}
	again := collectChunksRunOf(t, collectChunksSpec{
		handler: GitHubTestsRouteHandler{MaxWalkRecords: -1}, claim: openWindowClaim(), doer: silent, resume: final.CursorAfter,
	})
	if again.err != nil {
		t.Fatalf("done resume err=%v, want nil even with an invalid bound", again.err)
	}
	if silent.requests() != 0 || len(again.emissions) != 1 {
		t.Fatalf("requests=%d emissions=%d, want no request and exactly one emission", silent.requests(), len(again.emissions))
	}
	republished := again.final(t)
	if republished.CursorBefore != final.CursorAfter || republished.CursorAfter != final.CursorAfter {
		t.Errorf("cursors before=%q after=%q, want both the first final's cursor %q", republished.CursorBefore, republished.CursorAfter, final.CursorAfter)
	}
	if republished.Coalescable || republished.Barrier {
		t.Errorf("coalescable=%v barrier=%v, want a plain final", republished.Coalescable, republished.Barrier)
	}
	if !reflect.DeepEqual(republished.Batch.Result, final.Batch.Result) {
		t.Errorf("result=%v, want the first final's %v", republished.Batch.Result, final.Batch.Result)
	}
	if !reflect.DeepEqual(republished.Batch.Watermark, final.Batch.Watermark) || final.Batch.Watermark == nil {
		t.Errorf("watermark=%v, want the first final's %v (not nil)", republished.Batch.Watermark, final.Batch.Watermark)
	}
	if !reflect.DeepEqual(republished.Batch.Evidence, final.Batch.Evidence) {
		t.Errorf("evidence=%+v, want the first final's %+v", republished.Batch.Evidence, final.Batch.Evidence)
	}
	if !reflect.DeepEqual(republished.Batch.Effects, final.Batch.Effects) {
		t.Errorf("effects differ from the first final's")
	}
}

// CHAOS-15383: the done path keeps the every-artifact-unreadable gate, with its error and its ERROR line.
func TestGitHubTestsCollectChunksDoneResumeKeepsTheTotalityGate(t *testing.T) {
	doneCursor := func(t *testing.T, seen, unreadable int) string {
		t.Helper()
		raw, err := encodeGitHubTestsChunkCursor(githubTestsChunkCursor{
			Phase: "done", Repo: "Acme/API", ArchivesSeen: &seen, ArchivesUnreadable: &unreadable,
		})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	claim := nativeTestClaim("github", "cicd")

	t.Run("every observed archive unreadable", func(t *testing.T) {
		doer, _ := collectChunksListingDoer(t, nil)
		result := collectChunksRunOf(t, collectChunksSpec{claim: claim, doer: doer, resume: doneCursor(t, 2, 2), captureLogs: true})
		if !errors.Is(result.err, ErrGitHubTestsAllArtifactsUnreadable) || result.err.Error() != "github tests inventory incomplete: all observed artifacts unreadable: seen=2 unreadable=2" {
			t.Errorf("err=%q, want ErrGitHubTestsAllArtifactsUnreadable with the counts", result.err)
		}
		if len(result.emissions) != 0 || doer.requests() != 0 {
			t.Errorf("emissions=%d requests=%d, want neither", len(result.emissions), doer.requests())
		}
		want := []string{
			"ERROR provider unit failing: every observed cicd artifact was unreadable provider=github dataset=cicd " +
				"unit=11111111-1111-4111-8111-111111111111 repository=Acme/API seen=2 unreadable=2",
		}
		got := collectChunksLogLines(result.logs, "provider", "dataset", "unit", "repository", "seen", "unreadable")
		if !slices.Equal(got, want) {
			t.Errorf("log lines=%q, want %q", got, want)
		}
	})

	t.Run("one archive readable", func(t *testing.T) {
		doer, _ := collectChunksListingDoer(t, nil)
		result := collectChunksRunOf(t, collectChunksSpec{claim: claim, doer: doer, resume: doneCursor(t, 2, 1)})
		if result.err != nil || len(result.emissions) != 1 || !result.emissions[0].Final {
			t.Errorf("err=%v emissions=%d, want the one final emission", result.err, len(result.emissions))
		}
	})
}

// CHAOS-15383: the error of an emit call ends the call as it is, whichever emission it comes from, and nothing is sent or
// emitted after it. The barrier comes only after a coalescable run emission, so its walk has no report artifact.
func TestGitHubTestsCollectChunksFinalEmitErrorIsReturned(t *testing.T) {
	t.Parallel()
	walks := []struct {
		artifacts bool
		kinds     []string
	}{
		{true, []string{"runs", "artifacts", "open", "final"}},
		{false, []string{"runs", "barrier", "open", "final"}},
	}
	for _, walk := range walks {
		doer, handler := collectChunksRichFixture(t, 4, walk.artifacts)
		base := collectChunksRunOf(t, collectChunksSpec{handler: handler, claim: openWindowClaim(), doer: doer})
		if base.err != nil {
			t.Fatalf("artifacts=%v base walk err=%v", walk.artifacts, base.err)
		}
		first := map[string]int{}
		var order []string
		for index, emission := range base.emissions {
			kind := collectChunksKindOf(t, emission)
			if _, seen := first[kind]; !seen {
				first[kind] = index + 1
				order = append(order, kind)
			}
		}
		if !slices.Equal(order, walk.kinds) {
			t.Fatalf("artifacts=%v kinds of emission in order of first sight=%q, want %q", walk.artifacts, order, walk.kinds)
		}
		for _, kind := range walk.kinds {
			t.Run(kind, func(t *testing.T) {
				doer, handler := collectChunksRichFixture(t, 4, walk.artifacts)
				sentinel := errors.New("the executor refused the " + kind + " emission")
				requestsAtEmit := -1
				result := collectChunksRunOf(t, collectChunksSpec{
					handler: handler, claim: openWindowClaim(), doer: doer,
					emitHook: func(count int, _ ChunkRouteEmission) error {
						if count != first[kind] {
							return nil
						}
						requestsAtEmit = doer.requests()
						return sentinel
					},
				})
				if result.err != sentinel {
					t.Errorf("err=%v, want exactly the emit error", result.err)
				}
				if len(result.emissions) != first[kind] {
					t.Errorf("emissions=%d, want %d: none after the failed one", len(result.emissions), first[kind])
				}
				if doer.requests() != requestsAtEmit {
					t.Errorf("requests=%d, want %d: none after the failed emission", doer.requests(), requestsAtEmit)
				}
			})
		}
	}
}
