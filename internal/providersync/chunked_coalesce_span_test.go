package providersync

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/spantest"
)

// coalesceSpanHandler is the synthetic handler with three hooks: it advances the executor clock by wall before the
// emission at index wallBefore (a wall-bound stop), and it fails its first walk with a source error after the last
// emission (failAfter). A resumed walk only emits the final emission.
type coalesceSpanHandler struct {
	coalesceSyntheticHandler
	clock      *coalesceClock
	wall       time.Duration
	wallBefore int
	failAfter  bool
}

func (handler *coalesceSpanHandler) CollectChunks(
	ctx context.Context, claim Claim, credential providerfoundation.Credential,
	client *providerfoundation.HTTPClient, normalizedAt time.Time, resumeCursor string, emit func(ChunkRouteEmission) error,
) error {
	last := resumeCursor
	if resumeCursor == "" {
		for index, emission := range handler.emissions {
			if handler.clock != nil && index == handler.wallBefore {
				handler.clock.advance(handler.wall)
			}
			if err := emit(emission); err != nil {
				return err
			}
			last = emission.CursorAfter
		}
		if handler.failAfter {
			return errors.New("source read failed")
		}
	}
	return (&coalesceSyntheticHandler{}).CollectChunks(ctx, claim, credential, client, normalizedAt, last, emit)
}

// coalesceCommitSpans runs the unit to its end under a recording pipeline (a source error ends one attempt, then the
// walk resumes) and returns each dev_health.provider_unit.chunk_commit span as "flush_reason/runs_in_group", in order.
func coalesceCommitSpans(t *testing.T, pipeline *spantest.Pipeline, executor CompleteRouteExecutor, session *LeaseSession) []string {
	t.Helper()
	for attempt := 1; ; attempt++ {
		if attempt > 200 {
			t.Fatal("the unit does not complete in 200 attempts")
		}
		if _, err := executor.Execute(pipeline.Parent, session, cicdDescriptor(t)); err == nil {
			break
		}
	}
	var out []string
	for _, pair := range pipeline.Pairs(spanCommitName) {
		spantest.Check(t, pair, append(append([]string(nil), spanChunkKeys...), "dev_health.chunk.flush_reason", "dev_health.chunk.runs_in_group"))
		reason, ok := spantest.Value(pair.Raw.Attributes(), "dev_health.chunk.flush_reason")
		if !ok {
			t.Fatalf("%s has no flush_reason", pair.Raw.Name())
		}
		runs, ok := spantest.Value(pair.Raw.Attributes(), "dev_health.chunk.runs_in_group")
		if !ok {
			t.Fatalf("%s has no runs_in_group", pair.Raw.Name())
		}
		out = append(out, fmt.Sprintf("%s/%d", reason.AsString(), runs.AsInt64()))
	}
	return out
}

// The chunk_commit span of a flushed group names why the group was flushed (a closed set: direct, barrier, wall_bound,
// non_joinable, source_error) and how many runs it holds. A direct commit is one emission: a run (1) or the final
// metadata emission (0). One span is one commitGroup call, so the runs_in_group of all spans add up to the runs committed.
func TestChunkCommitSpanNamesTheFlushReasonAndTheRunsInTheGroup(t *testing.T) {
	now := time.Date(2026, 7, 22, 21, 0, 0, 0, time.UTC)
	synthetic := func(t *testing.T, handler *coalesceSpanHandler, clock *coalesceClock) []string {
		pipeline := spantest.Install(t)
		_, session := runsGroupSession(t, now)
		executor := runsGroupExecutor(now, handler, newChunkMemoryStore(), newRunsGroupSink(), newRunsGroupDoer(t, 0, 0), clock)
		return coalesceCommitSpans(t, pipeline, executor, session)
	}
	t.Run("direct", func(t *testing.T) {
		alone := syntheticRunEmission(t, "a", "b", 1, EffectReadbackRequired)
		alone.Coalescable = false
		got := synthetic(t, &coalesceSpanHandler{coalesceSyntheticHandler: coalesceSyntheticHandler{emissions: []ChunkRouteEmission{alone}}}, nil)
		if fmt.Sprint(got) != "[direct/1 direct/0]" {
			t.Fatalf("commit spans %v, want [direct/1 direct/0]", got)
		}
	})
	t.Run("non joinable", func(t *testing.T) {
		got := synthetic(t, &coalesceSpanHandler{coalesceSyntheticHandler: coalesceSyntheticHandler{emissions: []ChunkRouteEmission{
			syntheticRunEmission(t, "a", "b", 1, EffectReadbackRequired),
			syntheticRunEmission(t, "x", "y", 1, EffectReadbackRequired),
		}}}, nil)
		if fmt.Sprint(got) != "[non_joinable/1 non_joinable/1 direct/0]" {
			t.Fatalf("commit spans %v, want [non_joinable/1 non_joinable/1 direct/0]", got)
		}
	})
	t.Run("barrier", func(t *testing.T) {
		got := synthetic(t, &coalesceSpanHandler{coalesceSyntheticHandler: coalesceSyntheticHandler{emissions: []ChunkRouteEmission{
			syntheticRunEmission(t, "a", "b", 1, EffectReadbackRequired),
			syntheticRunEmission(t, "b", "c", 1, EffectReadbackRequired),
			{Barrier: true},
			syntheticRunEmission(t, "c", "d", 1, EffectReadbackRequired),
		}}}, nil)
		if fmt.Sprint(got) != "[barrier/2 non_joinable/1 direct/0]" {
			t.Fatalf("commit spans %v, want [barrier/2 non_joinable/1 direct/0]", got)
		}
	})
	t.Run("source error", func(t *testing.T) {
		got := synthetic(t, &coalesceSpanHandler{failAfter: true, coalesceSyntheticHandler: coalesceSyntheticHandler{emissions: []ChunkRouteEmission{
			syntheticRunEmission(t, "a", "b", 1, EffectReadbackRequired),
			syntheticRunEmission(t, "b", "c", 1, EffectReadbackRequired),
		}}}, nil)
		if fmt.Sprint(got) != "[source_error/2 direct/0]" {
			t.Fatalf("commit spans %v, want [source_error/2 direct/0]", got)
		}
	})
	t.Run("wall bound", func(t *testing.T) {
		clock := &coalesceClock{now: now}
		got := synthetic(t, &coalesceSpanHandler{clock: clock, wall: cicdDescriptor(t).ChunkPolicy.MaxWallTime, wallBefore: 1,
			coalesceSyntheticHandler: coalesceSyntheticHandler{emissions: []ChunkRouteEmission{
				syntheticRunEmission(t, "a", "b", 1, EffectReadbackRequired),
				syntheticRunEmission(t, "b", "c", 1, EffectReadbackRequired),
			}}}, clock)
		if fmt.Sprint(got) != "[wall_bound/2 direct/0]" {
			t.Fatalf("commit spans %v, want [wall_bound/2 direct/0]", got)
		}
	})
	route := func(t *testing.T, handler GitHubTestsRouteHandler) []string {
		pipeline := spantest.Install(t)
		_, session := runsGroupSession(t, now)
		executor := runsGroupExecutor(now, handler, newChunkMemoryStore(), newRunsGroupSink(), newRunsGroupDoer(t, 100, 3), nil)
		return coalesceCommitSpans(t, pipeline, executor, session)
	}
	t.Run("route flag on", func(t *testing.T) {
		got := route(t, GitHubTestsRouteHandler{CoalesceRuns: true})
		if len(got) != 5 || got[0] != "non_joinable/33" || got[1] != "non_joinable/33" || got[2] != "non_joinable/33" ||
			(got[3] != "non_joinable/1" && got[3] != "barrier/1") || got[4] != "direct/0" {
			t.Fatalf("commit spans %v, want 33 33 33 1 runs (the last flushed by the final emission or a barrier) then direct/0", got)
		}
	})
	t.Run("route flag unset", func(t *testing.T) {
		got := route(t, GitHubTestsRouteHandler{})
		if len(got) != 101 || got[0] != "direct/1" || got[99] != "direct/1" || got[100] != "direct/0" {
			t.Fatalf("%d commit spans (first %q), want 100 direct/1 then direct/0", len(got), got[0])
		}
	})
}
