package providersync

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// failNSink fails its first *failures writes that carry rows, then writes.
type failNSink struct {
	*runsGroupSink
	failures *int
}

func (sink failNSink) WriteEffect(ctx context.Context, claim Claim, effect EffectBatch) error {
	if *sink.failures > 0 && len(effect.Rows) > 0 {
		*sink.failures--
		return errors.New("sink down")
	}
	return sink.runsGroupSink.WriteEffect(ctx, claim, effect)
}

// A group that was prepared (durable) but not committed is committed by the NEXT attempt's drain, which writes the same
// Info line sync_provider_chunk_group_flush as a flush, with flush_reason drain, the runs of the drained chunk
// (its ci_pipeline_runs rows) and its outcome: one line per drained chunk, a failed drain too. So the runs_in_group of
// every committed line (drain included) add up to the runs written.
func TestChunkGroupFlushLogLineOfADrainedGroup(t *testing.T) {
	now := time.Date(2026, 7, 22, 21, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name     string
		failures int
		want     string
	}{
		{"the flush fails once", 1,
			"[non_joinable/2/failed drain/2/committed drain/1/committed direct/0/committed]"},
		{"the flush and the first drain fail", 2,
			"[non_joinable/2/failed drain/2/failed drain/2/committed drain/1/committed direct/0/committed]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, session := runsGroupSession(t, now)
			sink := newRunsGroupSink()
			failures := tc.failures
			handler := &coalesceSpanHandler{coalesceSyntheticHandler: coalesceSyntheticHandler{emissions: []ChunkRouteEmission{
				syntheticRunEmission(t, "a", "b", 1, EffectReadbackRequired),
				syntheticRunEmission(t, "b", "c", 1, EffectReadbackRequired),
				syntheticRunEmission(t, "x", "y", 1, EffectReadbackRequired),
			}}}
			executor := runsGroupExecutor(now, handler, newChunkMemoryStore(), sink, newRunsGroupDoer(t, 0, 0), nil)
			executor.Committer.Sink = failNSink{sink, &failures}
			lines := flushLogRun(t, func() {
				for attempt := 1; attempt <= 6; attempt++ {
					if _, err := executor.Execute(context.Background(), session, cicdDescriptor(t)); err == nil {
						return
					}
				}
				t.Error("the unit does not complete in 6 attempts")
			})
			if got := fmt.Sprint(flushSummary(lines)); got != tc.want {
				t.Fatalf("flush lines %s, want %s", got, tc.want)
			}
			committed := 0
			for _, line := range flushLines(lines) {
				if runs, _ := line["runs_in_group"].(float64); line["outcome"] == "committed" {
					committed += int(runs)
				}
			}
			if written := len(sink.pipelineRows); committed != written || written != 3 {
				t.Fatalf("committed runs over all lines = %d, runs written = %d, want 3 and 3", committed, written)
			}
		})
	}
}
