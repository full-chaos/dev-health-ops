package providersync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
)

const flushLogMessage = "sync_provider_chunk_group_flush"

// flushLogRun runs fn with the JSON default logger and returns every line it wrote.
func flushLogRun(t *testing.T, fn func()) []map[string]any {
	t.Helper()
	var out bytes.Buffer
	restore := logging.InstallDefault(logging.NewJSON(&out, slog.LevelInfo))
	fn()
	restore()
	var lines []map[string]any
	for _, raw := range bytes.Split(out.Bytes(), []byte("\n")) {
		if len(bytes.TrimSpace(raw)) == 0 {
			continue
		}
		var line map[string]any
		if err := json.Unmarshal(raw, &line); err != nil {
			t.Fatalf("log line is not JSON: %v", err)
		}
		lines = append(lines, line)
	}
	return lines
}

// flushLines are the flush lines of lines, in order.
func flushLines(lines []map[string]any) []map[string]any {
	var out []map[string]any
	for _, line := range lines {
		if line["msg"] == flushLogMessage {
			out = append(out, line)
		}
	}
	return out
}

// flushSummary is each flush line as "flush_reason/runs_in_group/outcome".
func flushSummary(lines []map[string]any) []string {
	var out []string
	for _, line := range flushLines(lines) {
		runs, _ := line["runs_in_group"].(float64)
		out = append(out, fmt.Sprintf("%v/%d/%v", line["flush_reason"], int(runs), line["outcome"]))
	}
	return out
}

func sortedKeys(line map[string]any) []string {
	keys := make([]string, 0, len(line))
	for key := range line {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

// terminalFlushRun is the terminal-error fixture of TestChunkedRunsPhaseTerminalErrorKeepsTheHeldRuns: two runs are held,
// the third run's jobs read answers not found (a source error), and the cell decides what happens to the held group.
func terminalFlushRun(t *testing.T, cell string) []map[string]any {
	t.Helper()
	since, before := listingSince, listingSince.Add(2*time.Hour)
	now := before.Add(time.Hour)
	claim, session := runsGroupWindowSession(t, now, since, before)
	fake := newListingFake(t, makeListingRuns(42, 3, since, time.Second))
	sink := newRunsGroupSink()
	failWrites := false
	executor := runsGroupExecutor(now, GitHubTestsRouteHandler{CoalesceRuns: true}, NewInProcessChunkLedger(claim), sink,
		coalesceDoerFunc(func(request *http.Request) (*http.Response, error) {
			if strings.HasSuffix(request.URL.Path, "/42/jobs") {
				switch cell {
				case "lease lost":
					leases := session.Repository.(*memoryLeaseRepository)
					leases.mu.Lock()
					leases.terminal = true
					leases.mu.Unlock()
				case "flush fails":
					failWrites = true
				}
				return fake.respond(request, http.Header{}, `{"message":"Not Found"}`, http.StatusNotFound), nil
			}
			return fake.Do(request)
		}), nil)
	executor.Committer.Sink = failingAfterSink{sink, &failWrites, errors.New("sink down")}
	return flushLogRun(t, func() { _, _ = executor.Execute(context.Background(), session, cicdDescriptor(t)) })
}

// Every commit of a chunk group writes ONE Info line sync_provider_chunk_group_flush: why the group was committed
// (flush_reason, a closed set), how many runs it holds (runs_in_group) and whether it committed (committed, or failed),
// counts and tokens only. A committed group that reached an attempt bound is committed.
func TestChunkGroupFlushLogLineNamesTheReasonTheRunsAndTheOutcome(t *testing.T) {
	now := time.Date(2026, 7, 22, 21, 0, 0, 0, time.UTC)
	synthetic := func(t *testing.T, handler *coalesceSpanHandler, clock *coalesceClock) []string {
		_, session := runsGroupSession(t, now)
		executor := runsGroupExecutor(now, handler, newChunkMemoryStore(), newRunsGroupSink(), newRunsGroupDoer(t, 0, 0), clock)
		lines := flushLogRun(t, func() {
			for attempt := 1; attempt <= 6; attempt++ {
				if _, err := executor.Execute(context.Background(), session, cicdDescriptor(t)); err == nil {
					return
				}
			}
			t.Error("the unit does not complete in 6 attempts")
		})
		return flushSummary(lines)
	}
	runEmission := func(t *testing.T, before, after string) ChunkRouteEmission {
		return syntheticRunEmission(t, before, after, 1, EffectReadbackRequired)
	}
	for _, tc := range []struct {
		name string
		run  func(t *testing.T) []string
		want string
	}{
		{"direct", func(t *testing.T) []string {
			alone := runEmission(t, "a", "b")
			alone.Coalescable = false
			return synthetic(t, &coalesceSpanHandler{coalesceSyntheticHandler: coalesceSyntheticHandler{emissions: []ChunkRouteEmission{alone}}}, nil)
		}, "[direct/1/committed direct/0/committed]"},
		{"non joinable", func(t *testing.T) []string {
			return synthetic(t, &coalesceSpanHandler{coalesceSyntheticHandler: coalesceSyntheticHandler{emissions: []ChunkRouteEmission{
				runEmission(t, "a", "b"), runEmission(t, "x", "y")}}}, nil)
		}, "[non_joinable/1/committed non_joinable/1/committed direct/0/committed]"},
		{"barrier", func(t *testing.T) []string {
			return synthetic(t, &coalesceSpanHandler{coalesceSyntheticHandler: coalesceSyntheticHandler{emissions: []ChunkRouteEmission{
				runEmission(t, "a", "b"), runEmission(t, "b", "c"), {Barrier: true}, runEmission(t, "c", "d")}}}, nil)
		}, "[barrier/2/committed non_joinable/1/committed direct/0/committed]"},
		{"source error", func(t *testing.T) []string {
			return synthetic(t, &coalesceSpanHandler{failAfter: true, coalesceSyntheticHandler: coalesceSyntheticHandler{emissions: []ChunkRouteEmission{
				runEmission(t, "a", "b"), runEmission(t, "b", "c")}}}, nil)
		}, "[source_error/2/committed direct/0/committed]"},
		{"wall bound", func(t *testing.T) []string {
			clock := &coalesceClock{now: now}
			return synthetic(t, &coalesceSpanHandler{clock: clock, wall: cicdDescriptor(t).ChunkPolicy.MaxWallTime, wallBefore: 1,
				coalesceSyntheticHandler: coalesceSyntheticHandler{emissions: []ChunkRouteEmission{
					runEmission(t, "a", "b"), runEmission(t, "b", "c")}}}, clock)
		}, "[wall_bound/2/committed direct/0/committed]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := fmt.Sprint(tc.run(t)); got != tc.want {
				t.Fatalf("flush lines %s, want %s", got, tc.want)
			}
		})
	}
	route := func(t *testing.T, handler GitHubTestsRouteHandler) []string {
		_, session := runsGroupSession(t, now)
		executor := runsGroupExecutor(now, handler, newChunkMemoryStore(), newRunsGroupSink(), newRunsGroupDoer(t, 100, 3), nil)
		return flushSummary(flushLogRun(t, func() { runUntilDone(t, executor, session, cicdDescriptor(t)) }))
	}
	t.Run("route flag on", func(t *testing.T) {
		got := route(t, GitHubTestsRouteHandler{CoalesceRuns: true})
		if len(got) != 5 || got[0] != "non_joinable/33/committed" || got[1] != "non_joinable/33/committed" || got[2] != "non_joinable/33/committed" ||
			(got[3] != "non_joinable/1/committed" && got[3] != "barrier/1/committed") || got[4] != "direct/0/committed" {
			t.Fatalf("flush lines %v, want 33 33 33 1 runs then direct/0, all committed", got)
		}
	})
	t.Run("route flag unset", func(t *testing.T) {
		got := route(t, GitHubTestsRouteHandler{})
		if len(got) != 101 || got[0] != "direct/1/committed" || got[99] != "direct/1/committed" || got[100] != "direct/0/committed" {
			t.Fatalf("%d flush lines, want 100 direct/1/committed then direct/0/committed", len(got))
		}
	})
	t.Run("a failed flush is logged with its three values", func(t *testing.T) {
		lines := terminalFlushRun(t, "flush fails")
		got := flushSummary(lines)
		if fmt.Sprint(got) != "[source_error/2/failed]" {
			t.Fatalf("flush lines %v, want exactly [source_error/2/failed] (the W2 read counts source_error + failed + runs > 0)", got)
		}
	})
	t.Run("the flush line carries the correlation keys of the lease-lost warning", func(t *testing.T) {
		var warn map[string]any
		for _, line := range terminalFlushRun(t, "lease lost") {
			if line["msg"] == "held coalesced runs not written: the lease is lost; the next attempt reads them again" {
				warn = line
			}
		}
		if warn == nil {
			t.Fatal("no lease-lost warning")
		}
		flush := flushLines(terminalFlushRun(t, "flush fails"))
		if len(flush) != 1 {
			t.Fatalf("flush lines = %d, want 1", len(flush))
		}
		want := []string{"flush_reason", "outcome", "runs_in_group"}
		for key := range warn {
			if key != "msg" && key != "held_emissions" {
				want = append(want, key)
			}
		}
		slices.Sort(want)
		delete(flush[0], "msg")
		if got := sortedKeys(flush[0]); !slices.Equal(got, want) {
			t.Fatalf("flush line keys %v, want the warning's keys (minus held_emissions, msg) plus flush_reason, outcome, runs_in_group = %v", got, want)
		}
		for _, key := range []string{"provider", "dataset", "unit"} {
			if _, ok := warn[key]; !ok || flush[0][key] == nil {
				t.Errorf("correlation key %q missing: warning %v, flush %v", key, warn[key], flush[0][key])
			}
		}
	})
}
