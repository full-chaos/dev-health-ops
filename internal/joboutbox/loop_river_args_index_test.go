package joboutbox

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/platform/health"
)

func startLoopWithIndexCheck(
	t *testing.T,
	check func(context.Context) (RiverJobArgsIndexPosture, error),
) (*ReconcilerLoop, string, string) {
	t.Helper()
	var logs bytes.Buffer
	clock := &testReconcilerClock{now: time.Date(2026, time.July, 22, 12, 0, 0, 0, time.UTC)}
	loop, err := newReconcilerLoop(loopStepFunc(func(context.Context, time.Time, int) (StepResult, error) {
		return StepResult{}, nil
	}), ReconcilerLoopConfig{
		PollInterval:           minReconcilerPollInterval,
		Limit:                  7,
		Registry:               health.NewRegistry(time.Second),
		Logger:                 slog.New(slog.NewTextHandler(&logs, nil)),
		RiverJobArgsIndexCheck: check,
	}, clock)
	if err != nil {
		t.Fatal(err)
	}
	if err := loop.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = loop.Shutdown(context.Background()) })
	var metrics bytes.Buffer
	if err := loop.WritePrometheus(&metrics); err != nil {
		t.Fatal(err)
	}
	return loop, metrics.String(), logs.String()
}

func TestReconcilerLoopRiverJobArgsIndexHealthyIsOneAndSilent(t *testing.T) {
	_, metrics, logs := startLoopWithIndexCheck(t, func(context.Context) (RiverJobArgsIndexPosture, error) {
		return RiverJobArgsIndexPosture{Present: true, Valid: true}, nil
	})
	if !strings.Contains(metrics, "worker_outbox_reconciler_river_job_args_index_ok 1\n") {
		t.Fatalf("metrics:\n%s", metrics)
	}
	if strings.Contains(logs, "river job args index") {
		t.Fatalf("healthy index logged:\n%s", logs)
	}
}

func TestReconcilerLoopRiverJobArgsIndexMissingOrInvalidWarnsOnceAndExportsZero(t *testing.T) {
	for name, posture := range map[string]RiverJobArgsIndexPosture{
		"missing": {},
		"invalid": {Present: true},
	} {
		_, metrics, logs := startLoopWithIndexCheck(t, func(context.Context) (RiverJobArgsIndexPosture, error) {
			return posture, nil
		})
		if !strings.Contains(metrics, "worker_outbox_reconciler_river_job_args_index_ok 0\n") {
			t.Fatalf("%s: metrics:\n%s", name, metrics)
		}
		if got := strings.Count(logs, "level=WARN msg=\""+RiverJobArgsIndexUnhealthyLogMessage+"\""); got != 1 {
			t.Fatalf("%s: %d WARN lines:\n%s", name, got, logs)
		}
		if !strings.Contains(logs, "index=river_job_args_index") {
			t.Fatalf("%s: logs miss the index name:\n%s", name, logs)
		}
	}
}

func TestReconcilerLoopRiverJobArgsIndexCheckFailureExportsNoSeries(t *testing.T) {
	_, metrics, logs := startLoopWithIndexCheck(t, func(context.Context) (RiverJobArgsIndexPosture, error) {
		return RiverJobArgsIndexPosture{}, errors.New("synthetic driver failure")
	})
	if strings.Contains(metrics, "river_job_args_index_ok") {
		t.Fatalf("a failed check exported a series:\n%s", metrics)
	}
	if !strings.Contains(logs, RiverJobArgsIndexCheckUnavailableLogMessage) || strings.Contains(logs, "synthetic driver failure") {
		t.Fatalf("logs:\n%s", logs)
	}
}

func TestReconcilerLoopWithoutARiverJobArgsIndexCheckExportsNoSeries(t *testing.T) {
	_, metrics, _ := startLoopWithIndexCheck(t, nil)
	if strings.Contains(metrics, "river_job_args_index_ok") {
		t.Fatalf("metrics:\n%s", metrics)
	}
}
