package reconcilerservice

import (
	"bytes"
	"context"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/joboutbox"
	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
)

type riverArgsIndexDatabase struct {
	*fakeReconcilerDatabase
	posture joboutbox.RiverJobArgsIndexPosture
}

func (database *riverArgsIndexDatabase) RiverJobArgsIndex(context.Context) (joboutbox.RiverJobArgsIndexPosture, error) {
	return database.posture, nil
}

func captureOutboxLoopConfig(t *testing.T, database reconcilerDatabase) joboutbox.ReconcilerLoopConfig {
	t.Helper()
	t.Chdir(filepath.Join("..", ".."))
	sources := reconcilerSourcesForTest(t, database)
	sources.buildRelay = func(_, _, _ *pgxpool.Pool, _ string, _ *jobruntime.Registry) (joboutbox.RelayStepper, error) {
		return reconcilerStepFunc(func(context.Context, time.Time, int) (joboutbox.StepResult, error) {
			return joboutbox.StepResult{}, nil
		}), nil
	}
	var captured joboutbox.ReconcilerLoopConfig
	buildLoop := sources.newLoop
	sources.newLoop = func(stepper joboutbox.RelayStepper, config joboutbox.ReconcilerLoopConfig) (*joboutbox.ReconcilerLoop, error) {
		captured = config
		return buildLoop(stepper, config)
	}
	dependencies := buildReconcilerDependencies(
		context.Background(), config.Config{RiverDatabaseSchema: "river"}, health.NewRegistry(readinessTestCheckTimeout),
		slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)), checkedInReconcilerActivation, sources,
	)
	if dependencies.loop == nil {
		t.Fatalf("no loop built: database=%v relay=%v", dependencies.databaseErr, dependencies.relayErr)
	}
	return captured
}

func TestOutboxReconcilerLoopGetsTheRiverJobArgsIndexCheckFromTheDatabase(t *testing.T) {
	want := joboutbox.RiverJobArgsIndexPosture{Present: true}
	config := captureOutboxLoopConfig(t, &riverArgsIndexDatabase{fakeReconcilerDatabase: &fakeReconcilerDatabase{}, posture: want})
	if config.RiverJobArgsIndexCheck == nil {
		t.Fatal("the outbox loop has no river_job_args_index check")
	}
	got, err := config.RiverJobArgsIndexCheck(context.Background())
	if err != nil || got != want {
		t.Fatalf("check = %+v, %v; want %+v", got, err, want)
	}
}

func TestOutboxReconcilerLoopWithADatabaseWithoutTheCheckHasNone(t *testing.T) {
	config := captureOutboxLoopConfig(t, &fakeReconcilerDatabase{})
	if config.RiverJobArgsIndexCheck != nil {
		t.Fatal("a database without the check must leave the loop check unset")
	}
}
