//go:build integration

package workerservice

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/full-chaos/dev-health-ops/internal/jobcontract"
	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	postgresstore "github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgschema"
)

type lockedLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// The coverage-cache bump after a daily finalize is optional by contract: a
// Valkey failure never fails the committed finalize (CHAOS-4238). So a Valkey
// the worker cannot reach must not keep the daily family from building, and
// with it every other queue of the worker group from running (CHAOS-14874).
func TestDailyFamilyStartsAndFinalizesWhenValkeyIsUnreachable(t *testing.T) {
	t.Chdir("../..")
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	postgres := pgschema.Start(ctx, t)
	t.Cleanup(func() { _ = postgres.Close(context.Background()) })
	admin, err := pgxpool.New(ctx, postgres.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	prepareMultiReplicaDatabase(t, ctx, admin)
	clickhouse, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = clickhouse.Close(context.Background()) })
	chschema.Apply(ctx, t, clickhouse)
	domain, err := pgxpool.New(ctx, postgres.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(domain.Close)
	queue, err := pgxpool.New(ctx, postgres.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(queue.Close)
	database := &postgresWorkerDatabase{pools: &postgresstore.RuntimePools{Domain: domain, QueueControl: queue}}
	registry, err := jobruntime.Load(filepath.Join("contracts", "jobs", "v1"))
	if err != nil {
		t.Fatal(err)
	}

	// A port nothing listens on: the dial is refused, as a Valkey behind a
	// NetworkPolicy that does not admit the pod is never answered.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedAddress := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		Service:                  "dev-health-worker",
		Queues:                   []string{metricsQueue},
		RiverDatabaseSchema:      "river",
		OperationalBridgeTimeout: 20 * time.Second,
		ClickHouseURI:            secrets.NewValue(clickhouse.URI),
		ValkeyURI:                secrets.NewValue("redis://" + closedAddress + "/1"),
		WorkerRemainingComplexityConfigPath: filepath.Join(
			"src", "dev_health_ops", "config", "complexity.yaml",
		),
	}
	collector, err := jobruntime.NewMetricsCollector(jobruntime.MetricDimensions{})
	if err != nil {
		t.Fatal(err)
	}
	logs := &lockedLogBuffer{}
	logger := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	family, err := buildDailyWorker(cfg, database, registry, collector, logger, river.NewWorkers())
	if err != nil {
		t.Fatalf("the daily family did not build with an unreachable Valkey: %v", err)
	}
	t.Cleanup(func() {
		for _, cleanup := range family.cleanups {
			_ = cleanup()
		}
	})
	finalize := family.dailyDrainTriggers.finalize
	if finalize == nil {
		t.Fatal("the production daily family registered no finalize handler")
	}

	org := "00000000-0000-4000-8000-000000148741"
	day := time.Date(2026, 9, 14, 0, 0, 0, 0, time.UTC)
	runID := uuid.NewString()
	now := time.Now().UTC()
	if _, err := admin.Exec(ctx, `INSERT INTO daily_metrics_runs
    (id, org_id, target_day, generation, status, finalization_status, created_at, updated_at, full_org)
    VALUES ($1::uuid, $2::uuid, $3::date, $4, 'running', 'pending', $5, $5, true)`,
		runID, org, day.Format("2006-01-02"), daily.ScheduledFanoutGenerationPrefix+runID[:8], now); err != nil {
		t.Fatal(err)
	}
	execution := &jobruntime.Execution[jobruntime.DailyMetricsFinalizeArgs]{
		Attempt:        1,
		OrganizationID: &org,
		Logger:         logger,
		Envelope:       jobcontract.Envelope{OrganizationID: &org, Domain: jobcontract.DomainLink{Type: "daily_metrics_run", ID: runID}},
		Args: jobruntime.DailyMetricsFinalizeArgs{EnvelopeArgs: func() jobruntime.EnvelopeArgs[jobcontract.DailyMetricsFinalizePayload] {
			args := nilPartitionExecution[jobcontract.DailyMetricsFinalizePayload](org, "daily_metrics_run", runID)
			args.Payload = jobcontract.DailyMetricsFinalizePayload{RunID: runID}
			return args
		}()},
		Definition: jobruntime.Descriptor{MaxAttempts: 4},
	}
	workErr := finalize.Work(ctx, execution)

	var finalization string
	if err := admin.QueryRow(ctx, `SELECT finalization_status FROM daily_metrics_runs WHERE id = $1::uuid`, runID).
		Scan(&finalization); err != nil {
		t.Fatal(err)
	}
	if workErr != nil || finalization != "succeeded" {
		t.Fatalf("the finalize did not commit with an unreachable Valkey (err=%v finalization=%s)", workErr, finalization)
	}
	var bumpFailure string
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, daily.CoverageCacheInvalidationFailedLogMessage) {
			bumpFailure = line
		}
	}
	if bumpFailure == "" {
		t.Fatalf("no %q line after the finalize: the failed bump is silent", daily.CoverageCacheInvalidationFailedLogMessage)
	}
	if !strings.Contains(bumpFailure, `"dependency":"valkey"`) {
		t.Errorf("the bump failure line does not name its dependency: %s", bumpFailure)
	}
}
