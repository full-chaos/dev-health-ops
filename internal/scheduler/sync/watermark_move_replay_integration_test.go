//go:build integration

package sync

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/providersync"
)

// CHAOS-14114, on the real schema, the real Materialize and the real watermark writer: the domain graph of an
// occurrence commits, the attempt fails before the coordinator records readiness, and a unit of another run of the
// same source and dataset finishes before the replay. No lock or rule holds that write back while the occurrence is
// pending, so the watermark moves. The replay keeps the committed window start; it is not quarantined as
// ErrInvalidPlan.
const (
	watermarkMoveOrgID         = "00000000-0000-4000-8000-0000000000aa"
	watermarkMoveConfigID      = "00000000-0000-4000-8000-000000006001"
	watermarkMoveIntegrationID = "00000000-0000-4000-8000-000000006002"
	watermarkMoveSourceID      = "00000000-0000-4000-8000-000000006003"
	watermarkMoveJobID         = "00000000-0000-4000-8000-000000006005"
	watermarkMoveOtherRunID    = "00000000-0000-4000-8000-000000006008"
	watermarkMoveOtherUnitID   = "00000000-0000-4000-8000-000000006009"
)

type watermarkMoveHarness struct {
	pool         *pgxpool.Pool
	materializer *NativeMaterializer
	occurrence   PendingOccurrence
	fixture      materializerFixture
	watermark    time.Time
}

// newWatermarkMoveHarness seeds one GitHub source with commits enabled, 72 h behind.
func newWatermarkMoveHarness(t *testing.T) *watermarkMoveHarness {
	t.Helper()
	ctx := context.Background()
	scheduledFor := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
	watermark := scheduledFor.Add(-72 * time.Hour)
	pool := startTestOpsReplayPostgres(t)
	seedPlannerGraph(ctx, t, pool, plannerGraph{
		orgID: watermarkMoveOrgID, integrationID: watermarkMoveIntegrationID, provider: "github", configID: watermarkMoveConfigID,
		jobID: watermarkMoveJobID, featureID: "00000000-0000-4000-8000-000000006007",
		datasetID: "00000000-0000-4000-8000-000000006004", datasetKey: "commits",
		targets: `["git"]`,
	})
	mustExec(t, pool, `INSERT INTO integration_sources (id,org_id,integration_id,provider,source_type,external_id,name,full_name,is_enabled,metadata,discovered_at,last_seen_at)
VALUES ($1::uuid,$2,$3::uuid,'github','repository','acme/api','api','acme/api',TRUE,'{}'::json,now(),now())`,
		watermarkMoveSourceID, watermarkMoveOrgID, watermarkMoveIntegrationID)
	mustExec(t, pool, `INSERT INTO sync_watermarks (id,org_id,source_id,dataset_key,repo_id,target,last_synced_at)
VALUES (gen_random_uuid(),$1,'acme/api','commits','acme/api','commits',$2)`, watermarkMoveOrgID, watermark)
	occurrence := PendingOccurrence{
		ID: "occurrence:v1:watermark-move", IdentityVersion: OccurrenceIdentityVersion,
		OrgID: watermarkMoveOrgID, ConfigID: watermarkMoveConfigID, JobID: watermarkMoveJobID,
		ScheduledFor: scheduledFor, ConfigActive: true, ConfigPlannerManaged: true, JobType: "sync",
	}
	materializer, err := NewNativeMaterializer(pool)
	if err != nil {
		t.Fatal(err)
	}
	return &watermarkMoveHarness{pool: pool, materializer: materializer, occurrence: occurrence,
		fixture: materializerFixture{pool: pool, occurrence: occurrence}, watermark: watermark}
}

func (h *watermarkMoveHarness) crashAfterCommit(t *testing.T) {
	t.Helper()
	crash := errors.New("injected crash after domain commit")
	h.materializer.afterDomainCommit = func() error { return crash }
	if _, err := materializeAndCommit(t, h.fixture, h.materializer, h.occurrence); !errors.Is(err, crash) {
		t.Fatalf("first attempt err=%v, want the injected crash", err)
	}
	h.materializer.afterDomainCommit = nil
}

// committedCommitsWindow is the window of the occurrence's commits unit.
func (h *watermarkMoveHarness) committedCommitsWindow(t *testing.T) (time.Time, time.Time) {
	t.Helper()
	ids, err := deterministicMaterializationIDs(h.occurrence.ID)
	if err != nil {
		t.Fatal(err)
	}
	var since, before time.Time
	if err := h.pool.QueryRow(context.Background(), `SELECT since_at, before_at FROM sync_run_units
WHERE sync_run_id = $1::uuid AND dataset_key = 'commits'`, ids.SyncRunID).Scan(&since, &before); err != nil {
		t.Fatal(err)
	}
	return since.UTC(), before.UTC()
}

// finishOtherRunUnit finishes a commits unit of another (manual) run of the same source through the real
// providersync writer, with the window end end. It runs while a transaction holds the locks the materializer takes
// for the occurrence (configuration and marker FOR UPDATE, organization FOR KEY SHARE), on a pool whose lock_timeout
// fails a write that waits on them.
func (h *watermarkMoveHarness) finishOtherRunUnit(t *testing.T, end time.Time) {
	t.Helper()
	ctx := context.Background()
	owner := uuid.NewString()
	since := end.Add(-24 * time.Hour)
	mustExec(t, h.pool, `INSERT INTO sync_runs (id,org_id,integration_id,triggered_by,mode,status,total_units,completed_units,failed_units,created_at)
VALUES ($1::uuid,$2,$3::uuid,'manual','incremental','running',1,0,0,now())`, watermarkMoveOtherRunID, watermarkMoveOrgID, watermarkMoveIntegrationID)
	mustExec(t, h.pool, `INSERT INTO sync_run_units (id,org_id,sync_run_id,integration_id,source_id,provider,dataset_key,cost_class,mode,since_at,before_at,status,attempts,processor_flags,lease_owner,lease_expires_at,created_at,updated_at)
VALUES ($1::uuid,$2,$3::uuid,$4::uuid,$5::uuid,'github','commits','medium','incremental',$6,$7,'running',1,'{"sync_git":true,"sync_commits":true}'::jsonb,$8,now() + interval '1 hour',now(),now())`,
		watermarkMoveOtherUnitID, watermarkMoveOrgID, watermarkMoveOtherRunID, watermarkMoveIntegrationID, watermarkMoveSourceID, since, end, owner)

	locker, err := h.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = locker.Rollback(ctx) }()
	mustLock := func(sql string, args ...any) {
		if _, err := locker.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	mustLock(`SELECT 1 FROM public.sync_configurations WHERE id = $1::uuid FOR UPDATE`, watermarkMoveConfigID)
	mustLock(`SELECT 1 FROM public.scheduled_jobs WHERE id = $1::uuid FOR UPDATE`, watermarkMoveJobID)
	if err := lockScheduledOrganization(ctx, locker, watermarkMoveOrgID); err != nil {
		t.Fatal(err)
	}

	config := h.pool.Config().Copy()
	config.ConnConfig.RuntimeParams["lock_timeout"] = "2s"
	writerPool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer writerPool.Close()
	repository, err := providersync.NewPostgresRepository(writerPool)
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	claim := providersync.Claim{
		Unit: providersync.Unit{
			ID: watermarkMoveOtherUnitID, SyncRunID: watermarkMoveOtherRunID, OrgID: watermarkMoveOrgID,
			IntegrationID: watermarkMoveIntegrationID, SourceID: watermarkMoveSourceID, SourceExternalID: "acme/api",
			Provider: "github", Dataset: "commits", CostClass: providersync.CostMedium, Mode: "incremental",
			SinceAt: &since, BeforeAt: &end, ProcessorFlags: map[string]bool{"sync_git": true, "sync_commits": true},
			CredentialID: "00000000-0000-4000-8000-00000000600a",
		},
		Owner: owner, Attempt: 1, LeaseExpiresAt: time.Now().Add(time.Hour),
	}
	startedAt := time.Now().Add(-time.Minute)
	if err := repository.Complete(ctx, claim, map[string]any{"records": 1}, &end, startedAt, time.Now()); err != nil {
		t.Fatalf("the other run's unit did not finish while the occurrence is pending: %v", err)
	}
	var moved time.Time
	if err := h.pool.QueryRow(ctx, `SELECT last_synced_at FROM sync_watermarks
WHERE org_id = $1 AND source_id = 'acme/api' AND dataset_key = 'commits'`, watermarkMoveOrgID).Scan(&moved); err != nil {
		t.Fatal(err)
	}
	if !moved.Equal(end) {
		t.Fatalf("watermark after the other unit finished = %s, want %s (moved while the occurrence is pending)", moved.UTC(), end)
	}
}

func TestNativeMaterializerWatermarkMoveReplayKeepsTheCommittedStart(t *testing.T) {
	for _, test := range []struct {
		name string
		// moveBy is the window end of the other run's unit, from the occurrence's scheduled instant.
		moveBy time.Duration
	}{
		{"another run moves the watermark 48 h forward", -24 * time.Hour},
		{"another run moves the watermark to the occurrence's window end (the replay would plan no unit)", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			h := newWatermarkMoveHarness(t)
			h.crashAfterCommit(t)
			since, before := h.committedCommitsWindow(t)
			if !since.Equal(h.watermark) || !before.Equal(h.occurrence.ScheduledFor) {
				t.Fatalf("first attempt committed [%s, %s), want [%s, %s)", since, before, h.watermark, h.occurrence.ScheduledFor)
			}
			h.finishOtherRunUnit(t, h.occurrence.ScheduledFor.Add(test.moveBy))
			if _, err := materializeAndCommit(t, h.fixture, h.materializer, h.occurrence); err != nil {
				t.Fatalf("replay after the watermark moved: %v (ErrInvalidPlan = %v, quarantined)", err, errors.Is(err, ErrInvalidPlan))
			}
			gotSince, gotBefore := h.committedCommitsWindow(t)
			if !gotSince.Equal(since) || !gotBefore.Equal(before) {
				t.Fatalf("commits window after the replay [%s, %s), want the committed [%s, %s)", gotSince, gotBefore, since, before)
			}
		})
	}
}

// A committed start later than any start the current watermark allows is still refused: a watermark only moves
// forward, so no earlier attempt can have planned it.
func TestNativeMaterializerWatermarkMoveReplayRefusesALaterCommittedStart(t *testing.T) {
	h := newWatermarkMoveHarness(t)
	h.crashAfterCommit(t)
	ids, err := deterministicMaterializationIDs(h.occurrence.ID)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, h.pool, `UPDATE sync_run_units SET since_at = since_at + interval '24 hours'
WHERE sync_run_id = $1::uuid AND dataset_key = 'commits'`, ids.SyncRunID)
	if _, err := materializeAndCommit(t, h.fixture, h.materializer, h.occurrence); !errors.Is(err, ErrInvalidPlan) {
		t.Fatalf("replay err = %v, want ErrInvalidPlan", err)
	}
}
