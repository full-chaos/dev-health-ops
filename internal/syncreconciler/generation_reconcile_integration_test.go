//go:build integration

package syncreconciler

import (
	"context"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgseed"
)

func (h *finalizeBackstopHarness) bumpFinalizeRoute(t *testing.T, ctx context.Context) {
	t.Helper()
	if _, err := h.admin.Exec(ctx, `UPDATE public.sync_dispatch_transport_routes SET generation=generation+1 WHERE kind='finalize_sync_run'`); err != nil {
		t.Fatal(err)
	}
}

func (h *finalizeBackstopHarness) outboxState(t *testing.T, ctx context.Context) (status string, generation *int64) {
	t.Helper()
	if err := h.admin.QueryRow(ctx, `SELECT status, dispatched_route_generation FROM public.sync_dispatch_outbox WHERE id=$1`, backstopOutboxID).Scan(&status, &generation); err != nil {
		t.Fatal(err)
	}
	return status, generation
}

// CHAOS-9964: a finalize delivery dispatched at route generation 3 while the route is at 4 (the shape of four bigboy
// runs that sat dispatching for seven weeks) is re-armed by the route command's reconcile when its River job is gone or
// completed and the run is finalize-ready. The scheduled repair keeps its generation fence (CHAOS-5462). A live job, a
// terminal run, an unfinished unit and a paused route are left alone. Other kinds are counted, not re-armed.
func TestRouteCommandReconcilesFinalizeDeliveriesLeftAtAnotherGeneration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	h := startFinalizeBackstopHarness(t, ctx)
	now := time.Date(2026, time.September, 8, 12, 0, 0, 0, time.UTC)

	for _, state := range []string{"missing", "completed", "discarded", "cancelled"} {
		t.Run("rearmed when the job is "+state, func(t *testing.T) {
			h.seed(t, ctx, now, state)
			h.bumpFinalizeRoute(t, ctx)
			step, err := h.repair.Step(ctx, now, 20)
			if err != nil {
				t.Fatal(err)
			}
			if status, _ := h.outboxState(t, ctx); step.Recovered != 0 || status != "dispatched" {
				t.Fatalf("the scheduled repair crossed the generation fence: %+v status=%s", step, status)
			}
			report, err := h.repair.ReconcileOtherGenerations(ctx, now, "finalize_sync_run")
			if err != nil {
				t.Fatal(err)
			}
			status, generation := h.outboxState(t, ctx)
			if report.Rearmed != 1 || status != "pending" || generation != nil {
				t.Fatalf("reconcile = %+v, outbox status=%s generation=%v; want 1 re-armed, pending, no generation", report, status, generation)
			}
			again, err := h.repair.ReconcileOtherGenerations(ctx, now, "finalize_sync_run")
			if err != nil || again.Rearmed != 0 {
				t.Fatalf("second reconcile = %+v err=%v, want nothing left", again, err)
			}
		})
	}

	t.Run("rows ahead of an unchanged route (the bigboy shape): one apply with no generation change re-arms", func(t *testing.T) {
		h.seed(t, ctx, now, "missing")
		var routeGeneration int64
		if err := h.admin.QueryRow(ctx, `SELECT generation FROM public.sync_dispatch_transport_routes WHERE kind='finalize_sync_run'`).Scan(&routeGeneration); err != nil {
			t.Fatal(err)
		}
		if _, err := h.admin.Exec(ctx, `UPDATE public.sync_dispatch_outbox SET dispatched_route_generation=$2 WHERE id=$1`, backstopOutboxID, routeGeneration+1); err != nil {
			t.Fatal(err)
		}
		report, err := h.repair.ReconcileOtherGenerations(ctx, now, "finalize_sync_run")
		if err != nil {
			t.Fatal(err)
		}
		if status, generation := h.outboxState(t, ctx); report.Rearmed != 1 || status != "pending" || generation != nil {
			t.Fatalf("reconcile = %+v status=%s generation=%v; want 1 re-armed under a route that did not change", report, status, generation)
		}
	})

	for _, tc := range []struct {
		name, state, sql       string
		wantNotReady, wantLive int
	}{
		{name: "available job", state: "available", wantLive: 1},
		{name: "running job", state: "running", wantLive: 1},
		{name: "retryable job", state: "retryable", wantLive: 1},
		{name: "terminal run", state: "missing", sql: `UPDATE sync_runs SET status='success'`},
		{name: "unfinished unit", state: "missing", sql: `UPDATE sync_run_units SET status='running'`, wantNotReady: 1},
		{name: "paused route", state: "missing", sql: `UPDATE sync_dispatch_transport_routes SET paused=true,paused_at=now(),generation=generation+1 WHERE kind='finalize_sync_run'`},
		{name: "live claim", state: "completed", sql: `UPDATE sync_dispatch_outbox SET claim_token='live',claim_expires_at=now()+interval '1 hour',claim_transport='river',claim_route_generation=3`},
	} {
		t.Run("left alone: "+tc.name, func(t *testing.T) {
			h.seed(t, ctx, now, tc.state)
			h.bumpFinalizeRoute(t, ctx)
			if tc.sql != "" {
				if _, err := h.admin.Exec(ctx, tc.sql); err != nil {
					t.Fatal(err)
				}
			}
			report, err := h.repair.ReconcileOtherGenerations(ctx, now, "finalize_sync_run")
			if err != nil {
				t.Fatal(err)
			}
			if status, _ := h.outboxState(t, ctx); report.Rearmed != 0 || status != "dispatched" ||
				report.SkippedNotReady != tc.wantNotReady || report.SkippedLiveJob != tc.wantLive {
				t.Fatalf("reconcile = %+v status=%s, want nothing re-armed, notReady=%d live=%d", report, status, tc.wantNotReady, tc.wantLive)
			}
		})
	}

	t.Run("other kinds are counted and not re-armed", func(t *testing.T) {
		h.seed(t, ctx, now, "missing")
		const postSyncOutbox = "00000000-0000-4000-8000-000000005460"
		if _, err := h.admin.Exec(ctx, `INSERT INTO public.sync_dispatch_outbox
            (id,org_id,sync_run_id,kind,status,available_at,attempts,dispatched_at,dispatched_transport,dispatched_route_generation,transport_job_id,created_at,updated_at)
            VALUES ($1,'org-materializer',$2,'post_sync','dispatched',$3,1,$3,'river',3,'999999',$3,$3)`,
			postSyncOutbox, materializerFinalize, now.Add(-30*time.Hour)); err != nil {
			t.Fatal(err)
		}
		if _, err := h.admin.Exec(ctx, `UPDATE public.sync_dispatch_transport_routes SET generation=generation+1 WHERE kind='post_sync'`); err != nil {
			t.Fatal(err)
		}
		report, err := h.repair.ReconcileOtherGenerations(ctx, now, "post_sync")
		if err != nil {
			t.Fatal(err)
		}
		var status string
		if err := h.admin.QueryRow(ctx, `SELECT status FROM public.sync_dispatch_outbox WHERE id=$1`, postSyncOutbox).Scan(&status); err != nil {
			t.Fatal(err)
		}
		if status != "dispatched" || report.Rearmed != 0 || len(report.OtherKinds) != 1 || report.OtherKinds[0].Kind != "post_sync" || report.OtherKinds[0].Stranded != 1 {
			t.Fatalf("report = %+v post_sync status=%s, want post_sync counted once and still dispatched", report, status)
		}
	})
}

// CHAOS-10087: a reference_discovery delivery dispatched at route generation 3 while the route is at 4 is re-armed by
// the route command's reconcile when its River job is gone or terminal and its ledger is still planned, retrying or
// running. A finished ledger, a live job, a live claim, a terminal run and a paused route are left alone and counted.
func TestRouteCommandReconcilesReferenceDiscoveryDeliveriesLeftAtAnotherGeneration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	h := startFinalizeBackstopHarness(t, ctx)
	now := time.Date(2026, time.September, 8, 12, 0, 0, 0, time.UTC)

	seed := func(t *testing.T, jobState, ledgerStatus string) {
		t.Helper()
		jobID := h.seed(t, ctx, now, jobState)
		pgseed.SyncTransportRoute(ctx, t, h.admin, "reference_discovery", "river", 3, false, "none")
		for _, statement := range []string{
			`DELETE FROM public.sync_dispatch_outbox WHERE id='` + backstopOutboxID + `'`,
			`UPDATE river.river_job SET kind='reference_discovery' WHERE id=` + strconv.FormatInt(jobID, 10),
			`INSERT INTO public.sync_dispatch_outbox
				(id,org_id,sync_run_id,kind,status,available_at,attempts,dispatched_at,dispatched_transport,dispatched_route_generation,transport_job_id,created_at,updated_at)
				VALUES ('` + backstopOutboxID + `','org-materializer','` + materializerFinalize + `','reference_discovery','dispatched','` + now.Add(-30*time.Hour).Format(time.RFC3339) + `'::timestamptz,1,
				'` + now.Add(-30*time.Hour).Format(time.RFC3339) + `'::timestamptz,'river',3,'` + strconv.FormatInt(jobID, 10) + `','` + now.Add(-30*time.Hour).Format(time.RFC3339) + `'::timestamptz,'` + now.Add(-30*time.Hour).Format(time.RFC3339) + `'::timestamptz)`,
			`INSERT INTO public.sync_run_reference_discoveries (id,org_id,sync_run_id,status,attempts,available_at,created_at,updated_at)
				VALUES (gen_random_uuid(),'org-materializer','` + materializerFinalize + `','` + ledgerStatus + `',0,now(),now(),now())`,
			`UPDATE public.sync_dispatch_transport_routes SET generation=generation+1 WHERE kind='reference_discovery'`,
		} {
			if _, err := h.admin.Exec(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
	}

	for _, jobState := range []string{"missing", "completed", "discarded", "cancelled"} {
		for _, ledgerStatus := range []string{"planned", "retrying", "running"} {
			t.Run("rearmed when the job is "+jobState+" and the ledger is "+ledgerStatus, func(t *testing.T) {
				seed(t, jobState, ledgerStatus)
				report, err := h.repair.ReconcileOtherGenerations(ctx, now, "reference_discovery")
				if err != nil {
					t.Fatal(err)
				}
				status, generation := h.outboxState(t, ctx)
				if report.Rearmed != 1 || status != "pending" || generation != nil || len(report.OtherKinds) != 0 {
					t.Fatalf("reconcile = %+v, outbox status=%s generation=%v; want 1 re-armed, pending, no generation, nothing counted", report, status, generation)
				}
				again, err := h.repair.ReconcileOtherGenerations(ctx, now, "reference_discovery")
				if err != nil || again.Rearmed != 0 {
					t.Fatalf("second reconcile = %+v err=%v, want nothing left", again, err)
				}
			})
		}
	}

	for _, tc := range []struct {
		name, jobState, ledger, sql string
		wantRearmed                 int
		wantFinished, wantLive      int
		wantCounted                 int
	}{
		{name: "finished ledger (success)", jobState: "missing", ledger: "success", wantFinished: 1, wantCounted: 1},
		{name: "finished ledger (failed)", jobState: "completed", ledger: "failed", wantFinished: 1, wantCounted: 1},
		{name: "running job", jobState: "running", ledger: "running", wantLive: 1},
		{name: "available job", jobState: "available", ledger: "planned", wantLive: 1},
		{name: "terminal run", jobState: "missing", ledger: "planned", sql: `UPDATE sync_runs SET status='failed'`},
		{name: "paused route", jobState: "missing", ledger: "planned", sql: `UPDATE sync_dispatch_transport_routes SET paused=true,paused_at=now(),generation=generation+1 WHERE kind='reference_discovery'`},
		{name: "live claim", jobState: "completed", ledger: "planned", sql: `UPDATE sync_dispatch_outbox SET claim_token='live',claim_expires_at=now()+interval '1 hour',claim_transport='river',claim_route_generation=3`, wantCounted: 1},
	} {
		t.Run("left alone: "+tc.name, func(t *testing.T) {
			seed(t, tc.jobState, tc.ledger)
			if tc.sql != "" {
				if _, err := h.admin.Exec(ctx, tc.sql); err != nil {
					t.Fatal(err)
				}
			}
			report, err := h.repair.ReconcileOtherGenerations(ctx, now, "reference_discovery")
			if err != nil {
				t.Fatal(err)
			}
			counted := 0
			for _, other := range report.OtherKinds {
				if other.Kind == "reference_discovery" {
					counted = other.Stranded
				}
			}
			if status, _ := h.outboxState(t, ctx); report.Rearmed != 0 || status != "dispatched" ||
				report.SkippedNotReady != tc.wantFinished || report.SkippedLiveJob != tc.wantLive || counted != tc.wantCounted {
				t.Fatalf("reconcile = %+v status=%s counted=%d, want nothing re-armed, finishedLedger=%d live=%d counted=%d",
					report, status, counted, tc.wantFinished, tc.wantLive, tc.wantCounted)
			}
		})
	}
}

// Round 455 finding: the reconcile stopped after a fixed number of batches and reported success with eligible rows
// left. It must re-arm every eligible delivery, however many there are.
func TestRouteCommandReconcileHasNoBatchCeiling(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	h := startFinalizeBackstopHarness(t, ctx)
	now := time.Date(2026, time.September, 8, 12, 0, 0, 0, time.UTC)
	resetMaterializerIntegrationTables(t, ctx, h.admin)
	generation := backstopRoutes(t, ctx, h.admin)
	const rowCount = 5001
	for _, insert := range []string{`
		INSERT INTO public.sync_runs (id, org_id, integration_id, triggered_by, mode, status,
			total_units, completed_units, failed_units, created_at)
		SELECT ('00000000-0000-4000-9000-' || lpad(i::text, 12, '0'))::uuid, 'org-materializer', $1::uuid,
			'manual', 'incremental', 'dispatching', 1, 1, 0, $3
		FROM generate_series(0, $4::int - 1) AS s(i)`, `
		INSERT INTO public.sync_run_units (id, org_id, sync_run_id, integration_id, source_id, provider, dataset_key,
			cost_class, mode, attempts, created_at, status, available_at, updated_at)
		SELECT ('00000000-0000-4000-9002-' || lpad(i::text, 12, '0'))::uuid, 'org-materializer',
			('00000000-0000-4000-9000-' || lpad(i::text, 12, '0'))::uuid, $1::uuid, $2::uuid, 'github', 'commits',
			'rest_core', 'incremental', 0, $3, 'success', NULL, $3
		FROM generate_series(0, $4::int - 1) AS s(i)`, `
		INSERT INTO public.sync_dispatch_outbox
			(id, org_id, sync_run_id, kind, status, available_at, attempts, dispatched_at,
			dispatched_transport, dispatched_route_generation, transport_job_id, created_at, updated_at)
		SELECT ('00000000-0000-4000-9001-' || lpad(i::text, 12, '0'))::uuid, 'org-materializer',
			('00000000-0000-4000-9000-' || lpad(i::text, 12, '0'))::uuid, 'finalize_sync_run', 'dispatched', $3,
			1, $3, 'river', $5, '999999', $3, $3
		FROM generate_series(0, $4::int - 1) AS s(i)`} {
		statement := strings.NewReplacer(
			"$1::uuid", "'"+pgseed.DefaultSyncIntegrationID+"'::uuid",
			"$2::uuid", "'"+pgseed.DefaultSyncSourceID+"'::uuid",
			"$3", "'"+now.Format(time.RFC3339)+"'::timestamptz",
			"$4::int", strconv.Itoa(rowCount),
			"$5", strconv.FormatInt(generation+1, 10),
		).Replace(insert)
		if _, err := h.admin.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer slog.SetDefault(previous)
	report, err := h.repair.ReconcileOtherGenerations(ctx, now, "finalize_sync_run")
	if err != nil {
		t.Fatal(err)
	}
	var dispatched int
	if err := h.admin.QueryRow(ctx, `SELECT count(*) FROM public.sync_dispatch_outbox WHERE status='dispatched'`).Scan(&dispatched); err != nil {
		t.Fatal(err)
	}
	if report.Rearmed != rowCount || dispatched != 0 {
		t.Fatalf("reconcile report=%+v dispatched=%d; want all %d rows re-armed", report, dispatched, rowCount)
	}
}

// seedStaleFinalizeBatch inserts count finalize deliveries dispatched at a generation ahead of the route, with a river
// job that is gone, on runs whose one unit has the given status (success = ready to finalize, running = not ready).
// Their ids and dispatch times sort by (first, index): a smaller first sorts earlier.
func seedStaleFinalizeBatch(t *testing.T, ctx context.Context, h *finalizeBackstopHarness, first, count int, unitStatus string, dispatchedAt time.Time, generation int64) {
	t.Helper()
	statements := []string{`
		INSERT INTO public.sync_runs (id, org_id, integration_id, triggered_by, mode, status,
			total_units, completed_units, failed_units, created_at)
		SELECT ('00000000-0000-4000-9000-' || lpad(i::text, 12, '0'))::uuid, 'org-materializer', '` + pgseed.DefaultSyncIntegrationID + `'::uuid,
			'manual', 'incremental', 'dispatching', 1, 0, 0, '` + dispatchedAt.Format(time.RFC3339) + `'::timestamptz
		FROM generate_series(` + strconv.Itoa(first) + `, ` + strconv.Itoa(first+count-1) + `) AS s(i)`, `
		INSERT INTO public.sync_run_units (id, org_id, sync_run_id, integration_id, source_id, provider, dataset_key,
			cost_class, mode, attempts, created_at, status, available_at, updated_at)
		SELECT ('00000000-0000-4000-9002-' || lpad(i::text, 12, '0'))::uuid, 'org-materializer',
			('00000000-0000-4000-9000-' || lpad(i::text, 12, '0'))::uuid, '` + pgseed.DefaultSyncIntegrationID + `'::uuid, '` + pgseed.DefaultSyncSourceID + `'::uuid,
			'github', 'commits', 'rest_core', 'incremental', 0, '` + dispatchedAt.Format(time.RFC3339) + `'::timestamptz, '` + unitStatus + `', NULL, '` + dispatchedAt.Format(time.RFC3339) + `'::timestamptz
		FROM generate_series(` + strconv.Itoa(first) + `, ` + strconv.Itoa(first+count-1) + `) AS s(i)`, `
		INSERT INTO public.sync_dispatch_outbox
			(id, org_id, sync_run_id, kind, status, available_at, attempts, dispatched_at,
			dispatched_transport, dispatched_route_generation, transport_job_id, created_at, updated_at)
		SELECT ('00000000-0000-4000-9001-' || lpad(i::text, 12, '0'))::uuid, 'org-materializer',
			('00000000-0000-4000-9000-' || lpad(i::text, 12, '0'))::uuid, 'finalize_sync_run', 'dispatched', '` + dispatchedAt.Format(time.RFC3339) + `'::timestamptz,
			1, '` + dispatchedAt.Format(time.RFC3339) + `'::timestamptz, 'river', ` + strconv.FormatInt(generation, 10) + `, '999999', '` + dispatchedAt.Format(time.RFC3339) + `'::timestamptz, '` + dispatchedAt.Format(time.RFC3339) + `'::timestamptz
		FROM generate_series(` + strconv.Itoa(first) + `, ` + strconv.Itoa(first+count-1) + `) AS s(i)`,
	}
	for _, statement := range statements {
		if _, err := h.admin.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
}

// A full page of deliveries the reconcile skips must not hide the eligible ones behind it, and the skip counts add up
// across pages.
func TestRouteCommandReconcileWalksPastFullPagesOfNotReadyDeliveries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	h := startFinalizeBackstopHarness(t, ctx)
	now := time.Date(2026, time.September, 8, 12, 0, 0, 0, time.UTC)
	for _, notReady := range []int{100, 200} {
		t.Run(strconv.Itoa(notReady)+" not-ready deliveries before one ready", func(t *testing.T) {
			resetMaterializerIntegrationTables(t, ctx, h.admin)
			generation := backstopRoutes(t, ctx, h.admin) + 1
			seedStaleFinalizeBatch(t, ctx, h, 0, notReady, "running", now.Add(-48*time.Hour), generation)
			seedStaleFinalizeBatch(t, ctx, h, 100000, 1, "success", now.Add(-24*time.Hour), generation)
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
			defer slog.SetDefault(previous)
			report, err := h.repair.ReconcileOtherGenerations(ctx, now, "finalize_sync_run")
			if err != nil {
				t.Fatal(err)
			}
			var pending, dispatched int
			if err := h.admin.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status='pending'), count(*) FILTER (WHERE status='dispatched') FROM public.sync_dispatch_outbox`).Scan(&pending, &dispatched); err != nil {
				t.Fatal(err)
			}
			if report.Rearmed != 1 || report.SkippedNotReady != notReady || pending != 1 || dispatched != notReady {
				t.Fatalf("report=%+v pending=%d dispatched=%d; want 1 re-armed behind %d not-ready rows, all %d counted", report, pending, dispatched, notReady, notReady)
			}
		})
	}
}
