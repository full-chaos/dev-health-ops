//go:build integration

package workerservice

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/syncdispatchruntime"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgseed"
)

// The worker half of the admin cancel hand-off (CHAOS-10014): the drain claims the request the api role inserted,
// runs the operator cancel with allow-running on the migrated schema, and closes the request with the outcome.

const cancelDrainMessage = "cancelled: sync run cancelled by the operator (reason admin_api)"

type cancelDrainVenue struct {
	ctx         context.Context
	pool        *pgxpool.Pool
	org         string
	integration string
}

func startCancelDrainVenue(t *testing.T) cancelDrainVenue {
	t.Helper()
	ctx := context.Background()
	postgres := pgschema.Start(ctx, t)
	t.Cleanup(func() { _ = postgres.Close(context.Background()) })
	pool, err := pgxpool.New(ctx, postgres.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	venue := cancelDrainVenue{ctx: ctx, pool: pool, org: uuid.NewString(), integration: uuid.NewString()}
	pgseed.Org(ctx, t, pool, venue.org, "enterprise")
	return venue
}

func (v cancelDrainVenue) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := v.pool.Exec(v.ctx, sql, args...); err != nil {
		t.Fatalf("seed: %v", err)
	}
}

// seedOpenRun is one dispatching run with a planned, a retrying, a running unit whose lease is live, and a success
// unit; a running backfill job and a running job run observe it.
func (v cancelDrainVenue) seedOpenRun(t *testing.T) string {
	t.Helper()
	run := uuid.NewString()
	pgseed.EnsureSyncRun(v.ctx, t, v.pool, pgseed.SyncRun{ID: run, OrgID: v.org, IntegrationID: v.integration, Status: "dispatching", TotalUnits: 4})
	live := time.Now().Add(time.Hour)
	owner := "worker-live"
	for _, unit := range []pgseed.SyncRunUnit{
		{DatasetKey: "a-planned", Status: "planned"},
		{DatasetKey: "b-retrying", Status: "retrying"},
		{DatasetKey: "c-running-leased", Status: "running", LeaseOwner: &owner, LeaseExpiresAt: &live},
		{DatasetKey: "d-success", Status: "success"},
	} {
		unit.ID, unit.RunID, unit.OrgID, unit.IntegrationID = uuid.NewString(), run, v.org, v.integration
		pgseed.InsertSyncRunUnit(v.ctx, t, v.pool, unit)
	}
	config := uuid.NewString()
	pgseed.SyncConfiguration(v.ctx, t, v.pool, config, v.org, v.integration, `{}`, time.Now())
	v.exec(t, `INSERT INTO backfill_jobs (id, org_id, sync_config_id, celery_task_id, status, since_date, before_date)
VALUES ($1, $2, $3, $4, 'running', '2026-01-01', '2026-01-02')`, uuid.NewString(), v.org, config, "sync_run:"+run)
	job := uuid.NewString()
	pgseed.ScheduledJob(v.ctx, t, v.pool, job, v.org)
	pgseed.JobRun(v.ctx, t, v.pool, uuid.NewString(), job, 1, `{"sync_run_id":"`+run+`"}`)
	return run
}

// request inserts a pending request the way the admin route does and returns its id.
func (v cancelDrainVenue) request(t *testing.T, run string) string {
	t.Helper()
	id := uuid.NewString()
	v.exec(t, `INSERT INTO sync_run_cancel_requests (id, org_id, sync_run_id, requested_by, requested_at, status)
VALUES ($1, $2, $3, $4, now(), 'pending')`, id, v.org, run, uuid.NewString())
	return id
}

type cancelRequestRow struct {
	status, outcome, code string
	attempts              int
	completed             bool
}

func (v cancelDrainVenue) requestRow(t *testing.T, id string) cancelRequestRow {
	t.Helper()
	var row cancelRequestRow
	if err := v.pool.QueryRow(v.ctx, `SELECT status, coalesce(outcome, ''), coalesce(error_code, ''), attempts, completed_at IS NOT NULL
FROM sync_run_cancel_requests WHERE id = $1`, id).Scan(&row.status, &row.outcome, &row.code, &row.attempts, &row.completed); err != nil {
		t.Fatal(err)
	}
	return row
}

// runRow is the run's row as text: equal before and after means the drain wrote nothing to it.
func (v cancelDrainVenue) runRow(t *testing.T, run string) string {
	t.Helper()
	var text string
	if err := v.pool.QueryRow(v.ctx, `SELECT row_to_json(r)::text FROM sync_runs r WHERE id = $1`, run).Scan(&text); err != nil {
		t.Fatal(err)
	}
	return text
}

func newTestCancelDrain(t *testing.T, pool *pgxpool.Pool) *cancelRequestDrain {
	t.Helper()
	config := defaultCancelRequestDrainConfig()
	config.PollInterval = 20 * time.Millisecond
	drain, err := newCancelRequestDrain(pool, config, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return drain
}

// A pending request ends the run failed with the cancelled category: every open unit failed (the running one with a
// live lease too), the success unit kept, the backfill job failed, the job run failed (3), and the request closed
// cancelled.
func TestSyncRunCancelRequestEndsRunFailedCancelled(t *testing.T) {
	v := startCancelDrainVenue(t)
	run := v.seedOpenRun(t)
	id := v.request(t, run)
	claimed, err := newTestCancelDrain(t, v.pool).Step(v.ctx)
	if err != nil || claimed != 1 {
		t.Fatalf("Step: claimed %d, err %v; want 1 and nil", claimed, err)
	}
	if row := v.requestRow(t, id); row != (cancelRequestRow{status: "done", outcome: "cancelled", attempts: 1, completed: true}) {
		t.Fatalf("request %+v, want done cancelled after one attempt", row)
	}
	var status, runError, result string
	if err := v.pool.QueryRow(v.ctx, `SELECT status, error, result::text FROM sync_runs WHERE id = $1`, run).Scan(&status, &runError, &result); err != nil {
		t.Fatal(err)
	}
	if status != "failed" || runError != cancelDrainMessage || !strings.Contains(result, `"error_category":"cancelled"`) {
		t.Fatalf("run status=%s error=%q result=%s, want failed, %q and the cancelled category", status, runError, result, cancelDrainMessage)
	}
	rows, err := v.pool.Query(v.ctx, `SELECT dataset_key, status, coalesce(error, ''), lease_owner IS NULL FROM sync_run_units WHERE sync_run_id = $1 ORDER BY dataset_key`, run)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var key, unitStatus, unitError string
		var released bool
		if err := rows.Scan(&key, &unitStatus, &unitError, &released); err != nil {
			t.Fatal(err)
		}
		if key == "d-success" {
			if unitStatus != "success" {
				t.Fatalf("success unit is %s", unitStatus)
			}
			continue
		}
		if unitStatus != "failed" || unitError != cancelDrainMessage || !released {
			t.Fatalf("unit %s status=%s error=%q lease released=%v, want failed with the cancel message and no lease", key, unitStatus, unitError, released)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	var backfill string
	var jobRun int
	if err := v.pool.QueryRow(v.ctx, `SELECT (SELECT status FROM backfill_jobs WHERE celery_task_id = 'sync_run:' || $1::text),
	(SELECT status FROM job_runs WHERE result->>'sync_run_id' = $1::text)`, run).Scan(&backfill, &jobRun); err != nil {
		t.Fatal(err)
	}
	if backfill != "failed" || jobRun != 3 {
		t.Fatalf("backfill job %s, job run %d; want failed and 3", backfill, jobRun)
	}
}

// A run that finished between the route's read and the worker is left as it is, with its own reason; the request
// closes already_terminal.
func TestSyncRunCancelRequestOnARunFinishedMeanwhileIsANoOp(t *testing.T) {
	v := startCancelDrainVenue(t)
	run := uuid.NewString()
	pgseed.EnsureSyncRun(v.ctx, t, v.pool, pgseed.SyncRun{
		ID: run, OrgID: v.org, IntegrationID: v.integration, Status: "dispatching", TotalUnits: 1,
	})
	id := v.request(t, run)
	v.exec(t, `UPDATE sync_runs SET status = 'failed', error = 'provider_auth: the token was refused', completed_at = now(),
	result = '{"error_category":"provider_auth"}'::json WHERE id = $1`, run)
	before := v.runRow(t, run)
	if claimed, err := newTestCancelDrain(t, v.pool).Step(v.ctx); err != nil || claimed != 1 {
		t.Fatalf("Step: claimed %d, err %v; want 1 and nil", claimed, err)
	}
	if row := v.requestRow(t, id); row != (cancelRequestRow{status: "done", outcome: "already_terminal", attempts: 1, completed: true}) {
		t.Fatalf("request %+v, want done already_terminal", row)
	}
	if after := v.runRow(t, run); after != before {
		t.Fatalf("the finished run changed:\nbefore %s\nafter  %s", before, after)
	}
}

// Two workers stepping at once claim the request once: one claim, one attempt, one closed request.
func TestSyncRunCancelRequestIsClaimedOnce(t *testing.T) {
	v := startCancelDrainVenue(t)
	run := v.seedOpenRun(t)
	id := v.request(t, run)
	drains := []*cancelRequestDrain{newTestCancelDrain(t, v.pool), newTestCancelDrain(t, v.pool)}
	claims := make([]int, len(drains))
	errs := make([]error, len(drains))
	var group sync.WaitGroup
	start := make(chan struct{})
	for index, drain := range drains {
		group.Add(1)
		go func() {
			defer group.Done()
			<-start
			claims[index], errs[index] = drain.Step(v.ctx)
		}()
	}
	close(start)
	group.Wait()
	if claims[0]+claims[1] != 1 || errs[0] != nil || errs[1] != nil {
		t.Fatalf("claims %v errors %v, want one claim in total and no error", claims, errs)
	}
	if row := v.requestRow(t, id); row != (cancelRequestRow{status: "done", outcome: "cancelled", attempts: 1, completed: true}) {
		t.Fatalf("request %+v, want done cancelled after one attempt", row)
	}
	if claimed, err := drains[0].Step(v.ctx); err != nil || claimed != 0 {
		t.Fatalf("a later step claimed %d (err %v), want 0", claimed, err)
	}
}

// With no worker running the request stays pending and the run open; a worker started later closes it and the run
// ends failed with the cancelled category.
func TestSyncRunCancelRequestWaitsForAWorkerStartedLater(t *testing.T) {
	v := startCancelDrainVenue(t)
	run := v.seedOpenRun(t)
	id := v.request(t, run)
	if row := v.requestRow(t, id); row.status != "pending" || row.attempts != 0 {
		t.Fatalf("request %+v before any worker, want pending with no attempt", row)
	}
	drain := newTestCancelDrain(t, v.pool)
	if err := drain.Start(v.ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for v.requestRow(t, id).status != "done" {
		if time.Now().After(deadline) {
			t.Fatal("the started worker did not close the request in 20 s")
		}
		time.Sleep(20 * time.Millisecond)
	}
	shutdown, cancel := context.WithTimeout(v.ctx, 10*time.Second)
	defer cancel()
	if err := drain.Shutdown(shutdown); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if row := v.requestRow(t, id); row.outcome != "cancelled" {
		t.Fatalf("request %+v, want cancelled", row)
	}
	var status, runError string
	if err := v.pool.QueryRow(v.ctx, `SELECT status, error FROM sync_runs WHERE id = $1`, run).Scan(&status, &runError); err != nil {
		t.Fatal(err)
	}
	if status != "failed" || runError != cancelDrainMessage {
		t.Fatalf("run status=%s error=%q, want failed with %q", status, runError, cancelDrainMessage)
	}
}

// A request for a run that no longer exists closes failed with sync_run_not_found.
func TestSyncRunCancelRequestForAMissingRunClosesFailed(t *testing.T) {
	v := startCancelDrainVenue(t)
	id := v.request(t, uuid.NewString())
	if claimed, err := newTestCancelDrain(t, v.pool).Step(v.ctx); err != nil || claimed != 1 {
		t.Fatalf("Step: claimed %d, err %v; want 1 and nil", claimed, err)
	}
	if row := v.requestRow(t, id); row != (cancelRequestRow{status: "done", outcome: "failed", code: "sync_run_not_found", attempts: 1, completed: true}) {
		t.Fatalf("request %+v, want done failed sync_run_not_found", row)
	}
}

// A worker that commits the cancel and stops before it records the outcome must not leave the request to a second
// worker that reads the run as already finished: the request that cancelled the run closes cancelled. Worker A's cancel
// runs the real operator cancel and then fails as a stopped worker would; worker B steps next. Codex round 1, opinion 3.
func TestSyncRunCancelRequestCancelledByAStoppedWorkerStaysCancelled(t *testing.T) {
	v := startCancelDrainVenue(t)
	run := v.seedOpenRun(t)
	id := v.request(t, run)
	stopped := newTestCancelDrain(t, v.pool)
	committed := 0
	stopped.cancelRun = func(ctx context.Context, pool *pgxpool.Pool, request syncdispatchruntime.CancelSyncRunRequest) (syncdispatchruntime.CancelSyncRunOutcome, error) {
		outcome, err := syncdispatchruntime.CancelSyncRun(ctx, pool, request)
		if err == nil && outcome.Outcome == syncdispatchruntime.CancelOutcomeCancelled {
			committed++
		}
		return syncdispatchruntime.CancelSyncRunOutcome{}, errors.New("worker stopped after its cancel committed")
	}
	if claimed, _ := stopped.Step(v.ctx); claimed != 1 || committed != 1 {
		t.Fatalf("worker A claimed %d and committed %d cancels, want 1 and 1", claimed, committed)
	}
	if _, err := newTestCancelDrain(t, v.pool).Step(v.ctx); err != nil {
		t.Fatalf("worker B: %v", err)
	}
	if row := v.requestRow(t, id); row.status != "done" || row.outcome != "cancelled" {
		t.Fatalf("request %+v, want done cancelled (the request's own cancel committed)", row)
	}
}

// A request waiting behind a worker's earlier, slow request is not taken over by a second worker that polls past the
// lease: each request's cancel runs once and its claim count stays 1. Worker A's cancel of its first request makes every
// other claimed request look a lease old and lets worker B step, then cancels.
func TestSyncRunCancelRequestWaitingBehindASlowRequestRunsOnce(t *testing.T) {
	v := startCancelDrainVenue(t)
	firstRun, secondRun := v.seedOpenRun(t), v.seedOpenRun(t)
	first, second := v.request(t, firstRun), v.request(t, secondRun)
	calls := map[string]int{}
	var mu sync.Mutex
	count := func(run string) {
		mu.Lock()
		defer mu.Unlock()
		calls[run]++
	}
	workerB := newTestCancelDrain(t, v.pool)
	workerB.cancelRun = func(ctx context.Context, pool *pgxpool.Pool, request syncdispatchruntime.CancelSyncRunRequest) (syncdispatchruntime.CancelSyncRunOutcome, error) {
		count(request.SyncRunID)
		return syncdispatchruntime.CancelSyncRun(ctx, pool, request)
	}
	workerA := newTestCancelDrain(t, v.pool)
	slowed := false
	var bErr error
	workerA.cancelRun = func(ctx context.Context, pool *pgxpool.Pool, request syncdispatchruntime.CancelSyncRunRequest) (syncdispatchruntime.CancelSyncRunOutcome, error) {
		count(request.SyncRunID)
		if !slowed {
			slowed = true
			if _, err := pool.Exec(ctx, `UPDATE sync_run_cancel_requests SET claimed_at = claimed_at - interval '2 minutes'
WHERE status = 'pending' AND claimed_at IS NOT NULL AND sync_run_id <> $1::uuid`, request.SyncRunID); err != nil {
				return syncdispatchruntime.CancelSyncRunOutcome{}, err
			}
			_, bErr = workerB.Step(ctx)
		}
		return syncdispatchruntime.CancelSyncRun(ctx, pool, request)
	}
	if _, err := workerA.Step(v.ctx); err != nil || bErr != nil {
		t.Fatalf("worker A: %v; worker B: %v", err, bErr)
	}
	for run, id := range map[string]string{firstRun: first, secondRun: second} {
		row := v.requestRow(t, id)
		if row.status != "done" || row.outcome != "cancelled" || row.attempts != 1 || calls[run] != 1 {
			t.Errorf("run %s: request %+v and %d cancel calls, want done cancelled after one claim and one call", run, row, calls[run])
		}
	}
}
