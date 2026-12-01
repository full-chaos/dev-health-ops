//go:build integration

package syncadmin

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	envsecrets "github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/edtokens"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgseed"
)

// The admin cancel routes (CHAOS-10014) hand a cancel to the worker through sync_run_cancel_requests. These cells hold
// the route half: who may call, which runs it refuses with nothing written, the one request row and its audit row (one
// transaction), the repeat that joins the pending request, and the answer while no worker runs (202 pending).

const cancelAuditActionText = "sync_run_cancel_requested"

// seedCancelRun inserts one run of the organization (its own integration) and returns its id.
func (v *cascadeVenue) seedCancelRun(org, status string) string {
	v.t.Helper()
	id := uuid.NewString()
	pgseed.EnsureSyncRun(context.Background(), v.t, v.pool, pgseed.SyncRun{
		ID: id, OrgID: org, IntegrationID: uuid.NewString(), Status: status, Error: "seeded " + status,
	})
	return id
}

func (v *cascadeVenue) cancelRequests() int {
	return v.count(`SELECT count(*) FROM sync_run_cancel_requests`)
}

func (v *cascadeVenue) cancelAudits() int {
	return v.count(`SELECT count(*) FROM audit_logs WHERE action = $1`, cancelAuditActionText)
}

func (v *cascadeVenue) runState(id string) string {
	v.t.Helper()
	var state string
	if err := v.pool.QueryRow(context.Background(), `SELECT status || '|' || coalesce(error, '') FROM sync_runs WHERE id = $1`, id).Scan(&state); err != nil {
		v.t.Fatal(err)
	}
	return state
}

// startCancelVenue is the cascade venue with its server serving the two cancel routes, mounted here as Routes will mount
// them (behind policy.AdminOrg) until they join Routes with their endpoint-profile rows.
func startCancelVenue(t *testing.T) *cascadeVenue {
	t.Helper()
	v := startCascadeVenue(t, false)
	h := &handlers{
		store: store{pool: v.pool}, writes: store{pool: v.pool}, logger: quiet(), lookupEnv: envsecrets.ProcessLookup,
		pool: v.pool, clock: time.Now,
	}
	guard := testGuard(t)
	mux := http.NewServeMux()
	for _, route := range h.cancelRoutes(func(handler http.HandlerFunc) http.Handler { return guard.Wrap(policy.AdminOrg, handler) }) {
		mux.Handle(route.Method+" "+route.Pattern, cancelAccessRow(route.Handler))
	}
	v.server = httptest.NewServer(mux)
	t.Cleanup(v.server.Close)
	return v
}

// cancelAccessRowPattern is the endpoint-profile row the access check judges the unmounted cancel routes under: the
// sync configuration trigger, the same class (AdminOrg, a user access token). The routes' own rows land when they
// are mounted, and this stand-in goes with them.
const cancelAccessRowPattern = "POST /api/v1/admin/sync-configs/{config_id}/trigger"

// cancelAccessRow serves handler with the request's route row set to cancelAccessRowPattern (the access check reads
// the mux pattern; the path values stay the cancel route's own).
func cancelAccessRow(handler http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Pattern = cancelAccessRowPattern
		handler.ServeHTTP(w, r)
	})
}

func runCancelPath(id string) string { return "/api/v1/admin/sync-runs/" + id + "/cancel" }

func jobCancelPath(id string) string { return "/api/v1/admin/backfill-jobs/" + id + "/cancel" }

// cancelAnswer is the 202 body.
type cancelAnswer struct {
	Status        string `json:"status"`
	SyncRunID     string `json:"sync_run_id"`
	RequestID     string `json:"request_id"`
	BackfillJobID string `json:"backfill_job_id"`
	ErrorCode     string `json:"error_code"`
}

// post posts to path as an admin of the venue org who has a users row, as every user access token's subject does: the
// audit row's user_id references it.
func (v *cascadeVenue) post(path string) (int, string) {
	v.t.Helper()
	user := uuid.New()
	pgseed.User(context.Background(), v.t, v.pool, user.String())
	signedRoles.Store([2]uuid.UUID{user, uuid.MustParse(v.org)}, "admin")
	token := tokens.MustMint(v.t, edtokens.Claims{UserID: user, OrgID: v.org})
	request, err := http.NewRequest(http.MethodPost, v.server.URL+path, nil)
	if err != nil {
		v.t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		v.t.Fatal(err)
	}
	defer response.Body.Close()
	text, _ := io.ReadAll(response.Body)
	return response.StatusCode, string(text)
}

// cancel posts a cancel as the org admin and decodes its 202 body.
func (v *cascadeVenue) cancel(path string) cancelAnswer {
	v.t.Helper()
	status, text := v.post(path)
	if status != http.StatusAccepted {
		v.t.Fatalf("POST %s: %d %s, want 202", path, status, text)
	}
	var answer cancelAnswer
	if err := json.Unmarshal([]byte(text), &answer); err != nil {
		v.t.Fatalf("POST %s body %s: %v", path, text, err)
	}
	return answer
}

// A member, and an admin without an organization, are refused by the guard before anything is read or written.
func TestAdminSyncRunCancelRouteRequiresAdminOrg(t *testing.T) {
	v := startCancelVenue(t)
	run := v.seedCancelRun(v.org, "dispatching")
	before := v.runState(run)
	for _, path := range []string{runCancelPath(run), jobCancelPath(uuid.NewString())} {
		if status, text := v.callAs("member", v.org, http.MethodPost, path, "", nil); status != http.StatusForbidden || text != `{"detail":"Admin access required"}` {
			t.Errorf("member POST %s: %d %s, want 403 Admin access required", path, status, text)
		}
		if status, text := v.callAs("admin", "", http.MethodPost, path, "", nil); status != http.StatusForbidden || text != `{"detail":"Organization context required"}` {
			t.Errorf("admin without org POST %s: %d %s, want 403 Organization context required", path, status, text)
		}
	}
	if got := v.cancelRequests(); got != 0 {
		t.Errorf("refused callers wrote %d cancel requests", got)
	}
	if got := v.cancelAudits(); got != 0 {
		t.Errorf("refused callers wrote %d audit rows", got)
	}
	if got := v.runState(run); got != before {
		t.Errorf("run state %q after refused calls, want %q", got, before)
	}
}

// Another organization's run, a missing run and a malformed id all answer 404 with nothing written; the other
// organization's run is untouched.
func TestAdminSyncRunCancelRouteHidesAnotherOrgsRun(t *testing.T) {
	v := startCancelVenue(t)
	orgB := uuid.NewString()
	pgseed.Org(context.Background(), t, v.pool, orgB, "enterprise")
	other := v.seedCancelRun(orgB, "dispatching")
	before := v.runState(other)
	for name, id := range map[string]string{"another org's run": other, "missing run": uuid.NewString(), "malformed id": "not-a-uuid"} {
		if status, text := v.post(runCancelPath(id)); status != http.StatusNotFound || text != `{"detail":"Sync run not found"}` {
			t.Errorf("%s: %d %s, want 404 Sync run not found", name, status, text)
		}
	}
	if got := v.cancelRequests(); got != 0 {
		t.Errorf("404 answers wrote %d cancel requests", got)
	}
	if got := v.cancelAudits(); got != 0 {
		t.Errorf("404 answers wrote %d audit rows", got)
	}
	if got := v.runState(other); got != before {
		t.Errorf("the other org's run is %q, want %q", got, before)
	}
}

// A run that has already finished answers 409 with nothing written and keeps its own state.
func TestAdminSyncRunCancelRouteOnAFinishedRunIs409(t *testing.T) {
	v := startCancelVenue(t)
	for _, status := range []string{"success", "partial_failed", "failed"} {
		run := v.seedCancelRun(v.org, status)
		before := v.runState(run)
		if code, text := v.post(runCancelPath(run)); code != http.StatusConflict || text != `{"detail":"Sync run has already finished"}` {
			t.Errorf("%s run: %d %s, want 409 Sync run has already finished", status, code, text)
		}
		if got := v.runState(run); got != before {
			t.Errorf("%s run is %q after the 409, want %q", status, got, before)
		}
	}
	if got := v.cancelRequests(); got != 0 {
		t.Errorf("409 answers wrote %d cancel requests", got)
	}
	if got := v.cancelAudits(); got != 0 {
		t.Errorf("409 answers wrote %d audit rows", got)
	}
}

// With no worker running, the route writes one pending request and one audit row naming the run and the admin, leaves
// the run alone and answers 202 pending once its wait runs out.
func TestAdminSyncRunCancelRouteWritesOneRequestAndAnswersPending(t *testing.T) {
	v := startCancelVenue(t)
	run := v.seedCancelRun(v.org, "dispatching")
	before := v.runState(run)
	answer := v.cancel(runCancelPath(run))
	if answer.Status != "pending" || answer.SyncRunID != run || answer.BackfillJobID != "" || answer.ErrorCode != "" {
		t.Fatalf("answer %+v, want pending for run %s", answer, run)
	}
	var org, requestRun, status string
	var requester *string
	var attempts int
	var claimed, completed *time.Time
	if err := v.pool.QueryRow(context.Background(), `SELECT org_id::text, sync_run_id::text, status, requested_by::text, attempts, claimed_at, completed_at
FROM sync_run_cancel_requests WHERE id = $1`, answer.RequestID).Scan(&org, &requestRun, &status, &requester, &attempts, &claimed, &completed); err != nil {
		t.Fatalf("request %s: %v", answer.RequestID, err)
	}
	if org != v.org || requestRun != run || status != "pending" || requester == nil || attempts != 0 || claimed != nil || completed != nil {
		t.Fatalf("request org=%s run=%s status=%s requested_by=%v attempts=%d claimed=%v completed=%v", org, requestRun, status, requester, attempts, claimed, completed)
	}
	var auditUser, resourceType, resourceID, changes string
	if err := v.pool.QueryRow(context.Background(), `SELECT user_id::text, resource_type, resource_id, changes::text FROM audit_logs
WHERE action = $1 AND org_id = $2::uuid`, cancelAuditActionText, v.org).Scan(&auditUser, &resourceType, &resourceID, &changes); err != nil {
		t.Fatalf("audit row: %v", err)
	}
	if auditUser != *requester || resourceType != "sync_run" || resourceID != run || !strings.Contains(changes, answer.RequestID) {
		t.Fatalf("audit user=%s resource=%s/%s changes=%s, want the requester, sync_run/%s and the request id", auditUser, resourceType, resourceID, changes, run)
	}
	if got := v.cancelRequests(); got != 1 {
		t.Fatalf("%d cancel requests, want 1", got)
	}
	if got := v.runState(run); got != before {
		t.Fatalf("run is %q before any worker ran, want %q", got, before)
	}
}

// The route answers what the worker wrote once it closes the request inside the wait.
func TestAdminSyncRunCancelRouteAnswersTheWorkersOutcome(t *testing.T) {
	v := startCancelVenue(t)
	t.Setenv("SYNC_MANUAL_TRIGGER_AWAIT_SECONDS", "10")
	run := v.seedCancelRun(v.org, "running")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	closed := make(chan error, 1)
	go func() {
		for ctx.Err() == nil {
			tag, err := v.pool.Exec(ctx, `UPDATE sync_run_cancel_requests SET status = 'done', outcome = 'cancelled', completed_at = now(), attempts = 1
WHERE sync_run_id = $1 AND status = 'pending'`, run)
			if err != nil || tag.RowsAffected() == 1 {
				closed <- err
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		closed <- ctx.Err()
	}()
	answer := v.cancel(runCancelPath(run))
	if err := <-closed; err != nil {
		t.Fatalf("closing the request as the worker: %v", err)
	}
	if answer.Status != "cancelled" || answer.SyncRunID != run || answer.RequestID == "" {
		t.Fatalf("answer %+v, want cancelled for run %s", answer, run)
	}
}

// A second cancel while the first is pending joins it: one pending row, the same request id, one audit row per call.
func TestAdminSyncRunCancelRouteSecondCancelJoinsThePendingRequest(t *testing.T) {
	v := startCancelVenue(t)
	run := v.seedCancelRun(v.org, "planned")
	first := v.cancel(runCancelPath(run))
	second := v.cancel(runCancelPath(run))
	if first.Status != "pending" || second.Status != "pending" || first.RequestID != second.RequestID {
		t.Fatalf("answers %+v and %+v, want both pending on one request", first, second)
	}
	if got := v.count(`SELECT count(*) FROM sync_run_cancel_requests WHERE sync_run_id = $1 AND status = 'pending'`, run); got != 1 {
		t.Fatalf("%d pending requests for the run, want 1", got)
	}
	if got := v.cancelRequests(); got != 1 {
		t.Fatalf("%d cancel requests, want 1", got)
	}
	if got := v.cancelAudits(); got != 2 {
		t.Fatalf("%d audit rows, want one per call (2)", got)
	}
	if got := v.count(`SELECT count(*) FROM audit_logs WHERE action = $1 AND changes::text LIKE '%"joined_pending_request":true%'`, cancelAuditActionText); got != 1 {
		t.Fatalf("%d audit rows record a joined request, want 1", got)
	}
}

// The request row and its audit row commit together: a failed audit insert leaves no request row, and a failed request
// insert leaves no audit row.
func TestAdminSyncRunCancelRouteAuditAndRequestCommitTogether(t *testing.T) {
	v := startCancelVenue(t)
	run := v.seedCancelRun(v.org, "dispatching")
	v.exec(`CREATE FUNCTION refuse_cancel_test_insert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused by the test'; END $$`)
	for _, table := range []string{"audit_logs", "sync_run_cancel_requests"} {
		v.exec(`CREATE TRIGGER refuse_cancel_test_insert BEFORE INSERT ON ` + table + ` FOR EACH ROW EXECUTE FUNCTION refuse_cancel_test_insert()`)
		if status, text := v.post(runCancelPath(run)); status != http.StatusInternalServerError {
			t.Fatalf("insert into %s refused: %d %s, want 500", table, status, text)
		}
		if got := v.cancelRequests(); got != 0 {
			t.Fatalf("insert into %s refused: %d cancel requests committed, want 0", table, got)
		}
		if got := v.cancelAudits(); got != 0 {
			t.Fatalf("insert into %s refused: %d audit rows committed, want 0", table, got)
		}
		v.exec(`DROP TRIGGER refuse_cancel_test_insert ON ` + table)
	}
	answer := v.cancel(runCancelPath(run))
	if answer.Status != "pending" || v.cancelRequests() != 1 || v.cancelAudits() != 1 {
		t.Fatalf("after the triggers: answer %+v, %d requests, %d audit rows; want pending, 1 and 1", answer, v.cancelRequests(), v.cancelAudits())
	}
}

// seedBackfillJob inserts a backfill job of the organization with the given celery_task_id (nil: none).
func (v *cascadeVenue) seedBackfillJob(org string, config uuid.UUID, task *string) string {
	v.t.Helper()
	id := uuid.NewString()
	v.exec(`INSERT INTO backfill_jobs (id, org_id, sync_config_id, celery_task_id, status, since_date, before_date)
VALUES ($1, $2, $3, $4, 'running', '2026-01-01', '2026-01-02')`, id, org, config, task)
	return id
}

// A backfill job with no run to cancel yet answers 409, an unknown or another org's job 404, both with nothing written.
func TestAdminBackfillJobCancelRouteWithoutRunAnswers409(t *testing.T) {
	v := startCancelVenue(t)
	one := v.seed("github", `["git"]`, []string{"commits"})
	occurrence := "occurrence:" + uuid.NewString()
	missingRun := "sync_run:" + uuid.NewString()
	for name, task := range map[string]*string{"no task id": nil, "occurrence not planned": &occurrence, "run not stored": &missingRun} {
		job := v.seedBackfillJob(v.org, one.config, task)
		if status, text := v.post(jobCancelPath(job)); status != http.StatusConflict || text != `{"detail":"Backfill job has no sync run to cancel yet"}` {
			t.Errorf("%s: %d %s, want 409 Backfill job has no sync run to cancel yet", name, status, text)
		}
	}
	orgB := uuid.NewString()
	pgseed.Org(context.Background(), t, v.pool, orgB, "enterprise")
	otherRun := "sync_run:" + v.seedCancelRun(orgB, "dispatching")
	otherJob := v.seedBackfillJob(orgB, one.config, &otherRun)
	for name, id := range map[string]string{"another org's job": otherJob, "missing job": uuid.NewString(), "malformed id": "not-a-uuid"} {
		if status, text := v.post(jobCancelPath(id)); status != http.StatusNotFound || text != `{"detail":"Backfill job not found"}` {
			t.Errorf("%s: %d %s, want 404 Backfill job not found", name, status, text)
		}
	}
	if got := v.cancelRequests(); got != 0 {
		t.Errorf("refused job cancels wrote %d cancel requests", got)
	}
	if got := v.cancelAudits(); got != 0 {
		t.Errorf("refused job cancels wrote %d audit rows", got)
	}
}

// A backfill job's cancel hands off its run, named by the job's "sync_run:" marker, and records the job on the request;
// the run's own cancel then joins that pending request.
func TestAdminBackfillJobCancelRouteCancelsItsRun(t *testing.T) {
	v := startCancelVenue(t)
	one := v.seed("github", `["git"]`, []string{"commits"})
	run := v.seedCancelRun(v.org, "dispatching")
	task := "sync_run:" + run
	job := v.seedBackfillJob(v.org, one.config, &task)
	answer := v.cancel(jobCancelPath(job))
	if answer.Status != "pending" || answer.SyncRunID != run || answer.BackfillJobID != job {
		t.Fatalf("answer %+v, want pending for run %s and job %s", answer, run, job)
	}
	if got := v.count(`SELECT count(*) FROM sync_run_cancel_requests WHERE id = $1 AND sync_run_id = $2 AND backfill_job_id = $3`, answer.RequestID, run, job); got != 1 {
		t.Fatalf("%d requests name the run and the job, want 1", got)
	}
	byRun := v.cancel(runCancelPath(run))
	if byRun.RequestID != answer.RequestID || v.cancelRequests() != 1 {
		t.Fatalf("the run's cancel %+v, %d requests; want it to join request %s", byRun, v.cancelRequests(), answer.RequestID)
	}
}

// Two cancels of one backfill job give one pending request: the request carries the job's resolved run in sync_run_id
// (NOT NULL), so the pending index on sync_run_id bounds the backfill route as it bounds the run route.
func TestAdminBackfillJobCancelRouteSecondCancelJoinsThePendingRequest(t *testing.T) {
	v := startCancelVenue(t)
	one := v.seed("github", `["git"]`, []string{"commits"})
	run := v.seedCancelRun(v.org, "dispatching")
	task := "sync_run:" + run
	job := v.seedBackfillJob(v.org, one.config, &task)
	first := v.cancel(jobCancelPath(job))
	second := v.cancel(jobCancelPath(job))
	if first.Status != "pending" || second.Status != "pending" || first.RequestID != second.RequestID {
		t.Fatalf("answers %+v and %+v, want both pending on one request", first, second)
	}
	if got := v.count(`SELECT count(*) FROM sync_run_cancel_requests WHERE backfill_job_id = $1 AND status = 'pending'`, job); got != 1 {
		t.Fatalf("%d pending requests for the job, want 1", got)
	}
	if got := v.count(`SELECT count(*) FROM sync_run_cancel_requests WHERE sync_run_id IS NULL`); got != 0 {
		t.Fatalf("%d requests without a run, want 0 (sync_run_id is NOT NULL)", got)
	}
	if got := v.cancelRequests(); got != 1 {
		t.Fatalf("%d cancel requests, want 1", got)
	}
}

// A repeat cancel whose insert conflicts with a pending request, where the worker closes that request and finishes the
// run before the repeat reads it, reads the run again: the run has finished, so the repeat answers 409 and writes
// nothing (no second request, no audit row). Codex round 1, opinion 2.
func TestAdminSyncRunCancelRouteRepeatAfterTheJoinedRequestClosedRereadsTheRun(t *testing.T) {
	v := startCancelVenue(t)
	run := v.seedCancelRun(v.org, "dispatching")
	first := uuid.NewString()
	v.exec(`INSERT INTO sync_run_cancel_requests (id, org_id, sync_run_id, requested_at, status) VALUES ($1, $2, $3, now(), 'pending')`,
		first, v.org, run)
	ran := 0
	var seamErr error
	cancelConflictSeam = func() {
		ran++
		ctx := context.Background()
		if _, err := v.pool.Exec(ctx, `UPDATE sync_run_cancel_requests SET status = 'done', outcome = 'cancelled', completed_at = now(), attempts = 1 WHERE id = $1`, first); err != nil {
			seamErr = err
			return
		}
		if _, err := v.pool.Exec(ctx, `UPDATE sync_runs SET status = 'failed', error = 'cancelled: sync run cancelled by the operator (reason admin_api)', completed_at = now() WHERE id = $1`, run); err != nil {
			seamErr = err
		}
	}
	t.Cleanup(func() { cancelConflictSeam = nil })
	status, text := v.post(runCancelPath(run))
	if seamErr != nil || ran == 0 {
		t.Fatalf("the seam ran %d times (err %v): the repeat's insert did not conflict with the pending request", ran, seamErr)
	}
	if status != http.StatusConflict || text != `{"detail":"Sync run has already finished"}` {
		t.Errorf("repeat cancel after the joined request closed: %d %s, want 409 Sync run has already finished", status, text)
	}
	if got := v.cancelRequests(); got != 1 {
		t.Errorf("%d cancel requests, want only the first one", got)
	}
	if got := v.cancelAudits(); got != 0 {
		t.Errorf("%d audit rows, want 0 for a refused repeat", got)
	}
}

// A cancel whose run ends after the route read it open and before the hand-off writes (the worker's cancel of an
// earlier request, or a finalizer) answers 409 and writes nothing: no request, no audit row. Run route, backfill route
// (run marker), and a pending request it would join.
func TestAdminCancelRouteRunEndedBeforeTheHandOffWritesNothing(t *testing.T) {
	for _, tc := range []struct {
		name        string
		backfill    bool
		keepPending bool
	}{
		{name: "run route, earlier request closed"},
		{name: "backfill route, earlier request closed", backfill: true},
		{name: "run route, pending request to join", keepPending: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := startCancelVenue(t)
			run := v.seedCancelRun(v.org, "dispatching")
			path := runCancelPath(run)
			if tc.backfill {
				one := v.seed("github", `["git"]`, []string{"commits"})
				task := "sync_run:" + run
				path = jobCancelPath(v.seedBackfillJob(v.org, one.config, &task))
			}
			first := uuid.NewString()
			v.exec(`INSERT INTO sync_run_cancel_requests (id, org_id, sync_run_id, requested_at, status) VALUES ($1, $2, $3, now(), 'pending')`,
				first, v.org, run)
			ran := 0
			var seamErr error
			cancelHandOffSeam = func() {
				ran++
				ctx := context.Background()
				if !tc.keepPending {
					if _, err := v.pool.Exec(ctx, `UPDATE sync_run_cancel_requests SET status = 'done', outcome = 'cancelled', completed_at = now(), attempts = 1 WHERE id = $1`, first); err != nil {
						seamErr = err
						return
					}
				}
				if _, err := v.pool.Exec(ctx, `UPDATE sync_runs SET status = 'failed', completed_at = now() WHERE id = $1`, run); err != nil {
					seamErr = err
				}
			}
			t.Cleanup(func() { cancelHandOffSeam = nil })
			status, text := v.post(path)
			if seamErr != nil || ran != 1 {
				t.Fatalf("the seam ran %d times (err %v), want once", ran, seamErr)
			}
			if status != http.StatusConflict || text != `{"detail":"Sync run has already finished"}` {
				t.Errorf("cancel of a run that ended before the hand-off: %d %s, want 409 Sync run has already finished", status, text)
			}
			if got := v.cancelRequests(); got != 1 {
				t.Errorf("%d cancel requests, want only the earlier one", got)
			}
			if got := v.cancelAudits(); got != 0 {
				t.Errorf("%d audit rows, want 0", got)
			}
		})
	}
}
