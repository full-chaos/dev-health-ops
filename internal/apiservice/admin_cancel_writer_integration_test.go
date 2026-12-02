//go:build integration

package apiservice

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgseed"
)

// An admin cancel answered 202 through the production api router (the real routes, their response-model marks, the
// access check and the guard) writes its body with the writer its route allows: the policy writer check does not move.
// Both cancel routes: the run's own, and a backfill job's linked to an open run.
func TestAdminCancelRouteAnswers202WithoutAWriterViolation(t *testing.T) {
	t.Setenv("SYNC_MANUAL_TRIGGER_AWAIT_SECONDS", "0.2")
	ctx := context.Background()
	instance := pgschema.Start(ctx, t)
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	pool, err := pgxpool.New(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	pgseed.Org(ctx, t, pool, probeOrg.String(), "enterprise")
	pgseed.User(ctx, t, pool, probeUser.String())
	openRun := func() string {
		run, integration := uuid.NewString(), uuid.NewString()
		pgseed.EnsureSyncRun(ctx, t, pool, pgseed.SyncRun{ID: run, OrgID: probeOrg.String(), IntegrationID: integration, Status: "dispatching"})
		return run
	}
	handler, minter := adminConfigServerOver(t, nil, nil, func(_ *testing.T, deps Deps) []httpapi.Route {
		deps.Pool = pool
		return Routes(deps, quietLogger())
	})
	token := cellCallers(minter)["org admin"].token
	for _, tc := range []struct {
		name string
		path func() string
	}{
		{"sync run cancel", func() string { return "/api/v1/admin/sync-runs/" + openRun() + "/cancel" }},
		{"backfill job cancel", func() string {
			run := openRun()
			var integration string
			if err := pool.QueryRow(ctx, `SELECT integration_id::text FROM sync_runs WHERE id = $1`, run).Scan(&integration); err != nil {
				t.Fatal(err)
			}
			config, job := uuid.NewString(), uuid.NewString()
			pgseed.SyncConfiguration(ctx, t, pool, config, probeOrg.String(), integration, `{}`, time.Now())
			if _, err := pool.Exec(ctx, `INSERT INTO backfill_jobs (id, org_id, sync_config_id, celery_task_id, status, since_date, before_date)
VALUES ($1, $2, $3, $4, 'running', '2026-01-01', '2026-01-02')`, job, probeOrg.String(), config, "sync_run:"+run); err != nil {
				t.Fatal(err)
			}
			return "/api/v1/admin/backfill-jobs/" + job + "/cancel"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, tc.path(), nil)
			request.Header.Set("Authorization", "Bearer "+token)
			recorder := httptest.NewRecorder()
			before := policy.WriterViolations()
			handler.ServeHTTP(recorder, request)
			if recorder.Code != http.StatusAccepted {
				t.Fatalf("cancel through the production router: %d %s, want 202", recorder.Code, recorder.Body.String())
			}
			if got := policy.WriterViolations() - before; got != 0 {
				t.Errorf("the 202 moved the policy writer check by %d, want 0", got)
			}
		})
	}
}
