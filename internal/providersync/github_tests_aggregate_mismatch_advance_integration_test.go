//go:build integration

package providersync

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// CHAOS-14927 on the real ledger and the real completion SQL: a GitHub cicd unit whose only incomplete observation is a
// run_reports aggregate_mismatch (every artifact kept, nothing lost) completes with a sync_watermarks row at the window
// close, so the next unit plans the next window instead of the same one. Every literal is synthetic.
func TestChunkedPostgresGitHubAggregateMismatchUnitWritesTheWatermark(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		closeContext, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer closeCancel()
		if closeErr := instance.Close(closeContext); closeErr != nil {
			t.Errorf("terminate PostgreSQL: %v", closeErr)
		}
	}()
	pool, err := pgxpool.New(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	createProviderSyncFixture(t, ctx, pool)
	seedProviderSyncFixture(t, ctx, pool)
	capability, ok := Capability("github", "cicd")
	if !ok {
		t.Fatal("capability")
	}
	flags, err := json.Marshal(capability.ProcessorFlags)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
UPDATE public.sync_run_units
SET provider = 'github', dataset_key = 'cicd', cost_class = $2, processor_flags = $3::jsonb,
    since_at = '2026-07-01T00:00:00Z', before_at = '2026-07-31T23:59:59Z'
WHERE id = $1`, firstUnitID, string(capability.CostClass), string(flags)); err != nil {
		t.Fatal(err)
	}
	repository, err := NewPostgresRepository(pool)
	if err != nil {
		t.Fatal(err)
	}
	claim, err := repository.Claim(ctx, ClaimRequest{
		UnitID: firstUnitID, OrgID: "org-acme", Owner: uuid.NewString(), Now: time.Now(),
		LeaseDuration: time.Minute, AllowExpiredRecovery: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if claim.BeforeAt == nil || claim.SourceExternalID != "acme/api" {
		t.Fatalf("premise: claim BeforeAt %v source %q", claim.BeforeAt, claim.SourceExternalID)
	}
	descriptor, ok := Descriptor("github", "cicd")
	if !ok || !descriptor.Chunked {
		t.Fatal("descriptor")
	}
	cursor := githubTestsChunkCursor{Phase: "done", Repo: "acme/api"}
	cursor.Incomplete = []GitHubTestsIncomplete{{Component: githubTestsRunReportsComponent, Cause: githubTestsAggregateMismatchCause, Count: 1}}
	cursor.SkippedArtifacts = []GitHubTestsSkippedArtifact{{RunID: "71", ArtifactID: "73", Cause: githubTestsAggregateMismatchCause}}
	cursor.SkippedArtifactCauseCount = map[string]int{githubTestsAggregateMismatchCause: 1}
	done, err := encodeGitHubTestsChunkCursor(cursor)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	var emitted []*time.Time
	route := doneCursorRoute{
		countingChunkedRoute: countingChunkedRoute{handler: GitHubTestsRouteHandler{}, calls: &calls}, done: done, emitted: &emitted,
	}
	executor := finalWatermarkExecutor(time.Now(), claim, route, repository)
	executor.Now, executor.Committer.Now = nil, time.Now
	executor.Comparator = ProductionContractComparator{}
	startedAt := time.Now()
	session := &LeaseSession{Repository: repository, Claim: claim, LeaseDuration: time.Minute, Deadline: time.Now().Add(10 * time.Minute)}
	result, err := executor.Execute(ctx, session, descriptor)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if err := repository.Complete(ctx, claim, result.Result, result.Watermark, startedAt, time.Now()); err != nil {
		t.Fatalf("complete: %v", err)
	}
	var rows, atClose int
	if err := pool.QueryRow(ctx, `
SELECT count(*), count(*) FILTER (WHERE last_synced_at = $3)
FROM public.sync_watermarks WHERE org_id = $1 AND source_id = $2`,
		claim.OrgID, claim.SourceExternalID, claim.BeforeAt.UTC()).Scan(&rows, &atClose); err != nil {
		t.Fatal(err)
	}
	if rows == 0 || atClose != rows {
		t.Fatalf("sync_watermarks rows %d (%d at the window close %s), want at least one, all at the close: a lossless mismatch must advance",
			rows, atClose, finalWatermarkText(claim.BeforeAt))
	}
}
