//go:build integration

package providersync

import (
	"context"
	"testing"
	"time"
)

type reposFinalRow struct {
	isDeleted  uint8
	deletedAt  *time.Time
	repo       string
	settings   string
	tags       string
	lastSynced time.Time
}

func readReposFinal(t *testing.T, ctx context.Context, harness *repositoryReadbackHarness, id string) reposFinalRow {
	t.Helper()
	var row reposFinalRow
	if err := harness.conn.QueryRow(ctx, `
SELECT is_deleted, deleted_at, repo, ifNull(settings, ''), ifNull(tags, ''), last_synced
FROM repos FINAL WHERE org_id = ? AND id = ?`, harness.claim.OrgID, id,
	).Scan(&row.isDeleted, &row.deletedAt, &row.repo, &row.settings, &row.tags, &row.lastSynced); err != nil {
		t.Fatal(err)
	}
	return row
}

// TestRepositoryTombstoneWinsTheMergeAndTheNextFetchClearsIt runs the real ReplacingMergeTree: the tombstone has a
// strictly newer last_synced, so a FINAL read serves it with the held repo, settings and tags; the readback sees it
// as exact; a later good fetch writes is_deleted = 0 again.
func TestRepositoryTombstoneWinsTheMergeAndTheNextFetchClearsIt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	harness := startRepositoryReadbackHarness(t, ctx)
	claim, sink, now := harness.claim, harness.sink, harness.now
	if err := harness.conn.Exec(ctx, "SYSTEM STOP MERGES repos"); err != nil {
		t.Fatal(err)
	}

	held := repositoryFixtureRow(claim.OrgID, now.Add(-time.Hour))
	held.ProviderRepoID, held.IdentityPath = "4567", "Acme/API"
	if err := sink.WriteEffect(ctx, claim, repositoryEffect(t, claim, held)); err != nil {
		t.Fatal(err)
	}
	before := readReposFinal(t, ctx, harness, held.ID)
	if before.isDeleted != 0 || before.deletedAt != nil {
		t.Fatalf("a fetched repository reads is_deleted=%d deleted_at=%v", before.isDeleted, before.deletedAt)
	}

	tombstone := tombstoneRow(claim, GitLabStoredRepoIdentity{
		ID: held.ID, Repo: held.Repo, IdentityPath: "Acme/API", ProviderRepoID: "4567", LastSynced: held.LastSynced,
	}, "4567", now)
	effect := repositoryEffect(t, claim, tombstone)
	if err := sink.WriteEffect(ctx, claim, effect); err != nil {
		t.Fatal(err)
	}
	after := readReposFinal(t, ctx, harness, held.ID)
	if after.isDeleted != 1 || after.deletedAt == nil || !after.lastSynced.After(before.lastSynced) {
		t.Fatalf("FINAL after the tombstone: is_deleted=%d deleted_at=%v last_synced=%v", after.isDeleted, after.deletedAt, after.lastSynced)
	}
	if after.repo != before.repo || after.settings != before.settings || after.tags != before.tags {
		t.Fatalf("the tombstone must keep the held repo, settings and tags: before=%+v after=%+v", before, after)
	}
	inspection, err := sink.InspectEffect(ctx, claim, effect)
	if err != nil || inspection != EffectExact {
		t.Fatalf("tombstone readback inspection=%s error=%v", inspection, err)
	}

	reader := GitLabRepoIdentityClickHouseReader{Conn: harness.conn, Lease: sink.Lease, Provider: "github"}
	restoredAt := now.Add(time.Hour)
	restored := collectRestoredGitHubRepository(t, ctx, claim, reader, restoredAt)
	if err := sink.WriteEffect(ctx, claim, restored); err != nil {
		t.Fatal(err)
	}
	cleared := readReposFinal(t, ctx, harness, held.ID)
	if cleared.isDeleted != 0 || cleared.deletedAt != nil || !cleared.lastSynced.Equal(restoredAt) {
		t.Fatalf("the next good fetch must clear the tombstone, got is_deleted=%d deleted_at=%v last_synced=%v", cleared.isDeleted, cleared.deletedAt, cleared.lastSynced)
	}
	inspection, err = sink.InspectEffect(ctx, claim, restored)
	if err != nil || inspection != EffectExact {
		t.Fatalf("restored repository readback inspection=%s error=%v, want %s", inspection, err, EffectExact)
	}
}
