//go:build integration

package providersync

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// CHAOS-11432: the worker's failure-streak read, run inside the unit-fail
// transaction, ends at its server-side bound when a lock on the read's table
// does not clear. The pass condition is an ordering, not a duration: the call
// returns while the lock is still held. The guard timer only frees the lock
// so a run without the bound still ends; it is not asserted on. The stamp is
// not written, the transaction stays usable, and the statement_timeout of the
// transaction is back at its start value.
func TestWorkerFailureStreakReadIsCutOffWhileTheTableIsLocked(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		closeContext, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer closeCancel()
		if err := instance.Close(closeContext); err != nil {
			t.Errorf("terminate PostgreSQL: %v", err)
		}
	}()
	pool, err := pgxpool.New(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	createProviderSyncFixture(t, ctx, pool)
	seedProviderSyncFixture(t, ctx, pool)
	if _, err := pool.Exec(ctx, `
INSERT INTO public.integration_datasets (id, org_id, integration_id, dataset_key, options, is_enabled)
VALUES ($1, 'org-acme', $2, 'work-items', '{}'::jsonb, TRUE)`, uuid.NewString(), firstIntegrationID); err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, time.August, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < FailureStreakThreshold; i++ {
		if _, err := pool.Exec(ctx, `
INSERT INTO public.sync_run_units (
    id, org_id, sync_run_id, integration_id, source_id, provider,
    dataset_key, cost_class, mode, status, result, updated_at, created_at, attempts
) VALUES ($1, 'org-acme', $2, $3, $4, 'github', 'work-items', 'medium', 'incremental', 'failed', $5::json, $6, NOW(), 0)`,
			uuid.NewString(), firstRunID, firstIntegrationID, firstSourceID,
			`{"error_category":"provider_unit_exhausted"}`, base.Add(time.Duration(i)*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	claim := Claim{Unit: Unit{OrgID: "org-acme", IntegrationID: firstIntegrationID, SourceID: firstSourceID, Dataset: "work-items", Provider: "github"}}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var before string
	if err := tx.QueryRow(ctx, "SELECT current_setting('statement_timeout')").Scan(&before); err != nil {
		t.Fatal(err)
	}

	lockTx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lockTx.Exec(ctx, "LOCK TABLE public.sync_run_units IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(previous)

	type outcome struct {
		log func()
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		log, err := stampNeedsAttention(ctx, tx, claim)
		done <- outcome{log, err}
	}()
	var got outcome
	returnedWhileLocked := true
	guard := time.NewTimer(20 * time.Second)
	defer guard.Stop()
	select {
	case got = <-done:
	case <-guard.C:
		returnedWhileLocked = false
		if err := lockTx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		got = <-done
	}
	if returnedWhileLocked {
		if err := lockTx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	} else {
		t.Fatal("the failure-streak read returned only after the table lock was released, want it cut off while the lock was held")
	}
	if got.err != nil {
		t.Fatalf("stampNeedsAttention err = %v, want a cut-off read to be non-fatal", got.err)
	}
	got.log()
	if !strings.Contains(logs.String(), "failure=streak_query_failed") {
		t.Fatalf("no streak_query_failed WARN; log:\n%s", logs.String())
	}
	var after string
	if err := tx.QueryRow(ctx, "SELECT current_setting('statement_timeout')").Scan(&after); err != nil {
		t.Fatalf("the transaction is not usable after the cut-off read: %v", err)
	}
	if after != before {
		t.Fatalf("statement_timeout = %q after the read, want %q", after, before)
	}
	var reason string
	if err := tx.QueryRow(ctx, `
SELECT COALESCE(unavailable_reason, '') FROM public.integration_datasets
WHERE org_id = 'org-acme' AND integration_id = $1 AND dataset_key = 'work-items'`, firstIntegrationID).Scan(&reason); err != nil {
		t.Fatal(err)
	}
	if reason != "" {
		t.Fatalf("unavailable_reason = %q, want none: a cut-off read writes no stamp", reason)
	}
}

// CHAOS-11432: a read that finishes puts the transaction's statement_timeout
// back before the stamp and the rest of the unit-fail statements run.
func TestWorkerFailureStreakReadRestoresTheStatementTimeoutAfterTheStamp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		closeContext, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer closeCancel()
		if err := instance.Close(closeContext); err != nil {
			t.Errorf("terminate PostgreSQL: %v", err)
		}
	}()
	pool, err := pgxpool.New(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	createProviderSyncFixture(t, ctx, pool)
	seedProviderSyncFixture(t, ctx, pool)
	if _, err := pool.Exec(ctx, `
INSERT INTO public.integration_datasets (id, org_id, integration_id, dataset_key, options, is_enabled)
VALUES ($1, 'org-acme', $2, 'work-items', '{}'::jsonb, TRUE)`, uuid.NewString(), firstIntegrationID); err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, time.August, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < FailureStreakThreshold; i++ {
		if _, err := pool.Exec(ctx, `
INSERT INTO public.sync_run_units (
    id, org_id, sync_run_id, integration_id, source_id, provider,
    dataset_key, cost_class, mode, status, result, updated_at, created_at, attempts
) VALUES ($1, 'org-acme', $2, $3, $4, 'github', 'work-items', 'medium', 'incremental', 'failed', $5::json, $6, NOW(), 0)`,
			uuid.NewString(), firstRunID, firstIntegrationID, firstSourceID,
			`{"error_category":"provider_unit_exhausted"}`, base.Add(time.Duration(i)*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	claim := Claim{Unit: Unit{OrgID: "org-acme", IntegrationID: firstIntegrationID, SourceID: firstSourceID, Dataset: "work-items", Provider: "github"}}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var before string
	if err := tx.QueryRow(ctx, "SELECT current_setting('statement_timeout')").Scan(&before); err != nil {
		t.Fatal(err)
	}
	if _, err := stampNeedsAttention(ctx, tx, claim); err != nil {
		t.Fatal(err)
	}
	var after, reason string
	if err := tx.QueryRow(ctx, "SELECT current_setting('statement_timeout')").Scan(&after); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRow(ctx, `
SELECT COALESCE(unavailable_reason, '') FROM public.integration_datasets
WHERE org_id = 'org-acme' AND integration_id = $1 AND dataset_key = 'work-items'`, firstIntegrationID).Scan(&reason); err != nil {
		t.Fatal(err)
	}
	if after != before || !strings.HasPrefix(reason, "needs_attention:") {
		t.Fatalf("statement_timeout = %q (want %q), unavailable_reason = %q (want a needs_attention stamp)", after, before, reason)
	}
}
