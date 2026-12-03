//go:build integration

package syncdispatchruntime

import (
	"errors"
	"testing"
)

// A run the operator cancelled keeps its cancelled category when a delivery that was already dispatched before the
// cancel (reference discovery or dispatch_sync_run) later meets a feature denial: the denial's termination finds the run
// finished under the run lock and writes nothing. The delivery's own fence and gate are the callers'; this cell runs the
// termination they call. Codex round 1, opinion 1.
func TestCancelledRunKeepsItsCategoryUnderALaterFeatureDenial(t *testing.T) {
	ctx, pool := startFeatureDisabledPool(t)
	now := cancelTestNow()
	seedCancelFixture(t, ctx, pool, cancelTestRun, now)
	if outcome, err := CancelSyncRun(ctx, pool, cancelRequest(cancelTestRun, now)); err != nil || outcome.Outcome != CancelOutcomeCancelled {
		t.Fatalf("CancelSyncRun: err=%v outcome=%+v", err, outcome)
	}
	before := cancelSnapshot(t, ctx, pool, cancelTestRun)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	run, err := loadFinalizeRun(ctx, tx, featureDisabledTestOrg, cancelTestRun)
	if err != nil || run == nil {
		t.Fatalf("loadFinalizeRun: %v %v", run, err)
	}
	transition, err := terminalizeFeatureDisabledRun(ctx, tx, run, testFeatureDisabledMessage, now.Add(1))
	switch {
	case errors.Is(err, errRunTerminalUnderLock):
	case err != nil:
		t.Fatalf("terminalizeFeatureDisabledRun: %v", err)
	case transition.RunTerminal:
		if err := terminalizeFeatureDisabledGraph(ctx, tx, run, testFeatureDisabledMessage, *run.completedAt); err != nil {
			t.Fatalf("terminalizeFeatureDisabledGraph: %v", err)
		}
	}
	if err == nil {
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if after := cancelSnapshot(t, ctx, pool, cancelTestRun); after != before {
		t.Fatalf("a feature denial after the cancel rewrote the cancelled run:\nbefore %s\nafter  %s", before, after)
	}
}
