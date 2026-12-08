package syncdispatchruntime

import "testing"

const repositoryNotVisible = "repository_not_visible_to_integration"

// CHAOS-9235: a repo-metadata unit that wrote a tombstone ends success, but the run must not read as a clean
// success: the run keeps the status a failed not_found unit gave before, and names the category.
func TestFinalizeFoldCountsATombstonedRepositoryUnitAsDegradedNotSuccess(t *testing.T) {
	aggregate := aggregateFinalizeUnits([]finalizeSyncRunUnit{
		{status: syncRunUnitStatusSuccess, errorCategory: repositoryNotVisible},
	})
	if aggregate.successCount != 0 || aggregate.failedCount != 1 || aggregate.errorCategory != repositoryNotVisible {
		t.Fatalf("aggregate=%+v, want no success, one failed-equivalent unit and the category", aggregate)
	}
	if got := aggregateRunStatus(1, aggregate.successCount, aggregate.failedCount); got != syncRunStatusFailed {
		t.Fatalf("run status=%q, want %q", got, syncRunStatusFailed)
	}
}

func TestFinalizeFoldMixedRunWithATombstonedRepositoryUnitIsPartialFailed(t *testing.T) {
	aggregate := aggregateFinalizeUnits([]finalizeSyncRunUnit{
		{status: syncRunUnitStatusSuccess},
		{status: syncRunUnitStatusSuccess, errorCategory: repositoryNotVisible},
	})
	if got := aggregateRunStatus(2, aggregate.successCount, aggregate.failedCount); got != syncRunStatusPartialFailed {
		t.Fatalf("run status=%q (aggregate %+v), want %q", got, aggregate, syncRunStatusPartialFailed)
	}
}

func TestFinalizeFoldKeepsACleanSuccessUnitClean(t *testing.T) {
	aggregate := aggregateFinalizeUnits([]finalizeSyncRunUnit{{status: syncRunUnitStatusSuccess}, {status: syncRunUnitStatusSuccess}})
	if got := aggregateRunStatus(2, aggregate.successCount, aggregate.failedCount); got != syncRunStatusSuccess || aggregate.errorCategory != "" {
		t.Fatalf("run status=%q aggregate=%+v, want a clean success", got, aggregate)
	}
}

func TestFinalizeFoldFirstFailedUnitsCategoryStillWinsOverATombstone(t *testing.T) {
	aggregate := aggregateFinalizeUnits([]finalizeSyncRunUnit{
		{status: syncRunUnitStatusFailed, errorCategory: "auth"},
		{status: syncRunUnitStatusSuccess, errorCategory: repositoryNotVisible},
	})
	if aggregate.errorCategory != "auth" {
		t.Fatalf("error_category=%q, want the failed unit's auth", aggregate.errorCategory)
	}
}
