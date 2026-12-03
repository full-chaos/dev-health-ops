//go:build integration

package daily

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
)

// A completed cycle row of a day must not stay when the item's current copy is still completed, but on another day:
// the recompute of the old day no longer counts the item, so its completion row of that day is retired. Both arms
// ran red in leg run 47166025116 (FORM shape C, K1 lt). The completion rows are read with FINAL.
func TestCycleRowOfADayTheCurrentCopyCompletesOnAnotherDayIsRetired(t *testing.T) {
	day := time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC)
	created := day.AddDate(0, 0, -2)
	doneAt := day.Add(10 * time.Hour)
	movedLater := day.AddDate(0, 0, 3).Add(10 * time.Hour)
	movedEarlier := day.AddDate(0, 0, -1).Add(10 * time.Hour)
	repoA := uuid.MustParse("14855000-0000-4000-8000-00000000000a")
	cases := []struct {
		name, provider, item, scopeKey string
		partition                      []uuid.UUID
		second                         func(base time.Time) itemCopy13916
		otherDay                       time.Time
	}{
		{
			// The Projects v2 board copy (repo_id uuid.Nil) completes on a later day and is current.
			name: "github_board_copy_completes_later", provider: "github", item: "gh:acme/api#14855", scopeKey: "repo-a",
			partition: []uuid.UUID{repoA, uuid.Nil}, otherDay: movedLater,
			second: func(base time.Time) itemCopy13916 {
				return itemCopy13916{repo: uuid.Nil, provider: "github", id: "gh:acme/api#14855", status: "done",
					projectID: "ghprojv2:p14855", created: created, completed: &movedLater, closed: &movedLater, synced: base.Add(2 * time.Hour)}
			},
		},
		{
			// One copy whose completed_at moves to an earlier day that is not computed again.
			name: "single_copy_completion_moves_earlier", provider: "linear", item: "linear:ENG-14855", scopeKey: "lin-a",
			partition: []uuid.UUID{repoA}, otherDay: movedEarlier,
			second: func(base time.Time) itemCopy13916 {
				return itemCopy13916{repo: repoA, provider: "linear", id: "linear:ENG-14855", status: "done",
					projectKey: "lin-a", created: created, completed: &movedEarlier, closed: &movedEarlier, synced: base.Add(2 * time.Hour)}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
			orgID := "org-14855-" + uuid.NewString()
			base := time.Now().UTC().Truncate(time.Second).Add(-24 * time.Hour)
			storeCopy13916(t, ctx, conn, orgID, itemCopy13916{repo: repoA, provider: tc.provider, id: tc.item, status: "done",
				projectKey: tc.scopeKey, created: created, completed: &doneAt, closed: &doneAt, synced: base})
			storeCopy13916(t, ctx, conn, orgID, itemCopy13916{repo: repoA, provider: tc.provider, id: tc.item + "-anchor",
				status: "in_progress", projectKey: tc.scopeKey, created: day.Add(time.Hour), synced: base})
			computeWorkItemDay(t, ctx, executorAt(t, conn, base.Add(time.Hour)), orgID, day, tc.partition...)
			if got := completedWorkItemCycleRows(t, ctx, conn, orgID, day); got != 1 {
				t.Fatalf("after the first compute: %d completed cycle rows on %s, want 1", got, day.Format("2006-01-02"))
			}
			storeCopy13916(t, ctx, conn, orgID, tc.second(base))
			computeWorkItemDay(t, ctx, executorAt(t, conn, base.Add(3*time.Hour)), orgID, day, tc.partition...)
			if got := completedWorkItemCycleRows(t, ctx, conn, orgID, day); got != 0 {
				t.Errorf("%s: after the current copy moved its completion to %s and a recompute of %s: %d completed cycle rows on %s, want 0",
					tc.name, tc.otherDay.Format("2006-01-02"), day.Format("2006-01-02"), got, day.Format("2006-01-02"))
			}
			// The day the current copy completes on keeps its completion once it is computed.
			otherDay := time.Date(tc.otherDay.Year(), tc.otherDay.Month(), tc.otherDay.Day(), 0, 0, 0, 0, time.UTC)
			computeWorkItemDay(t, ctx, executorAt(t, conn, base.Add(4*time.Hour)), orgID, otherDay, tc.partition...)
			if got := completedWorkItemCycleRows(t, ctx, conn, orgID, otherDay); got != 1 {
				t.Errorf("%s: after the compute of %s: %d completed cycle rows, want 1 (the current copy's completion)",
					tc.name, otherDay.Format("2006-01-02"), got)
			}
			if got := completedWorkItemCycleRows(t, ctx, conn, orgID, day); got != 0 {
				t.Errorf("%s: after the compute of %s: %d completed cycle rows on %s, want 0", tc.name, otherDay.Format("2006-01-02"), got, day.Format("2006-01-02"))
			}
		})
	}
}
