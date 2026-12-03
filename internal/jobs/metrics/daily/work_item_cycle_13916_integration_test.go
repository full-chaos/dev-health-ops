//go:build integration

package daily

import (
	"context"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
)

// CHAOS-13916 leg cells. FORM-13916-2 shapes on synthetic data: C (a live cycle row whose org-view daily row of its
// key is newer and counts 0) and L1 (completed_null, day_mismatch). The FORM reads both tables without FINAL, with
// argMax by computed_at; formShape13916 and formL1Counts13916 are its statements with the org prefix replaced by the
// test org.

type itemCopy13916 struct {
	repo                  uuid.UUID
	provider, id, status  string
	projectKey, projectID string
	created               time.Time
	completed, closed     *time.Time
	synced                time.Time
}

func storeCopy13916(t *testing.T, ctx context.Context, conn driver.Conn, orgID string, stored itemCopy13916) {
	t.Helper()
	batch, err := conn.PrepareBatch(ctx, `INSERT INTO work_items (
		repo_id, work_item_id, provider, title, type, status, project_key, project_id, created_at, started_at,
		completed_at, closed_at, labels, story_points, org_id, last_synced)`)
	if err != nil {
		t.Fatal(err)
	}
	started := stored.created.Add(time.Hour)
	if err := batch.Append(
		stored.repo, stored.id, stored.provider, "Item "+stored.id, "issue", stored.status, stored.projectKey, stored.projectID,
		stored.created, &started, stored.completed, stored.closed, []string{"quality"}, nil, orgID, stored.synced,
	); err != nil {
		t.Fatal(err)
	}
	if err := batch.Send(); err != nil {
		t.Fatal(err)
	}
}

func exec13916(t *testing.T, ctx context.Context, conn driver.Conn, statement string) {
	t.Helper()
	if err := conn.Exec(ctx, statement); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

// flipCopyBeforeSecondCopiesRead13916 runs flip once, just before the second read of the item copies in one compute
// (keepCycleTimesOfCurrentCopies; the first is keepCurrentCopiesOfDay): a sync that lands between the two reads.
type flipCopyBeforeSecondCopiesRead13916 struct {
	driver.Conn
	reads int
	flip  func()
}

func (conn *flipCopyBeforeSecondCopiesRead13916) Query(ctx context.Context, query string, args ...any) (driver.Rows, error) {
	if query == workItemCopiesReadSQL {
		conn.reads++
		if conn.reads == 2 && conn.flip != nil {
			flip := conn.flip
			conn.flip = nil
			flip()
		}
	}
	return conn.Conn.Query(ctx, query, args...)
}

const cycleLive13916SQL = `
SELECT provider, work_item_id,
  argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
  argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
FROM work_item_cycle_times
WHERE org_id = ?
GROUP BY provider, work_item_id
HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d`

// formShape13916 is FORM-13916-2 P1 (shape) and K1 (day total against the day's live cycle items) for one item.
// live is false when the item has no live cycle row.
type formShape13916 struct {
	live                 bool
	day, scope, team     string
	shape                string
	dailyNewer           uint8
	orgCompleted         uint64
	dayTotal, dayLiveNum uint64
}

func (shape formShape13916) k1() string {
	if shape.dayTotal >= shape.dayLiveNum {
		return "ge"
	}
	return "lt"
}

func (shape formShape13916) prodShape() bool {
	return shape.live && shape.shape == "C_never_counted" && shape.dailyNewer == 1 && shape.orgCompleted == 0 && shape.k1() == "ge"
}

func readFormShape13916(t *testing.T, ctx context.Context, conn driver.Conn, orgID, workItemID string) formShape13916 {
	t.Helper()
	rows, err := conn.Query(ctx, `
SELECT toString(c.d), toString(c.sc), toString(c.tm),
  multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted'),
  toUInt8(g.dly_at > c.cyc_at), toUInt64(g.ic), toUInt64(dt.total_n), toUInt64(dl.live_n)
FROM (`+cycleLive13916SQL+`) AS c
LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE org_id = ? AND row_view = 'org'
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
LEFT JOIN (SELECT provider, d, count() AS live_n FROM (`+cycleLive13916SQL+`) GROUP BY provider, d) AS dl
  ON dl.provider = c.provider AND dl.d = c.d
LEFT JOIN (
  SELECT provider, day, sum(ic) AS total_n FROM (
    SELECT provider, day, work_scope_id, team_id, argMax(items_completed, computed_at) AS ic
    FROM work_item_metrics_daily
    WHERE org_id = ? AND row_view = 'org'
    GROUP BY provider, day, work_scope_id, team_id
  ) GROUP BY provider, day
) AS dt ON dt.provider = c.provider AND dt.day = c.d
WHERE c.work_item_id = ?`, orgID, orgID, orgID, orgID, workItemID)
	if err != nil {
		t.Fatalf("FORM shape read: %v", err)
	}
	defer rows.Close()
	var shape formShape13916
	for rows.Next() {
		if shape.live {
			t.Fatal("FORM shape read: more than one row for the item")
		}
		shape.live = true
		if err := rows.Scan(&shape.day, &shape.scope, &shape.team, &shape.shape, &shape.dailyNewer,
			&shape.orgCompleted, &shape.dayTotal, &shape.dayLiveNum); err != nil {
			t.Fatalf("FORM shape scan: %v", err)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("FORM shape rows: %v", err)
	}
	return shape
}

// C-1. The cycle row of a day stays live after the item's current copy stops completing on that day under that key.
// The org daily table is merged first (OPTIMIZE FINAL): prod reads days from 2026-01 and 2026-04, whose older daily
// versions are merged away, so FORM max_ic only sees the newest version (C and D read the same after a merge).
// RED: today the stale completed row stays live. Each FAIL line names the FORM shape and K1 the mechanism ends in and
// whether that is the prod shape (C, daily newer, completed 0, K1 ge).
func TestCycleRowOfADayTheCurrentCopyNoLongerCompletesIsRetired(t *testing.T) {
	day := time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC)
	created := day.AddDate(0, 0, -2)
	doneAt := day.Add(10 * time.Hour)
	movedLater := day.AddDate(0, 0, 3).Add(10 * time.Hour)
	movedEarlier := day.AddDate(0, 0, -1).Add(10 * time.Hour)
	repoA := uuid.MustParse("13916000-0000-4000-8000-00000000000a")
	cases := []struct {
		name, provider, item, scopeKey string
		// partition lists the repositories of the compute; second stores the copy that changes the item, before the
		// recompute (race false) or between the two copy reads of the recompute (race true).
		partition []uuid.UUID
		second    func(base time.Time) itemCopy13916
		race      bool
	}{
		{
			// The Projects v2 board copy (repo_id uuid.Nil, scope ghprojv2:...) completes on a later day (closedAt =
			// last close; the REST copy keeps the first close).
			name: "github_board_copy_completes_later", provider: "github", item: "gh:acme/api#13916", scopeKey: "repo-a",
			partition: []uuid.UUID{repoA, uuid.Nil},
			second: func(base time.Time) itemCopy13916 {
				return itemCopy13916{repo: uuid.Nil, provider: "github", id: "gh:acme/api#13916", status: "done",
					projectID: "ghprojv2:p13916", created: created, completed: &movedLater, closed: &movedLater, synced: base.Add(2 * time.Hour)}
			},
		},
		{
			// One copy whose completed_at moves to an earlier day that is not computed again.
			name: "single_copy_completion_moves_earlier", provider: "linear", item: "linear:ENG-13916", scopeKey: "lin-a",
			partition: []uuid.UUID{repoA},
			second: func(base time.Time) itemCopy13916 {
				return itemCopy13916{repo: repoA, provider: "linear", id: "linear:ENG-13916", status: "done",
					projectKey: "lin-a", created: created, completed: &movedEarlier, closed: &movedEarlier, synced: base.Add(2 * time.Hour)}
			},
		},
		{
			// The board copy completes on the same day under another scope and is current when the day is read; the
			// REST copy is synced again between the two copy reads of the recompute, so the item counts under the
			// board key and its cycle row is not written.
			name: "github_copy_flips_between_reads", provider: "github", item: "gh:acme/api#13916", scopeKey: "repo-a",
			partition: []uuid.UUID{repoA, uuid.Nil},
			second: func(base time.Time) itemCopy13916 {
				return itemCopy13916{repo: uuid.Nil, provider: "github", id: "gh:acme/api#13916", status: "done",
					projectID: "ghprojv2:p13916", created: created, completed: &doneAt, closed: &doneAt, synced: base.Add(2 * time.Hour)}
			},
			race: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
			orgID := "org-13916-c-" + uuid.NewString()
			base := time.Now().UTC().Truncate(time.Second).Add(-24 * time.Hour)
			first := itemCopy13916{repo: repoA, provider: tc.provider, id: tc.item, status: "done", projectKey: tc.scopeKey,
				created: created, completed: &doneAt, closed: &doneAt, synced: base}
			storeCopy13916(t, ctx, conn, orgID, first)
			// An open item created on the day keeps the org key (day, scopeKey, unassigned) written on every compute.
			storeCopy13916(t, ctx, conn, orgID, itemCopy13916{repo: repoA, provider: tc.provider, id: tc.item + "-anchor",
				status: "in_progress", projectKey: tc.scopeKey, created: day.Add(time.Hour), synced: base})
			computeWorkItemDay(t, ctx, executorAt(t, conn, base.Add(time.Hour)), orgID, day, tc.partition...)
			if before := readFormShape13916(t, ctx, conn, orgID, tc.item); !before.live || before.shape != "counted" {
				t.Fatalf("after the first compute: FORM shape %+v, want a live cycle row that is counted", before)
			}

			var recompute driver.Conn = conn
			var flipper *flipCopyBeforeSecondCopiesRead13916
			if tc.race {
				storeCopy13916(t, ctx, conn, orgID, tc.second(base))
				resynced := first
				resynced.synced = base.Add(150 * time.Minute)
				flipper = &flipCopyBeforeSecondCopiesRead13916{Conn: conn, flip: func() { storeCopy13916(t, ctx, conn, orgID, resynced) }}
				recompute = flipper
			} else {
				storeCopy13916(t, ctx, conn, orgID, tc.second(base))
			}
			computeWorkItemDay(t, ctx, executorAt(t, recompute, base.Add(3*time.Hour)), orgID, day, tc.partition...)
			if flipper != nil && flipper.reads < 2 {
				t.Fatalf("the recompute read the item copies %d time(s), want 2 (the flip never ran)", flipper.reads)
			}
			exec13916(t, ctx, conn, `OPTIMIZE TABLE work_item_metrics_daily FINAL`)

			shape := readFormShape13916(t, ctx, conn, orgID, tc.item)
			if shape.live && shape.orgCompleted == 0 {
				verdict := "NOT the prod shape"
				if shape.prodShape() {
					verdict = "PROD SHAPE (C, daily newer, completed 0, K1 ge)"
				}
				t.Errorf("CHAOS-13916 C-1 %s: live completed cycle row (day %s scope %q team %q) under a newest org row of 0: "+
					"FORM shape=%s K1=%s daily_newer=%d day_total=%d day_live=%d => %s",
					tc.name, shape.day, shape.scope, shape.team, shape.shape, shape.k1(), shape.dailyNewer,
					shape.dayTotal, shape.dayLiveNum, verdict)
			}
		})
	}
}

// formL1Counts13916 is FORM-13916-2 L1 over one row source.
func formL1Counts13916(t *testing.T, ctx context.Context, conn driver.Conn, source string, args ...any) (terminal, completedNull, dayMismatch, stampLater uint64) {
	t.Helper()
	if err := conn.QueryRow(ctx, `
SELECT toUInt64(count()), toUInt64(countIf(ca IS NULL)),
  toUInt64(countIf(ca IS NOT NULL AND toDate(ca, 'UTC') != d)), toUInt64(countIf(ca IS NOT NULL AND toDate(ca, 'UTC') > d))
FROM (
  SELECT provider, work_item_id, argMax(day, computed_at) AS d, argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca
  FROM `+source+` AS r
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled')
)`, args...).Scan(&terminal, &completedNull, &dayMismatch, &stampLater); err != nil {
		t.Fatalf("FORM L1 read: %v", err)
	}
	return terminal, completedNull, dayMismatch, stampLater
}

const cycleColumns13916 = `provider, work_item_id, day, status, completed_at, computed_at`

// C-2 PIN (FORM read artifact). A github board copy in a Done column with an open issue: status done, completed_at
// NULL. The retraction row keeps status done with no completed_at; FORM argMax(completed_at, computed_at) skips the
// NULL and reads the old stamp while the parts are not merged, so the FORM calls the item live on its old day, and
// after a recompute of that day its org row of 0 makes shape C with K1 lt. FINAL and argMax(tuple(...)) read NULL.
func TestFormArgMaxReadsARetractedGithubItemAsLive(t *testing.T) {
	ctx := context.Background()
	conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
	exec13916(t, ctx, conn, `SYSTEM STOP MERGES work_item_cycle_times`)
	orgID := "org-13916-c2-" + uuid.NewString()
	repoA := uuid.MustParse("13916000-0000-4000-8000-00000000000b")
	day := time.Date(2026, 3, 12, 0, 0, 0, 0, time.UTC)
	created := day.AddDate(0, 0, -2)
	doneAt := day.Add(10 * time.Hour)
	base := time.Now().UTC().Truncate(time.Second).Add(-24 * time.Hour)
	item := "gh:acme/api#13917"
	storeCopy13916(t, ctx, conn, orgID, itemCopy13916{repo: repoA, provider: "github", id: item, status: "done",
		projectKey: "repo-b", created: created, completed: &doneAt, closed: &doneAt, synced: base})
	storeCopy13916(t, ctx, conn, orgID, itemCopy13916{repo: repoA, provider: "github", id: item + "-anchor",
		status: "in_progress", projectKey: "repo-b", created: day.Add(time.Hour), synced: base})
	computeWorkItemDay(t, ctx, executorAt(t, conn, base.Add(time.Hour)), orgID, day, repoA)
	storeCopy13916(t, ctx, conn, orgID, itemCopy13916{repo: repoA, provider: "github", id: item, status: "done",
		projectKey: "repo-b", created: created, synced: base.Add(2 * time.Hour)})
	computeWorkItemDay(t, ctx, executorAt(t, conn, base.Add(3*time.Hour)), orgID, day.AddDate(0, 0, 1), repoA)
	computeWorkItemDay(t, ctx, executorAt(t, conn, base.Add(4*time.Hour)), orgID, day, repoA)

	var finalStatus string
	var finalCompleted *time.Time
	if err := conn.QueryRow(ctx, `SELECT status, completed_at FROM work_item_cycle_times FINAL WHERE org_id = ? AND work_item_id = ?`,
		orgID, item).Scan(&finalStatus, &finalCompleted); err != nil {
		t.Fatal(err)
	}
	if finalStatus != "done" || finalCompleted != nil {
		t.Fatalf("FINAL cycle row: status %q completed_at %v, want done and NULL (the retraction)", finalStatus, finalCompleted)
	}
	var argMaxCompleted, tupleCompleted *time.Time
	if err := conn.QueryRow(ctx, `
SELECT argMax(completed_at, computed_at), tupleElement(argMax(tuple(completed_at), computed_at), 1)
FROM work_item_cycle_times WHERE org_id = ? AND work_item_id = ?`, orgID, item).Scan(&argMaxCompleted, &tupleCompleted); err != nil {
		t.Fatal(err)
	}
	if argMaxCompleted == nil || !argMaxCompleted.Equal(doneAt) || tupleCompleted != nil {
		t.Fatalf("unmerged argMax(completed_at)=%v argMax(tuple(completed_at)).1=%v, want %s and NULL", argMaxCompleted, tupleCompleted, doneAt)
	}
	exec13916(t, ctx, conn, `OPTIMIZE TABLE work_item_metrics_daily FINAL`)
	shape := readFormShape13916(t, ctx, conn, orgID, item)
	if !shape.live || shape.shape != "C_never_counted" || shape.dailyNewer != 1 || shape.orgCompleted != 0 || shape.k1() != "lt" {
		t.Fatalf("FORM shape of the retracted item: %+v (K1 %s), want live, C_never_counted, daily newer, completed 0, K1 lt", shape, shape.k1())
	}
}

// L1 completed_null PIN. Linear clears completedAt on the move to Canceled. The retraction row keeps the terminal
// status canceled with no completed_at; no org daily row counts the item.
func TestCanceledLinearRetractionKeepsTerminalStatusWithNoCompletedAt(t *testing.T) {
	ctx := context.Background()
	conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
	orgID := "org-13916-l1a-" + uuid.NewString()
	repoL := uuid.MustParse("13916000-0000-4000-8000-00000000000c")
	day := time.Date(2026, 3, 16, 0, 0, 0, 0, time.UTC)
	created := day.AddDate(0, 0, -2)
	doneAt := day.Add(10 * time.Hour)
	canceledAt := day.AddDate(0, 0, 2).Add(10 * time.Hour)
	base := time.Now().UTC().Truncate(time.Second).Add(-24 * time.Hour)
	item := "linear:ENG-13918"
	storeCopy13916(t, ctx, conn, orgID, itemCopy13916{repo: repoL, provider: "linear", id: item, status: "done",
		projectKey: "lin-c", created: created, completed: &doneAt, closed: &doneAt, synced: base})
	storeCopy13916(t, ctx, conn, orgID, itemCopy13916{repo: repoL, provider: "linear", id: item + "-anchor",
		status: "in_progress", projectKey: "lin-c", created: day.Add(time.Hour), synced: base})
	computeWorkItemDay(t, ctx, executorAt(t, conn, base.Add(time.Hour)), orgID, day, repoL)
	storeCopy13916(t, ctx, conn, orgID, itemCopy13916{repo: repoL, provider: "linear", id: item, status: "canceled",
		projectKey: "lin-c", created: created, closed: &canceledAt, synced: base.Add(2 * time.Hour)})
	computeWorkItemDay(t, ctx, executorAt(t, conn, base.Add(3*time.Hour)), orgID, day.AddDate(0, 0, 2), repoL)
	computeWorkItemDay(t, ctx, executorAt(t, conn, base.Add(4*time.Hour)), orgID, day, repoL)

	var status string
	var completed *time.Time
	if err := conn.QueryRow(ctx, `SELECT status, completed_at FROM work_item_cycle_times FINAL WHERE org_id = ? AND work_item_id = ?`,
		orgID, item).Scan(&status, &completed); err != nil {
		t.Fatal(err)
	}
	if status != "canceled" || completed != nil {
		t.Fatalf("FINAL cycle row: status %q completed_at %v, want canceled and NULL", status, completed)
	}
	terminal, completedNull, mismatch, later := formL1Counts13916(t, ctx, conn,
		`(SELECT `+cycleColumns13916+` FROM work_item_cycle_times FINAL WHERE org_id = ?)`, orgID)
	if terminal != 1 || completedNull != 1 || mismatch != 0 || later != 0 {
		t.Fatalf("FORM L1 over FINAL: terminal=%d completed_null=%d day_mismatch=%d stamp_later=%d, want 1 1 0 0", terminal, completedNull, mismatch, later)
	}
	var served uint64
	if err := conn.QueryRow(ctx, `
SELECT toUInt64(sum(ic)) FROM (
  SELECT argMax(items_completed, computed_at) AS ic FROM work_item_metrics_daily
  WHERE org_id = ? AND row_view = 'org' GROUP BY provider, day, work_scope_id, team_id)`, orgID).Scan(&served); err != nil {
		t.Fatal(err)
	}
	if served != 0 {
		t.Fatalf("org daily rows count %d completions of the canceled item, want 0", served)
	}
}

// L1 day_mismatch PIN (FORM read artifact). A Linear item done in March, canceled, done in April, canceled: rows
// X (done), X-null, Y (done), Y-null, in two month partitions. With April merged and March not, FORM argMax(day) is
// April and argMax(completed_at) skips the NULLs and reads the March stamp: day_mismatch with the stamp before the
// day. Fully merged: completed_null. Unmerged: the April stamp, read as live. The merge states are read as FINAL per
// month (merges stopped), not left to the background merge.
func TestFormL1DayMismatchFromRetractionsAcrossMonths(t *testing.T) {
	ctx := context.Background()
	conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
	exec13916(t, ctx, conn, `SYSTEM STOP MERGES work_item_cycle_times`)
	orgID := "org-13916-l1b-" + uuid.NewString()
	repoL := uuid.MustParse("13916000-0000-4000-8000-00000000000d")
	march := time.Date(2026, 3, 30, 0, 0, 0, 0, time.UTC)
	april := time.Date(2026, 4, 2, 0, 0, 0, 0, time.UTC)
	created := march.AddDate(0, 0, -2)
	doneMarch, doneApril := march.Add(10*time.Hour), april.Add(10*time.Hour)
	cancelMarch, cancelApril := march.AddDate(0, 0, 1).Add(10*time.Hour), april.AddDate(0, 0, 1).Add(10*time.Hour)
	base := time.Now().UTC().Truncate(time.Second).Add(-24 * time.Hour)
	item := "linear:ENG-13919"
	steps := []struct {
		status            string
		completed, closed *time.Time
		day               time.Time
	}{
		{"done", &doneMarch, &doneMarch, march},
		{"canceled", nil, &cancelMarch, march.AddDate(0, 0, 1)},
		{"done", &doneApril, &doneApril, april},
		{"canceled", nil, &cancelApril, april.AddDate(0, 0, 1)},
	}
	for index, step := range steps {
		at := base.Add(time.Duration(2*index) * time.Hour)
		storeCopy13916(t, ctx, conn, orgID, itemCopy13916{repo: repoL, provider: "linear", id: item, status: step.status,
			projectKey: "lin-d", created: created, completed: step.completed, closed: step.closed, synced: at})
		computeWorkItemDay(t, ctx, executorAt(t, conn, at.Add(time.Hour)), orgID, step.day, repoL)
	}
	var rows uint64
	if err := conn.QueryRow(ctx, `SELECT toUInt64(count()) FROM work_item_cycle_times WHERE org_id = ? AND work_item_id = ?`,
		orgID, item).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 4 {
		t.Fatalf("unmerged cycle rows of the item: %d, want 4 (March done, March retraction, April done, April retraction)", rows)
	}
	for _, read := range []struct {
		name                                        string
		source                                      string
		args                                        []any
		terminal, completedNull, mismatch, laterDay uint64
	}{
		{"april_merged_march_not", `(SELECT ` + cycleColumns13916 + ` FROM work_item_cycle_times FINAL WHERE org_id = ? AND toYYYYMM(day) = 202604
  UNION ALL SELECT ` + cycleColumns13916 + ` FROM work_item_cycle_times WHERE org_id = ? AND toYYYYMM(day) = 202603)`,
			[]any{orgID, orgID}, 1, 0, 1, 0},
		{"fully_merged", `(SELECT ` + cycleColumns13916 + ` FROM work_item_cycle_times FINAL WHERE org_id = ?)`, []any{orgID}, 1, 1, 0, 0},
		{"unmerged", `(SELECT ` + cycleColumns13916 + ` FROM work_item_cycle_times WHERE org_id = ?)`, []any{orgID}, 1, 0, 0, 0},
	} {
		terminal, completedNull, mismatch, later := formL1Counts13916(t, ctx, conn, read.source, read.args...)
		if terminal != read.terminal || completedNull != read.completedNull || mismatch != read.mismatch || later != read.laterDay {
			t.Errorf("FORM L1 %s: terminal=%d completed_null=%d day_mismatch=%d stamp_later=%d, want %d %d %d %d",
				read.name, terminal, completedNull, mismatch, later, read.terminal, read.completedNull, read.mismatch, read.laterDay)
		}
	}
}
