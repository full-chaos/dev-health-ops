//go:build integration

package daily

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
)

// CHAOS-13916: one compute of the work_item family must write its cycle rows from the same copy snapshot as its
// daily rows. The FORM-13916-2 read (both tables without FINAL, argMax by computed_at) is readFormShape13916, with the
// org prefix replaced by the test org.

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

// flipCopyDuringCompute13916 runs flip once, at the second read of the item copies in one compute or at the first
// insert into work_item_cycle_times, whichever comes first: a sync that lands after the compute read the copies and
// before it wrote its cycle rows.
type flipCopyDuringCompute13916 struct {
	driver.Conn
	copyReads int
	flip      func()
}

func (conn *flipCopyDuringCompute13916) runFlip() {
	if conn.flip != nil {
		flip := conn.flip
		conn.flip = nil
		flip()
	}
}

func (conn *flipCopyDuringCompute13916) Query(ctx context.Context, query string, args ...any) (driver.Rows, error) {
	if query == workItemCopiesReadSQL {
		conn.copyReads++
		if conn.copyReads == 2 {
			conn.runFlip()
		}
	}
	return conn.Conn.Query(ctx, query, args...)
}

func (conn *flipCopyDuringCompute13916) PrepareBatch(
	ctx context.Context, query string, opts ...driver.PrepareBatchOption,
) (driver.Batch, error) {
	if strings.Contains(query, "INSERT INTO work_item_cycle_times") {
		conn.runFlip()
	}
	return conn.Conn.PrepareBatch(ctx, query, opts...)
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

// An item has two copies that complete on the same day under two work scopes: copy A (repository A, scope A) and
// copy B (scope B). Copy B is current when the day is read; copy A is synced again while the compute runs. The org
// daily rows count the item under scope B, so its cycle row must be written under scope B too, not left under scope A
// from the earlier compute (FORM shape C: a live cycle row under a newer org row of 0, K1 ge, run 47166025116).
// github stores two copies today: the repository copy and the Projects v2 board copy (repo_id uuid.Nil, scope
// ghprojv2:...). jira and linear store one copy (repo_id uuid.Nil); gitlab stores an issue under its project. The read
// path is provider-agnostic, so every provider runs with two stored copies.
// The org daily table is merged first (OPTIMIZE FINAL), as the prod days are; C and D read the same after a merge.
func TestCycleRowOfADayTheCurrentCopyNoLongerCompletesIsRetired(t *testing.T) {
	day := time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC)
	created := day.AddDate(0, 0, -2)
	doneAt := day.Add(10 * time.Hour)
	repoA := uuid.MustParse("13916000-0000-4000-8000-00000000000a")
	repoB := uuid.MustParse("13916000-0000-4000-8000-0000000000b0")
	cases := []struct {
		name, provider, item, scopeB string
		repoB                        uuid.UUID
	}{
		{"github_copy_flips_between_reads", "github", "gh:acme/api#13916", "ghprojv2:p13916", uuid.Nil},
		{"gitlab_copy_flips_between_reads", "gitlab", "gitlab:acme/api#13916", "proj-b-13916", repoB},
		{"jira_copy_flips_between_reads", "jira", "jira:OPS-13916", "proj-b-13916", repoB},
		{"linear_copy_flips_between_reads", "linear", "linear:ENG-13916", "proj-b-13916", repoB},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
			orgID := "org-13916-c-" + uuid.NewString()
			base := time.Now().UTC().Truncate(time.Second).Add(-24 * time.Hour)
			partition := []uuid.UUID{repoA, tc.repoB}
			copyA := itemCopy13916{repo: repoA, provider: tc.provider, id: tc.item, status: "done", projectKey: "repo-a",
				created: created, completed: &doneAt, closed: &doneAt, synced: base}
			storeCopy13916(t, ctx, conn, orgID, copyA)
			// An open item created on the day keeps the org key (day, repo-a, unassigned) written on every compute.
			storeCopy13916(t, ctx, conn, orgID, itemCopy13916{repo: repoA, provider: tc.provider, id: tc.item + "-anchor",
				status: "in_progress", projectKey: "repo-a", created: day.Add(time.Hour), synced: base})
			computeWorkItemDay(t, ctx, executorAt(t, conn, base.Add(time.Hour)), orgID, day, partition...)
			if before := readFormShape13916(t, ctx, conn, orgID, tc.item); !before.live || before.shape != "counted" || before.scope != "repo-a" {
				t.Fatalf("after the first compute: FORM shape %+v, want a live cycle row under repo-a that is counted", before)
			}

			storeCopy13916(t, ctx, conn, orgID, itemCopy13916{repo: tc.repoB, provider: tc.provider, id: tc.item, status: "done",
				projectID: tc.scopeB, created: created, completed: &doneAt, closed: &doneAt, synced: base.Add(2 * time.Hour)})
			resynced := copyA
			resynced.synced = base.Add(150 * time.Minute)
			flipper := &flipCopyDuringCompute13916{Conn: conn, flip: func() { storeCopy13916(t, ctx, conn, orgID, resynced) }}
			computeWorkItemDay(t, ctx, executorAt(t, flipper, base.Add(3*time.Hour)), orgID, day, partition...)
			if flipper.flip != nil {
				t.Fatal("the recompute neither read the copies twice nor inserted a cycle row: the sync never landed")
			}
			exec13916(t, ctx, conn, `OPTIMIZE TABLE work_item_metrics_daily FINAL`)

			shape := readFormShape13916(t, ctx, conn, orgID, tc.item)
			if !shape.live || shape.shape != "counted" || shape.scope != tc.scopeB {
				t.Errorf("CHAOS-13916 %s: FORM shape=%s K1=%s live=%v (cycle day %s scope %q team %q) daily_newer=%d org_completed=%d "+
					"day_total=%d day_live=%d; want a live cycle row under %q that is counted (the daily rows' key)",
					tc.name, shape.shape, shape.k1(), shape.live, shape.day, shape.scope, shape.team, shape.dailyNewer,
					shape.orgCompleted, shape.dayTotal, shape.dayLiveNum, tc.scopeB)
			}
		})
	}
}
