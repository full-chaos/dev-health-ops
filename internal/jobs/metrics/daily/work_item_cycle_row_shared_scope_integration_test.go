//go:build integration

package daily

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
)

// The cycle row of a completed item and the daily row that counts it, after two
// partitions of one run that share a work scope, through the real executors and
// the real end of the run, for each provider of the matrix.
//
// A work_item_cycle_times row holds the work scope and the team of the item, the
// key of the daily row that counts it. After the run ended, the newest cycle row
// of the item must sit at a key whose newest org row counts the item, under the
// team that owns the item's project on the day, whatever the order of the two
// partitions.
//
// Arm two_copies: the item has a copy in each partition's repository, the
// current one in api; the partitions run one after the other, in both orders.
//
// Arm attribution_read: the owner of the project is corrected between two runs
// of the day. Partition B (repository web, which holds the item) runs whole
// inside partition A's work_item family, after A read the scope and before A
// wrote: A read the old owner's attribution of B's item. B's clock is behind,
// equal to or ahead of A's.

var (
	cycleKeyDay     = time.Date(2026, 8, 24, 0, 0, 0, 0, time.UTC)
	cycleKeyRepoAPI = uuid.MustParse("00000000-0000-4000-8000-0000000148a1")
	cycleKeyRepoWeb = uuid.MustParse("00000000-0000-4000-8000-0000000148a2")
)

const (
	cycleKeyProject  = "board-1"
	cycleKeyTeamOne  = "team-one"
	cycleKeyTeamTwo  = "team-two"
	cycleKeyProjects = "PRJ"
)

func seedCycleKeyItem(
	t *testing.T, ctx context.Context, conn driver.Conn, org, provider string, repo uuid.UUID, id, status string,
	completedAt *time.Time, synced time.Time,
) {
	t.Helper()
	day := cycleKeyDay
	started := day.Add(-24 * time.Hour)
	if err := conn.Exec(ctx, `INSERT INTO work_items (
    repo_id, work_item_id, provider, type, status, project_id, project_key,
    created_at, started_at, completed_at, story_points, org_id, last_synced)
    VALUES (?, ?, ?, 'story', ?, ?, ?, ?, ?, ?, 2, ?, ?)`,
		repo, id, provider, status, cycleKeyProject, cycleKeyProjects, day.Add(-48*time.Hour), started, completedAt,
		org, synced); err != nil {
		t.Fatalf("insert work item %s in %s: %v", id, repo, err)
	}
	transitions := [][3]any{{"todo", "in_progress", started}}
	if completedAt != nil {
		transitions = append(transitions, [3]any{"in_progress", "done", *completedAt})
	}
	for _, transition := range transitions {
		if err := conn.Exec(ctx, `INSERT INTO work_item_transitions
    (repo_id, work_item_id, occurred_at, provider, from_status, to_status, from_status_raw, to_status_raw, actor, org_id, last_synced)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?)`,
			repo, id, transition[2], provider, transition[0], transition[1], transition[0], transition[1], org, synced); err != nil {
			t.Fatalf("insert transition of %s: %v", id, err)
		}
	}
}

// cycleKeyOf is the work scope and team of the newest cycle row of the item.
func cycleKeyOf(t *testing.T, ctx context.Context, conn driver.Conn, org, provider, id string) (scope, team string) {
	t.Helper()
	if err := conn.QueryRow(ctx, `SELECT toString(work_scope_id), ifNull(team_id, '')
FROM work_item_cycle_times FINAL
WHERE org_id = ? AND provider = ? AND work_item_id = ? AND completed_at IS NOT NULL`,
		org, provider, id).Scan(&scope, &team); err != nil {
		t.Fatalf("read the cycle row of %s: %v", id, err)
	}
	return scope, team
}

// orgCompletedAt is items_completed of the newest org row of the key, or -1 when
// the key has no org row.
func orgCompletedAt(t *testing.T, ctx context.Context, conn driver.Conn, org, provider, scope, team string) int64 {
	t.Helper()
	rows, err := conn.Query(ctx, `SELECT toInt64(items_completed)
FROM work_item_metrics_daily FINAL
WHERE org_id = ? AND day = ? AND provider = ? AND work_scope_id = ? AND team_id = ? AND row_view IN ('', 'org')`,
		org, cycleKeyDay, provider, scope, team)
	if err != nil {
		t.Fatalf("read the org row of (%s, %s): %v", scope, team, err)
	}
	defer rows.Close()
	completed := int64(-1)
	for rows.Next() {
		var value int64
		if err := rows.Scan(&value); err != nil {
			t.Fatal(err)
		}
		if completed < 0 {
			completed = 0
		}
		completed += value
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return completed
}

// orgCompletedOfTeam is items_completed of the newest org rows of the day under a team.
func orgCompletedOfTeam(t *testing.T, ctx context.Context, conn driver.Conn, org, provider, team string) int64 {
	t.Helper()
	var completed int64
	if err := conn.QueryRow(ctx, `SELECT toInt64(sum(items_completed))
FROM work_item_metrics_daily FINAL
WHERE org_id = ? AND day = ? AND provider = ? AND team_id = ? AND row_view IN ('', 'org')`,
		org, cycleKeyDay, provider, team).Scan(&completed); err != nil {
		t.Fatalf("read the org rows of team %s: %v", team, err)
	}
	return completed
}

// assertCycleRowCounted is the state the run must reach.
func assertCycleRowCounted(t *testing.T, ctx context.Context, conn driver.Conn, org, provider, id, wantTeam string) {
	t.Helper()
	scope, team := cycleKeyOf(t, ctx, conn, org, provider, id)
	completed := orgCompletedAt(t, ctx, conn, org, provider, scope, team)
	if team != wantTeam || completed < 1 {
		t.Errorf("the newest cycle row of %s sits at (%q, %q), where the newest org row counts %d completed item(s); "+
			"want team %q and a count >= 1 (the item reads as completed but not counted)",
			id, scope, team, completed, wantTeam)
	}
}

func runCycleKeyPartition(t *testing.T, ctx context.Context, conn driver.Conn, run Run, repo uuid.UUID, clock time.Time) {
	t.Helper()
	for _, family := range sharedScopeFamilies {
		runSharedScopeFamily(t, ctx, conn, family, run, repo, clock)
	}
}

var cycleKeyProviders = []string{"github", "gitlab", "jira", "linear"}

func TestTheCycleRowOfAnItemSitsAtAKeyThatCountsItAfterTwoPartitions(t *testing.T) {
	ctx := context.Background()
	conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
	day := cycleKeyDay
	began := day.AddDate(0, 0, -30)
	done := day.Add(10 * time.Hour)
	repos := []RepositoryID{RepositoryID(cycleKeyRepoAPI.String()), RepositoryID(cycleKeyRepoWeb.String())}
	orgIndex := 0
	nextOrg := func() string {
		orgIndex++
		return fmt.Sprintf("00000000-0000-4000-8000-000014890%03d", orgIndex)
	}

	for _, provider := range cycleKeyProviders {
		id := provider + ":ITEM-1"
		t.Run("two_copies/"+provider, func(t *testing.T) {
			for _, order := range []struct {
				name        string
				first, last uuid.UUID
			}{{"api_then_web", cycleKeyRepoAPI, cycleKeyRepoWeb}, {"web_then_api", cycleKeyRepoWeb, cycleKeyRepoAPI}} {
				t.Run(order.name, func(t *testing.T) {
					org := nextOrg()
					seedItemDayOwnershipOf(t, ctx, conn, "project", org, provider, cycleKeyProject, cycleKeyTeamOne, began, nil, began)
					seedCycleKeyItem(t, ctx, conn, org, provider, cycleKeyRepoWeb, id, "done", &done, day.Add(11*time.Hour))
					seedCycleKeyItem(t, ctx, conn, org, provider, cycleKeyRepoAPI, id, "done", &done, day.Add(12*time.Hour))
					clock := day.Add(30 * time.Hour)
					run := Run{ID: uuid.NewString(), OrganizationID: org, TargetDay: day, FullOrg: true, DiscoveredRepoIDs: repos}
					runCycleKeyPartition(t, ctx, conn, run, order.first, clock)
					runCycleKeyPartition(t, ctx, conn, run, order.last, clock.Add(time.Second))
					endStaleKeyRun(t, ctx, conn, run, clock.Add(time.Minute))
					assertCycleRowCounted(t, ctx, conn, org, provider, id, cycleKeyTeamOne)
					if completed := orgCompletedOfTeam(t, ctx, conn, org, provider, cycleKeyTeamOne); completed != 1 {
						t.Errorf("items_completed of %s on the day = %d, want 1: one item, two copies", cycleKeyTeamOne, completed)
					}
				})
			}
		})

		t.Run("attribution_read/"+provider, func(t *testing.T) {
			for _, testCase := range []struct {
				name string
				// skew is B's clock against A's.
				skew time.Duration
			}{
				{"A_writes_last_B_one_second_behind", -time.Second},
				{"A_writes_last_same_second", 0},
				{"B_writes_last_one_second_ahead", time.Second},
			} {
				t.Run(testCase.name, func(t *testing.T) {
					org := nextOrg()
					seedItemDayOwnershipOf(t, ctx, conn, "project", org, provider, cycleKeyProject, cycleKeyTeamOne, began, nil, began)
					seedCycleKeyItem(t, ctx, conn, org, provider, cycleKeyRepoAPI, provider+":OPEN-1", "in_progress", nil, day.Add(12*time.Hour))
					seedCycleKeyItem(t, ctx, conn, org, provider, cycleKeyRepoWeb, id, "done", &done, day.Add(12*time.Hour))

					history := day.Add(30 * time.Hour)
					first := Run{ID: uuid.NewString(), OrganizationID: org, TargetDay: day, FullOrg: true, DiscoveredRepoIDs: repos}
					runCycleKeyPartition(t, ctx, conn, first, cycleKeyRepoAPI, history)
					runCycleKeyPartition(t, ctx, conn, first, cycleKeyRepoWeb, history)
					endStaleKeyRun(t, ctx, conn, first, history.Add(time.Minute))
					if scope, team := cycleKeyOf(t, ctx, conn, org, provider, id); team != cycleKeyTeamOne ||
						orgCompletedAt(t, ctx, conn, org, provider, scope, team) != 1 {
						t.Fatalf("the first compute is not the case: cycle row at (%q, %q)", scope, team)
					}

					// The owner of the project on the day is corrected: team-one's
					// row gets an empty window, team-two owns the project.
					corrected := history.Add(time.Hour)
					seedItemDayOwnershipOf(t, ctx, conn, "project", org, provider, cycleKeyProject, cycleKeyTeamOne, began, &began, corrected)
					seedItemDayOwnershipOf(t, ctx, conn, "project", org, provider, cycleKeyProject, cycleKeyTeamTwo, began, nil, corrected)

					clockA := history.Add(10 * time.Hour)
					clockB := clockA.Add(testCase.skew)
					second := Run{ID: uuid.NewString(), OrganizationID: org, TargetDay: day, FullOrg: true, DiscoveredRepoIDs: repos}
					hooked := &sharedScopeHookConn{Conn: conn, beforeInsertInto: "work_item_metrics_daily", hook: func() {
						runCycleKeyPartition(t, ctx, conn, second, cycleKeyRepoWeb, clockB)
					}}
					for _, family := range sharedScopeFamilies {
						on := driver.Conn(conn)
						if family == "work_item" {
							on = hooked
						}
						runSharedScopeFamily(t, ctx, on, family, second, cycleKeyRepoAPI, clockA)
					}
					if !hooked.fired {
						t.Fatal("partition B did not run inside partition A's work_item: the case did not measure")
					}
					endStaleKeyRun(t, ctx, conn, second, clockA.Add(time.Minute))

					if completed := orgCompletedOfTeam(t, ctx, conn, org, provider, cycleKeyTeamTwo); completed != 1 {
						t.Fatalf("the recompute is not the case: items_completed of %s = %d, want 1 (the owner correction did not reach the day)",
							cycleKeyTeamTwo, completed)
					}
					assertCycleRowCounted(t, ctx, conn, org, provider, id, cycleKeyTeamTwo)
				})
			}
		})
	}
}

// The per-item blocked row (work_item_blocked_durations_daily) holds the team of
// the item as a snapshot field, like the cycle row. After the end of the run its
// newest row must hold the team that the day's work_item_state_durations_daily
// rows count the item's blocked hours under, whatever the order of the two
// partitions. Same partitions and owner correction as the attribution_read arm.
func TestTheBlockedRowOfAnItemHoldsTheTeamThatCountsItAfterTwoPartitions(t *testing.T) {
	ctx := context.Background()
	conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
	day := cycleKeyDay
	began := day.AddDate(0, 0, -30)
	linkWritten := day.Add(-15 * time.Hour)
	blockerRepo := uuid.MustParse("00000000-0000-4000-8000-0000000148a3")
	repos := []RepositoryID{RepositoryID(cycleKeyRepoAPI.String()), RepositoryID(cycleKeyRepoWeb.String())}
	orgIndex := 0
	for _, provider := range cycleKeyProviders {
		for _, testCase := range []struct {
			name string
			skew time.Duration
		}{
			{"A_writes_last_B_one_second_behind", -time.Second},
			{"A_writes_last_same_second", 0},
			{"B_writes_last_one_second_ahead", time.Second},
		} {
			t.Run(provider+"/"+testCase.name, func(t *testing.T) {
				orgIndex++
				org := fmt.Sprintf("00000000-0000-4000-8000-000014892%03d", orgIndex)
				blockedID, openID, blockerID := provider+":BLOCKED-1", provider+":OPEN-1", "linear:BLOCKER-1"
				exec := func(what, query string, args ...any) {
					t.Helper()
					if err := conn.Exec(ctx, query, args...); err != nil {
						t.Fatalf("%s: %v", what, err)
					}
				}
				item := func(repo uuid.UUID, id, itemProvider, status, project string) {
					exec("insert work item "+id, `INSERT INTO work_items (
    repo_id, work_item_id, provider, type, status, project_id, project_key, created_at, started_at, org_id, last_synced)
    VALUES (?, ?, ?, 'story', ?, ?, ?, ?, ?, ?, ?)`,
						repo, id, itemProvider, status, project, cycleKeyProjects, day, day.Add(6*time.Hour), org, linkWritten)
				}
				seedItemDayOwnershipOf(t, ctx, conn, "project", org, provider, cycleKeyProject, cycleKeyTeamOne, began, nil, began)
				item(cycleKeyRepoWeb, blockedID, provider, "in_progress", cycleKeyProject)
				item(cycleKeyRepoAPI, openID, provider, "in_progress", cycleKeyProject)
				item(blockerRepo, blockerID, "linear", "todo", "")
				for _, seeded := range []struct {
					repo uuid.UUID
					id   string
				}{{cycleKeyRepoWeb, blockedID}, {cycleKeyRepoAPI, openID}} {
					exec("insert transition", `INSERT INTO work_item_transitions
    (repo_id, work_item_id, occurred_at, provider, from_status, to_status, from_status_raw, to_status_raw, actor, org_id, last_synced)
    VALUES (?, ?, ?, ?, 'todo', 'in_progress', 'Todo', 'In Progress', '', ?, ?)`,
						seeded.repo, seeded.id, day.Add(6*time.Hour), provider, org, linkWritten)
				}
				exec("insert blocking relation", `INSERT INTO work_item_dependencies
    (source_work_item_id, target_work_item_id, relationship_type, relationship_type_raw, last_synced, org_id,
     relationship_semantics_version, relation_started_at)
    VALUES (?, ?, 'blocks', 'linear_relation:blocks', ?, ?, 'canonical-blocks.v2', ?)`,
					blockerID, blockedID, linkWritten, org, day.Add(-48*time.Hour))

				blockedTeam := func() string {
					t.Helper()
					var team string
					if err := conn.QueryRow(ctx, `SELECT toString(team_id) FROM work_item_blocked_durations_daily FINAL
WHERE org_id = ? AND day = ? AND provider = ? AND work_item_id = ? AND duration_hours > 0`,
						org, day, provider, blockedID).Scan(&team); err != nil {
						t.Fatalf("read the blocked row of %s: %v", blockedID, err)
					}
					return team
				}
				blockedHoursOf := func(team string) float64 {
					t.Helper()
					var hours float64
					if err := conn.QueryRow(ctx, `SELECT toFloat64(sum(duration_hours)) FROM work_item_state_durations_daily FINAL
WHERE org_id = ? AND day = ? AND provider = ? AND toString(team_id) = ? AND status = 'blocked' AND row_view IN ('', 'org')`,
						org, day, provider, team).Scan(&hours); err != nil {
						t.Fatalf("read the blocked hours of %s: %v", team, err)
					}
					return hours
				}

				history := day.Add(30 * time.Hour)
				first := Run{ID: uuid.NewString(), OrganizationID: org, TargetDay: day, FullOrg: true, DiscoveredRepoIDs: repos}
				runCycleKeyPartition(t, ctx, conn, first, cycleKeyRepoAPI, history)
				runCycleKeyPartition(t, ctx, conn, first, cycleKeyRepoWeb, history)
				endStaleKeyRun(t, ctx, conn, first, history.Add(time.Minute))
				if team := blockedTeam(); team != cycleKeyTeamOne || blockedHoursOf(cycleKeyTeamOne) <= 0 {
					t.Fatalf("the first compute is not the case: blocked row of team %q, blocked hours of %s = %v",
						team, cycleKeyTeamOne, blockedHoursOf(cycleKeyTeamOne))
				}

				corrected := history.Add(time.Hour)
				seedItemDayOwnershipOf(t, ctx, conn, "project", org, provider, cycleKeyProject, cycleKeyTeamOne, began, &began, corrected)
				seedItemDayOwnershipOf(t, ctx, conn, "project", org, provider, cycleKeyProject, cycleKeyTeamTwo, began, nil, corrected)

				clockA := history.Add(10 * time.Hour)
				clockB := clockA.Add(testCase.skew)
				second := Run{ID: uuid.NewString(), OrganizationID: org, TargetDay: day, FullOrg: true, DiscoveredRepoIDs: repos}
				hooked := &sharedScopeHookConn{Conn: conn, beforeInsertInto: "work_item_state_durations_daily", hook: func() {
					runCycleKeyPartition(t, ctx, conn, second, cycleKeyRepoWeb, clockB)
				}}
				for _, family := range sharedScopeFamilies {
					on := driver.Conn(conn)
					if family == "work_item_state" {
						on = hooked
					}
					runSharedScopeFamily(t, ctx, on, family, second, cycleKeyRepoAPI, clockA)
				}
				if !hooked.fired {
					t.Fatal("partition B did not run inside partition A's work_item_state: the case did not measure")
				}
				endStaleKeyRun(t, ctx, conn, second, clockA.Add(time.Minute))

				if hours := blockedHoursOf(cycleKeyTeamTwo); hours <= 0 {
					t.Fatalf("the recompute is not the case: blocked hours of %s = %v (the owner correction did not reach the day)",
						cycleKeyTeamTwo, hours)
				}
				if team := blockedTeam(); team != cycleKeyTeamTwo {
					t.Errorf("the newest blocked row of %s holds team %q, want %q: the day counts its blocked hours under %q",
						blockedID, team, cycleKeyTeamTwo, cycleKeyTeamTwo)
				}
			})
		}
	}
}

// A second end of a run, with no stored input changed, stores no new row of
// work_item_cycle_times or work_item_blocked_durations_daily: the end of a run
// writes such a row only for an item whose stored row differs from its compute.
func TestASecondRunEndWithNoChangeStoresNoNewCycleOrBlockedRow(t *testing.T) {
	ctx := context.Background()
	conn := workItemAttributionLinkedIssueMigratedClickHouse(t, ctx)
	day := cycleKeyDay
	began := day.AddDate(0, 0, -30)
	linkWritten := day.Add(-15 * time.Hour)
	done := day.Add(10 * time.Hour)
	blockerRepo := uuid.MustParse("00000000-0000-4000-8000-0000000148a3")
	repos := []RepositoryID{RepositoryID(cycleKeyRepoAPI.String()), RepositoryID(cycleKeyRepoWeb.String())}
	for index, provider := range cycleKeyProviders {
		t.Run(provider, func(t *testing.T) {
			org := fmt.Sprintf("00000000-0000-4000-8000-000014893%03d", index+1)
			exec := func(what, query string, args ...any) {
				t.Helper()
				if err := conn.Exec(ctx, query, args...); err != nil {
					t.Fatalf("%s: %v", what, err)
				}
			}
			seedItemDayOwnershipOf(t, ctx, conn, "project", org, provider, cycleKeyProject, cycleKeyTeamOne, began, nil, began)
			seedCycleKeyItem(t, ctx, conn, org, provider, cycleKeyRepoWeb, provider+":ITEM-1", "done", &done, day.Add(12*time.Hour))
			seedCycleKeyItem(t, ctx, conn, org, provider, cycleKeyRepoAPI, provider+":OPEN-1", "in_progress", nil, day.Add(12*time.Hour))
			blockedID, blockerID := provider+":BLOCKED-1", "linear:BLOCKER-1"
			for _, item := range []struct {
				repo                         uuid.UUID
				id, itemProvider, status, pj string
			}{{cycleKeyRepoWeb, blockedID, provider, "in_progress", cycleKeyProject}, {blockerRepo, blockerID, "linear", "todo", ""}} {
				exec("insert work item "+item.id, `INSERT INTO work_items (
    repo_id, work_item_id, provider, type, status, project_id, project_key, created_at, started_at, org_id, last_synced)
    VALUES (?, ?, ?, 'story', ?, ?, ?, ?, ?, ?, ?)`,
					item.repo, item.id, item.itemProvider, item.status, item.pj, cycleKeyProjects, day, day.Add(6*time.Hour), org, linkWritten)
			}
			exec("insert transition", `INSERT INTO work_item_transitions
    (repo_id, work_item_id, occurred_at, provider, from_status, to_status, from_status_raw, to_status_raw, actor, org_id, last_synced)
    VALUES (?, ?, ?, ?, 'todo', 'in_progress', 'Todo', 'In Progress', '', ?, ?)`,
				cycleKeyRepoWeb, blockedID, day.Add(6*time.Hour), provider, org, linkWritten)
			exec("insert blocking relation", `INSERT INTO work_item_dependencies
    (source_work_item_id, target_work_item_id, relationship_type, relationship_type_raw, last_synced, org_id,
     relationship_semantics_version, relation_started_at)
    VALUES (?, ?, 'blocks', 'linear_relation:blocks', ?, ?, 'canonical-blocks.v2', ?)`,
				blockerID, blockedID, linkWritten, org, day.Add(-48*time.Hour))

			stored := func() string {
				t.Helper()
				var cycles, blocked uint64
				var cycleAt, blockedAt time.Time
				if err := conn.QueryRow(ctx, `SELECT count(), max(computed_at) FROM work_item_cycle_times WHERE org_id = ?`, org).
					Scan(&cycles, &cycleAt); err != nil {
					t.Fatal(err)
				}
				if err := conn.QueryRow(ctx, `SELECT count(), max(computed_at) FROM work_item_blocked_durations_daily WHERE org_id = ?`, org).
					Scan(&blocked, &blockedAt); err != nil {
					t.Fatal(err)
				}
				if cycles == 0 || blocked == 0 {
					t.Fatalf("the run stored %d cycle row(s) and %d blocked row(s): the case did not measure", cycles, blocked)
				}
				return fmt.Sprintf("cycle rows %d newest %s, blocked rows %d newest %s",
					cycles, cycleAt.UTC().Format(time.RFC3339Nano), blocked, blockedAt.UTC().Format(time.RFC3339Nano))
			}

			clock := day.Add(30 * time.Hour)
			run := Run{ID: uuid.NewString(), OrganizationID: org, TargetDay: day, FullOrg: true, DiscoveredRepoIDs: repos}
			runCycleKeyPartition(t, ctx, conn, run, cycleKeyRepoAPI, clock)
			runCycleKeyPartition(t, ctx, conn, run, cycleKeyRepoWeb, clock)
			endStaleKeyRun(t, ctx, conn, run, clock.Add(time.Minute))
			before := stored()
			endStaleKeyRun(t, ctx, conn, run, clock.Add(2*time.Hour))
			if after := stored(); after != before {
				t.Errorf("a second end of the run with no change stored new rows:\n before %s\n after  %s", before, after)
			}
		})
	}
}
