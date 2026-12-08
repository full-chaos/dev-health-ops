package daily

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/querybound"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/workitemmetrics"
)

// The end of a run settles the per-item rows that hold the team of the item as a snapshot field
// (work_item_cycle_times, work_item_blocked_durations_daily) from the compute it settles the daily rows from. A
// partition whose read was older than another partition's attribution write can store such a row last under the old
// team, while the end of the run stores the daily rows under the new team. It writes a row only when the stored newest
// row of the item for the day differs in a written column, and strictly newer than every stored row of the item, so a
// second end of a run with no change writes nothing.

type settleItemKey struct{ provider, workItemID string }

func settleItemIDs[T any](rows []T, id func(T) string) []string {
	seen := make(map[string]struct{}, len(rows))
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		if _, duplicate := seen[id(row)]; !duplicate {
			seen[id(row)] = struct{}{}
			ids = append(ids, id(row))
		}
	}
	sort.Strings(ids)
	return ids
}

// storedCycleRow is the newest stored cycle row of an item for one day, in the columns WriteWorkItemCycleTimes writes.
type storedCycleRow struct {
	workScopeID, itemType, status string
	teamID, teamName, assignee    *string
	createdAt                     time.Time
	startedAt, completedAt        *time.Time
	cycleTimeHours, leadTimeHours *float64
}

// storedCycleRowsSQL reads every stored version of the listed items. Its arguments are the organization and the ids.
const storedCycleRowsSQL = `
SELECT provider, work_item_id, day, computed_at, work_scope_id, type, status, team_id, team_name, assignee,
       created_at, started_at, completed_at, cycle_time_hours, lead_time_hours
FROM work_item_cycle_times
WHERE org_id = ? AND work_item_id IN ?`

// settleRunCycleRows writes the computed cycle rows that differ from the stored newest row of their item and day.
func settleRunCycleRows(
	ctx context.Context, conn staleKeyConn, organizationID string, rows []workitemmetrics.CycleTimeRecord, version time.Time,
) (int, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	type dayKey struct {
		item settleItemKey
		day  string
	}
	// newestOfDay holds the rows of the newest computed_at of an item and day: two rows of one version (a tie, which
	// one a reader serves is not fixed) are both compared.
	type newestOfDay struct {
		at   time.Time
		rows []storedCycleRow
	}
	stored := make(map[dayKey]*newestOfDay)
	newest := make(map[settleItemKey]time.Time)
	ids := settleItemIDs(rows, func(row workitemmetrics.CycleTimeRecord) string { return row.WorkItemID })
	for _, chunk := range querybound.ChunkStringsByRenderedBytes(ids, maxWorkItemScopeFilterBytes) {
		result, err := conn.Query(ctx, storedCycleRowsSQL, organizationID, chunk)
		if err != nil {
			return 0, fmt.Errorf("read the stored cycle rows of the run's items: %w", err)
		}
		for result.Next() {
			var (
				item    settleItemKey
				day, at time.Time
				row     storedCycleRow
			)
			if err := result.Scan(&item.provider, &item.workItemID, &day, &at, &row.workScopeID, &row.itemType, &row.status,
				&row.teamID, &row.teamName, &row.assignee, &row.createdAt, &row.startedAt, &row.completedAt,
				&row.cycleTimeHours, &row.leadTimeHours); err != nil {
				result.Close()
				return 0, fmt.Errorf("scan a stored cycle row: %w", err)
			}
			key := dayKey{item, day.UTC().Format(time.DateOnly)}
			switch current := stored[key]; {
			case current == nil || at.After(current.at):
				stored[key] = &newestOfDay{at: at, rows: []storedCycleRow{row}}
			case at.Equal(current.at):
				current.rows = append(current.rows, row)
			}
			if at.After(newest[item]) {
				newest[item] = at
			}
		}
		err = result.Err()
		result.Close()
		if err != nil {
			return 0, fmt.Errorf("read the stored cycle rows of the run's items: %w", err)
		}
	}
	at := version.UTC().Truncate(time.Second)
	changed := make([]workitemmetrics.CycleTimeRecord, 0)
	for _, row := range rows {
		item := settleItemKey{row.Provider, row.WorkItemID}
		if current := stored[dayKey{item, workitemmetrics.UTCDay(row.Day).Format(time.DateOnly)}]; current != nil {
			same := true
			for _, storedRow := range current.rows {
				same = same && sameCycleRow(storedRow, row)
			}
			if same {
				continue
			}
		}
		changed = append(changed, row)
		if previous := newest[item].UTC().Truncate(time.Second); !at.After(previous) {
			at = previous.Add(time.Second)
		}
	}
	return WriteWorkItemCycleTimes(ctx, conn, organizationID, changed, at)
}

// sameCycleRow compares at the precision of the table: its time columns hold whole seconds.
func sameCycleRow(stored storedCycleRow, computed workitemmetrics.CycleTimeRecord) bool {
	teamID, teamName := computed.TeamID, computed.TeamName
	return stored.workScopeID == computed.WorkScopeID && stored.itemType == computed.Type && stored.status == computed.Status &&
		settleSameString(stored.teamID, &teamID) && settleSameString(stored.teamName, &teamName) && settleSameString(stored.assignee, computed.Assignee) &&
		stored.createdAt.Equal(computed.CreatedAt.UTC().Truncate(time.Second)) &&
		settleSameSecond(stored.startedAt, computed.StartedAt) && settleSameSecond(stored.completedAt, computed.CompletedAt) &&
		settleSameFloat(stored.cycleTimeHours, computed.CycleTimeHours) && settleSameFloat(stored.leadTimeHours, computed.LeadTimeHours)
}

func settleSameString(a, b *string) bool {
	return (a == nil) == (b == nil) && (a == nil || *a == *b)
}

func settleSameSecond(stored, computed *time.Time) bool {
	return (stored == nil) == (computed == nil) && (stored == nil || stored.Equal(computed.UTC().Truncate(time.Second)))
}

func settleSameFloat(a, b *float64) bool {
	return (a == nil) == (b == nil) && (a == nil || *a == *b)
}

// storedBlockedRowsSQL reads every stored version of the listed items of one day. Its arguments are the
// organization, the day and the ids.
const storedBlockedRowsSQL = `
SELECT provider, work_item_id, computed_at, work_scope_id, team_id, team_name, duration_hours
FROM work_item_blocked_durations_daily
WHERE org_id = ? AND day = ? AND work_item_id IN ?`

// settleRunBlockedRows writes the computed blocked rows of the day that differ from the stored newest row of their
// item. computed_at has millisecond precision.
func settleRunBlockedRows(
	ctx context.Context, conn staleKeyConn, organizationID string, day time.Time, rows []workItemBlockedDurationDailyRow,
	version time.Time,
) (int, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	dayValue := time.Date(day.UTC().Year(), day.UTC().Month(), day.UTC().Day(), 0, 0, 0, 0, time.UTC)
	type newestOfItem struct {
		at   time.Time
		rows []workItemBlockedDurationDailyRow
	}
	stored := make(map[settleItemKey]*newestOfItem)
	ids := settleItemIDs(rows, func(row workItemBlockedDurationDailyRow) string { return row.WorkItemID })
	for _, chunk := range querybound.ChunkStringsByRenderedBytes(ids, maxWorkItemScopeFilterBytes) {
		result, err := conn.Query(ctx, storedBlockedRowsSQL, organizationID, dayValue, chunk)
		if err != nil {
			return 0, fmt.Errorf("read the stored blocked rows of the run's items: %w", err)
		}
		for result.Next() {
			var (
				row workItemBlockedDurationDailyRow
				at  time.Time
			)
			if err := result.Scan(&row.Provider, &row.WorkItemID, &at, &row.WorkScopeID, &row.TeamID, &row.TeamName,
				&row.DurationHours); err != nil {
				result.Close()
				return 0, fmt.Errorf("scan a stored blocked row: %w", err)
			}
			key := settleItemKey{row.Provider, row.WorkItemID}
			switch current := stored[key]; {
			case current == nil || at.After(current.at):
				stored[key] = &newestOfItem{at: at, rows: []workItemBlockedDurationDailyRow{row}}
			case at.Equal(current.at):
				current.rows = append(current.rows, row)
			}
		}
		err = result.Err()
		result.Close()
		if err != nil {
			return 0, fmt.Errorf("read the stored blocked rows of the run's items: %w", err)
		}
	}
	at := version.UTC().Truncate(time.Millisecond)
	changed := make([]workItemBlockedDurationDailyRow, 0)
	for _, row := range rows {
		current := stored[settleItemKey{row.Provider, row.WorkItemID}]
		if current != nil {
			same := true
			for _, storedRow := range current.rows {
				same = same && storedRow == row
			}
			if same {
				continue
			}
			if previous := current.at.UTC().Truncate(time.Millisecond); !at.After(previous) {
				at = previous.Add(time.Millisecond)
			}
		}
		changed = append(changed, row)
	}
	return WriteWorkItemBlockedDurationsDaily(ctx, conn, organizationID, day, changed, at)
}
