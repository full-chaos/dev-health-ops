package daily

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/querybound"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/workitemmetrics"
)

// settleRunCycleRows stores the cycle rows of the end of a run, from the compute the end of the run writes the
// work_item_metrics_daily rows from, strictly newer than every stored cycle row of their items. A cycle row holds the
// work scope and team of the daily row that counts the item; a partition whose read was older than another
// partition's attribution write can store the item's cycle row last under the old team, and the end of the run then
// stores that key with no count. computed_at has whole-second precision.
func settleRunCycleRows(
	ctx context.Context, conn staleKeyConn, organizationID string, rows []workitemmetrics.CycleTimeRecord, version time.Time,
) (int, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	seen := make(map[string]struct{}, len(rows))
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		if _, duplicate := seen[row.WorkItemID]; !duplicate {
			seen[row.WorkItemID] = struct{}{}
			ids = append(ids, row.WorkItemID)
		}
	}
	sort.Strings(ids)
	at := version.UTC().Truncate(time.Second)
	for _, chunk := range querybound.ChunkStringsByRenderedBytes(ids, maxWorkItemScopeFilterBytes) {
		var newest time.Time
		if err := scanOne(ctx, conn, `SELECT max(computed_at) FROM work_item_cycle_times WHERE org_id = ? AND work_item_id IN ?`,
			[]any{organizationID, chunk}, &newest); err != nil {
			return 0, fmt.Errorf("read the newest cycle row of the run's items: %w", err)
		}
		if stored := newest.UTC().Truncate(time.Second); !at.After(stored) {
			at = stored.Add(time.Second)
		}
	}
	return WriteWorkItemCycleTimes(ctx, conn, organizationID, rows, at)
}

// scanOne reads the one row of a one-value query.
func scanOne(ctx context.Context, conn staleKeyConn, query string, args []any, into any) error {
	rows, err := conn.Query(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return err
		}
		return fmt.Errorf("no row")
	}
	if err := rows.Scan(into); err != nil {
		return err
	}
	return rows.Err()
}

// settleRunBlockedRows is settleRunCycleRows for work_item_blocked_durations_daily, whose row holds the team of the
// item as a snapshot field: the end of a run stores the blocked rows of the compute it writes the
// work_item_state_durations_daily rows from, strictly newer than every stored blocked row of their items for the day.
// computed_at has millisecond precision.
func settleRunBlockedRows(
	ctx context.Context, conn staleKeyConn, organizationID string, day time.Time, rows []workItemBlockedDurationDailyRow,
	version time.Time,
) (int, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	seen := make(map[string]struct{}, len(rows))
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		if _, duplicate := seen[row.WorkItemID]; !duplicate {
			seen[row.WorkItemID] = struct{}{}
			ids = append(ids, row.WorkItemID)
		}
	}
	sort.Strings(ids)
	dayValue := time.Date(day.UTC().Year(), day.UTC().Month(), day.UTC().Day(), 0, 0, 0, 0, time.UTC)
	at := version.UTC().Truncate(time.Millisecond)
	for _, chunk := range querybound.ChunkStringsByRenderedBytes(ids, maxWorkItemScopeFilterBytes) {
		var newest time.Time
		if err := scanOne(ctx, conn, `SELECT max(computed_at) FROM work_item_blocked_durations_daily
WHERE org_id = ? AND day = ? AND work_item_id IN ?`, []any{organizationID, dayValue, chunk}, &newest); err != nil {
			return 0, fmt.Errorf("read the newest blocked row of the run's items: %w", err)
		}
		if stored := newest.UTC().Truncate(time.Millisecond); !at.After(stored) {
			at = stored.Add(time.Millisecond)
		}
	}
	return WriteWorkItemBlockedDurationsDaily(ctx, conn, organizationID, day, rows, at)
}
