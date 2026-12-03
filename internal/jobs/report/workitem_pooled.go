package report

// The work item cycle and lead time percentiles are charted over the window's completed items, never as the mean of the
// stored per-day percentiles of work_item_metrics_daily (a mean of medians is not a median). The pool is the newest
// work_item_cycle_times row of each item (the daily writer's completion row, workitemmetrics.ComputeDailyTriplet) whose
// day is in the window, kept only when the item's current copy in work_items is completed inside that row's UTC day:
//   - the current copy is the org winner of the writer (workitemmetrics.NewerItemVersion): the newest last_synced, on a
//     tie the lower repository id as text, over every stored copy of the item;
//   - completed is the writer's completion rule (workItemCopy.completed in daily/work_item_cycle_retract.go): a terminal
//     status (workitemmetrics.terminalStatuses: done, canceled) and completed_at set;
//   - inside the row's day is the half-open UTC day [day, day + 1) of the stored completed_at.
//
// So a reopened item, or an item whose completion moved to another day, is no sample of a day the writer has not
// recomputed yet: the chart can differ from the stored day row until the next daily run.
// The cycle sample is the row's cycle_time_hours (NULL, no sample, for an item with no start time), the lead sample its
// lead_time_hours. A percentile is linear between the closest ranks (workitemmetrics.Percentile).
// The pool keys no team (the stored team of a cycle row is the primary team only, CHAOS-13917): a chart with a team
// filter or a team group keeps the stored team rows (withoutOrgOnlyPool).
const workItemPooledTable = "work_item_metrics_daily"

const (
	workItemCycleSample = "work_item_cycle_hours"
	workItemLeadSample  = "work_item_lead_hours"
)

var workItemCompletionsSource = `(
    SELECT cycle_row.org_id AS org_id, cycle_row.day AS day,
           cycle_row.cycle_time_hours AS ` + workItemCycleSample + `,
           cycle_row.lead_time_hours AS ` + workItemLeadSample + `
    FROM (
        SELECT *
        FROM work_item_cycle_times
        WHERE org_id = {org_id:String}
        ORDER BY computed_at DESC, cityHash64(tuple(*)) DESC
        LIMIT 1 BY org_id, provider, work_item_id
    ) AS cycle_row
    INNER JOIN (
        SELECT provider, work_item_id, status, completed_at
        FROM work_items FINAL
        WHERE org_id = {org_id:String}
          AND (provider, work_item_id) IN (
              SELECT provider, work_item_id FROM work_item_cycle_times
              WHERE org_id = {org_id:String} AND day >= {start_date:Date} AND day < {end_date:Date})
        ORDER BY last_synced DESC, toString(repo_id) ASC
        LIMIT 1 BY provider, work_item_id
    ) AS item_row ON item_row.provider = cycle_row.provider AND item_row.work_item_id = cycle_row.work_item_id
    WHERE cycle_row.completed_at IS NOT NULL
      AND cycle_row.day >= {start_date:Date} AND cycle_row.day < {end_date:Date}
      AND item_row.status IN ('done', 'canceled')
      AND item_row.completed_at >= toDateTime64(cycle_row.day, 3, 'UTC')
      AND item_row.completed_at < toDateTime64(cycle_row.day + 1, 3, 'UTC')
) AS pooled_work_items`

const (
	workItemCycleP50 = "if(count(" + workItemCycleSample + ") = 0, NULL, quantileExactInclusive(0.5)(" + workItemCycleSample + "))"
	workItemCycleP90 = "if(count(" + workItemCycleSample + ") = 0, NULL, quantileExactInclusive(0.9)(" + workItemCycleSample + "))"
	workItemLeadP50  = "if(count(" + workItemLeadSample + ") = 0, NULL, quantileExactInclusive(0.5)(" + workItemLeadSample + "))"
	workItemLeadP90  = "if(count(" + workItemLeadSample + ") = 0, NULL, quantileExactInclusive(0.9)(" + workItemLeadSample + "))"
)

// withoutOrgOnlyPool returns the definition of a chart with a team filter or a team group of an org-only pooled metric
// with its stored definition: such a chart reads the stored team rows, as it did before the pool.
func withoutOrgOnlyPool(spec ChartSpec, definition metricDefinition) metricDefinition {
	if definition.pooled != nil && definition.pooled.orgOnly && (len(spec.FilterTeams) > 0 || spec.GroupBy == "team") {
		definition.pooled = nil
	}
	return definition
}
