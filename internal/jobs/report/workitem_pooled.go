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
//
// The teams of a sample are the team view's (daily.teamTripletFromWorkItemRows, workitemmetrics.FanOutToOwningTeams), not
// the stored team of the cycle row (the primary team only, CHAOS-13917): the primary team of the current copy (its
// is_primary = 1 attribution, "unassigned" when it has none) and every primary or co-owner team of each copy of the item
// that is live on the row's day (the writer's daily.workItemTeamOwnerSource: created before the day ends, and not done
// before it starts). The attributions are the newest computed_at of each (repository, item) at the chart run, not the
// ones the writer read on the day: a chart can differ from the stored team row until the next daily run. A team chart
// keeps an item when the team owns it, a chart of several teams with no team group keeps it once when any of them owns
// it (the team-set rule), and a team group puts it whole in the bucket of each team that owns it (owner_team_ids).
const workItemPooledTable = "work_item_metrics_daily"

const (
	workItemCycleSample = "work_item_cycle_hours"
	workItemLeadSample  = "work_item_lead_hours"
	workItemOwnerTeams  = "owner_team_ids"
)

// workItemWindowIDs are the items of the window's cycle rows: every read of the pool is bounded to them.
const workItemWindowIDs = `SELECT work_item_id FROM work_item_cycle_times
              WHERE org_id = {org_id:String} AND day >= {start_date:Date} AND day < {end_date:Date}`

// workItemNewestAttributions is the newest computed_at of each (repository, item) of the window, the fence of the
// writer's attribution reads (daily.loadWorkItemScopeAttributions, daily.workItemTeamOwnerSource).
const workItemNewestAttributions = `(repo_id, work_item_id, computed_at) IN (
              SELECT repo_id, work_item_id, max(computed_at)
              FROM work_item_team_attributions
              WHERE org_id = {org_id:String} AND work_item_id IN (` + workItemWindowIDs + `)
              GROUP BY repo_id, work_item_id)`

// workItemOwnerRows are the primary and co-owner rows (is_primary 1 and 2) of every copy of the window's items, at the
// newest computed_at of each (repository, item). The pool reads each item once: the rows only fill owner_team_ids.
const workItemOwnerRows = `(
        SELECT repo_id, work_item_id, provider, trimBoth(toString(team_id)) AS team_id, is_primary
        FROM work_item_team_attributions FINAL
        WHERE org_id = {org_id:String} AND is_primary IN (1, 2)
          AND team_id IS NOT NULL AND team_id != ''
          AND ` + workItemNewestAttributions + `
    )`

const workItemCompletionsSource = `(
    SELECT any(completion.org_id) AS org_id, any(completion.day) AS day,
           any(completion.cycle_hours) AS ` + workItemCycleSample + `,
           any(completion.lead_hours) AS ` + workItemLeadSample + `,
           arrayDistinct(arrayConcat(
               [if(ifNull(primary_team, '') = '', 'unassigned', ifNull(primary_team, ''))],
               groupArrayIf(ifNull(owner_row.team_id, ''), ifNull(
                   owner_row.team_id NOT IN ('', 'unassigned') AND owner_row.provider = completion.provider
                   AND copy_row.created_at < toDateTime64(completion.day + 1, 3, 'UTC')
                   AND (copy_row.status != 'done' OR copy_row.completed_at >= toDateTime64(completion.day, 3, 'UTC')), 0)))
           ) AS ` + workItemOwnerTeams + `,
           anyIf(owner_row.team_id, ifNull(owner_row.repo_id = completion.repo_id AND owner_row.is_primary = 1, 0)) AS primary_team
    FROM (
    SELECT cycle_row.org_id AS org_id, cycle_row.day AS day, cycle_row.provider AS provider,
           cycle_row.work_item_id AS work_item_id, item_row.repo_id AS repo_id,
           cycle_row.cycle_time_hours AS cycle_hours, cycle_row.lead_time_hours AS lead_hours
    FROM (
        SELECT *
        FROM work_item_cycle_times
        WHERE org_id = {org_id:String}
        ORDER BY computed_at DESC, cityHash64(tuple(*)) DESC
        LIMIT 1 BY org_id, provider, work_item_id
    ) AS cycle_row
    INNER JOIN (
        SELECT provider, work_item_id, repo_id, status, completed_at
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
    ) AS completion
    LEFT JOIN (
        SELECT repo_id, work_item_id, created_at, status, completed_at
        FROM work_items FINAL
        WHERE org_id = {org_id:String} AND work_item_id IN (` + workItemWindowIDs + `)
    ) AS copy_row ON copy_row.work_item_id = completion.work_item_id
    LEFT JOIN ` + workItemOwnerRows + ` AS owner_row
        ON owner_row.repo_id = copy_row.repo_id AND owner_row.work_item_id = copy_row.work_item_id
    GROUP BY completion.provider, completion.work_item_id
) AS pooled_work_items`

const (
	workItemCycleP50 = "if(count(" + workItemCycleSample + ") = 0, NULL, quantileExactInclusive(0.5)(" + workItemCycleSample + "))"
	workItemCycleP90 = "if(count(" + workItemCycleSample + ") = 0, NULL, quantileExactInclusive(0.9)(" + workItemCycleSample + "))"
	workItemLeadP50  = "if(count(" + workItemLeadSample + ") = 0, NULL, quantileExactInclusive(0.5)(" + workItemLeadSample + "))"
	workItemLeadP90  = "if(count(" + workItemLeadSample + ") = 0, NULL, quantileExactInclusive(0.9)(" + workItemLeadSample + "))"
)
