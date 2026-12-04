package report

import (
	"fmt"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
)

// The WIP age percentiles are charted over the items in progress at the end of each bucket's window, each item once
// (chris 12-03, CHAOS-14841), never as the mean of the stored per-day percentiles (a mean of medians is not a median).
//   - The window of a bucket is its days inside the chart range, up to the UTC day of the chart run; a chart that is no
//     time series is one window. wipAgeWindowEnds holds the last day of each window; the window end is that day + 1.
//   - An item is in the pool when its current copy (the newest last_synced, on a tie the lower repository id, as the
//     cycle pool) is in progress at the window end by the writer's rule (workitemmetrics.ComputeDailyTriplet,
//     wipEndOfDay, and the day predicate of daily.LoadWorkItemMetricsWorkItems): created and started before the end,
//     and not finished before it. A done or canceled item finishes at the earlier of completed_at and closed_at; a
//     canceled item with neither, or a done item with no completed_at, is in progress on no day.
//   - The sample is the window end minus started_at, in hours.
//
// The teams of a sample are the cycle pool's (workitem_pooled.go), with the window's last day as the day of the sample.
// Copies and attributions are read when the chart runs: the chart is what the writer would compute for that day now.
const workItemWIPAgeSample = "work_item_wip_age_hours"

// wipAgeWindowEnds is the body of the statement's wip_window_ends: the last day of each bucket (%s, the bucket of day),
// from the range start (or the org's first started_at, when later) to the range end, capped at the run day.
const wipAgeWindowEnds = `
    SELECT max(day) AS window_end
    FROM (
        SELECT addDays(first_day, day_offset) AS day
        FROM (
            SELECT greatest({start_date:Date}, ifNull((
                       SELECT toDate(min(started_at)) FROM work_items WHERE org_id = {org_id:String}), {start_date:Date})) AS first_day,
                   least(addDays({end_date:Date}, -1), {as_of_day:Date}) AS last_day
        )
        ARRAY JOIN range(toUInt32(greatest(dateDiff('day', first_day, last_day) + 1, 0))) AS day_offset
    )
    GROUP BY %s
`

// workItemWIPCandidateIDs bounds every read of the pool: the items with a copy started before the range end.
const workItemWIPCandidateIDs = `SELECT work_item_id FROM work_items
              WHERE org_id = {org_id:String} AND started_at IS NOT NULL
                AND started_at < toDateTime64({end_date:Date}, 3, 'UTC')`

// workItemWIPOwnerRows are the primary and co-owner rows of every copy of the candidate items, at the newest
// computed_at of each (repository, item), as workItemOwnerRows: they only fill owner_team_ids.
const workItemWIPOwnerRows = `(
        SELECT repo_id, work_item_id, provider, trimBoth(toString(team_id)) AS team_id, is_primary
        FROM work_item_team_attributions FINAL
        WHERE org_id = {org_id:String} AND is_primary IN (1, 2)
          AND team_id IS NOT NULL AND team_id != ''
          AND (repo_id, work_item_id, computed_at) IN (
              SELECT repo_id, work_item_id, max(computed_at)
              FROM work_item_team_attributions
              WHERE org_id = {org_id:String} AND work_item_id IN (` + workItemWIPCandidateIDs + `)
              GROUP BY repo_id, work_item_id)
    )`

const workItemWIPEnd = "toDateTime64(window_end.window_end + 1, 3, 'UTC')"

const workItemWIPAgeSource = `(
    SELECT any(wip.day) AS day, any(wip.age_hours) AS ` + workItemWIPAgeSample + `,
           arrayDistinct(arrayConcat(
               [if(ifNull(primary_team, '') = '', 'unassigned', ifNull(primary_team, ''))],
               groupArrayIf(ifNull(owner_row.team_id, ''), ifNull(
                   owner_row.team_id NOT IN ('', 'unassigned') AND owner_row.provider = wip.provider
                   AND copy_row.created_at < toDateTime64(wip.day + 1, 3, 'UTC')
                   AND (copy_row.status != 'done' OR copy_row.completed_at >= toDateTime64(wip.day, 3, 'UTC')), 0)))
           ) AS ` + workItemOwnerTeams + `,
           anyIf(owner_row.team_id, ifNull(owner_row.repo_id = wip.repo_id AND owner_row.is_primary = 1, 0)) AS primary_team
    FROM (
        SELECT window_end.window_end AS day, item_row.provider AS provider, item_row.work_item_id AS work_item_id,
               item_row.repo_id AS repo_id,
               dateDiff('millisecond', item_row.started_at, ` + workItemWIPEnd + `) / 3600000 AS age_hours
        FROM wip_window_ends AS window_end
        CROSS JOIN (
            SELECT provider, work_item_id, repo_id, status, created_at, started_at, completed_at, closed_at
            FROM work_items FINAL
            WHERE org_id = {org_id:String} AND work_item_id IN (` + workItemWIPCandidateIDs + `)
            ORDER BY last_synced DESC, toString(repo_id) ASC
            LIMIT 1 BY provider, work_item_id
        ) AS item_row
        WHERE item_row.started_at IS NOT NULL
          AND item_row.created_at < ` + workItemWIPEnd + `
          AND item_row.started_at < ` + workItemWIPEnd + `
          AND (item_row.status NOT IN ('done', 'canceled') OR ifNull(
              least(ifNull(item_row.completed_at, item_row.closed_at), ifNull(item_row.closed_at, item_row.completed_at)) >= ` + workItemWIPEnd + `
              AND (item_row.status != 'done' OR item_row.completed_at IS NOT NULL), 0))
    ) AS wip
    LEFT JOIN (
        SELECT repo_id, work_item_id, created_at, status, completed_at
        FROM work_items FINAL
        WHERE org_id = {org_id:String} AND work_item_id IN (` + workItemWIPCandidateIDs + `)
    ) AS copy_row ON copy_row.work_item_id = wip.work_item_id
    LEFT JOIN ` + workItemWIPOwnerRows + ` AS owner_row ON owner_row.repo_id = copy_row.repo_id AND owner_row.work_item_id = copy_row.work_item_id
    GROUP BY wip.day, wip.provider, wip.work_item_id
) AS pooled_wip_items`

const (
	workItemWIPAgeP50 = "if(count(" + workItemWIPAgeSample + ") = 0, NULL, quantileExactInclusive(0.5)(" + workItemWIPAgeSample + "))"
	workItemWIPAgeP90 = "if(count(" + workItemWIPAgeSample + ") = 0, NULL, quantileExactInclusive(0.9)(" + workItemWIPAgeSample + "))"
)

// bindAsOfDay binds the UTC day of the chart run: no window ends after it.
func bindAsOfDay(asOf time.Time) []any {
	return []any{clickhouse.Named("as_of_day", asOf.UTC().Format(time.DateOnly))}
}

// wipAgeWindowEndsClause is the WITH clause of the window ends of a WIP age chart.
func wipAgeWindowEndsClause(bucket string) string {
	return "WITH wip_window_ends AS (" + fmt.Sprintf(wipAgeWindowEnds, bucket) + ")\n"
}
