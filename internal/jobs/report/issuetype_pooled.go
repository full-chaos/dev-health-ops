package report

import "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse/liverow"

// lead_p50_hours of issue_type_metrics_daily is charted as the upper median over the window's completed work item
// copies of each bucket, never as the mean of the stored per-day medians (a mean of medians is not a median). The
// samples are the writer's (daily.WorkItemIssueTypeExecutor, workitemengine.ComputeIssueTypeMetricsDaily):
//   - every stored copy of an item (work_items FINAL, one row per repository and item), not the org winner: the writer
//     reads each repository's items, so an item stored under two repositories is a sample of each;
//   - completed on a UTC day: a terminal status (done, canceled) and completed_at inside the day (CompletedOnDay);
//   - the lead sample is completed_at minus created_at in hours, only when created_at is after the epoch and the lead is
//     positive (hasCreationTime, lead > 0);
//   - the repository is the copy's (the nil repository is NULL), the team the copy's primary team (its is_primary = 1
//     attribution at the newest computed_at, "unassigned" when it has none): the stored team_id, with no co-owner;
//   - only on a (repository, day) whose newest stored rows hold a live key (liverow), so a repository-day the writer
//     never computed has no sample.
//
// The median is the writer's: the sorted samples at index floor(n / 2), the higher of the two middle samples of an even
// count (quantileExactHigh(0.5)). The copies are read at the chart run: a copy that changed after the daily job computed
// its day can make the chart differ from the stored row until the next daily run.
const issueTypeLeadSample = "issue_type_lead_hours"

// issueTypePrimaryTeams is the primary team of each copy completed in the window, at the newest computed_at of each
// (repository, item), the writer's LoadWorkItemPrimaryTeamAttributions.
const issueTypePrimaryTeams = `(
        SELECT repo_id, work_item_id, any(ifNull(team_id, '')) AS team_id
        FROM work_item_team_attributions FINAL
        WHERE org_id = {org_id:String} AND is_primary = 1
          AND (repo_id, work_item_id, computed_at) IN (
              SELECT repo_id, work_item_id, max(computed_at)
              FROM work_item_team_attributions
              WHERE org_id = {org_id:String} AND work_item_id IN (
                  SELECT work_item_id FROM work_items
                  WHERE org_id = {org_id:String}
                    AND completed_at >= toDateTime64({start_date:Date}, 3, 'UTC')
                    AND completed_at < toDateTime64({end_date:Date}, 3, 'UTC'))
              GROUP BY repo_id, work_item_id)
        GROUP BY repo_id, work_item_id
    )`

// issueTypeLiveRepoDays are the (repository, day) keys of the window whose newest stored row of some key is live.
var issueTypeLiveRepoDays = `SELECT ifNull(toString(repo_id), ''), day
        FROM (
            SELECT * FROM issue_type_metrics_daily
            WHERE org_id = {org_id:String} AND day >= {start_date:Date} AND day < {end_date:Date}
            ORDER BY computed_at DESC, cityHash64(tuple(*)) DESC
            LIMIT 1 BY org_id, repo_id, day, provider, team_id, issue_type_norm
        ) AS issue_type_metrics_daily
        WHERE ` + liverow.Predicate("issue_type_metrics_daily", "")

var issueTypeLeadSource = `(
    SELECT copy_row.org_id AS org_id, copy_row.repo_id AS repo_id, copy_row.day AS day,
           [if(trimBoth(ifNull(primary_row.team_id, '')) = '', 'unassigned', trimBoth(ifNull(primary_row.team_id, '')))] AS ` + workItemOwnerTeams + `,
           copy_row.lead_hours AS ` + issueTypeLeadSample + `
    FROM (
        SELECT org_id, nullIf(repo_id, toUUID('00000000-0000-0000-0000-000000000000')) AS repo_id,
               repo_id AS stored_repo_id, work_item_id, toDate(completed_at, 'UTC') AS day,
               if(created_at > toDateTime64(0, 3, 'UTC') AND completed_at > created_at,
                  dateDiff('millisecond', created_at, completed_at) / 3600000, NULL) AS lead_hours
        FROM work_items FINAL
        WHERE org_id = {org_id:String}
          AND status IN ('done', 'canceled')
          AND completed_at >= toDateTime64({start_date:Date}, 3, 'UTC')
          AND completed_at < toDateTime64({end_date:Date}, 3, 'UTC')
    ) AS copy_row
    LEFT JOIN ` + issueTypePrimaryTeams + ` AS primary_row
        ON primary_row.repo_id = copy_row.stored_repo_id AND primary_row.work_item_id = copy_row.work_item_id
    WHERE (ifNull(toString(copy_row.repo_id), ''), copy_row.day) IN (` + issueTypeLiveRepoDays + `)
) AS pooled_issue_type_items`

const issueTypeLeadUpperMedian = "if(count(" + issueTypeLeadSample + ") = 0, NULL, quantileExactInclusive(0.5)(" + issueTypeLeadSample + "))"
