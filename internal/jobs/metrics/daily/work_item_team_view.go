package daily

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/querybound"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/workitemmetrics"
)

// workItemTeamOwnerSource is the teams of every live copy of the listed items
// (the array ids): the primary and co-owner rows (section 0.4d) of the newest
// computed_at of each (repository, item), for the copies that pass the liveness
// rule of the org winner read (workItemOrgWinnerReadSQL: work_items FINAL and the
// day's predicate), so a copy that does not compete for the org view adds no
// team. The caller groups by (provider, item, team).
const workItemTeamOwnerSource = `
SELECT provider, work_item_id, team_id, team_name
FROM work_item_team_attributions FINAL
WHERE org_id = ? AND is_primary IN (1, 2)
  AND team_id IS NOT NULL AND team_id != ''
  AND has(ids, work_item_id)
  AND (repo_id, work_item_id, computed_at) IN (
      SELECT repo_id, work_item_id, max(computed_at)
      FROM work_item_team_attributions
      WHERE org_id = ? AND has(ids, work_item_id)
        AND (repo_id, work_item_id) IN (
          SELECT repo_id, work_item_id FROM work_items FINAL
          WHERE org_id = ? AND has(ids, work_item_id)
            AND created_at < ?
            AND (status != 'done' OR completed_at >= ?))
      GROUP BY repo_id, work_item_id)`

// loadWorkItemTeamOwners reads the teams that own a live copy of each item of
// the day [start, end), by item id. The id list is in the statement text, so the
// read is done once per chunk of the list (package querybound).
func loadWorkItemTeamOwners(
	ctx context.Context, conn repositoryRows, organizationID string, items []workItemMetricsRow, start, end time.Time,
) (map[string][]workitemmetrics.TeamOwner, error) {
	seen := make(map[string]struct{}, len(items))
	ids := make([]string, 0, len(items))
	for _, item := range items {
		if _, duplicate := seen[item.WorkItemID]; !duplicate {
			seen[item.WorkItemID] = struct{}{}
			ids = append(ids, item.WorkItemID)
		}
	}
	sort.Strings(ids)
	byIdentity := map[workItemIdentity][]workitemmetrics.TeamOwner{}
	for _, chunk := range querybound.ChunkStringsByRenderedBytes(ids, maxWorkItemScopeFilterBytes) {
		rows, err := conn.Query(ctx, `
WITH ? AS ids
SELECT s.provider, s.work_item_id, toString(s.team_id), max(ifNull(s.team_name, ''))
FROM (`+workItemTeamOwnerSource+`) AS s
GROUP BY s.provider, s.work_item_id, toString(s.team_id)`,
			chunk, organizationID, organizationID, organizationID, end.UTC(), start.UTC())
		if err != nil {
			return nil, fmt.Errorf("load work item team owners: %w", err)
		}
		for rows.Next() {
			var (
				identity workItemIdentity
				owner    workitemmetrics.TeamOwner
			)
			if err := rows.Scan(&identity.provider, &identity.workItemID, &owner.TeamID, &owner.TeamName); err != nil {
				rows.Close()
				return nil, fmt.Errorf("scan work item team owner: %w", err)
			}
			byIdentity[identity] = append(byIdentity[identity], owner)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, fmt.Errorf("iterate work item team owners: %w", err)
		}
	}
	owners := make(map[string][]workitemmetrics.TeamOwner, len(items))
	for _, item := range items {
		owners[item.WorkItemID] = byIdentity[workItemIdentity{item.Provider, item.WorkItemID}]
	}
	return owners, nil
}

// teamTripletFromWorkItemRows is the compute of the team view: the org set fanned
// out to every team that owns an item (workitemmetrics.FanOutToOwningTeams).
func teamTripletFromWorkItemRows(
	day time.Time, items []workItemMetricsRow, transitions []workItemStateTransition,
	attributions map[string]workItemPrimaryAttribution, owners map[string][]workitemmetrics.TeamOwner,
) workitemmetrics.Triplet {
	rows, teams := workitemmetrics.FanOutToOwningTeams(storedItemsOfRows(items), primaryAttributionsOf(attributions), owners)
	return workitemmetrics.ComputeStoredItemsDay(day, rows, workItemMetricsTransitions(transitions), teams)
}

// teamSetTripletFromWorkItemRows is the compute of the team-set view: the org set keyed
// by the set of the teams that own each item (workitemmetrics.KeyByOwningTeamSet).
func teamSetTripletFromWorkItemRows(
	day time.Time, items []workItemMetricsRow, transitions []workItemStateTransition,
	attributions map[string]workItemPrimaryAttribution, owners map[string][]workitemmetrics.TeamOwner,
) workitemmetrics.Triplet {
	rows, sets := workitemmetrics.KeyByOwningTeamSet(storedItemsOfRows(items), primaryAttributionsOf(attributions), owners)
	return workitemmetrics.ComputeStoredItemsDay(day, rows, workItemMetricsTransitions(transitions), sets)
}

// computeWorkItemStateTeamRows is the state-duration compute of the team view:
// the org set of read fanned out to every team that owns an item
// (workitemmetrics.FanOutToOwningTeams). A team row holds the full hours of
// each item its team owns; an item is not split between its teams.
func computeWorkItemStateTeamRows(
	scope workItemPartitionScope, read workItemScopeRead, owners map[string][]workitemmetrics.TeamOwner,
	computedAt time.Time, blocked map[string][]workitemmetrics.BlockedInterval,
) []workItemStateDailyRow {
	fanned, teams := workitemmetrics.FanOutToOwningTeams(storedItemsOfRows(read.Items), primaryAttributionsOf(read.Attributions), owners)
	byIdentity := make(map[workItemIdentity]workItemStateWorkItem, len(read.Items))
	for _, row := range read.Items {
		byIdentity[workItemIdentity{row.Provider, row.WorkItemID}] = row.workItemStateWorkItem
	}
	items := make([]workItemStateWorkItem, 0, len(fanned))
	for _, copied := range fanned {
		item := byIdentity[workItemIdentity{copied.Provider, copied.WorkItemID}]
		item.attributionScope = copied.Scope
		items = append(items, item)
	}
	attributions := make(map[string]workItemPrimaryAttribution, len(teams))
	for key, team := range teams {
		attributions[key] = workItemPrimaryAttribution{TeamID: team.TeamID, TeamName: team.TeamName}
	}
	rows, _, _ := computeWorkItemStateDurationRowsForRepo(
		scope.day, scope.start, scope.end, items, read.Transitions, attributions, computedAt, blocked,
	)
	return rows
}
