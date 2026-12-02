// Package linkeditems reads the work items linked to a repository's pull
// requests and computes their daily work-item metrics with the daily job's own
// compute (workitemmetrics). It is the one definition of "a repository's work"
// for the readers whose daily tables hold no item and no repository (Home,
// Quadrant).
package linkeditems

import (
	"context"
	"fmt"
	"time"

	dhclickhouse "github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/workitemmetrics"
)

// RowQuerier is the read boundary of the loader.
type RowQuerier interface {
	Query(ctx context.Context, statement string, bindings []dhclickhouse.Binding) (dhclickhouse.RowScanner, error)
}

// Subquery is the item ids linked to the repositories' pull requests.
//
// An item is its (provider, work_item_id) in every read here. The ONE place that
// matches on work_item_id alone is the link: work_graph_issue_pr carries no
// provider (key repo_id, work_item_id, pr_number), and every producer prefixes the
// id with its provider (jira:, gh:, linear:, gitlab), so the id names the item
// across providers.
const Subquery = `(SELECT work_item_id FROM work_graph_issue_pr FINAL
        WHERE org_id = {org_id:String} AND repo_id IN {link_repo_ids:Array(UUID)})`

// Version is one stored work_items row (copy) of a linked item: the item, the
// repository id of the row and its version.
type Version struct {
	Item   workitemmetrics.StoredItem
	RepoID string
	Synced time.Time
}

func (v Version) version() workitemmetrics.ItemVersion {
	return workitemmetrics.ItemVersion{Provider: v.Item.Provider, WorkItemID: v.Item.WorkItemID, RepoID: v.RepoID, LastSynced: v.Synced}
}

// Address is the address of a stored row: the item (provider and provider-local
// id) and the repository id the row is stored under.
type Address struct{ Provider, WorkItemID, RepoID string }

// Loader reads the linked items of RepoIDs that the work_item family would load
// for some day of [WindowStart, WindowEnd). Budget is the per-statement SETTINGS
// clause (bounds are the caller's).
type Loader struct {
	Client      RowQuerier
	OrgID       string
	RepoIDs     []string
	WindowStart time.Time
	WindowEnd   time.Time
	Budget      string
}

// Bindings are the bindings of every statement that embeds Subquery.
func (l Loader) Bindings() []dhclickhouse.Binding {
	return []dhclickhouse.Binding{
		{Name: "org_id", Value: l.OrgID},
		{Name: "link_repo_ids", Value: l.RepoIDs},
		{Name: "win_start", Value: l.WindowStart.Format("2006-01-02")},
		{Name: "win_end", Value: l.WindowEnd.Format("2006-01-02")},
	}
}

// Read reads the stored rows of the linked items and each row's primary team.
func (l Loader) Read(ctx context.Context) ([]Version, map[Address]workitemmetrics.PrimaryAttribution, error) {
	versions, err := l.readItems(ctx)
	if err != nil {
		return nil, nil, err
	}
	attributions, err := l.readAttributions(ctx, versions)
	if err != nil {
		return nil, nil, err
	}
	return versions, attributions, nil
}

// readItems reads every stored row (copy) of the linked items that the work_item
// family would load for some day of the window: an item with a copy that passes the
// family's predicate (created before the window ends and either not done or completed
// no earlier than its start), over the union of the days. A copy that does not pass
// the window is read too, because it can be the item's current copy (RowsByDay).
func (l Loader) readItems(ctx context.Context) ([]Version, error) {
	rows, err := l.Client.Query(ctx, `
SELECT toString(repo_id), last_synced,
       work_item_id, provider, status, project_key, project_id, native_team_key, project_name,
       created_at, completed_at, type, assignees, started_at, closed_at, story_points
FROM work_items FINAL
WHERE org_id = {org_id:String}
  AND (provider, work_item_id) IN (
      SELECT provider, work_item_id
      FROM work_items FINAL
      WHERE org_id = {org_id:String}
        AND created_at < toDateTime64({win_end:Date}, 3, 'UTC')
        AND (status != 'done' OR completed_at >= toDateTime64({win_start:Date}, 3, 'UTC'))
        AND work_item_id IN `+Subquery+`)`+l.Budget, l.Bindings())
	if err != nil {
		return nil, fmt.Errorf("linkeditems: items: %w", err)
	}
	defer rows.Close()
	var out []Version
	for rows.Next() {
		var v Version
		var completed, started, closed *time.Time
		var points *float64
		item := &v.Item
		if err := rows.Scan(&v.RepoID, &v.Synced, &item.WorkItemID, &item.Provider, &item.Status,
			&item.ProjectKey, &item.ProjectID, &item.NativeTeamKey, &item.ProjectName,
			&item.CreatedAt, &completed, &item.Type, &item.Assignees, &started, &closed, &points); err != nil {
			return nil, fmt.Errorf("linkeditems: items scan: %w", err)
		}
		item.CompletedAt, item.StartedAt, item.ClosedAt, item.StoryPoints = completed, started, closed, points
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("linkeditems: items: %w", err)
	}
	return out, nil
}

// readAttributions reads each item's primary team: the row of
// work_item_team_attributions the work_item family reads (is_primary = 1, the
// newest snapshot of each (repository, item)). An item with no row has none, which
// the compute resolves to unassigned as the family does.
func (l Loader) readAttributions(ctx context.Context, versions []Version) (map[Address]workitemmetrics.PrimaryAttribution, error) {
	out := map[Address]workitemmetrics.PrimaryAttribution{}
	if len(versions) == 0 {
		return out, nil
	}
	rows, err := l.Client.Query(ctx, `
SELECT toString(repo_id), provider, work_item_id, ifNull(team_id, ''), ifNull(team_name, '')
FROM work_item_team_attributions FINAL
WHERE org_id = {org_id:String} AND is_primary = 1
  AND work_item_id IN `+Subquery+`
  AND (repo_id, provider, work_item_id, computed_at) IN (
      SELECT repo_id, provider, work_item_id, max(computed_at)
      FROM work_item_team_attributions
      WHERE org_id = {org_id:String} AND work_item_id IN `+Subquery+`
      GROUP BY repo_id, provider, work_item_id)`+l.Budget, l.Bindings())
	if err != nil {
		return nil, fmt.Errorf("linkeditems: attributions: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var address Address
		var attribution workitemmetrics.PrimaryAttribution
		if err := rows.Scan(&address.RepoID, &address.Provider, &address.WorkItemID, &attribution.TeamID, &attribution.TeamName); err != nil {
			return nil, fmt.Errorf("linkeditems: attributions scan: %w", err)
		}
		// Every stored row of an item keeps its own attribution: the item's current
		// copy (RowsByDay) takes the attribution of the row it is.
		out[address] = attribution
	}
	return out, rows.Err()
}

// ownerTeamSource is the owner rows of the teams (owner_teams) of the linked items:
// the rows of work_item_team_attributions with is_primary 1 or 2 of the newest
// snapshot of each (repository, item), the owner read of the work_item family's
// team rows.
const ownerTeamSource = `
SELECT provider, work_item_id, toString(repo_id), team_id, ifNull(team_name, '')
FROM work_item_team_attributions FINAL
WHERE org_id = {org_id:String} AND is_primary IN (1, 2) AND team_id IN {owner_teams:Array(String)}
  AND work_item_id IN ` + Subquery + `
  AND (repo_id, provider, work_item_id, computed_at) IN (
      SELECT repo_id, provider, work_item_id, max(computed_at)
      FROM work_item_team_attributions
      WHERE org_id = {org_id:String} AND work_item_id IN ` + Subquery + `
      GROUP BY repo_id, provider, work_item_id)`

// ReadOwners reads the stored rows of the linked items that any of teams owns (a
// primary or co-owner row), for TeamRowsByDay and SetRowsByDay. An empty team owns
// none.
func (l Loader) ReadOwners(ctx context.Context, teams []string) (map[Address][]workitemmetrics.TeamOwner, error) {
	out := map[Address][]workitemmetrics.TeamOwner{}
	var named []string
	for _, team := range teams {
		if team != "" {
			named = append(named, team)
		}
	}
	if len(named) > 0 {
		rows, err := l.Client.Query(ctx, ownerTeamSource+l.Budget, append(l.Bindings(), dhclickhouse.Binding{Name: "owner_teams", Value: named}))
		if err != nil {
			return nil, fmt.Errorf("linkeditems: owners: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var address Address
			var owner workitemmetrics.TeamOwner
			if err := rows.Scan(&address.Provider, &address.WorkItemID, &address.RepoID, &owner.TeamID, &owner.TeamName); err != nil {
				return nil, fmt.Errorf("linkeditems: owners scan: %w", err)
			}
			out[address] = append(out[address], owner)
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("linkeditems: owners: %w", err)
		}
	}
	return out, nil
}

// RowsByDay runs the work_item family's compute for every day of [from, to). An item
// counts on a day only when its current copy passes the day's predicate, the rule of
// the daily work item tables: the current copy is workitemmetrics.OncePerProviderAndID
// over every copy, with no day predicate (the newest last_synced; on a tie, the lower
// repository id). An older copy never makes the item count. Each item takes the
// attribution of its current copy's stored row. The compute itself keeps the items
// that are relevant to the day, as it does for the daily job.
func RowsByDay(from, to time.Time, versions []Version, attributions map[Address]workitemmetrics.PrimaryAttribution) map[time.Time][]workitemmetrics.MetricsDailyRow {
	return rowsByDay(from, to, versions, attributions, nil, false, "")
}

// TeamRowsByDay is RowsByDay for the team rows (row_view 'team') of the daily work
// item table: an item that counts on a day counts once for its primary team and once
// for every other team of owners that owns a copy of it that passes the day's
// predicate (workitemmetrics.FanOutToOwningTeams), each time in full. owners are the
// owner rows of the teams the caller reads (ReadOwners).
func TeamRowsByDay(
	from, to time.Time, versions []Version, attributions map[Address]workitemmetrics.PrimaryAttribution, owners map[Address][]workitemmetrics.TeamOwner,
) map[time.Time][]workitemmetrics.MetricsDailyRow {
	return rowsByDay(from, to, versions, attributions, owners, true, "")
}

// SetRowsByDay is RowsByDay for a team set: an item that counts on a day counts
// once when any team of the set owns a copy of it that passes the day's predicate
// (LiveOwners of owners, the set's owner rows), whatever its primary team. Every
// row carries setKey as its team, the one label of the set.
func SetRowsByDay(
	from, to time.Time, versions []Version, attributions map[Address]workitemmetrics.PrimaryAttribution,
	owners map[Address][]workitemmetrics.TeamOwner, setKey string,
) map[time.Time][]workitemmetrics.MetricsDailyRow {
	return rowsByDay(from, to, versions, attributions, owners, false, setKey)
}

func rowsByDay(
	from, to time.Time, versions []Version, attributions map[Address]workitemmetrics.PrimaryAttribution,
	owners map[Address][]workitemmetrics.TeamOwner, team bool, setKey string,
) map[time.Time][]workitemmetrics.MetricsDailyRow {
	out := map[time.Time][]workitemmetrics.MetricsDailyRow{}
	if len(versions) == 0 {
		return out
	}
	keys := make([]workitemmetrics.ItemVersion, len(versions))
	for index, v := range versions {
		keys[index] = v.version()
	}
	kept, _ := workitemmetrics.OncePerProviderAndID(keys)
	current := make([]Version, 0, len(kept))
	for _, index := range kept {
		current = append(current, versions[index])
	}
	for day := from; day.Before(to); day = day.AddDate(0, 0, 1) {
		dayEnd := day.AddDate(0, 0, 1)
		var items []workitemmetrics.StoredItem
		dayAttributions := map[string]workitemmetrics.PrimaryAttribution{}
		for _, v := range current {
			if !workitemmetrics.PassesDayPredicate(v.Item.Status, v.Item.CreatedAt, v.Item.CompletedAt, day, dayEnd) {
				continue
			}
			items = append(items, v.Item)
			if attribution, found := attributions[Address{v.Item.Provider, v.Item.WorkItemID, v.RepoID}]; found {
				dayAttributions[v.Item.WorkItemID] = attribution
			}
		}
		if len(items) == 0 {
			continue
		}
		if team {
			items, dayAttributions = workitemmetrics.FanOutToOwningTeams(items, dayAttributions, LiveOwners(versions, owners, day, dayEnd))
		} else if setKey != "" {
			live := LiveOwners(versions, owners, day, dayEnd)
			owned := items[:0:0]
			dayAttributions = map[string]workitemmetrics.PrimaryAttribution{}
			for _, item := range items {
				if len(live[item.WorkItemID]) > 0 {
					owned = append(owned, item)
					dayAttributions[item.WorkItemID] = workitemmetrics.PrimaryAttribution{TeamID: setKey}
				}
			}
			items = owned
			if len(items) == 0 {
				continue
			}
		}
		if rows := workitemmetrics.ComputeStoredItemsDay(day, items, nil, dayAttributions).MetricsDaily; len(rows) > 0 {
			out[day] = rows
		}
	}
	return out
}

// LiveOwners are the owner teams of the stored rows that pass the predicate of the
// day [day, dayEnd), by item id: the teams of an item's live copies.
func LiveOwners(versions []Version, owners map[Address][]workitemmetrics.TeamOwner, day, dayEnd time.Time) map[string][]workitemmetrics.TeamOwner {
	out := map[string][]workitemmetrics.TeamOwner{}
	for _, v := range versions {
		if workitemmetrics.PassesDayPredicate(v.Item.Status, v.Item.CreatedAt, v.Item.CompletedAt, day, dayEnd) {
			out[v.Item.WorkItemID] = append(out[v.Item.WorkItemID], owners[Address{v.Item.Provider, v.Item.WorkItemID, v.RepoID}]...)
		}
	}
	return out
}
