package workitemmetrics

import "sort"

// TeamOwner is a team that owns a live copy of an item: the primary team or a
// co-owner team of the copy (work_item_team_attributions is_primary 1 or 2).
type TeamOwner struct {
	TeamID   string
	TeamName string
}

// FanOutToOwningTeams is the item set of the team view (row_view 'team'): each
// item of rows once for each team that owns it. rows are the org set (each item
// once, at its org winner) and attributions their primary teams, as the org view
// resolves them. owners holds, by item id, the teams of every live copy of the
// item. The teams of an item are its primary team (unassigned when it has none)
// and every other team of owners, in team id order: the primary team is always
// one of them, so each key of the org view has a team row that holds at least
// the items of the org row. Each copy keeps the item's row, so a team row has the
// work scope of the item's org row. A copy's Scope is its team id; its
// attribution is keyed by AttributionKey(team id, item id).
func FanOutToOwningTeams(
	rows []StoredItem, attributions map[string]PrimaryAttribution, owners map[string][]TeamOwner,
) ([]StoredItem, map[string]PrimaryAttribution) {
	fanned := make([]StoredItem, 0, len(rows))
	teams := make(map[string]PrimaryAttribution, len(rows))
	for _, row := range rows {
		add := func(teamID, teamName string) {
			copied := row
			copied.Scope = teamID
			fanned = append(fanned, copied)
			teams[AttributionKey(teamID, row.WorkItemID)] = PrimaryAttribution{TeamID: teamID, TeamName: teamName}
		}
		primary := attributions[AttributionKey(row.Scope, row.WorkItemID)]
		primaryID := NormalizeTeamID(&primary.TeamID)
		add(primaryID, NormalizeTeamName(&primary.TeamName))
		others := append([]TeamOwner(nil), owners[row.WorkItemID]...)
		sort.SliceStable(others, func(i, j int) bool { return others[i].TeamID < others[j].TeamID })
		added := map[string]bool{primaryID: true}
		for _, owner := range others {
			ownerID := NormalizeTeamID(&owner.TeamID)
			if ownerID == UnassignedTeamID || added[ownerID] {
				continue
			}
			added[ownerID] = true
			add(ownerID, NormalizeTeamName(&owner.TeamName))
		}
	}
	return fanned, teams
}
