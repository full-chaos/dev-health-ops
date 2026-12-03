package workitemmetrics

import (
	"sort"
	"strings"
)

// TeamSetSeparator joins the team ids of a team-set key (U+001F). It equals
// teamkeytables.TeamSetSeparator; this package imports no declaration package, and a
// test in package daily holds the two equal.
const TeamSetSeparator = "\x1f"

// KeyByOwningTeamSet is the item set of the team-set view (row_view 'teamset'): each
// item of rows once, under the set of the teams that own it. The teams of an item are
// those of FanOutToOwningTeams (its primary team and every co-owner of a live copy);
// the key of the set is their ids in id order joined by TeamSetSeparator, the plain
// team id for one owner, and unassigned for an item with no team. An unassigned
// primary team is left out of a set that has a real owner. A copy's Scope is its key;
// its attribution is keyed by AttributionKey(key, item id) with the key as team id and
// the team names joined by ", " as team name. The work scope of the copy is the one of
// the item's org row, as in the team view.
func KeyByOwningTeamSet(
	rows []StoredItem, attributions map[string]PrimaryAttribution, owners map[string][]TeamOwner,
) ([]StoredItem, map[string]PrimaryAttribution) {
	keyed := make([]StoredItem, 0, len(rows))
	sets := make(map[string]PrimaryAttribution, len(rows))
	for _, row := range rows {
		copies, teams := FanOutToOwningTeams([]StoredItem{row}, attributions, owners)
		ids := make([]string, 0, len(copies))
		for _, copied := range copies {
			ids = append(ids, copied.Scope)
		}
		if len(ids) > 1 {
			owning := ids[:0:0]
			for _, id := range ids {
				if id != UnassignedTeamID {
					owning = append(owning, id)
				}
			}
			ids = owning
		}
		sort.Strings(ids)
		names := make([]string, 0, len(ids))
		for _, id := range ids {
			names = append(names, teams[AttributionKey(id, row.WorkItemID)].TeamName)
		}
		key := strings.Join(ids, TeamSetSeparator)
		copied := row
		copied.Scope = key
		keyed = append(keyed, copied)
		sets[AttributionKey(key, row.WorkItemID)] = PrimaryAttribution{TeamID: key, TeamName: strings.Join(names, ", ")}
	}
	return keyed, sets
}
