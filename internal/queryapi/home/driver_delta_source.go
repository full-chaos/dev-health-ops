package home

import "fmt"

// driverDeltaSource is the FROM source of one window of the driver-delta
// readers, which put it straight after FROM with no WHERE of their own. A
// table with a natural key takes metricFromClause's deduplicated source; a
// table without one still gets its window, scope and org_id predicate, where
// metricFromClause gives the bare table name and the reader would read every
// organization.
func driverDeltaSource(table, column, groupBy, scopeFilter, startParam, endParam string) string {
	if _, dedup := dedupByComputedAt[table]; dedup {
		return metricFromClause(table, column, scopeFilter, startParam, endParam, groupedByTeam(groupBy))
	}
	return fmt.Sprintf(`(
            SELECT *
            FROM %s
            WHERE day >= {%s:Date} AND day < {%s:Date}
            %s
              AND org_id = {org_id:String}
        )`, table, startParam, endParam, scopeFilter)
}

// groupedByTeam says that a driver read has one row per team: each row is that team's one-team read, the served team
// view (CHAOS-14771), with no team and with a team set alike. A co-owned item counts once in each of its teams' rows,
// so the rows can sum above the value of no team or of a team set, which keeps the org view (CHAOS-10665).
func groupedByTeam(groupBy string) bool {
	return groupBy == "team_id"
}
