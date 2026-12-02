package rowview

import (
	"strings"
	"testing"
)

// testOrders are a version order per team table, for the cells of TeamSource.
var testOrders = map[string]string{
	"work_item_metrics_daily":         WorkItemMetricsNewestOrder,
	"work_item_state_durations_daily": "(work_item_state_durations_daily.computed_at, cityHash64(tuple(work_item_state_durations_daily.duration_hours, work_item_state_durations_daily.items_touched)))",
}

// TeamSource picks the newest row of each full key by the reader's order, without FINAL (CHAOS-14407), then one view
// per key without row_view in the second LIMIT 1 BY (TeamPick).
func TestTeamSourcePicksOneViewPerKeyWithoutTheViewColumn(t *testing.T) {
	for table, key := range map[string]string{
		"work_item_metrics_daily": "LIMIT 1 BY work_item_metrics_daily.org_id, work_item_metrics_daily.day, " +
			"work_item_metrics_daily.provider, work_item_metrics_daily.work_scope_id, work_item_metrics_daily.team_id\n",
		"work_item_state_durations_daily": "LIMIT 1 BY work_item_state_durations_daily.org_id, work_item_state_durations_daily.day, " +
			"work_item_state_durations_daily.provider, work_item_state_durations_daily.work_scope_id, " +
			"work_item_state_durations_daily.team_id, work_item_state_durations_daily.status\n",
	} {
		source := TeamSource(table, table+".org_id = {org_id:String}", testOrders[table])
		newest := orderedNewest(mustTeamTable(table), "("+table+".org_id = {org_id:String})", testOrders[table])
		for _, want := range []string{
			newest,
			"WHERE (" + table + ".org_id = {org_id:String}) ORDER BY " + testOrders[table] + " DESC LIMIT 1 BY ",
			table + ".row_view IN ('', 'org', 'team')",
			"multiIf(" + table + ".row_view = 'team', 2, " + table + ".row_view = 'org', 1, 0) DESC",
			key,
		} {
			if !strings.Contains(source, want) {
				t.Errorf("TeamSource(%s) lacks %q:\n%s", table, want, source)
			}
		}
		if strings.Count(source, "LIMIT 1 BY") != 2 || strings.Contains(source, " FINAL") {
			t.Errorf("TeamSource(%s) must take the newest rows by order (no FINAL) and pick one view in one LIMIT 1 BY:\n%s", table, source)
		}
	}
}

func TestTeamSourceRefusesATableWithoutTeamRowsAnEmptyFilterAndAnEmptyOrder(t *testing.T) {
	for _, call := range []struct {
		name                string
		table, where, order string
	}{
		{"person rows", "work_item_user_metrics_daily", "org_id = {org_id:String}", "computed_at"},
		{"table without the view column", "team_metrics_daily", "org_id = {org_id:String}", "computed_at"},
		{"empty filter", "work_item_metrics_daily", " ", WorkItemMetricsNewestOrder},
		{"empty order", "work_item_metrics_daily", "org_id = {org_id:String}", " "},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: TeamSource(%q, %q, %q) did not panic", call.name, call.table, call.where, call.order)
				}
			}()
			_ = TeamSource(call.table, call.where, call.order)
		}()
	}
}

// The served variants scope their own read by org_id (CHAOS-14376): the organization predicate sits in the FINAL read
// the pick takes its rows from, beside the reader's filter, and the pick is one LIMIT 1 BY. ServedTeamSource applies
// the live-row rule after the pick; ServedTeamPick does not. This is the order "" form.
func TestServedTeamViewsScopeTheirOwnReadByOrg(t *testing.T) {
	const where = "team_id = {team_id:String}"
	for _, table := range []string{"work_item_metrics_daily", "work_item_state_durations_daily"} {
		for name, source := range map[string]string{"source": ServedTeamSource(table, where, ""), "pick": ServedTeamPick(table, where, "")} {
			scoped := "FROM " + table + " FINAL WHERE " + table + ".org_id = {org_id:String} AND (" + where + ")"
			if !strings.Contains(source, scoped) {
				t.Errorf("%s %s lacks %q:\n%s", table, name, scoped, source)
			}
			if strings.Count(source, "LIMIT 1 BY") != 1 || strings.Count(source, " FINAL") != 1 {
				t.Errorf("%s %s must read FINAL once and pick in one LIMIT 1 BY:\n%s", table, name, source)
			}
		}
		if live := "AS " + teamSourceAlias + "\n    WHERE "; !strings.Contains(ServedTeamSource(table, where, ""), live) || strings.Contains(ServedTeamPick(table, where, ""), live) {
			t.Errorf("%s: the live-row rule must follow the pick of ServedTeamSource only", table)
		}
	}
}

// Order "" is the SQL text of the served team view before CHAOS-14405, byte for byte: the FINAL read under TeamPick.
func TestServedTeamViewsWithoutAnOrderKeepTheFinalRead(t *testing.T) {
	const where = "team_id = {team_id:String}"
	for _, table := range []string{"work_item_metrics_daily", "work_item_state_durations_daily"} {
		declared := mustTeamTable(table)
		final := "(SELECT * FROM " + table + " FINAL WHERE " + table + ".org_id = {org_id:String} AND (" + where + ")) AS " + table
		pick := TeamPick(table, final)
		source := "(\n    SELECT * FROM " + pick + " AS " + teamSourceAlias + "\n    WHERE " + declared.LiveRow(teamSourceAlias+".") + "\n)"
		if got := ServedTeamPick(table, where, ""); got != pick {
			t.Errorf("%s pick:\n got  %s\n want %s", table, got, pick)
		}
		if got := ServedTeamSource(table, where, ""); got != source {
			t.Errorf("%s source:\n got  %s\n want %s", table, got, source)
		}
	}
}

// With an order the newest row of each full key, row_view included, is the first by that order, read without FINAL
// and scoped by org_id beside the reader's filter (CHAOS-14405). The view pick on top is the same TeamPick.
func TestServedTeamViewsWithAnOrderPickEachFullKeyByIt(t *testing.T) {
	const where = "team_id = {team_id:String}"
	const order = "(work_item_metrics_daily.computed_at, cityHash64(tuple(work_item_metrics_daily.items_completed)))"
	const table = "work_item_metrics_daily"
	newest := "(SELECT * FROM " + table + " WHERE " + table + ".org_id = {org_id:String} AND (" + where + ") ORDER BY " + order +
		" DESC LIMIT 1 BY " + table + ".org_id, " + table + ".day, " + table + ".provider, " + table + ".work_scope_id, " +
		table + ".team_id, " + table + ".row_view) AS " + table
	if got, want := ServedTeamPick(table, where, order), TeamPick(table, newest); got != want {
		t.Errorf("pick:\n got  %s\n want %s", got, want)
	}
	source := ServedTeamSource(table, where, order)
	if !strings.Contains(source, TeamPick(table, newest)) || strings.Contains(source, " FINAL") {
		t.Errorf("source must pick from the ordered newest rows, without FINAL:\n%s", source)
	}
}

func TestServedTeamViewsRefuseATableWithoutTeamRowsAndAnEmptyFilter(t *testing.T) {
	for _, call := range []struct {
		name string
		call func()
	}{
		{"source of the person rows", func() { _ = ServedTeamSource("work_item_user_metrics_daily", "1", "") }},
		{"pick of the person rows", func() { _ = ServedTeamPick("work_item_user_metrics_daily", "1", "") }},
		{"source with an empty filter", func() { _ = ServedTeamSource("work_item_metrics_daily", " ", "") }},
		{"ordered pick with an empty filter", func() { _ = ServedTeamPick("work_item_metrics_daily", "", "work_item_metrics_daily.computed_at") }},
		{"pick with an empty filter", func() { _ = ServedTeamPick("work_item_metrics_daily", "", "") }},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s did not panic", call.name)
				}
			}()
			call.call()
		}()
	}
}

// The team-set source (CHAOS-10665) reads the organization's newest rows of the legacy, org and team-set views and
// chooses the form per (day, provider, work_scope_id): the team-set rows whose key holds a team of the set where a live
// team-set row exists, else the legacy and org rows of the set's teams. The live-row rule follows the choice.
func TestServedTeamSetSourceChoosesTheFormPerDayAndScope(t *testing.T) {
	const where = "day >= {start_day:Date}"
	for table, order := range testOrders {
		declared := mustTeamTable(table)
		source := ServedTeamSetSource(table, where, order, "scope_ids")
		for _, want := range []string{
			servedNewest(declared, "("+where+") AND "+table+".row_view IN ('', 'org', 'teamset')", order),
			"max(" + table + ".row_view = 'teamset' AND " + declared.LiveRow(table+".") + ") OVER (PARTITION BY " +
				table + ".day, " + table + ".provider, " + table + ".work_scope_id) AS team_set_form",
			"WHERE if(team_set_view.team_set_form = 1,",
			"team_set_view.row_view = 'teamset' AND hasAny(splitByChar('\\x1F', toString(team_set_view.team_id)), {scope_ids:Array(String)}),",
			"team_set_view.row_view IN ('', 'org') AND team_set_view.team_id IN {scope_ids:Array(String)})",
			"AND " + declared.LiveRow("team_set_view.") + "\n)",
			table + ".org_id = {org_id:String}",
		} {
			if !strings.Contains(source, want) {
				t.Errorf("ServedTeamSetSource(%s) lacks %q:\n%s", table, want, source)
			}
		}
		if strings.Contains(source, "'team'") || strings.Contains(source, "'scope'") {
			t.Errorf("ServedTeamSetSource(%s) reads the team or the scope view:\n%s", table, source)
		}
	}
}

// The job form (CHAOS-14800) is the served form over the caller's own org_id filter: the same form choice and rows.
func TestTeamSetSourceIsTheServedFormOverTheCallersOrgFilter(t *testing.T) {
	const where = "org_id = {org_id:String} AND day >= {start_day:Date}"
	for table, order := range testOrders {
		declared := mustTeamTable(table)
		source := TeamSetSource(table, where, order, "filter_teams")
		served := ServedTeamSetSource(table, "day >= {start_day:Date}", order, "filter_teams")
		if want := strings.Replace(served, servedNewest(declared, "(day >= {start_day:Date}) AND "+viewIn(table), order),
			orderedNewest(declared, "("+where+") AND "+viewIn(table), order), 1); source != want {
			t.Errorf("TeamSetSource(%s) is not the served form over the caller's filter:\n%s", table, source)
		}
	}
}

func TestTeamSetSourceRefusesATableWithoutTeamRowsNoOrgFilterNoOrderAndNoSet(t *testing.T) {
	for _, call := range []struct{ name, table, where, order, set string }{
		{"person rows", "work_item_user_metrics_daily", "org_id = {org_id:String}", WorkItemMetricsNewestOrder, "filter_teams"},
		{"no org_id", "work_item_metrics_daily", "day >= {start_day:Date}", WorkItemMetricsNewestOrder, "filter_teams"},
		{"no order", "work_item_metrics_daily", "org_id = {org_id:String}", " ", "filter_teams"},
		{"no set parameter", "work_item_metrics_daily", "org_id = {org_id:String}", WorkItemMetricsNewestOrder, ""},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: TeamSetSource did not panic", call.name)
				}
			}()
			_ = TeamSetSource(call.table, call.where, call.order, call.set)
		}()
	}
}

func TestServedTeamSetSourceRefusesATableWithoutTeamRowsAnEmptyFilterAndNoSet(t *testing.T) {
	for _, call := range []struct{ name, table, where, set string }{
		{"person rows", "work_item_user_metrics_daily", "1", "scope_ids"},
		{"empty filter", "work_item_metrics_daily", " ", "scope_ids"},
		{"no set parameter", "work_item_metrics_daily", "1", ""},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: ServedTeamSetSource did not panic", call.name)
				}
			}()
			_ = ServedTeamSetSource(call.table, call.where, WorkItemMetricsNewestOrder, call.set)
		}()
	}
}

// The newest-day pick of a team set (CHAOS-10665) chooses the form per (provider, work_scope_id), not per day, and runs
// no live-row rule after the choice; the per-day source is unchanged.
func TestServedTeamSetPickChoosesTheFormPerScope(t *testing.T) {
	const where = "day >= {start_day:Date}"
	for table, order := range testOrders {
		declared := mustTeamTable(table)
		pick, source := ServedTeamSetPick(table, where, order, "scope_ids"), ServedTeamSetSource(table, where, order, "scope_ids")
		if want := "OVER (PARTITION BY " + table + ".provider, " + table + ".work_scope_id) AS team_set_form"; !strings.Contains(pick, want) {
			t.Errorf("ServedTeamSetPick(%s) lacks %q:\n%s", table, want, pick)
		}
		if strings.Contains(pick, declared.LiveRow("team_set_view.")) {
			t.Errorf("ServedTeamSetPick(%s) applies the live-row rule after the choice:\n%s", table, pick)
		}
		if got, want := strings.Replace(pick, "PARTITION BY "+table+".provider", "PARTITION BY "+table+".day, "+table+".provider", 1),
			strings.Replace(source, "\n      AND "+declared.LiveRow("team_set_view."), "", 1); got != want {
			t.Errorf("ServedTeamSetPick(%s) differs from the source in more than the partition and the live-row rule:\n%s\n%s", table, got, want)
		}
	}
}

// The doubly-seen aggregate sums a team-set row whose key holds two or more teams of the set.
func TestTeamSetDoublySeenSumsTheTeamSetRowsOfTwoOrMoreTeams(t *testing.T) {
	got := TeamSetDoublySeen("work_item_metrics_daily", "newest", "items_completed", "team_ids")
	const want = "sumIf(newest.items_completed, newest.row_view = 'teamset' AND length(arrayIntersect(splitByChar('\\x1F', toString(newest.team_id)), {team_ids:Array(String)})) >= 2)"
	if got != want {
		t.Errorf("TeamSetDoublySeen:\n got  %s\n want %s", got, want)
	}
	if got := TeamSetRows("work_item_metrics_daily", ""); got != "countIf(work_item_metrics_daily.row_view = 'teamset')" {
		t.Errorf("TeamSetRows: %s", got)
	}
}
