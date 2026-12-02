//go:build integration

package throughputforecast

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	stdclickhouse "github.com/ClickHouse/clickhouse-go/v2"
)

// The cells of the throughput forecast of a team set (CHAOS-10665): every work-item read of a team set reads the
// team-set rows (row_view 'teamset'), so an item that two teams of the set own counts once, also when its primary team
// is outside the set, and the forecast serves doublySeen, per day of the history, the completed items that two or more
// teams of the set own. Their writer is not merged: the cells plant the rows.
//
// Shared plant (synthetic): teams T-A, T-B, T-C of scope S1, day D (one day before teamViewToday). Item X: primary
// T-A, co-owner T-B. Item Y: primary T-C, co-owners T-A and T-B. Org rows: T-A = X, T-C = Y. Team rows: T-A = X + Y,
// T-B = X + Y, T-C = Y. Team-set rows: "T-A<US>T-B" = X, "T-A<US>T-B<US>T-C" = Y. X and Y each complete 1 item and
// hold 1 WIP item; the WIP age of X is 10 h, of Y 30 h (p90 = 2 x p50).

// teamSetKey is the team_id of a team-set row: the sorted owning team ids joined by U+001F.
func teamSetKey(teams ...string) string { return strings.Join(teams, "\x1f") }

// teamSetForecastRow is one stored work_item_metrics_daily row. n 0 is a retraction row (a row of zeros).
type teamSetForecastRow struct {
	daysAgo   int
	key, view string
	n         uint32
	age       float64
	at        time.Time
}

func seedTeamSetForecast(ctx context.Context, t *testing.T, admin stdclickhouse.Conn, org string, rows []teamSetForecastRow) {
	t.Helper()
	for _, row := range rows {
		var p50, p90 *float64
		if row.n > 0 {
			p50, p90 = ageHours(row.age), ageHours(row.age*2)
		}
		if err := admin.Exec(ctx, `INSERT INTO work_item_metrics_daily
			(day, provider, work_scope_id, team_id, team_name, items_completed, wip_count_end_of_day,
			 wip_age_p50_hours, wip_age_p90_hours, computed_at, org_id, row_view)
			VALUES (?, 'jira', 'S1', ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			teamViewToday().AddDate(0, 0, -row.daysAgo), row.key, row.key, row.n, row.n, p50, p90, row.at, org, row.view); err != nil {
			t.Fatalf("insert %+v: %v", row, err)
		}
	}
}

// teamSetForecastPlant is the shared plant on day D.
func teamSetForecastPlant(at time.Time) []teamSetForecastRow {
	return []teamSetForecastRow{
		{1, "T-A", "org", 1, 10, at}, {1, "T-C", "org", 1, 30, at},
		{1, "T-A", "team", 2, 20, at}, {1, "T-B", "team", 2, 20, at}, {1, "T-C", "team", 1, 30, at},
		{1, teamSetKey("T-A", "T-B"), "teamset", 1, 10, at}, {1, teamSetKey("T-A", "T-B", "T-C"), "teamset", 1, 30, at},
	}
}

// servedDoublySeen is the served doublySeen of a forecast, read by field name so the cell also runs where the field
// does not exist: "absent" without the field, "null", or the days as day:items.
func servedDoublySeen(forecast any) string {
	value := reflect.ValueOf(forecast)
	if value.Kind() == reflect.Pointer && value.IsNil() {
		return "no-forecast"
	}
	field := reflect.Indirect(value).FieldByName("DoublySeen")
	switch {
	case !field.IsValid():
		return "absent"
	case field.IsNil():
		return "null"
	}
	days := []string{}
	for index := range field.Len() {
		day := reflect.Indirect(field.Index(index))
		days = append(days, fmt.Sprintf("%v:%v", day.FieldByName("Day").Interface(), day.FieldByName("Items").Interface()))
	}
	return "[" + strings.Join(days, " ") + "]"
}

// teamSetForecast is every value the four work-item reads serve for the selection (no forecast digest) and the served
// doublySeen.
func teamSetForecast(ctx context.Context, t *testing.T, client QueryClient, org string, teams ...string) string {
	t.Helper()
	reads := readTeamView(ctx, t, client, org, teams...)
	fields, _, _ := strings.Cut(reads.String(), " forecast=")
	return fields + " doublySeen=" + servedDoublySeen(reads.Forecast)
}

func wantTeamSetForecast(t *testing.T, what, got, want string) {
	t.Helper()
	if got != want {
		t.Errorf("%s:\n got  %s\n want %s", what, got, want)
	}
}

// RED CELL. A team set counts an item that two of its teams own once, also when its primary team is outside the set:
// [T-A, T-B] and [T-B, T-C] read X and Y once each in the history, the WIP, the WIP ages and the backlog (the org form
// reads X only, or Y only). doublySeen of day D is the items of the day that two or more teams of the set own: X and Y
// for [T-A, T-B], Y for [T-B, T-C]. One team and no team read as before and serve no doublySeen (null).
func TestThroughputForecastTeamSetCountsACoOwnedItemOnce(t *testing.T) {
	ctx, admin, client := startThroughputForecastSchema(t)
	at, _, _ := teamViewVersions()
	const o1, o2, o3 = "org-10665-tp-set-o1", "org-10665-tp-set-o2", "org-10665-tp-set-o3"
	seedTeamSetForecast(ctx, t, admin, o1, teamSetForecastPlant(at))
	// O2 holds the same team ids: 5 items of T-A only. It never reads into O1.
	seedTeamSetForecast(ctx, t, admin, o2, []teamSetForecastRow{{1, "T-A", "org", 5, 50, at}, {1, "T-A", "team", 5, 50, at}, {1, "T-A", "teamset", 5, 50, at}})
	// O3 holds Y only: no team of [T-A, T-B] is its primary team.
	seedTeamSetForecast(ctx, t, admin, o3, []teamSetForecastRow{
		{1, "T-C", "org", 1, 30, at}, {1, "T-A", "team", 1, 30, at}, {1, "T-B", "team", 1, 30, at},
		{1, "T-C", "team", 1, 30, at}, {1, teamSetKey("T-A", "T-B", "T-C"), "teamset", 1, 30, at},
	})
	const both = `history=[2] currentWIP=2 averageWIP=2 stale=20/40 backlog=2 MEASURED asOf=2026-10-19`
	wantTeamSetForecast(t, "set T-A+T-B", teamSetForecast(ctx, t, client, o1, "T-A", "T-B"), both+` team="" doublySeen=[2026-10-19:2]`)
	wantTeamSetForecast(t, "set T-B+T-C", teamSetForecast(ctx, t, client, o1, "T-B", "T-C"), both+` team="" doublySeen=[2026-10-19:1]`)
	wantTeamSetForecast(t, "set T-A+T-B, Y alone (primary T-C outside the set)", teamSetForecast(ctx, t, client, o3, "T-A", "T-B"),
		`history=[1] currentWIP=1 averageWIP=1 stale=30/60 backlog=1 MEASURED asOf=2026-10-19 team="" doublySeen=[2026-10-19:1]`)
	// One team reads the team view, no team the org view: unchanged, and no doublySeen.
	wantTeamSetForecast(t, "one team T-A", teamSetForecast(ctx, t, client, o1, "T-A"), both+` team="T-A" doublySeen=null`)
	wantTeamSetForecast(t, "no team", teamSetForecast(ctx, t, client, o1), both+` team="" doublySeen=null`)
	// Control: O2's own rows are read for O2; its one-team key holds one team of the set, so no item is doubly seen.
	wantTeamSetForecast(t, "O2 set T-A+T-B (control)", teamSetForecast(ctx, t, client, o2, "T-A", "T-B"),
		`history=[5] currentWIP=5 averageWIP=5 stale=50/100 backlog=5 MEASURED asOf=2026-10-19 team="" doublySeen=[2026-10-19:0]`)
}

// The form is chosen where a live team-set row exists, else the org form, never 0. The daily reads (history, average
// WIP) choose it per (day, provider, work scope). The newest-day reads (current WIP, WIP ages, backlog) choose it per
// (provider, work scope) over every row they read: an org key whose newest day is before the team-set writer (day P)
// never adds to a team-set key's newest day (D), which would read X twice. A day of the org form has no doublySeen
// entry.
func TestThroughputForecastTeamSetChoosesTheFormPerScopeForTheNewestDay(t *testing.T) {
	ctx, admin, client := startThroughputForecastSchema(t)
	at, later, _ := teamViewVersions()
	const preRoll, retracted = "org-10665-tp-form-preroll", "org-10665-tp-form-retracted"
	// X is WIP on P (org rows only) and on D (org, team and team-set rows).
	seedTeamSetForecast(ctx, t, admin, preRoll, []teamSetForecastRow{
		{2, "T-A", "org", 1, 10, at},
		{1, "T-A", "org", 1, 10, at}, {1, "T-A", "team", 1, 10, at}, {1, "T-B", "team", 1, 10, at},
		{1, teamSetKey("T-A", "T-B"), "teamset", 1, 10, at},
	})
	wantTeamSetForecast(t, "pre-roll day P, set T-A+T-B", teamSetForecast(ctx, t, client, preRoll, "T-A", "T-B"),
		`history=[1 1] currentWIP=1 averageWIP=1 stale=10/20 backlog=1 MEASURED asOf=2026-10-19 team="" doublySeen=[2026-10-19:1]`)
	// Retracted team-set rows (rows of zeros at a later version) read the live org rows of the set's teams.
	seedTeamSetForecast(ctx, t, admin, retracted, append(teamSetForecastPlant(at),
		teamSetForecastRow{1, teamSetKey("T-A", "T-B"), "teamset", 0, 0, later}, teamSetForecastRow{1, teamSetKey("T-A", "T-B", "T-C"), "teamset", 0, 0, later}))
	wantTeamSetForecast(t, "retracted team-set rows, set T-A+T-B", teamSetForecast(ctx, t, client, retracted, "T-A", "T-B"),
		`history=[1] currentWIP=1 averageWIP=1 stale=10/20 backlog=1 MEASURED asOf=2026-10-19 team="" doublySeen=[]`)
}

// teamSetNoCoOwnedPlant is day D with no co-owned item: X' of T-A and Z of T-C. Their team-set rows are the org rows
// key for key (one owner: the plain team id), as the writer stores them.
func teamSetNoCoOwnedPlant(at time.Time, teamSet bool) []teamSetForecastRow {
	rows := []teamSetForecastRow{{1, "T-A", "org", 1, 10, at}, {1, "T-C", "org", 1, 30, at}, {1, "T-A", "team", 1, 10, at}, {1, "T-C", "team", 1, 30, at}}
	if teamSet {
		rows = append(rows, teamSetForecastRow{1, "T-A", "teamset", 1, 10, at}, teamSetForecastRow{1, "T-C", "teamset", 1, 30, at})
	}
	return rows
}

// No co-owned item: a team set reads the same values from the team-set rows as from the org rows (the whole served
// forecast, doublySeen aside). A team-set row (huge values, key "T-A<US>T-B") leaves every read of one team and of no
// team as it is, the whole served forecast included.
func TestThroughputForecastTeamSetRowLeavesTheOtherAnswersAsTheyAre(t *testing.T) {
	ctx, admin, client := startThroughputForecastSchema(t)
	at, _, _ := teamViewVersions()
	const orgRowsOnly, withTeamSet, planted = "org-10665-tp-noop-org", "org-10665-tp-noop-teamset", "org-10665-tp-plant-row"
	seedTeamSetForecast(ctx, t, admin, orgRowsOnly, teamSetNoCoOwnedPlant(at, false))
	seedTeamSetForecast(ctx, t, admin, withTeamSet, teamSetNoCoOwnedPlant(at, true))
	seedTeamSetForecast(ctx, t, admin, planted, append(teamSetNoCoOwnedPlant(at, false), teamSetForecastRow{1, teamSetKey("T-A", "T-B"), "teamset", 900, 900, at}))
	for _, teams := range [][]string{{"T-A", "T-C"}, {"T-A", "T-B"}} {
		wantTeamSetForecast(t, fmt.Sprintf("served forecast %v, team-set rows = org rows", teams),
			readTeamView(ctx, t, client, withTeamSet, teams...).String(), readTeamView(ctx, t, client, orgRowsOnly, teams...).String())
	}
	wantTeamSetForecast(t, "doublySeen [T-A T-C], org rows only", servedDoublySeen(readTeamView(ctx, t, client, orgRowsOnly, "T-A", "T-C").Forecast), "[]")
	wantTeamSetForecast(t, "doublySeen [T-A T-C], team-set rows", servedDoublySeen(readTeamView(ctx, t, client, withTeamSet, "T-A", "T-C").Forecast), "[2026-10-19:0]")
	whole := func(org string, teams ...string) string {
		reads := readTeamView(ctx, t, client, org, teams...)
		return reads.String() + " doublySeen=" + servedDoublySeen(reads.Forecast)
	}
	for _, teams := range [][]string{{"T-A"}, {"T-B"}, {"T-C"}, nil} {
		wantTeamSetForecast(t, fmt.Sprintf("planted team-set row, served forecast %v", teams), whole(planted, teams...), whole(orgRowsOnly, teams...))
	}
}
