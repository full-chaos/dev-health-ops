//go:build integration

package capacityforecast

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
)

// The cells of the capacity forecast of a team set (CHAOS-10665): the throughput and backlog reads of a team set read
// the team-set rows (row_view 'teamset'), so an item that two teams of the set own counts once, also when its primary
// team is outside the set, and the forecast serves doublySeen, per day of the throughput history, the completed items
// that two or more teams of the set own. Their writer is not merged: the cells plant the rows.
//
// Shared plant (synthetic), as in the throughput forecast cells: teams T-A, T-B, T-C of scope S, day D (one day before
// capacityTeamViewToday). Item X: primary T-A, co-owner T-B. Item Y: primary T-C, co-owners T-A and T-B. Org rows:
// T-A = X, T-C = Y. Team rows: T-A = X + Y, T-B = X + Y, T-C = Y. Team-set rows: "T-A<US>T-B" = X, "T-A<US>T-B<US>T-C"
// = Y. X and Y each complete 1 item and hold 1 WIP item.

func capacityTeamSetKey(teams ...string) string { return strings.Join(teams, "\x1f") }

// capacityTeamSetRows is the shared plant on day D: n items completed and n WIP items per row.
func capacityTeamSetRows(t1 time.Time) []capacityTeamViewRow {
	return []capacityTeamViewRow{
		{1, "T-A", 1, 1, t1, "org"}, {1, "T-C", 1, 1, t1, "org"},
		{1, "T-A", 2, 2, t1, "team"}, {1, "T-B", 2, 2, t1, "team"}, {1, "T-C", 1, 1, t1, "team"},
		{1, capacityTeamSetKey("T-A", "T-B"), 1, 1, t1, "teamset"}, {1, capacityTeamSetKey("T-A", "T-B", "T-C"), 1, 1, t1, "teamset"},
	}
}

// capacityServedDoublySeen is the served doublySeen of a forecast, read by field name so the cell also runs where the
// field does not exist: "absent" without the field, "null", or the days as day:items.
func capacityServedDoublySeen(forecast *model.CapacityForecast) string {
	if forecast == nil {
		return "no-forecast"
	}
	field := reflect.ValueOf(*forecast).FieldByName("DoublySeen")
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

// capacityTeamSet is the two reads of the selection (capacityReads) and the served doublySeen of its forecast.
func capacityTeamSet(ctx context.Context, t *testing.T, client QueryClient, org string, teams ...string) string {
	t.Helper()
	target := 5
	forecast, err := ResolveForecast(ctx, client, org,
		&model.CapacityForecastInput{TeamIds: teams, HistoryDays: 10, Simulations: 100, TargetItems: &target}, capacityTeamViewToday())
	if err != nil {
		t.Fatalf("%v resolve: %v", teams, err)
	}
	return capacityReads(ctx, t, client, org, teams...) + " doublySeen=" + capacityServedDoublySeen(forecast)
}

// RED CELL. A team set counts an item that two of its teams own once, also when its primary team is outside the set:
// [T-A, T-B] and [T-B, T-C] read X and Y once each in the throughput and the backlog (the org form reads X only, or Y
// only). doublySeen of day D: X and Y for [T-A, T-B], Y for [T-B, T-C]. One team and no team read as before and serve
// no doublySeen (null).
func TestCapacityForecastTeamSetCountsACoOwnedItemOnce(t *testing.T) {
	ctx, admin, client := startCapacityTeamView(t)
	t1, _, _ := capacityTeamViewVersions()
	const o1, o2, o3 = "org-10665-cap-set-o1", "org-10665-cap-set-o2", "org-10665-cap-set-o3"
	seedCapacityTeamView(ctx, t, admin, o1, capacityTeamSetRows(t1))
	// O2 holds the same team ids: 5 items of T-A only. It never reads into O1.
	seedCapacityTeamView(ctx, t, admin, o2, []capacityTeamViewRow{{1, "T-A", 5, 5, t1, "org"}, {1, "T-A", 5, 5, t1, "team"}, {1, "T-A", 5, 5, t1, "teamset"}})
	// O3 holds Y only: no team of [T-A, T-B] is its primary team.
	seedCapacityTeamView(ctx, t, admin, o3, []capacityTeamViewRow{
		{1, "T-C", 1, 1, t1, "org"}, {1, "T-A", 1, 1, t1, "team"}, {1, "T-B", 1, 1, t1, "team"},
		{1, "T-C", 1, 1, t1, "team"}, {1, capacityTeamSetKey("T-A", "T-B", "T-C"), 1, 1, t1, "teamset"},
	})
	wantCapacityReads(t, "set T-A+T-B", capacityTeamSet(ctx, t, client, o1, "T-A", "T-B"), "throughput=[2] backlog=2 doublySeen=[2026-10-19:2]")
	wantCapacityReads(t, "set T-B+T-C", capacityTeamSet(ctx, t, client, o1, "T-B", "T-C"), "throughput=[2] backlog=2 doublySeen=[2026-10-19:1]")
	wantCapacityReads(t, "set T-A+T-B, Y alone (primary T-C outside the set)", capacityTeamSet(ctx, t, client, o3, "T-A", "T-B"),
		"throughput=[1] backlog=1 doublySeen=[2026-10-19:1]")
	wantCapacityReads(t, "one team T-A", capacityTeamSet(ctx, t, client, o1, "T-A"), "throughput=[2] backlog=2 doublySeen=null")
	wantCapacityReads(t, "no team", capacityTeamSet(ctx, t, client, o1), "throughput=[2] backlog=2 doublySeen=null")
	wantCapacityReads(t, "O2 set T-A+T-B (control)", capacityTeamSet(ctx, t, client, o2, "T-A", "T-B"), "throughput=[5] backlog=5 doublySeen=[2026-10-19:0]")
}

// The form where no live team-set row exists, per scope for the backlog: a pre-roll org key (day P) never adds to a
// team-set key's newest day (D); retracted team-set rows read the live org rows, never 0. A team-set row (huge values,
// key "T-A<US>T-B") leaves one team and no team as they are; with no co-owned item a team set reads the same values from
// the team-set rows as from the org rows.
func TestCapacityForecastTeamSetFormAndOtherAnswers(t *testing.T) {
	ctx, admin, client := startCapacityTeamView(t)
	t1, t2, _ := capacityTeamViewVersions()
	const preRoll, retracted = "org-10665-cap-form-preroll", "org-10665-cap-form-retracted"
	seedCapacityTeamView(ctx, t, admin, preRoll, []capacityTeamViewRow{
		{2, "T-A", 1, 1, t1, "org"},
		{1, "T-A", 1, 1, t1, "org"}, {1, "T-A", 1, 1, t1, "team"}, {1, "T-B", 1, 1, t1, "team"},
		{1, capacityTeamSetKey("T-A", "T-B"), 1, 1, t1, "teamset"},
	})
	wantCapacityReads(t, "pre-roll day P, set T-A+T-B", capacityTeamSet(ctx, t, client, preRoll, "T-A", "T-B"), "throughput=[1 1] backlog=1 doublySeen=[2026-10-19:1]")
	seedCapacityTeamView(ctx, t, admin, retracted, append(capacityTeamSetRows(t1),
		capacityTeamViewRow{1, capacityTeamSetKey("T-A", "T-B"), 0, 0, t2, "teamset"}, capacityTeamViewRow{1, capacityTeamSetKey("T-A", "T-B", "T-C"), 0, 0, t2, "teamset"}))
	wantCapacityReads(t, "retracted team-set rows, set T-A+T-B", capacityTeamSet(ctx, t, client, retracted, "T-A", "T-B"), "throughput=[1] backlog=1 doublySeen=[]")

	const orgRowsOnly, withTeamSet, planted = "org-10665-cap-noop-org", "org-10665-cap-noop-teamset", "org-10665-cap-plant-row"
	noCoOwned := []capacityTeamViewRow{{1, "T-A", 1, 1, t1, "org"}, {1, "T-C", 1, 1, t1, "org"}, {1, "T-A", 1, 1, t1, "team"}, {1, "T-C", 1, 1, t1, "team"}}
	seedCapacityTeamView(ctx, t, admin, orgRowsOnly, noCoOwned)
	seedCapacityTeamView(ctx, t, admin, withTeamSet, append(append([]capacityTeamViewRow{}, noCoOwned...),
		capacityTeamViewRow{1, "T-A", 1, 1, t1, "teamset"}, capacityTeamViewRow{1, "T-C", 1, 1, t1, "teamset"}))
	seedCapacityTeamView(ctx, t, admin, planted, append(append([]capacityTeamViewRow{}, noCoOwned...), capacityTeamViewRow{1, capacityTeamSetKey("T-A", "T-B"), 900, 900, t1, "teamset"}))
	wantCapacityReads(t, "no co-owned item, set T-A+T-C, org rows only", capacityTeamSet(ctx, t, client, orgRowsOnly, "T-A", "T-C"), "throughput=[2] backlog=2 doublySeen=[]")
	wantCapacityReads(t, "no co-owned item, set T-A+T-C, team-set rows", capacityTeamSet(ctx, t, client, withTeamSet, "T-A", "T-C"), "throughput=[2] backlog=2 doublySeen=[2026-10-19:0]")
	for _, teams := range [][]string{{"T-A"}, {"T-B"}, {"T-C"}, nil} {
		wantCapacityReads(t, fmt.Sprintf("planted team-set row, %v", teams),
			capacityTeamSet(ctx, t, client, planted, teams...)+" "+capacityServed(ctx, t, client, planted, teams...),
			capacityTeamSet(ctx, t, client, orgRowsOnly, teams...)+" "+capacityServed(ctx, t, client, orgRowsOnly, teams...))
	}
}
