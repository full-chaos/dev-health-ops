//go:build integration

package home

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	stdclickhouse "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/explain"
)

// The cells of the value of a team set (CHAOS-10665): the Home value and spark of the team metrics and the explain
// value of a team set read the team-set rows (row_view 'teamset'), so an item that two teams of the set own counts
// once, also when its primary team is outside the set. Their writer is not merged: the cells plant the rows.
//
// Shared plant (synthetic): teams T-A, T-B, T-C of scope S1, day D (homeTeamViewDays, second day). Item X: primary
// T-A, co-owner T-B. Item Y: primary T-C, co-owners T-A and T-B. Org rows: T-A = X, T-C = Y. Team rows: T-A = X + Y,
// T-B = X + Y, T-C = Y. Team-set rows: "T-A<US>T-B" = X, "T-A<US>T-B<US>T-C" = Y. X completes 1 item (cycle 10 h,
// blocked 2 h), Y 1 item (cycle 30 h, blocked 4 h).

// teamSetKey is the team_id of a team-set row: the sorted owning team ids joined by U+001F.
func teamSetKey(teams ...string) string { return strings.Join(teams, "\x1f") }

// teamSetRow is one stored row of both tables. n 0 is a retraction row (a row of zeros) of both.
type teamSetRow struct {
	day            time.Time
	key, view      string
	n              uint32
	cycle, blocked float64
	at             time.Time
}

func seedTeamSet(ctx context.Context, t *testing.T, admin stdclickhouse.Conn, org string, rows []teamSetRow) {
	t.Helper()
	for _, row := range rows {
		var cycle *float64
		if row.n > 0 {
			cycle = &row.cycle
		}
		if err := admin.Exec(ctx, `INSERT INTO work_item_metrics_daily
			(day, provider, work_scope_id, team_id, team_name, items_completed, cycle_time_p50_hours, computed_at, org_id, row_view)
			VALUES (?, 'jira', 'S1', ?, ?, ?, ?, ?, ?, ?)`, row.day, row.key, row.key, row.n, cycle, row.at, org, row.view); err != nil {
			t.Fatalf("insert work item row %+v: %v", row, err)
		}
		if err := admin.Exec(ctx, `INSERT INTO work_item_state_durations_daily
			(day, provider, work_scope_id, team_id, team_name, status, duration_hours, items_touched, computed_at, org_id, row_view)
			VALUES (?, 'jira', 'S1', ?, ?, 'blocked', ?, ?, ?, ?, ?)`, row.day, row.key, row.key, row.blocked, row.n, row.at, org, row.view); err != nil {
			t.Fatalf("insert state row %+v: %v", row, err)
		}
	}
}

// teamSetPlant is the shared plant on day d.
func teamSetPlant(d, at time.Time) []teamSetRow {
	return []teamSetRow{
		{d, "T-A", "org", 1, 10, 2, at}, {d, "T-C", "org", 1, 30, 4, at},
		{d, "T-A", "team", 2, 20, 6, at}, {d, "T-B", "team", 2, 20, 6, at}, {d, "T-C", "team", 1, 30, 4, at},
		{d, teamSetKey("T-A", "T-B"), "teamset", 1, 10, 2, at}, {d, teamSetKey("T-A", "T-B", "T-C"), "teamset", 1, 30, 4, at},
	}
}

// teamSetHome is the served Home cycle_time (days), throughput and blocked_work of the request: value, presence and
// the spark values.
func teamSetHome(ctx context.Context, t *testing.T, client QueryClient, org string, teams ...string) string {
	t.Helper()
	resp := homeTeamViewResponse(ctx, t, client, org, teams...)
	var parts []string
	for _, metric := range []string{"cycle_time", "throughput", "blocked_work"} {
		for _, d := range resp.Deltas {
			if d.Metric == metric {
				var spark []string
				for _, point := range d.Spark {
					spark = append(spark, fmt.Sprintf("%.6g", point.Value))
				}
				parts = append(parts, fmt.Sprintf("%s=%.6g has=%v spark=[%s]", metric, d.Value, d.HasData, strings.Join(spark, " ")))
			}
		}
	}
	return strings.Join(parts, "; ")
}

// teamSetExplainResponse is the explain response of a metric for the request, in the Home windows.
func teamSetExplainResponse(ctx context.Context, t *testing.T, client QueryClient, org, metric string, teams ...string) *explain.Response {
	t.Helper()
	params := explain.Params{Metric: metric, ScopeLevel: "org"}
	if teams != nil {
		params.ScopeLevel, params.ScopeIDs = "team", teams
	}
	var err error
	if params.StartDay, params.EndDay, params.CompareStart, params.CompareEnd, err = TimeWindow(DefaultFilters(), homeTeamViewNow()); err != nil {
		t.Fatal(err)
	}
	reader, err := explain.NewReader(client)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := explain.BuildExplainResponse(ctx, reader, org, params)
	if err != nil {
		t.Fatalf("%s %v explain: %v", metric, teams, err)
	}
	return resp
}

// teamSetExplain is the explain value of cycle_time (days), throughput and blocked_work of the request.
func teamSetExplain(ctx context.Context, t *testing.T, client QueryClient, org string, teams ...string) string {
	t.Helper()
	var parts []string
	for _, metric := range []string{"cycle_time", "throughput", "blocked_work"} {
		resp := teamSetExplainResponse(ctx, t, client, org, metric, teams...)
		parts = append(parts, fmt.Sprintf("%s=%.6g has=%v", metric, resp.Value, resp.HasData))
	}
	return strings.Join(parts, "; ")
}

// teamSetExplainDigest is the sha256 prefix of the whole served explain JSON of the three metrics.
func teamSetExplainDigest(ctx context.Context, t *testing.T, client QueryClient, org string, teams ...string) string {
	t.Helper()
	var all []byte
	for _, metric := range []string{"cycle_time", "throughput", "wip_saturation", "blocked_work"} {
		served, err := json.Marshal(teamSetExplainResponse(ctx, t, client, org, metric, teams...))
		if err != nil {
			t.Fatal(err)
		}
		all = append(append(all, served...), '\n')
	}
	digest := sha256.Sum256(all)
	return fmt.Sprintf("%x", digest[:6])
}

// X and Y once each: cycle avg(10, 30) h = 0.833333 d, throughput 2, blocked 2 + 4 = 6.
const teamSetBothItems = "cycle_time=0.833333 has=true spark=[0.833333]; throughput=2 has=true spark=[2]; blocked_work=6 has=true spark=[6]"

// RED CELL. A team set counts an item that two of its teams own once, also when its primary team is outside the set:
// [T-A, T-B] and [T-B, T-C] read X and Y once each (the org form reads X only, or Y only). One team and no team are
// as before. The cycle time is an average over the read rows (a non-additive measure, approximate for a team set: the
// team-set rows hold one p50 per owning set); the cell compares it to 6 digits.
func TestHomeTeamSetCountsACoOwnedItemOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, client := newHomeTestClickHouse(ctx, t)
	_, d := homeTeamViewDays()
	at, _, _ := homeTeamViewVersions()
	const o1, o2, o3 = "org-10665-set-o1", "org-10665-set-o2", "org-10665-set-o3"
	seedTeamSet(ctx, t, admin, o1, teamSetPlant(d, at))
	// O2 holds the same team ids: 5 items of T-A. It never reads into O1.
	seedTeamSet(ctx, t, admin, o2, []teamSetRow{{d, "T-A", "org", 5, 50, 10, at}, {d, "T-A", "team", 5, 50, 10, at}, {d, "T-A", "teamset", 5, 50, 10, at}})
	// O3 holds Y only: no team of [T-A, T-B] is its primary team.
	seedTeamSet(ctx, t, admin, o3, []teamSetRow{
		{d, "T-C", "org", 1, 30, 4, at}, {d, "T-A", "team", 1, 30, 4, at}, {d, "T-B", "team", 1, 30, 4, at},
		{d, "T-C", "team", 1, 30, 4, at}, {d, teamSetKey("T-A", "T-B", "T-C"), "teamset", 1, 30, 4, at},
	})
	wantHome(t, "set T-A+T-B throughput, cycle, blocked", teamSetHome(ctx, t, client, o1, "T-A", "T-B"), teamSetBothItems)
	wantHome(t, "set T-B+T-C throughput, cycle, blocked", teamSetHome(ctx, t, client, o1, "T-B", "T-C"), teamSetBothItems)
	wantHome(t, "set T-A+T-B, Y alone (primary T-C outside the set)", teamSetHome(ctx, t, client, o3, "T-A", "T-B"),
		"cycle_time=1.25 has=true spark=[1.25]; throughput=1 has=true spark=[1]; blocked_work=4 has=true spark=[4]")
	// One team reads the team view, no team the org view: unchanged.
	wantHome(t, "one team T-A", teamSetHome(ctx, t, client, o1, "T-A"), teamSetBothItems)
	wantHome(t, "no team", teamSetHome(ctx, t, client, o1), teamSetBothItems)
	// Control: O2's own rows are read for O2.
	wantHome(t, "O2 set T-A+T-B (control)", teamSetHome(ctx, t, client, o2, "T-A", "T-B"),
		"cycle_time=2.08333 has=true spark=[2.08333]; throughput=5 has=true spark=[5]; blocked_work=10 has=true spark=[10]")
}

// The explain value of a team set reads the same rows as the Home value.
func TestExplainTeamSetCountsACoOwnedItemOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, client := newHomeTestClickHouse(ctx, t)
	_, d := homeTeamViewDays()
	at, _, _ := homeTeamViewVersions()
	const o1, o2 = "org-10665-explain-o1", "org-10665-explain-o2"
	seedTeamSet(ctx, t, admin, o1, teamSetPlant(d, at))
	seedTeamSet(ctx, t, admin, o2, []teamSetRow{{d, "T-A", "org", 5, 50, 10, at}, {d, "T-A", "team", 5, 50, 10, at}, {d, "T-A", "teamset", 5, 50, 10, at}})
	const both = "cycle_time=0.833333 has=true; throughput=2 has=true; blocked_work=6 has=true"
	wantHome(t, "explain set T-A+T-B", teamSetExplain(ctx, t, client, o1, "T-A", "T-B"), both)
	wantHome(t, "explain set T-B+T-C", teamSetExplain(ctx, t, client, o1, "T-B", "T-C"), both)
	wantHome(t, "explain one team T-A", teamSetExplain(ctx, t, client, o1, "T-A"), both)
	wantHome(t, "explain no team", teamSetExplain(ctx, t, client, o1), both)
	wantHome(t, "explain O2 set T-A+T-B (control)", teamSetExplain(ctx, t, client, o2, "T-A", "T-B"),
		"cycle_time=2.08333 has=true; throughput=5 has=true; blocked_work=10 has=true")
}

// The org form where no live team-set row exists: a day before the writer (P, org rows only) reads its org rows, and a
// (day, scope) whose team-set rows are all retracted reads its live org rows, never 0.
func TestHomeTeamSetFallsBackToTheOrgForm(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, client := newHomeTestClickHouse(ctx, t)
	p, d := homeTeamViewDays()
	at, later, _ := homeTeamViewVersions()
	const preRoll, retracted = "org-10665-fallback-preroll", "org-10665-fallback-retracted"
	seedTeamSet(ctx, t, admin, preRoll, append(teamSetPlant(d, at), teamSetRow{p, "T-A", "org", 1, 10, 2, at}, teamSetRow{p, "T-C", "org", 1, 30, 4, at}))
	seedTeamSet(ctx, t, admin, retracted, append(teamSetPlant(d, at),
		teamSetRow{d, teamSetKey("T-A", "T-B"), "teamset", 0, 0, 0, later}, teamSetRow{d, teamSetKey("T-A", "T-B", "T-C"), "teamset", 0, 0, 0, later}))
	// Day P reads the org row of T-A (1 item, 10 h, 2 h; T-C is outside the set), day D the team-set rows of X and Y.
	// cycle_time = avg(10, 10, 30) h = 0.694444 d over the rows; per day P 10 h, D 20 h.
	wantHome(t, "pre-roll day P reads the org form", teamSetHome(ctx, t, client, preRoll, "T-A", "T-B"),
		"cycle_time=0.694444 has=true spark=[0.416667 0.833333]; throughput=3 has=true spark=[1 2]; blocked_work=8 has=true spark=[2 6]")
	const orgForm = "cycle_time=0.416667 has=true spark=[0.416667]; throughput=1 has=true spark=[1]; blocked_work=2 has=true spark=[2]"
	wantHome(t, "retracted team-set rows read the live org rows", teamSetHome(ctx, t, client, retracted, "T-A", "T-B"), orgForm)
	wantHome(t, "explain, retracted team-set rows", teamSetExplain(ctx, t, client, retracted, "T-A", "T-B"),
		"cycle_time=0.416667 has=true; throughput=1 has=true; blocked_work=2 has=true")
}

// teamSetNoCoOwnedPlant is a day with no co-owned item: X' of T-A and Z of T-C. Their team-set rows are the org rows
// key for key (one owner: the plain team id), as the writer stores them.
func teamSetNoCoOwnedPlant(d, at time.Time, teamSet bool) []teamSetRow {
	rows := []teamSetRow{
		{d, "T-A", "org", 1, 10, 2, at}, {d, "T-C", "org", 1, 30, 4, at}, {d, "T-A", "team", 1, 10, 2, at}, {d, "T-C", "team", 1, 30, 4, at},
	}
	if teamSet {
		rows = append(rows, teamSetRow{d, "T-A", "teamset", 1, 10, 2, at}, teamSetRow{d, "T-C", "teamset", 1, 30, 4, at})
	}
	return rows
}

// No co-owned item: the team-set rows change no served byte of Home or explain, for every request form; both answers
// are main's (golden from the pin).
func TestHomeTeamSetIsANoOpWithoutACoOwnedItem(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, client := newHomeTestClickHouse(ctx, t)
	_, d := homeTeamViewDays()
	at, _, _ := homeTeamViewVersions()
	const orgRowsOnly, withTeamSet = "org-10665-noop-org", "org-10665-noop-teamset"
	seedTeamSet(ctx, t, admin, orgRowsOnly, teamSetNoCoOwnedPlant(d, at, false))
	seedTeamSet(ctx, t, admin, withTeamSet, teamSetNoCoOwnedPlant(d, at, true))
	for _, pin := range teamSetNoOpPins {
		for _, org := range []string{orgRowsOnly, withTeamSet} {
			wantHome(t, fmt.Sprintf("%s served Home %v", org, pin.teams), homeServedDigest(ctx, t, client, org, pin.teams...), pin.home)
			wantHome(t, fmt.Sprintf("%s served explain %v", org, pin.teams), teamSetExplainDigest(ctx, t, client, org, pin.teams...), pin.explain)
		}
	}
}

// teamSetNoOpPins are the served digests of the org rows alone, pinned from the base run (main 92347a01dc53, Go run
// 46794753812, job 143166918151, "PIN" log lines of the red commit).
var teamSetNoOpPins = []struct {
	teams         []string
	home, explain string
}{
	{[]string{"T-A", "T-B"}, "9f1a32742711", "c69e330a3c3a"},
	{[]string{"T-A", "T-C"}, "db3c16c5bcd7", "2e166739e586"},
	{[]string{"T-A"}, "9385de75ce5f", "c69e330a3c3a"},
	{nil, "be99bbd09fea", "e003e0865666"},
}

// A team-set row (huge values, key "T-A<US>T-B") leaves every reader of one team and of no team as it is: the whole
// served Home and explain answers equal those without the row.
func TestTeamSetRowLeavesOneTeamAndOrgAnswersAsTheyAre(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, client := newHomeTestClickHouse(ctx, t)
	_, d := homeTeamViewDays()
	at, _, _ := homeTeamViewVersions()
	const plain, planted = "org-10665-plant-none", "org-10665-plant-row"
	seedTeamSet(ctx, t, admin, plain, teamSetNoCoOwnedPlant(d, at, false))
	seedTeamSet(ctx, t, admin, planted, append(teamSetNoCoOwnedPlant(d, at, false), teamSetRow{d, teamSetKey("T-A", "T-B"), "teamset", 900, 9000, 900, at}))
	for _, teams := range [][]string{{"T-A"}, {"T-B"}, {"T-C"}, nil} {
		wantHome(t, fmt.Sprintf("served Home %v", teams), homeServedDigest(ctx, t, client, planted, teams...), homeServedDigest(ctx, t, client, plain, teams...))
		wantHome(t, fmt.Sprintf("served explain %v", teams), teamSetExplainDigest(ctx, t, client, planted, teams...), teamSetExplainDigest(ctx, t, client, plain, teams...))
	}
}
