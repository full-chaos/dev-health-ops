//go:build integration

package home

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	stdclickhouse "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/explain"
)

// The cells of the rows grouped by team (CHAOS-14771). With no team or a team set, the Home driver rows of a team
// metric (the summary sentence and the signal captions) and the explain contributor and driver rows have one row per
// team: each row is that team's one-team read, the served team view. The headline value of no team and of a team set
// keeps the org view (each item once). Team T-A is the primary team of the item of scope S1; team T-B co-owns it, so
// T-B has team rows only. The comparison day holds a measured 0 (one item in progress, none completed), the current
// day one completed item. Only work_item_metrics_daily is written: throughput is the metric read.

const groupedTeamA, groupedTeamB = "T-A", "T-B"

// groupedDays: c is a day of the comparison window of homeTeamViewNow, d a day of its current window.
func groupedDays() (c, d time.Time) {
	_, d = homeTeamViewDays()
	return homeTeamViewCompareDay(), d
}

// groupedRow is one stored work_item_metrics_daily row of scope S1. A live row holds one item in progress
// (wip_count_end_of_day 1), so a row of 0 completed items is a measured 0; zeros is a retraction row (a row of zeros).
type groupedRow struct {
	day       time.Time
	team      string
	view      string
	completed uint32
	at        time.Time
	zeros     bool
}

func seedGrouped(ctx context.Context, t *testing.T, admin stdclickhouse.Conn, org string, rows []groupedRow) {
	t.Helper()
	for _, row := range rows {
		completed, wip := row.completed, uint32(1)
		if row.zeros {
			completed, wip = 0, 0
		}
		if err := admin.Exec(ctx, `INSERT INTO work_item_metrics_daily
			(day, provider, work_scope_id, team_id, team_name, items_completed, wip_count_end_of_day, computed_at, org_id, row_view)
			VALUES (?, 'jira', 'S1', ?, ?, ?, ?, ?, ?, ?)`,
			row.day, row.team, row.team, completed, wip, row.at, org, row.view); err != nil {
			t.Fatalf("insert work item row %+v: %v", row, err)
		}
	}
}

// groupedCoOwnerRows: the org writer's rows of T-A (0, then 1) and the team rows of T-A and of the co-owner T-B
// (0, then 1 each). T-B has no org row.
func groupedCoOwnerRows() []groupedRow {
	c, d := groupedDays()
	t1, _, _ := homeTeamViewVersions()
	return []groupedRow{
		{c, groupedTeamA, "org", 0, t1, false}, {d, groupedTeamA, "org", 1, t1, false},
		{c, groupedTeamA, "team", 0, t1, false}, {d, groupedTeamA, "team", 1, t1, false},
		{c, groupedTeamB, "team", 0, t1, false}, {d, groupedTeamB, "team", 1, t1, false},
	}
}

// groupedFilters is the Home request of no team (teams nil) or of a team set.
func groupedFilters(teams []string) Filters {
	f := DefaultFilters()
	if teams != nil {
		f.Scope = ScopeFilter{Level: "team", IDs: teams}
	}
	return f
}

// groupedDriverIDs is the throughput driver ids of the two Home driver readers for the request, with the request's
// own windows and scope filter: the summary sentence read (fetchMetricDriverDelta) and the signal caption read
// (fetchMetricDriversBatch). The move is a rise from a measured 0, ranked by the absolute rise.
func groupedDriverIDs(ctx context.Context, t *testing.T, client QueryClient, org string, teams []string) (summary, captions []string) {
	t.Helper()
	f, now := groupedFilters(teams), homeTeamViewNow()
	start, end, compareStart, compareEnd, err := TimeWindow(f, now)
	if err != nil {
		t.Fatal(err)
	}
	filter, bindings, err := scopeFilterForMetric(ctx, client, metricScope("throughput"), f, org, "team_id", "repo_id", now)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := fetchMetricDriverDelta(ctx, client, metricTable("throughput"), metricColumn("throughput"), metricGroup("throughput"),
		start, end, compareStart, compareEnd, filter, bindings, org, 3, "", true)
	if err != nil {
		t.Fatalf("%v summary driver read: %v", teams, err)
	}
	for _, row := range rows {
		summary = append(summary, row.ID)
	}
	batch, err := fetchMetricDriversBatch(ctx, client, []driverBatchMetric{{Metric: "throughput", ScopeFilter: filter, FromZero: true}},
		start, end, compareStart, compareEnd, bindings, org, driverCaptionLimit)
	if err != nil {
		t.Fatalf("%v caption driver read: %v", teams, err)
	}
	for _, row := range batch["throughput"] {
		captions = append(captions, row.ID)
	}
	sort.Strings(summary)
	sort.Strings(captions)
	return summary, captions
}

// groupedHomeThroughput is the served Home throughput of the request: value, presence and the prior value.
func groupedHomeThroughput(ctx context.Context, t *testing.T, client QueryClient, org string, teams []string) string {
	t.Helper()
	resp, err := BuildResponse(ctx, client, nil, org, groupedFilters(teams), homeTeamViewNow())
	if err != nil {
		t.Fatalf("%v BuildResponse: %v", teams, err)
	}
	for _, d := range resp.Deltas {
		if d.Metric == "throughput" {
			prior := "nil"
			if d.PriorValue != nil {
				prior = fmt.Sprintf("%g", *d.PriorValue)
			}
			return fmt.Sprintf("value=%g has=%v prior=%s", d.Value, d.HasData, prior)
		}
	}
	return "missing"
}

// groupedExplain is the explain throughput response of the request, in the Home windows.
func groupedExplain(ctx context.Context, t *testing.T, client QueryClient, org string, teams []string) *explain.Response {
	t.Helper()
	start, end, compareStart, compareEnd, err := TimeWindow(groupedFilters(teams), homeTeamViewNow())
	if err != nil {
		t.Fatal(err)
	}
	reader, err := explain.NewReader(client)
	if err != nil {
		t.Fatal(err)
	}
	params := explain.Params{Metric: "throughput", ScopeLevel: "org", StartDay: start, EndDay: end, CompareStart: compareStart, CompareEnd: compareEnd}
	if teams != nil {
		params.ScopeLevel, params.ScopeIDs = "team", teams
	}
	resp, err := explain.BuildExplainResponse(ctx, reader, org, params)
	if err != nil {
		t.Fatalf("%v explain: %v", teams, err)
	}
	return resp
}

// groupedRows is each row as id=value/delta/has_data/has_prior_data, sorted by id.
func groupedRows(rows []explain.Contributor) string {
	parts := make([]string, 0, len(rows))
	for _, row := range rows {
		delta := "null"
		if row.DeltaPct != nil {
			delta = fmt.Sprintf("%g", *row.DeltaPct)
		}
		parts = append(parts, fmt.Sprintf("%s=%g/%s/%v/%v", row.ID, row.Value, delta, row.HasData, row.HasPriorData))
	}
	sort.Strings(parts)
	return "[" + strings.Join(parts, " ") + "]"
}

// groupedExplainRows is the headline value, the contributor rows and the driver rows of an explain response.
func groupedExplainRows(resp *explain.Response) string {
	return fmt.Sprintf("value=%g contributors=%s drivers=%s", resp.Value, groupedRows(resp.Contributors), groupedRows(resp.Drivers))
}

func groupedRequests() []struct {
	name  string
	teams []string
} {
	return []struct {
		name  string
		teams []string
	}{{"no team", nil}, {"team set [T-A, T-B]", []string{groupedTeamA, groupedTeamB}}}
}

// RED CELL. No team and a team set: the throughput driver rows of both Home driver readers hold the co-owner T-B,
// whose team rows rose from a measured 0 to 1, as its one-team read does. The org form has no row of T-B.
func TestHomeGroupedDriversReadEachTeamsView(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, client := newHomeTestClickHouse(ctx, t)
	const org = "org-14771-home-grouped"
	seedGrouped(ctx, t, admin, org, groupedCoOwnerRows())
	for _, request := range groupedRequests() {
		summary, captions := groupedDriverIDs(ctx, t, client, org, request.teams)
		for _, reader := range []struct {
			name string
			ids  []string
		}{{"summary", summary}, {"caption", captions}} {
			if !slices.Contains(reader.ids, groupedTeamB) || !slices.Contains(reader.ids, groupedTeamA) {
				t.Errorf("%s, %s driver read: driver T-B missing or T-A missing: ids %v, want [T-A T-B] (each team's one-team read)",
					request.name, reader.name, reader.ids)
			}
		}
	}
}

// The headline value of no team and of a team set keeps the org view: throughput 1 (the one item, once), never 2 (the
// sum of the team rows). The explain contributor rows read each team's view: T-A 1 and T-B 1, so the rows sum above the
// value (2 against 1), by design.
func TestHomeExplainGroupedHeadlineStaysOrg(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, client := newHomeTestClickHouse(ctx, t)
	const org = "org-14771-home-headline"
	seedGrouped(ctx, t, admin, org, groupedCoOwnerRows())
	for _, request := range groupedRequests() {
		wantHome(t, request.name+": Home throughput", groupedHomeThroughput(ctx, t, client, org, request.teams), "value=1 has=true prior=0")
		resp := groupedExplain(ctx, t, client, org, request.teams)
		if resp.Value != 1 {
			t.Errorf("%s: explain throughput value %g, want 1 (the org view: the item once)", request.name, resp.Value)
		}
		sum := 0.0
		for _, row := range resp.Contributors {
			sum += row.Value
		}
		if sum != 2 {
			t.Errorf("%s: explain contributor rows %s sum to %g, want 2 (T-A 1 and T-B 1: the rows sum above the value 1)",
				request.name, groupedRows(resp.Contributors), sum)
		}
	}
}

// Live first: the newest team row of T-A on the current day is a retraction row (a row of zeros) over a live org row
// of 1, and an older team row of 5. The grouped row of T-A reads the live org row: 1, never 0 and never 5.
func TestHomeExplainGroupedLiveFirst(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, client := newHomeTestClickHouse(ctx, t)
	c, d := groupedDays()
	t1, t2, _ := homeTeamViewVersions()
	const org = "org-14771-home-live"
	seedGrouped(ctx, t, admin, org, []groupedRow{
		{c, groupedTeamA, "org", 0, t1, false}, {d, groupedTeamA, "org", 1, t1, false},
		{d, groupedTeamA, "team", 5, t1, false}, {d, groupedTeamA, "team", 0, t2, true},
	})
	for _, request := range groupedRequests() {
		summary, captions := groupedDriverIDs(ctx, t, client, org, request.teams)
		wantHome(t, request.name+": summary drivers", fmt.Sprint(summary), "[T-A]")
		wantHome(t, request.name+": caption drivers", fmt.Sprint(captions), "[T-A]")
		wantHome(t, request.name+": explain", groupedExplainRows(groupedExplain(ctx, t, client, org, request.teams)),
			"value=1 contributors=[T-A=1/null/true/false] drivers=[T-A=1/null/true/true]")
	}
}

// Two organizations never mix: org O2 holds team rows of T-B (0, then 5) and of T-A (0, then 50); org O1 holds the org
// rows of T-A only. O1 reads T-A 1 and no T-B row; the control reads O2's rows of T-B and T-A.
func TestHomeExplainGroupedNeverMixesTwoOrgs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, client := newHomeTestClickHouse(ctx, t)
	c, d := groupedDays()
	t1, _, _ := homeTeamViewVersions()
	const orgOne, orgTwo = "org-14771-home-two-o1", "org-14771-home-two-o2"
	seedGrouped(ctx, t, admin, orgOne, []groupedRow{{c, groupedTeamA, "org", 0, t1, false}, {d, groupedTeamA, "org", 1, t1, false}})
	seedGrouped(ctx, t, admin, orgTwo, []groupedRow{
		{c, groupedTeamB, "team", 0, t1, false}, {d, groupedTeamB, "team", 5, t1, false},
		{c, groupedTeamA, "team", 0, t1, false}, {d, groupedTeamA, "team", 50, t1, false},
	})
	for _, request := range groupedRequests() {
		summary, captions := groupedDriverIDs(ctx, t, client, orgOne, request.teams)
		wantHome(t, "O1 "+request.name+": summary drivers", fmt.Sprint(summary), "[T-A]")
		wantHome(t, "O1 "+request.name+": caption drivers", fmt.Sprint(captions), "[T-A]")
		wantHome(t, "O1 "+request.name+": explain", groupedExplainRows(groupedExplain(ctx, t, client, orgOne, request.teams)),
			"value=1 contributors=[T-A=1/null/true/false] drivers=[T-A=1/null/true/true]")
	}
	// The control: O2's own grouped rows (team rows only, so its org-view headline has no data).
	wantHome(t, "O2 no team: explain", groupedExplainRows(groupedExplain(ctx, t, client, orgTwo, nil)),
		"value=0 contributors=[T-A=50/null/true/false T-B=5/null/true/false] drivers=[T-A=50/null/true/true T-B=5/null/true/true]")
}

// No team row is stored (today's data): the grouped rows equal the org form. Rows: the org writer's rows (a legacy row
// retracted by a row of zeros, an org row, a scope row that the org view does not read) of T-A and the org rows of
// T-B. The wants are hand-computed and hold at the pin (the org form) and at the head: every served column of the
// Home driver rows (their ids) and of the explain contributor and driver rows.
func TestHomeExplainGroupedNoOp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, client := newHomeTestClickHouse(ctx, t)
	c, d := groupedDays()
	t1, t2, t3 := homeTeamViewVersions()
	const org = "org-14771-home-noop"
	seedGrouped(ctx, t, admin, org, []groupedRow{
		{c, groupedTeamA, "", 0, t1, false},
		{d, groupedTeamA, "", 7, t1, false}, {d, groupedTeamA, "", 0, t3, true},
		{d, groupedTeamA, "org", 3, t2, false}, {d, groupedTeamA, "scope", 6, t2, false},
		{c, groupedTeamB, "org", 0, t1, false}, {d, groupedTeamB, "org", 2, t2, false},
	})
	// T-A: current day org 3 (the legacy key's newest row is its retraction row; the scope row is not read), prior the
	// legacy 0. T-B: org 2, prior 0. Value 3 + 2 = 5 against 0.
	for _, request := range groupedRequests() {
		summary, captions := groupedDriverIDs(ctx, t, client, org, request.teams)
		wantHome(t, request.name+": summary drivers", fmt.Sprint(summary), "[T-A T-B]")
		wantHome(t, request.name+": caption drivers", fmt.Sprint(captions), "[T-A T-B]")
		wantHome(t, request.name+": Home throughput", groupedHomeThroughput(ctx, t, client, org, request.teams), "value=5 has=true prior=0")
		wantHome(t, request.name+": explain", groupedExplainRows(groupedExplain(ctx, t, client, org, request.teams)),
			"value=5 contributors=[T-A=3/null/true/false T-B=2/null/true/false] drivers=[T-A=3/null/true/true T-B=2/null/true/true]")
	}
}
