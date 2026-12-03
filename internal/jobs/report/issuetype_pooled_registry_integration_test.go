//go:build integration

package report

import (
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily"
)

// The AI report charts lead_p50_hours (issue_type_metrics_daily) as the upper median over the window's completed work
// item copies of each bucket, never as the mean of the stored per-day medians. Every cell inserts work_items (and
// work_item_team_attributions) rows, runs the REAL work_item_issue_type daily writer and charts through the real
// adapter; the Go reference (upper median, the writer's rule) only computes the expected values from the seed.

const issueTypeLeadMetric = "lead_p50_hours"

// issueTypeTestNormalizer keeps the provider's type (no label): every seeded item is one issue type.
type issueTypeTestNormalizer struct{}

func (issueTypeTestNormalizer) NormalizeType(_, typeRaw string, _ []string) string { return typeRaw }

// computeIssueTypes runs the real work_item_issue_type daily writer for each day, in order.
func (e *pooledEnv) computeIssueTypes(org string, repos []string, days ...time.Time) {
	e.t.Helper()
	executor, err := daily.NewWorkItemIssueTypeExecutor(e.conn, issueTypeTestNormalizer{})
	if err != nil {
		e.t.Fatal(err)
	}
	ids := make([]daily.RepositoryID, 0, len(repos))
	for _, repo := range repos {
		ids = append(ids, daily.RepositoryID(repo))
	}
	for _, day := range days {
		e.n++
		run := daily.Run{ID: fmt.Sprintf("issue-type-%s-%d", org, e.n), OrganizationID: org, TargetDay: day}
		part := daily.Partition{ID: fmt.Sprintf("issue-type-part-%s-%d", org, e.n), RunID: run.ID, RepoIDs: ids}
		if _, err := executor.ComputeFamily(e.ctx, run, part); err != nil {
			e.t.Fatal(err)
		}
	}
}

// storedIssueTypeLeads is every lead_p50_hours of the newest row of each key of the day that holds one, sorted.
func (e *pooledEnv) storedIssueTypeLeads(org string, day time.Time) []float64 {
	e.t.Helper()
	var values []float64
	row := e.conn.QueryRow(e.ctx, `SELECT arraySort(groupArray(toFloat64(assumeNotNull(lead))))
FROM (
    SELECT tupleElement(argMax(tuple(lead_p50_hours), computed_at), 1) AS lead
    FROM issue_type_metrics_daily
    WHERE org_id = ? AND day = ?
    GROUP BY repo_id, provider, team_id, issue_type_norm
)
WHERE isNotNull(lead)`, org, day.Format(time.DateOnly))
	if err := row.Scan(&values); err != nil {
		e.t.Fatal(err)
	}
	return values
}

func (e *pooledEnv) issueTypeChart(spec ChartSpec) map[string]float64 {
	e.t.Helper()
	spec.Metric = issueTypeLeadMetric
	adapter := &ClickHouseQueryAdapter{conn: e.conn, now: func() time.Time { return time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC) }}
	result, err := adapter.executeChart(e.ctx, spec)
	if err != nil {
		e.t.Fatalf("%s chart %+v: %v", issueTypeLeadMetric, spec, err)
	}
	return pointsOf(result)
}

func issueTypeSpec(org, chartType, groupBy string, start, end time.Time) ChartSpec {
	return ChartSpec{ChartType: chartType, GroupBy: groupBy, OrganizationID: org,
		TimeRangeStart: start.Format(time.DateOnly), TimeRangeEnd: end.Format(time.DateOnly)}
}

// upperMedian is the writer's median (workitemengine.ComputeIssueTypeMetricsDaily): the sorted sample at index n / 2.
func upperMedian(values []float64) float64 {
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	return sorted[len(sorted)/2]
}

// leadItems inserts one completed copy per lead hour (no start time), ids prefix-0, prefix-1, ...
func (e *pooledEnv) leadItems(org, repo, prefix string, day time.Time, leads ...float64) {
	e.t.Helper()
	for i, lead := range leads {
		e.insertWorkItem(org, done(repo, fmt.Sprintf("%s-%d", prefix, i), day, lead, -1))
	}
}

// The parent ticket's numbers: day 1 completes 3 items (lead 50, 58, 60: stored median 58), day 2 completes 7 (4..16:
// stored median 10). The chart over both days is the upper median of the 10 items (14): not the mean of the two stored
// days (34), and not the linear median (13). A chart of one day is the writer's stored value of that day.
func TestRegistryIssueTypeLeadP50Pool(t *testing.T) {
	e := startPooledEnv(t)
	org := e.newOrg()
	const repo = "14842000-0000-4000-8000-0000000000a1"
	day1, day2 := []float64{50, 58, 60}, []float64{4, 6, 8, 10, 12, 14, 16}
	e.leadItems(org, repo, "d1", workItemDay1, day1...)
	e.leadItems(org, repo, "d2", workItemDay2, day2...)
	e.computeIssueTypes(org, []string{repo}, workItemDay1, workItemDay2)

	storedMean := 0.0
	for _, day := range []struct {
		at    time.Time
		leads []float64
	}{{workItemDay1, day1}, {workItemDay2, day2}} {
		want := upperMedian(day.leads)
		stored := e.storedIssueTypeLeads(org, day.at)
		if len(stored) != 1 || !near(stored[0], want) {
			t.Fatalf("%s: the writer stored %v, want [%v]: the seed does not reach the cell", day.at.Format(time.DateOnly), stored, want)
		}
		storedMean += stored[0] / 2
		mustEqual(t, "one-day bucket = the stored row", e.issueTypeChart(issueTypeSpec(org, "line", "day", day.at, day.at)),
			day.at.Format(time.DateOnly), stored[0])
	}
	pool := append(append([]float64{}, day1...), day2...)
	want := upperMedian(pool)
	if linear := inclusive(pool, 0.5); near(want, linear) || near(want, storedMean) {
		t.Fatalf("upper %v, linear %v, stored mean %v: the cell cannot tell the rules apart", want, linear, storedMean)
	}
	what := fmt.Sprintf("over both days (the mean of the stored days is %v, the linear median %v)", storedMean, inclusive(pool, 0.5))
	mustEqual(t, what, e.issueTypeChart(issueTypeSpec(org, "scorecard", "", workItemDay1, workItemDay2)), "total", want)
	mustEqual(t, what+" week bucket", e.issueTypeChart(issueTypeSpec(org, "line", "week", workItemDay1, workItemDay2)), "2026-02-01", want)
}

func TestRegistryIssueTypeLeadP50PoolCells(t *testing.T) {
	e := startPooledEnv(t)

	// Repo: the writer counts each repository copy of an item. "shared" is stored under both repositories and is a
	// sample of each. A repository group or filter keeps the copies of the repository; the total pools every copy.
	t.Run("Repo", func(t *testing.T) {
		org := e.newOrg()
		const r1, r2 = "14842000-0000-4000-8000-0000000000b1", "14842000-0000-4000-8000-0000000000b2"
		e.leadItems(org, r1, "r1", workItemDay1, 5, 7, 9)
		e.leadItems(org, r2, "r2", workItemDay1, 1, 3)
		e.insertWorkItem(org, done(r1, "shared", workItemDay1, 20, -1))
		e.insertWorkItem(org, done(r2, "shared", workItemDay1, 20, -1))
		e.computeIssueTypes(org, []string{r1, r2}, workItemDay1)
		one, two := []float64{5, 7, 9, 20}, []float64{1, 3, 20}
		stored := e.storedIssueTypeLeads(org, workItemDay1)
		if len(stored) != 2 || !near(stored[0], upperMedian(two)) || !near(stored[1], upperMedian(one)) {
			t.Fatalf("the writer stored %v, want [%v %v]", stored, upperMedian(two), upperMedian(one))
		}
		grouped := e.issueTypeChart(issueTypeSpec(org, "bar", "repo", workItemDay1, workItemDay1))
		mustEqual(t, "repo group "+r1, grouped, r1, upperMedian(one))
		mustEqual(t, "repo group "+r2, grouped, r2, upperMedian(two))
		filtered := issueTypeSpec(org, "scorecard", "", workItemDay1, workItemDay1)
		filtered.FilterRepos = []string{r2}
		mustEqual(t, "repo filter "+r2, e.issueTypeChart(filtered), "total", upperMedian(two))
		all := append(append([]float64{}, one...), two...)
		mean := (upperMedian(one) + upperMedian(two)) / 2
		if near(upperMedian(all), mean) {
			t.Fatalf("the pool %v equals the mean of the stored rows", mean)
		}
		mustEqual(t, fmt.Sprintf("total of both repositories (the mean of the stored rows is %v)", mean),
			e.issueTypeChart(issueTypeSpec(org, "scorecard", "", workItemDay1, workItemDay1)), "total", upperMedian(all))
	})

	// Team: the team of a copy is its primary team (the stored team_id), "unassigned" when it has none. A co-owner team
	// (is_primary 2) does not get the item: the writer keys the primary team only.
	t.Run("Team", func(t *testing.T) {
		org := e.newOrg()
		const repo = "14842000-0000-4000-8000-0000000000c1"
		e.leadItems(org, repo, "b", workItemDay1, 2, 6, 8)
		e.insertWorkItem(org, done(repo, "c", workItemDay1, 30, -1))
		e.insertWorkItem(org, done(repo, "u", workItemDay1, 11, -1))
		e.insertWorkItemOwners(org,
			workItemOwner{repo, "b-0", "T-B", 1}, workItemOwner{repo, "b-1", "T-B", 1}, workItemOwner{repo, "b-2", "T-B", 1},
			workItemOwner{repo, "c", "T-C", 1}, workItemOwner{repo, "c", "T-B", 2})
		e.computeIssueTypes(org, []string{repo}, workItemDay1)
		teamB, teamC, unassigned := []float64{2, 6, 8}, []float64{30}, []float64{11}
		if coOwned := upperMedian(append(append([]float64{}, teamB...), 30)); near(coOwned, upperMedian(teamB)) {
			t.Fatalf("T-B with and without the co-owned item give %v: the cell cannot see it", coOwned)
		}
		grouped := e.issueTypeChart(issueTypeSpec(org, "bar", "team", workItemDay1, workItemDay1))
		mustEqual(t, "team group T-B", grouped, "T-B", upperMedian(teamB))
		mustEqual(t, "team group T-C", grouped, "T-C", upperMedian(teamC))
		mustEqual(t, "team group unassigned", grouped, "unassigned", upperMedian(unassigned))
		if len(grouped) != 3 {
			t.Errorf("team group = %v, want T-B, T-C and unassigned", grouped)
		}
		one := issueTypeSpec(org, "scorecard", "", workItemDay1, workItemDay1)
		one.FilterTeams = []string{"T-B"}
		mustEqual(t, "team filter T-B", e.issueTypeChart(one), "total", upperMedian(teamB))
		set := issueTypeSpec(org, "scorecard", "", workItemDay1, workItemDay1)
		set.FilterTeams = []string{"T-B", "T-C"}
		both := append(append([]float64{}, teamB...), teamC...)
		mustEqual(t, fmt.Sprintf("team filter {T-B, T-C} (the mean of the stored rows is %v)", (upperMedian(teamB)+upperMedian(teamC))/2),
			e.issueTypeChart(set), "total", upperMedian(both))
	})

	// NoSample: as the writer, a canceled item is completed; an item created after its completion, an item with no
	// creation time (the epoch) and a reopened item that kept its completed_at have no lead sample.
	t.Run("NoSample", func(t *testing.T) {
		org := e.newOrg()
		const repo = "14842000-0000-4000-8000-0000000000d1"
		e.insertWorkItem(org, done(repo, "k-done", workItemDay1, 4, -1))
		canceled := done(repo, "k-canceled", workItemDay1, 8, -1)
		canceled.status = "canceled"
		e.insertWorkItem(org, canceled)
		late := done(repo, "x-late", workItemDay1, 1, -1)
		late.created = late.completed.Add(time.Hour)
		e.insertWorkItem(org, late)
		epoch := done(repo, "x-epoch", workItemDay1, 1, -1)
		epoch.created = time.Unix(0, 0).UTC()
		e.insertWorkItem(org, epoch)
		open := done(repo, "x-open", workItemDay1, 100, -1)
		open.status = "in_progress"
		e.insertWorkItem(org, open)
		e.computeIssueTypes(org, []string{repo}, workItemDay1)
		want := upperMedian([]float64{4, 8})
		if stored := e.storedIssueTypeLeads(org, workItemDay1); len(stored) != 1 || !near(stored[0], want) {
			t.Fatalf("the writer stored %v, want [%v]", stored, want)
		}
		mustEqual(t, "NoSample", e.issueTypeChart(issueTypeSpec(org, "scorecard", "", workItemDay1, workItemDay1)), "total", want)
	})

	// LiveKeysOnly: a repository-day the writer never computed has no sample; a window with no completion has no point.
	t.Run("LiveKeysOnly", func(t *testing.T) {
		org := e.newOrg()
		const computed, never = "14842000-0000-4000-8000-0000000000e1", "14842000-0000-4000-8000-0000000000e2"
		e.leadItems(org, computed, "kept", workItemDay1, 5)
		e.leadItems(org, never, "skipped", workItemDay1, 50)
		e.computeIssueTypes(org, []string{computed}, workItemDay1)
		mustEqual(t, "LiveKeysOnly", e.issueTypeChart(issueTypeSpec(org, "scorecard", "", workItemDay1, workItemDay1)), "total", 5)
		if got := e.issueTypeChart(issueTypeSpec(org, "scorecard", "", workItemDay2, workItemDay2)); len(got) != 0 {
			t.Errorf("an empty window charts %v, want no point", got)
		}
	})
}
