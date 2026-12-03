//go:build integration

package report

import (
	"fmt"
	"testing"
	"time"
)

// A team chart of the work item cycle and lead percentiles is taken over the items the team owns (the primary team and
// the co-owner teams, the team view's rule), never as the mean of the stored per-day team rows. Every cell inserts
// work_items and work_item_team_attributions rows, runs the REAL work_item daily writer (which writes the team and
// team-set rows) and charts through the real adapter.

// workItemOwner is one work_item_team_attributions row: is_primary 1 is the primary team, 2 a co-owner team.
type workItemOwner struct {
	repo, id, team string
	isPrimary      uint8
}

var workItemOwnersComputedAt = time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)

func (e *pooledEnv) insertWorkItemOwners(org string, owners ...workItemOwner) {
	e.t.Helper()
	for _, owner := range owners {
		source := "native_team"
		if owner.isPrimary == 2 {
			source = "issue_project"
		}
		e.exec(`INSERT INTO work_item_team_attributions
    (org_id, repo_id, work_item_id, provider, team_id, team_name, source, is_primary, confidence, evidence, computed_at)
VALUES (?, ?, ?, 'github', ?, ?, ?, ?, 'high', 'test', ?)`,
			org, owner.repo, owner.id, owner.team, "Name "+owner.team, source, owner.isPrimary,
			workItemOwnersComputedAt.Format(deliveryTimeFormat))
	}
}

// storedTeamValues is every value of metric the writer stored on the day's team row of team that holds a completion.
func (e *pooledEnv) storedTeamValues(org, metric, team string, day time.Time) []float64 {
	e.t.Helper()
	var values []float64
	row := e.conn.QueryRow(e.ctx, fmt.Sprintf(`SELECT arraySort(arrayDistinct(groupArray(toFloat64(assumeNotNull(%s)))))
FROM work_item_metrics_daily
WHERE org_id = ? AND day = ? AND row_view = 'team' AND team_id = ? AND items_completed > 0 AND isNotNull(%s)`, metric, metric),
		org, day.Format(time.DateOnly), team)
	if err := row.Scan(&values); err != nil {
		e.t.Fatal(err)
	}
	return values
}

func (e *pooledEnv) workItemTeamChart(org, metric, groupBy, chartType string, start, end time.Time, teams ...string) map[string]float64 {
	e.t.Helper()
	return pointsOf(e.chart(org, metric, groupBy, chartType, start.Format(time.DateOnly), end.Format(time.DateOnly), teams...))
}

func joinSamples(parts ...workItemSamples) workItemSamples {
	var out workItemSamples
	for _, part := range parts {
		out.cycle = append(out.cycle, part.cycle...)
		out.lead = append(out.lead, part.lead...)
	}
	return out
}

// requireStoredTeamDay checks that the writer stored the expected value on the team row of the day (the seed reaches
// the cell) and that a one-day chart of the team is that stored row.
func (e *pooledEnv) requireStoredTeamDay(t *testing.T, org, metric, team string, day time.Time, samples workItemSamples) float64 {
	t.Helper()
	want, _ := samples.of(metric)
	stored := e.storedTeamValues(org, metric, team, day)
	if len(stored) != 1 || !near(stored[0], want) {
		t.Fatalf("%s %s %s: the writer stored %v on the team row, want [%v]: the seed does not reach the cell",
			metric, team, day.Format(time.DateOnly), stored, want)
	}
	mustEqual(t, metric+" "+team+" one-day chart = the stored team row",
		e.workItemTeamChart(org, metric, "", "scorecard", day, day, team), "total", stored[0])
	return stored[0]
}

func TestRegistryWorkItemPoolTeamCells(t *testing.T) {
	e := startPooledEnv(t)

	// OneTeam and TeamGroup: T-A owns a1 and a2-* (primary) and the co-owned c1 and c2-* (primary T-C, co-owner T-A).
	// Day 1 has 2 items of T-A, day 2 has 8. The team chart over both days is the percentile of the team's 10 items:
	// not the mean of the two stored team rows, and not the 5 items of which T-A is the primary team.
	t.Run("OneTeamAndTeamGroup", func(t *testing.T) {
		org := e.newOrg()
		const repo = "14840000-0000-4000-8000-0000000000a1"
		e.insertWorkItem(org, done(repo, "a1", workItemDay1, 4, 2))
		e.insertWorkItem(org, done(repo, "c1", workItemDay1, 58, 40))
		e.insertWorkItemOwners(org,
			workItemOwner{repo, "a1", "T-A", 1},
			workItemOwner{repo, "c1", "T-C", 1}, workItemOwner{repo, "c1", "T-A", 2})
		aDay1 := workItemSamples{lead: []float64{4, 58}, cycle: []float64{2, 40}}
		cDay1 := workItemSamples{lead: []float64{58}, cycle: []float64{40}}
		var aDay2, cDay2 workItemSamples
		for i := 0; i < 4; i++ {
			primary, coOwned := fmt.Sprintf("a2-%d", i), fmt.Sprintf("c2-%d", i)
			e.insertWorkItem(org, done(repo, primary, workItemDay2, 10, 6))
			e.insertWorkItem(org, done(repo, coOwned, workItemDay2, 30, 20))
			e.insertWorkItemOwners(org,
				workItemOwner{repo, primary, "T-A", 1},
				workItemOwner{repo, coOwned, "T-C", 1}, workItemOwner{repo, coOwned, "T-A", 2})
			aDay2 = joinSamples(aDay2, workItemSamples{lead: []float64{10, 30}, cycle: []float64{6, 20}})
			cDay2 = joinSamples(cDay2, workItemSamples{lead: []float64{30}, cycle: []float64{20}})
		}
		e.computeWorkItems(org, []string{repo}, workItemDay1, workItemDay2)
		primaryOnly := workItemSamples{lead: []float64{4, 10, 10, 10, 10}, cycle: []float64{2, 6, 6, 6, 6}}

		for _, metric := range workItemPooledMetrics {
			for _, team := range []struct {
				id         string
				day1, day2 workItemSamples
			}{{"T-A", aDay1, aDay2}, {"T-C", cDay1, cDay2}} {
				storedMean := (e.requireStoredTeamDay(t, org, metric, team.id, workItemDay1, team.day1) +
					e.requireStoredTeamDay(t, org, metric, team.id, workItemDay2, team.day2)) / 2
				want, _ := joinSamples(team.day1, team.day2).of(metric)
				if near(want, storedMean) {
					t.Fatalf("%s %s: the pooled value %v equals the mean of the stored team rows: the cell cannot tell them apart", metric, team.id, want)
				}
				what := fmt.Sprintf("%s %s over both days (the mean of the stored team rows is %v)", metric, team.id, storedMean)
				mustEqual(t, what, e.workItemTeamChart(org, metric, "", "scorecard", workItemDay1, workItemDay2, team.id), "total", want)
				mustEqual(t, what+" week bucket",
					e.workItemTeamChart(org, metric, "week", "line", workItemDay1, workItemDay2, team.id), "2026-02-01", want)
			}
			wantA, _ := joinSamples(aDay1, aDay2).of(metric)
			wantC, _ := joinSamples(cDay1, cDay2).of(metric)
			if lost, _ := primaryOnly.of(metric); near(lost, wantA) {
				t.Fatalf("%s: the pool of T-A equals the pool of its primary items: the cell cannot see a lost co-owned item", metric)
			}
			// TeamGroup: each team's bucket is its own pool; a co-owned item is whole in both buckets.
			grouped := e.workItemTeamChart(org, metric, "team", "bar", workItemDay1, workItemDay2)
			mustEqual(t, metric+" team group T-A", grouped, "T-A", wantA)
			mustEqual(t, metric+" team group T-C", grouped, "T-C", wantC)
			if len(grouped) != 2 {
				t.Errorf("%s team group = %v, want the buckets T-A and T-C only", metric, grouped)
			}
			filtered := e.workItemTeamChart(org, metric, "team", "bar", workItemDay1, workItemDay2, "T-A")
			mustEqual(t, metric+" team group filtered to T-A", filtered, "T-A", wantA)
			if len(filtered) != 1 {
				t.Errorf("%s team group filtered to T-A = %v, want the bucket T-A only", metric, filtered)
			}
		}
	})

	// TeamSet: a chart of {T-A, T-B} counts y (primary T-A, co-owner T-B) once, as the team-set rows do.
	t.Run("TeamSet", func(t *testing.T) {
		org := e.newOrg()
		const repo = "14840000-0000-4000-8000-0000000000b1"
		e.insertWorkItem(org, done(repo, "a", workItemDay1, 4, 3))
		e.insertWorkItem(org, done(repo, "b", workItemDay1, 2, 1))
		e.insertWorkItem(org, done(repo, "y", workItemDay1, 20, 15))
		e.insertWorkItemOwners(org,
			workItemOwner{repo, "a", "T-A", 1}, workItemOwner{repo, "b", "T-B", 1},
			workItemOwner{repo, "y", "T-A", 1}, workItemOwner{repo, "y", "T-B", 2})
		e.computeWorkItems(org, []string{repo}, workItemDay1)
		once := workItemSamples{lead: []float64{2, 4, 20}, cycle: []float64{1, 3, 15}}
		twice := workItemSamples{lead: []float64{2, 4, 20, 20}, cycle: []float64{1, 3, 15, 15}}
		for _, metric := range workItemPooledMetrics {
			want, _ := once.of(metric)
			if wrong, _ := twice.of(metric); near(want, wrong) {
				t.Fatalf("%s: once and twice give %v: the cell cannot see a doubly counted item", metric, want)
			}
			mustEqual(t, metric+" team set {T-A, T-B}",
				e.workItemTeamChart(org, metric, "", "scorecard", workItemDay1, workItemDay1, "T-A", "T-B"), "total", want)
		}
	})

	// DeadCopy: an older copy of d that ended before the day (done, completed two days before) adds no team, as in the
	// writer's team view; the current copy (newer last_synced) completes on the day under T-A.
	t.Run("DeadCopy", func(t *testing.T) {
		org := e.newOrg()
		const current, older = "14840000-0000-4000-8000-0000000000c1", "14840000-0000-4000-8000-0000000000c2"
		live := done(current, "d", workItemDay1, 8, 5)
		live.synced = workItemSync.Add(time.Hour)
		dead := done(older, "d", workItemDay1, 8, 5)
		dead.completed = workItemDay1.Add(-48 * time.Hour)
		dead.created, dead.started = dead.completed.Add(-8*time.Hour), dead.completed.Add(-5*time.Hour)
		e.insertWorkItem(org, live)
		e.insertWorkItem(org, dead)
		e.insertWorkItemOwners(org, workItemOwner{current, "d", "T-A", 1}, workItemOwner{older, "d", "T-D", 1})
		e.computeWorkItems(org, []string{current, older}, workItemDay1)
		samples := workItemSamples{lead: []float64{8}, cycle: []float64{5}}
		for _, metric := range workItemPooledMetrics {
			e.requireStoredTeamDay(t, org, metric, "T-A", workItemDay1, samples)
			if got := e.workItemTeamChart(org, metric, "", "scorecard", workItemDay1, workItemDay1, "T-D"); len(got) != 0 {
				t.Errorf("%s T-D: chart = %v, want no point: the copy of T-D ended before the day", metric, got)
			}
		}
	})

	// Unassigned: an item with no primary team is an item of the team "unassigned", as in the writer's team view.
	t.Run("Unassigned", func(t *testing.T) {
		org := e.newOrg()
		const repo = "14840000-0000-4000-8000-0000000000d1"
		e.insertWorkItem(org, done(repo, "u1", workItemDay1, 6, 4))
		e.insertWorkItem(org, done(repo, "u2", workItemDay2, 9, 7))
		e.insertWorkItem(org, done(repo, "u3", workItemDay2, 13, 11))
		e.computeWorkItems(org, []string{repo}, workItemDay1, workItemDay2)
		day1 := workItemSamples{lead: []float64{6}, cycle: []float64{4}}
		day2 := workItemSamples{lead: []float64{9, 13}, cycle: []float64{7, 11}}
		for _, metric := range workItemPooledMetrics {
			storedMean := (e.requireStoredTeamDay(t, org, metric, "unassigned", workItemDay1, day1) +
				e.requireStoredTeamDay(t, org, metric, "unassigned", workItemDay2, day2)) / 2
			want, _ := joinSamples(day1, day2).of(metric)
			if near(want, storedMean) {
				t.Fatalf("%s unassigned: the pooled value %v equals the mean of the stored team rows", metric, want)
			}
			mustEqual(t, metric+" unassigned over both days",
				e.workItemTeamChart(org, metric, "", "scorecard", workItemDay1, workItemDay2, "unassigned"), "total", want)
		}
	})
}
