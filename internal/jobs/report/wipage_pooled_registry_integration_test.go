//go:build integration

package report

import (
	"fmt"
	"testing"
	"time"
)

// The AI report charts the WIP age percentiles over the items in progress at the end of each bucket's window, each item
// once, never as the mean of the stored per-day percentiles. Every cell inserts work_items rows, runs the REAL work_item
// daily writer and charts through the real adapter (chart run 2026-03-01).

var (
	wipWeek1Start = time.Date(2026, 2, 8, 0, 0, 0, 0, time.UTC) // a Sunday: toStartOfWeek
	wipWeek1End   = time.Date(2026, 2, 14, 0, 0, 0, 0, time.UTC)
	wipWeek2Start = time.Date(2026, 2, 15, 0, 0, 0, 0, time.UTC)
	wipWeek2End   = time.Date(2026, 2, 21, 0, 0, 0, 0, time.UTC)
)

func wipAgeOf(metric string, ages ...float64) float64 {
	if metric == "wip_age_p90_hours" {
		return inclusive(ages, 0.9)
	}
	return inclusive(ages, 0.5)
}

// open is an item in progress since started (created a day before).
func open(repo, id string, started time.Time) workItemSeed {
	return workItemSeed{repo: repo, id: id, status: "in_progress", created: started.Add(-24 * time.Hour), started: started, synced: workItemSync}
}

func wipDays(first, last time.Time) []time.Time {
	var days []time.Time
	for day := first; !day.After(last); day = day.AddDate(0, 0, 1) {
		days = append(days, day)
	}
	return days
}

// storedWIPValues is every value of metric the writer stored for the day on a row that holds an item in progress.
func (e *pooledEnv) storedWIPValues(org, metric string, day time.Time) []float64 {
	e.t.Helper()
	var values []float64
	row := e.conn.QueryRow(e.ctx, fmt.Sprintf(`SELECT arraySort(arrayDistinct(groupArray(toFloat64(assumeNotNull(%s)))))
FROM work_item_metrics_daily WHERE org_id = ? AND day = ? AND wip_count_end_of_day > 0 AND isNotNull(%s)`, metric, metric),
		org, day.Format(time.DateOnly))
	if err := row.Scan(&values); err != nil {
		e.t.Fatal(err)
	}
	return values
}

// Week 1 (2026-02-08..14): six old items are in progress on days 1-6 and finish on day 7 at 06:00; two items are in
// progress at the end of day 7 (168 and 72 hours old). The week's value is the percentile of those two, not the mean of
// the seven stored day values. A chart of one day is the writer's stored value of that day.
func TestRegistryWIPAgePercentilesPoolTheWindowEnd(t *testing.T) {
	e := startPooledEnv(t)
	org := e.newOrg()
	const repo = "14841000-0000-4000-8000-0000000000a1"
	e.insertWorkItem(org, open(repo, "open-1", wipWeek1Start))
	e.insertWorkItem(org, open(repo, "open-2", wipWeek1Start.AddDate(0, 0, 4)))
	for i := 0; i < 6; i++ {
		old := open(repo, fmt.Sprintf("old-%d", i), time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC))
		old.status, old.completed = "done", wipWeek1End.Add(6*time.Hour)
		e.insertWorkItem(org, old)
	}
	e.computeWorkItems(org, []string{repo}, wipDays(wipWeek1Start, wipWeek1End)...)

	for _, metric := range wipAgePooledKeys {
		storedMean := 0.0
		for _, day := range wipDays(wipWeek1Start, wipWeek1End) {
			stored := e.storedWIPValues(org, metric, day)
			if len(stored) != 1 {
				t.Fatalf("%s %s: the writer stored %v, want one value: the seed does not reach the cell", metric, day.Format(time.DateOnly), stored)
			}
			storedMean += stored[0] / 7
		}
		// One day: the items in progress at its end, the writer's own value.
		day4 := wipWeek1Start.AddDate(0, 0, 2)
		want4 := wipAgeOf(metric, 72, 240, 240, 240, 240, 240, 240)
		if stored := e.storedWIPValues(org, metric, day4); !near(stored[0], want4) {
			t.Fatalf("%s %s: the writer stored %v, want %v", metric, day4.Format(time.DateOnly), stored, want4)
		}
		mustEqual(t, metric+" one day", e.workItemChart(org, metric, "day", "line", day4, day4), day4.Format(time.DateOnly), want4)

		want := wipAgeOf(metric, 72, 168)
		if near(want, storedMean) {
			t.Fatalf("%s: the pooled value %v equals the mean of the stored days: the cell cannot tell them apart", metric, want)
		}
		mustEqual(t, metric+" week 1 (the mean of the stored days is "+fmt.Sprint(storedMean)+")",
			e.workItemChart(org, metric, "week", "line", wipWeek1Start, wipWeek1End), "2026-02-08", want)
		mustEqual(t, metric+" scorecard of week 1", e.workItemChart(org, metric, "", "scorecard", wipWeek1Start, wipWeek1End), "total", want)

		// Two weeks: one window end per week; a scorecard is one window, ending on the range's last day.
		byWeek := e.workItemChart(org, metric, "week", "line", wipWeek1Start, wipWeek2End)
		mustEqual(t, metric+" two weeks, week 1", byWeek, "2026-02-08", want)
		mustEqual(t, metric+" two weeks, week 2", byWeek, "2026-02-15", wipAgeOf(metric, 240, 336))
		mustEqual(t, metric+" scorecard of two weeks", e.workItemChart(org, metric, "", "scorecard", wipWeek1Start, wipWeek2End),
			"total", wipAgeOf(metric, 240, 336))
		// A range past the chart run (2026-03-01) ends its window at the end of the run day.
		mustEqual(t, metric+" range past the run day", e.workItemChart(org, metric, "", "scorecard", wipWeek1Start,
			time.Date(2026, 3, 31, 0, 0, 0, 0, time.UTC)), "total", wipAgeOf(metric, 432, 528))
		// A window with no item in progress has no point, never 0.
		mustHaveNoPoint(t, metric+" empty window", e.workItemChart(org, metric, "", "scorecard",
			time.Date(2026, 1, 20, 0, 0, 0, 0, time.UTC), time.Date(2026, 1, 25, 0, 0, 0, 0, time.UTC)))
	}
}

// The ruling's cells, each in its own organization, each a scorecard of week 1 (window end: the end of 2026-02-14).
func TestRegistryWIPAgePoolCells(t *testing.T) {
	e := startPooledEnv(t)

	// A done item with no completion time is in progress on no day; a canceled item finished after the window end is.
	t.Run("FinishStamps", func(t *testing.T) {
		org := e.newOrg()
		const repo = "14841000-0000-4000-8000-0000000000b1"
		e.insertWorkItem(org, open(repo, "f-open", wipWeek1End))
		noEnd := open(repo, "f-no-end", wipWeek1Start)
		noEnd.status = "done"
		e.insertWorkItem(org, noEnd)
		later := open(repo, "f-canceled-later", wipWeek1Start)
		later.status, later.completed = "canceled", wipWeek2Start.Add(time.Hour)
		e.insertWorkItem(org, later)
		for _, metric := range wipAgePooledKeys {
			mustEqual(t, "FinishStamps "+metric, e.workItemChart(org, metric, "", "scorecard", wipWeek1Start, wipWeek1End),
				"total", wipAgeOf(metric, 24, 168))
		}
	})

	// An item done in week 1 and reopened later (a newer copy, open) is in progress at the window end: the current copy
	// decides. An item stored under two repositories counts once.
	t.Run("CurrentCopy", func(t *testing.T) {
		org := e.newOrg()
		const repo, other = "14841000-0000-4000-8000-0000000000c1", "14841000-0000-4000-8000-0000000000c2"
		closed := open(repo, "c-reopened", wipWeek1Start)
		closed.status, closed.completed = "done", wipWeek1Start.Add(30*time.Hour)
		e.insertWorkItem(org, closed)
		e.insertWorkItem(org, open(repo, "c-reopened", wipWeek1Start).withSynced(workItemSync.Add(time.Hour)))
		e.insertWorkItem(org, open(repo, "c-twice", wipWeek1End))
		e.insertWorkItem(org, open(other, "c-twice", wipWeek1End))
		for _, metric := range wipAgePooledKeys {
			mustEqual(t, "CurrentCopy "+metric, e.workItemChart(org, metric, "", "scorecard", wipWeek1Start, wipWeek1End),
				"total", wipAgeOf(metric, 24, 168))
		}
	})

	// Teams: T-A is the primary team of a1; T-C is the primary team of c1 and T-A its co-owner. A T-A chart takes both
	// items, a T-C chart c1, a team group puts c1 whole in both buckets.
	t.Run("Teams", func(t *testing.T) {
		org := e.newOrg()
		const repo = "14841000-0000-4000-8000-0000000000d1"
		e.insertWorkItem(org, open(repo, "a1", wipWeek1Start))
		e.insertWorkItem(org, open(repo, "c1", wipWeek1Start.AddDate(0, 0, 4)))
		e.insertWorkItemOwners(org,
			workItemOwner{repo, "a1", "T-A", 1},
			workItemOwner{repo, "c1", "T-C", 1}, workItemOwner{repo, "c1", "T-A", 2})
		for _, metric := range wipAgePooledKeys {
			mustEqual(t, "Teams T-A "+metric, e.workItemTeamChart(org, metric, "", "scorecard", wipWeek1Start, wipWeek1End, "T-A"),
				"total", wipAgeOf(metric, 72, 168))
			mustEqual(t, "Teams T-C "+metric, e.workItemTeamChart(org, metric, "", "scorecard", wipWeek1Start, wipWeek1End, "T-C"),
				"total", wipAgeOf(metric, 72))
			group := e.workItemTeamChart(org, metric, "team", "bar", wipWeek1Start, wipWeek1End)
			mustEqual(t, "Teams group T-A "+metric, group, "T-A", wipAgeOf(metric, 72, 168))
			mustEqual(t, "Teams group T-C "+metric, group, "T-C", wipAgeOf(metric, 72))
			if len(group) != 2 {
				t.Errorf("Teams group %s: %v, want the buckets T-A and T-C only", metric, group)
			}
		}
	})
}

func (item workItemSeed) withSynced(synced time.Time) workItemSeed {
	item.synced = synced
	return item
}
