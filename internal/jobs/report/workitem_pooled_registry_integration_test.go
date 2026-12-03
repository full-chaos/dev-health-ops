//go:build integration

package report

import (
	"fmt"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily"
)

// The AI report charts the work item cycle and lead time percentiles over the window's completed items, never as the
// mean of the stored per-day percentiles. Every cell inserts work_items rows, runs the REAL work_item daily writer and
// charts through the real adapter; the Go reference (inclusive, the writer's linear rule) only computes the expected
// values from the seed.

var workItemPooledMetrics = []string{"cycle_time_p50_hours", "cycle_time_p90_hours", "lead_time_p50_hours", "lead_time_p90_hours"}

// workItemSeed is one stored copy of a work item. A zero started or completed is NULL.
type workItemSeed struct {
	repo, id, status            string
	created, started, completed time.Time
	synced                      time.Time
}

func (e *pooledEnv) insertWorkItem(org string, item workItemSeed) {
	e.t.Helper()
	optional := func(at time.Time) any {
		if at.IsZero() {
			return nil
		}
		return at.Format(deliveryTimeFormat)
	}
	e.exec(`INSERT INTO work_items (repo_id, work_item_id, provider, title, type, status, created_at, started_at, completed_at, org_id, last_synced)
VALUES (?, ?, 'github', ?, 'issue', ?, ?, ?, ?, ?, ?)`,
		item.repo, item.id, "Item "+item.id, item.status, item.created.Format(deliveryTimeFormat),
		optional(item.started), optional(item.completed), org, item.synced.Format(deliveryTimeFormat))
}

// computeWorkItems runs the real work_item daily writer for each day, in order.
func (e *pooledEnv) computeWorkItems(org string, repos []string, days ...time.Time) {
	e.t.Helper()
	executor, err := daily.NewWorkItemExecutor(e.conn)
	if err != nil {
		e.t.Fatal(err)
	}
	ids := make([]daily.RepositoryID, 0, len(repos))
	for _, repo := range repos {
		ids = append(ids, daily.RepositoryID(repo))
	}
	for _, day := range days {
		e.n++
		run := daily.Run{ID: fmt.Sprintf("work-item-%s-%d", org, e.n), OrganizationID: org, TargetDay: day}
		part := daily.Partition{ID: fmt.Sprintf("work-item-part-%s-%d", org, e.n), RunID: run.ID, RepoIDs: ids}
		if _, err := executor.ComputeFamily(e.ctx, run, part); err != nil {
			e.t.Fatal(err)
		}
	}
}

// storedWorkItemValues is every value of metric the writer stored for the day on a row that holds a completion.
func (e *pooledEnv) storedWorkItemValues(org, metric string, day time.Time) []float64 {
	e.t.Helper()
	var values []float64
	row := e.conn.QueryRow(e.ctx, fmt.Sprintf(`SELECT arraySort(arrayDistinct(groupArray(toFloat64(assumeNotNull(%s)))))
FROM work_item_metrics_daily WHERE org_id = ? AND day = ? AND items_completed > 0 AND isNotNull(%s)`, metric, metric),
		org, day.Format(time.DateOnly))
	if err := row.Scan(&values); err != nil {
		e.t.Fatal(err)
	}
	return values
}

func (e *pooledEnv) workItemChart(org, metric, groupBy, chartType string, start, end time.Time) map[string]float64 {
	e.t.Helper()
	return pointsOf(e.chart(org, metric, groupBy, chartType, start.Format(time.DateOnly), end.Format(time.DateOnly)))
}

// workItemSamples are the cycle and lead hours of the items a cell expects in one bucket.
type workItemSamples struct{ cycle, lead []float64 }

func (s workItemSamples) of(metric string) (float64, bool) {
	values, p := s.lead, 0.5
	switch metric {
	case "cycle_time_p50_hours":
		values = s.cycle
	case "cycle_time_p90_hours":
		values, p = s.cycle, 0.9
	case "lead_time_p90_hours":
		p = 0.9
	}
	if len(values) == 0 {
		return 0, false
	}
	return inclusive(values, p), true
}

var (
	workItemDay1 = time.Date(2026, 2, 2, 0, 0, 0, 0, time.UTC)
	workItemDay2 = time.Date(2026, 2, 3, 0, 0, 0, 0, time.UTC)
	workItemSync = time.Date(2026, 2, 10, 0, 0, 0, 0, time.UTC)
)

// done is a completed item with the given lead and cycle hours, completed at noon of day. A negative cycle leaves the
// start out.
func done(repo, id string, day time.Time, leadHours, cycleHours float64) workItemSeed {
	completed := day.Add(12 * time.Hour)
	item := workItemSeed{repo: repo, id: id, status: "done", completed: completed, synced: workItemSync,
		created: completed.Add(-time.Duration(leadHours * float64(time.Hour)))}
	if cycleHours >= 0 {
		item.started = completed.Add(-time.Duration(cycleHours * float64(time.Hour)))
	}
	return item
}

// reopened is the item's newer copy: open again, with no completion.
func reopened(item workItemSeed, synced time.Time) workItemSeed {
	item.status, item.completed, item.synced = "in_progress", time.Time{}, synced
	if item.started.IsZero() {
		item.started = item.created
	}
	return item
}

// The ticket's executed numbers: day 1 completes 2 items (lead 4 and 58 hours), day 2 completes 8 items of 10 hours. The
// chart over both days is the percentile of the 10 items, not the mean of the two stored day values; a chart of one
// day is the writer's stored value of that day (cell P).
func TestRegistryWorkItemPercentilesPoolTheWindowItems(t *testing.T) {
	e := startPooledEnv(t)
	org := e.newOrg()
	const repo = "13886000-0000-4000-8000-0000000000a1"
	day1 := workItemSamples{lead: []float64{4, 58}, cycle: []float64{3, 20}}
	e.insertWorkItem(org, done(repo, "d1-0", workItemDay1, 4, 3))
	e.insertWorkItem(org, done(repo, "d1-1", workItemDay1, 58, 20))
	var day2 workItemSamples
	for i := 0; i < 8; i++ {
		e.insertWorkItem(org, done(repo, fmt.Sprintf("d2-%d", i), workItemDay2, 10, 8))
		day2.lead, day2.cycle = append(day2.lead, 10), append(day2.cycle, 8)
	}
	e.computeWorkItems(org, []string{repo}, workItemDay1, workItemDay2)
	pool := workItemSamples{lead: append(append([]float64{}, day1.lead...), day2.lead...),
		cycle: append(append([]float64{}, day1.cycle...), day2.cycle...)}

	for _, metric := range workItemPooledMetrics {
		storedMean := 0.0
		for _, day := range []struct {
			at      time.Time
			samples workItemSamples
		}{{workItemDay1, day1}, {workItemDay2, day2}} {
			want, _ := day.samples.of(metric)
			stored := e.storedWorkItemValues(org, metric, day.at)
			if len(stored) != 1 || !near(stored[0], want) {
				t.Fatalf("%s %s: the writer stored %v, want [%v]: the seed does not reach the cell", metric, day.at.Format(time.DateOnly), stored, want)
			}
			storedMean += stored[0] / 2
			// P: a bucket of one day is that day's items, the writer's own value.
			mustEqual(t, metric+" day bucket", e.workItemChart(org, metric, "day", "line", day.at, day.at), day.at.Format(time.DateOnly), want)
		}
		want, _ := pool.of(metric)
		if near(want, storedMean) {
			t.Fatalf("%s: the pooled value %v equals the mean of the stored days: the cell cannot tell them apart", metric, want)
		}
		got := e.workItemChart(org, metric, "", "scorecard", workItemDay1, workItemDay2)
		mustEqual(t, metric+" over both days (the mean of the stored days is "+fmt.Sprint(storedMean)+")", got, "total", want)
		mustEqual(t, metric+" week bucket", e.workItemChart(org, metric, "week", "line", workItemDay1, workItemDay2), "2026-02-01", want)
	}
}

// The ruling's cells, each in its own organization.
func TestRegistryWorkItemPoolCells(t *testing.T) {
	e := startPooledEnv(t)

	// Z: an item reopened and its day recomputed is no sample.
	t.Run("Z", func(t *testing.T) {
		org := e.newOrg()
		const repo = "13886000-0000-4000-8000-0000000000b1"
		kept, again := done(repo, "z-kept", workItemDay1, 5, 2), done(repo, "z-again", workItemDay1, 50, 30)
		e.insertWorkItem(org, kept)
		e.insertWorkItem(org, again)
		e.computeWorkItems(org, []string{repo}, workItemDay1)
		e.insertWorkItem(org, reopened(again, workItemSync.Add(time.Hour)))
		e.computeWorkItems(org, []string{repo}, workItemDay1)
		want := workItemSamples{lead: []float64{5}, cycle: []float64{2}}
		for _, metric := range workItemPooledMetrics {
			value, _ := want.of(metric)
			mustEqual(t, "Z "+metric, e.workItemChart(org, metric, "", "scorecard", workItemDay1, workItemDay1), "total", value)
		}
	})

	// Z2: a stale completion and a live one on one day, the day not recomputed: the stale one is dropped, the live one kept.
	t.Run("Z2", func(t *testing.T) {
		org := e.newOrg()
		const repo = "13886000-0000-4000-8000-0000000000b2"
		live, stale := done(repo, "z2-live", workItemDay1, 5, 2), done(repo, "z2-stale", workItemDay1, 50, 30)
		e.insertWorkItem(org, live)
		e.insertWorkItem(org, stale)
		e.computeWorkItems(org, []string{repo}, workItemDay1)
		e.insertWorkItem(org, reopened(stale, workItemSync.Add(time.Hour)))
		want := workItemSamples{lead: []float64{5}, cycle: []float64{2}}
		for _, metric := range workItemPooledMetrics {
			value, _ := want.of(metric)
			mustEqual(t, "Z2 "+metric, e.workItemChart(org, metric, "", "scorecard", workItemDay1, workItemDay1), "total", value)
		}
	})

	// Z3: the only completion of a day reopened, the day not recomputed: the stored row still holds it, the chart has no
	// point. The difference is intended: the stored row is stale until the next daily run.
	t.Run("Z3", func(t *testing.T) {
		org := e.newOrg()
		const repo = "13886000-0000-4000-8000-0000000000b3"
		stale := done(repo, "z3-stale", workItemDay1, 50, 30)
		e.insertWorkItem(org, stale)
		e.computeWorkItems(org, []string{repo}, workItemDay1)
		e.insertWorkItem(org, reopened(stale, workItemSync.Add(time.Hour)))
		for _, metric := range workItemPooledMetrics {
			if stored := e.storedWorkItemValues(org, metric, workItemDay1); len(stored) != 1 {
				t.Fatalf("Z3 %s: the writer stored %v, want the one stale value", metric, stored)
			}
			if got := e.workItemChart(org, metric, "", "scorecard", workItemDay1, workItemDay1); len(got) != 0 {
				t.Errorf("Z3 %s: chart = %v, want no point: the item is open now", metric, got)
			}
		}
	})

	// Z4: a completion that moved to another day counts on the new day only, once the new day is computed.
	t.Run("Z4", func(t *testing.T) {
		org := e.newOrg()
		const repo = "13886000-0000-4000-8000-0000000000b4"
		first := done(repo, "z4-moved", workItemDay1, 6, 4)
		e.insertWorkItem(org, first)
		e.computeWorkItems(org, []string{repo}, workItemDay1)
		moved := first
		moved.completed, moved.synced = workItemDay2.Add(12*time.Hour), workItemSync.Add(time.Hour)
		e.insertWorkItem(org, moved)
		// computed_at has whole-second precision: the new day's row must be newer than the old day's row.
		time.Sleep(1100 * time.Millisecond)
		e.computeWorkItems(org, []string{repo}, workItemDay2)
		want := workItemSamples{lead: []float64{30}, cycle: []float64{28}}
		for _, metric := range workItemPooledMetrics {
			value, _ := want.of(metric)
			got := e.workItemChart(org, metric, "day", "line", workItemDay1, workItemDay2)
			if len(got) != 1 {
				t.Errorf("Z4 %s: chart = %v, want the new day only", metric, got)
			}
			mustEqual(t, "Z4 "+metric, got, workItemDay2.Format(time.DateOnly), value)
		}
	})

	// L: an item with no start time is in the lead pool, not in the cycle pool.
	t.Run("L", func(t *testing.T) {
		org := e.newOrg()
		const repo = "13886000-0000-4000-8000-0000000000b5"
		e.insertWorkItem(org, done(repo, "l-nostart", workItemDay1, 7, -1))
		e.insertWorkItem(org, done(repo, "l-started", workItemDay1, 9, 3))
		want := workItemSamples{lead: []float64{7, 9}, cycle: []float64{3}}
		e.computeWorkItems(org, []string{repo}, workItemDay1)
		for _, metric := range workItemPooledMetrics {
			value, _ := want.of(metric)
			mustEqual(t, "L "+metric, e.workItemChart(org, metric, "", "scorecard", workItemDay1, workItemDay1), "total", value)
		}
		// A window with no completion has no point, never 0.
		for _, metric := range workItemPooledMetrics {
			if got := e.workItemChart(org, metric, "", "scorecard", workItemDay2, workItemDay2); len(got) != 0 {
				t.Errorf("L %s: an empty window charts %v, want no point", metric, got)
			}
		}
	})

	// A canceled item is completed, as in the writer.
	t.Run("Canceled", func(t *testing.T) {
		org := e.newOrg()
		const repo = "13886000-0000-4000-8000-0000000000b6"
		canceled := done(repo, "c-canceled", workItemDay1, 6, 5)
		canceled.status = "canceled"
		e.insertWorkItem(org, canceled)
		e.insertWorkItem(org, done(repo, "c-done", workItemDay1, 2, 1))
		e.computeWorkItems(org, []string{repo}, workItemDay1)
		want := workItemSamples{lead: []float64{2, 6}, cycle: []float64{1, 5}}
		for _, metric := range workItemPooledMetrics {
			value, _ := want.of(metric)
			mustEqual(t, "Canceled "+metric, e.workItemChart(org, metric, "", "scorecard", workItemDay1, workItemDay1), "total", value)
		}
	})

	// An item stored under two repositories with one last_synced: the lower repository id is the item (the writer's org
	// winner), here the completed copy. The other tie-break reads the open copy and drops the item.
	t.Run("TwoRepositoryTie", func(t *testing.T) {
		org := e.newOrg()
		const lower, higher = "13886000-0000-4000-8000-0000000000c1", "13886000-0000-4000-8000-0000000000c2"
		tied := done(lower, "t-tied", workItemDay1, 12, 10)
		e.insertWorkItem(org, tied)
		open := reopened(tied, tied.synced)
		open.repo = higher
		e.insertWorkItem(org, open)
		e.insertWorkItem(org, done(lower, "t-plain", workItemDay1, 2, 1))
		e.computeWorkItems(org, []string{lower, higher}, workItemDay1)
		want := workItemSamples{lead: []float64{2, 12}, cycle: []float64{1, 10}}
		for _, metric := range workItemPooledMetrics {
			value, _ := want.of(metric)
			mustEqual(t, "TwoRepositoryTie "+metric, e.workItemChart(org, metric, "", "scorecard", workItemDay1, workItemDay1), "total", value)
		}
	})
}
