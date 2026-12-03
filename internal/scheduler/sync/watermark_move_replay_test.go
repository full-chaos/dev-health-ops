package sync

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/workitemcontract"
)

func watermarkMoveInput(now time.Time, datasets []string, watermarks map[string]time.Time) PlannerInput {
	input := PlannerInput{
		OrgID: "org", IntegrationID: "integration", Mode: SyncModeIncremental, Now: now,
		Sources:    []PlanSource{{ID: "source", ExternalID: "owner/repo", Provider: "github", FullName: "owner/repo"}},
		Watermarks: map[WatermarkKey]time.Time{},
	}
	for _, key := range datasets {
		input.Datasets = append(input.Datasets, PlanDataset{Key: key})
	}
	for key, at := range watermarks {
		input.Watermarks[WatermarkKey{SourceID: "owner/repo", Dataset: key}] = at
	}
	return input
}

func committedPlan(units []PlannedUnit) *CommittedUnits {
	committed := &CommittedUnits{}
	for _, unit := range units {
		committed.addUnit(unit.SourceID, unit.Dataset, unit.WindowStart, unit.ProcessorFlags)
	}
	return committed
}

// CHAOS-14114: another unit of the same source moves a watermark between the first attempt and the replay of an
// occurrence. The replay plans the committed units again, window and flags, at every planner site.
func TestPlannerWatermarkMoveReplayKeepsTheCommittedStart(t *testing.T) {
	now := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
	ago := func(d time.Duration) time.Time { return now.Add(-d) }
	day := 24 * time.Hour
	family := workitemcontract.FamilyDatasets()
	familyAt := func(at time.Time) map[string]time.Time {
		marks := map[string]time.Time{}
		for _, key := range family {
			marks[key] = at
		}
		return marks
	}
	with := func(marks map[string]time.Time, key string, at time.Time) map[string]time.Time {
		moved := map[string]time.Time{}
		for k, v := range marks {
			moved[k] = v
		}
		moved[key] = at
		return moved
	}
	for _, test := range []struct {
		name          string
		datasets      []string
		first, replay map[string]time.Time
	}{
		{"commits: the watermark moves forward", []string{"commits"},
			map[string]time.Time{"commits": ago(3 * day)}, map[string]time.Time{"commits": ago(day)}},
		{"commits: the watermark moves to the window end", []string{"commits"},
			map[string]time.Time{"commits": ago(3 * day)}, map[string]time.Time{"commits": now}},
		{"commits: no watermark at the first attempt, one before the replay", []string{"commits"},
			map[string]time.Time{}, map[string]time.Time{"commits": ago(day)}},
		{"commit-stats (heavy, ratcheted): the watermark moves forward", []string{"commit-stats"},
			map[string]time.Time{"commit-stats": ago(30 * day)}, map[string]time.Time{"commit-stats": ago(20 * day)}},
		{"work items: the earliest member moves", family,
			with(familyAt(ago(3*day)), "work-items", ago(4*day)), with(familyAt(ago(3*day)), "work-items", ago(day))},
		{"work items: the earliest member moves to the window end", family,
			with(familyAt(ago(3*day)), "work-item-labels", ago(4*day)), with(familyAt(ago(3*day)), "work-item-labels", now)},
		{"tests and cicd: tests moves to the window end", []string{"cicd", "tests"},
			map[string]time.Time{"cicd": ago(3 * day), "tests": ago(2 * day)}, map[string]time.Time{"cicd": ago(3 * day), "tests": now}},
		{"tests and cicd: cicd was caught up at the first attempt", []string{"cicd", "tests"},
			map[string]time.Time{"cicd": now, "tests": ago(2 * day)}, map[string]time.Time{"cicd": now, "tests": ago(day)}},
		{"prs and pr-reviews: both move forward", []string{"prs", "pr-reviews"},
			map[string]time.Time{"prs": ago(3 * day), "pr-reviews": ago(3 * day)}, map[string]time.Time{"prs": ago(day), "pr-reviews": ago(day)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			first, err := BuildScheduledPlan(watermarkMoveInput(now, test.datasets, test.first))
			if err != nil || len(first) == 0 {
				t.Fatalf("first attempt units %v err %v", first, err)
			}
			unchanged, err := BuildScheduledPlan(watermarkMoveInput(now, test.datasets, test.replay))
			if err != nil {
				t.Fatal(err)
			}
			if reflect.DeepEqual(unchanged, first) {
				t.Fatalf("the moved watermark plans the same units without a replay: the case proves nothing")
			}
			input := watermarkMoveInput(now, test.datasets, test.replay)
			input.CommittedUnits = committedPlan(first)
			replay, err := BuildScheduledPlan(input)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(replay, first) {
				t.Fatalf("replay units\n%+v\nwant the committed\n%+v", replay, first)
			}
		})
	}
}

// The committed start is kept only when an older watermark gives it: a first attempt, a committed start later than
// the current watermark allows, and a mode that reads no watermark all plan from the watermark as before.
func TestPlannerWatermarkMoveReplayKeepsOnlyAStartAWatermarkGives(t *testing.T) {
	now := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
	day := 24 * time.Hour
	at := func(d time.Duration) *time.Time { value := now.Add(-d); return &value }
	depthStart := now.AddDate(0, 0, -defaultInitialSyncDepthDays)
	old := depthStart.Add(-30 * day)
	for _, test := range []struct {
		name      string
		mode      string
		watermark time.Time
		committed *CommittedUnits
		want      time.Time
	}{
		{"a first attempt", SyncModeIncremental, now.Add(-day), nil, now.Add(-day)},
		{"an earlier committed start is kept", SyncModeIncremental, now.Add(-day),
			committedStart("commits", at(3*day), nil), now.Add(-3 * day)},
		{"a committed start later than the watermark gives", SyncModeIncremental, now.Add(-day),
			committedStart("commits", at(day/2), nil), now.Add(-day)},
		{"the committed depth start, a watermark older than it", SyncModeIncremental, old,
			committedStart("commits", &depthStart, nil), depthStart},
		{"a committed start of another source", SyncModeIncremental, now.Add(-day),
			committedStartOf("other", "commits", at(3*day)), now.Add(-day)},
		{"an open committed start", SyncModeIncremental, now.Add(-day), committedStart("commits", nil, nil), now.Add(-day)},
		{"a committed fold flag on a plain unit", SyncModeIncremental, now.Add(-day),
			committedStart("commits", at(3*day), map[string]bool{"family_dataset_tests": true}), now.Add(-day)},
		{"full resync reads no watermark", SyncModeFullResync, now.Add(-day), committedStart("commits", at(3*day), nil), depthStart},
	} {
		t.Run(test.name, func(t *testing.T) {
			input := watermarkMoveInput(now, []string{"commits"}, map[string]time.Time{"commits": test.watermark})
			input.Mode = test.mode
			input.CommittedUnits = test.committed
			units, err := BuildScheduledPlan(input)
			if err != nil || len(units) != 1 || units[0].WindowStart == nil {
				t.Fatalf("units %+v err %v, want one unit with a start", units, err)
			}
			if !units[0].WindowStart.Equal(test.want) {
				t.Fatalf("start = %s, want %s", units[0].WindowStart, test.want)
			}
		})
	}
}

func committedStart(dataset string, start *time.Time, flags map[string]bool) *CommittedUnits {
	committed := &CommittedUnits{}
	committed.addUnit("source", dataset, start, flags)
	return committed
}

func committedStartOf(source, dataset string, start *time.Time) *CommittedUnits {
	committed := &CommittedUnits{}
	committed.addUnit(source, dataset, start, nil)
	committed.add("source", dataset)
	return committed
}

// Two committed units of one pair give no single start: the replay plans from the watermark.
func TestCommittedUnitsTwoUnitsOfAPairGiveNoStart(t *testing.T) {
	start := time.Date(2026, 11, 14, 12, 0, 0, 0, time.UTC)
	committed := &CommittedUnits{}
	committed.addUnit("source", "commits", &start, nil)
	if _, ok := committed.start("source", "commits"); !ok {
		t.Fatal("one unit gives no start")
	}
	committed.addUnit("source", "commits", &start, nil)
	if _, ok := committed.start("source", "commits"); ok {
		t.Fatal("two units of the pair give a start")
	}
	if !committed.holds("source", "commits") {
		t.Fatal("the pair is not held")
	}
}

func TestLoadCommittedUnitsReadsTheCommittedWindowStarts(t *testing.T) {
	start := time.Date(2026, 11, 14, 12, 0, 0, 0, time.FixedZone("x", 3600))
	reader := &committedUnitReader{runExists: true, starts: []committedUnitRow{
		{source: "a", dataset: "cicd", start: &start, flags: []byte(`{"family_dataset_tests":true}`)},
		{source: "b", dataset: "security", flags: []byte(`{}`)},
	}}
	got, err := loadCommittedUnits(context.Background(), reader, "run")
	if err != nil || got == nil {
		t.Fatalf("committed %+v err %v", got, err)
	}
	unit, ok := got.start("a", "cicd")
	if !ok || unit.at == nil || !unit.at.Equal(start) || unit.at.Location() != time.UTC || !unit.flags["family_dataset_tests"] {
		t.Fatalf("a/cicd = %+v ok %v, want the UTC start and the tests flag", unit, ok)
	}
	if unit, ok := got.start("b", "security"); !ok || unit.at != nil {
		t.Fatalf("b/security = %+v ok %v, want an open start", unit, ok)
	}
}
