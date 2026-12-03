package testopspooled

import (
	"regexp"
	"strings"
	"testing"
)

var caseDaysHistory = CaseDays{RepoIDsParam: "repo_ids", RunsFromParam: "history_start", StartParam: "start", EndParam: "end", HistoryStartParam: "history_start"}

// CHAOS-13930: the case-day read reads the suite table ONCE (the read and its window run set), holds no CTE (ClickHouse inlines
// one per reference) and no fragment select (each a scan of its own), and every window is one run or one slot of it.
func TestCaseSuiteDaysReadsTheSuiteTableOnce(t *testing.T) {
	sql := CaseSuiteDays(caseDaysHistory)
	if got := strings.Count(sql, "FROM test_suite_results FINAL"); got != 2 {
		t.Errorf("CaseSuiteDays reads the suite table %d times, want 2 (the read and its window run set):\n%s", got, sql)
	}
	for _, banned := range []string{"WITH ", "max(run_attempt) FROM", "GROUP BY repo_id, run_id, report_slot HAVING"} {
		if strings.Contains(sql, banned) {
			t.Errorf("CaseSuiteDays holds %q, a select or a CTE of its own:\n%s", banned, sql)
		}
	}
	partitions := regexp.MustCompile(`PARTITION BY ([a-z_, ]+)\)`).FindAllStringSubmatch(sql, -1)
	if len(partitions) != 6 {
		t.Errorf("CaseSuiteDays holds %d windows, want 6", len(partitions))
	}
	for _, partition := range partitions {
		if key := partition[1]; key != "repo_id, run_id" && key != "repo_id, run_id, report_slot" {
			t.Errorf("a window is partitioned by %q, want one run or one slot of it", key)
		}
	}
}

// The read binds its parameters by name, in the predicates rendered here.
func TestCaseSuiteDaysBindsItsParameters(t *testing.T) {
	sql := CaseSuiteDays(CaseDays{RepoIDsParam: "repos", RunsFromParam: "runs_from", StartParam: "day_start", EndParam: "day_end", HistoryStartParam: "hist"})
	for _, want := range []string{
		"org_id = {org_id:String} AND repo_id IN {repos:Array(UUID)}",
		"coalesce(started_at, finished_at) >= {runs_from:DateTime64(3, 'UTC')}",
		"coalesce(started_at, finished_at) < {day_end:DateTime64(3, 'UTC')}",
		"slot_day >= {day_start:DateTime64(3, 'UTC')} AND slot_day < {day_end:DateTime64(3, 'UTC')}",
		"ts >= {hist:DateTime64(3, 'UTC')} AND ts < {day_start:DateTime64(3, 'UTC')}",
	} {
		if !strings.Contains(sql, want) {
			t.Errorf("CaseSuiteDays does not hold %q:\n%s", want, sql)
		}
	}
	if strings.Contains(sql, "{repo_ids:") || strings.Contains(sql, "{start:") || strings.Contains(sql, "{end:") {
		t.Errorf("CaseSuiteDays binds a name it was not given:\n%s", sql)
	}
}

// The windowed rule tests the fragment rule's own conditions: the newest attempt of a slot, the slot's newest row of its newest
// attempt for retirement, the legacy ids of the newest attempt and of a retired slot (suiteRawRowsRuled's text).
func TestCaseSuiteRowsStatesTheFragmentRule(t *testing.T) {
	sql := CaseSuiteRows(caseDaysHistory)
	for _, want := range []string{
		"max(run_attempt) OVER (PARTITION BY repo_id, run_id, report_slot) AS newest_attempt",
		"argMax(retracted, (run_attempt, last_synced, retracted)) OVER (PARTITION BY repo_id, run_id, report_slot) AS slot_retired",
		"groupUniqArrayArrayIf(legacy_suite_ids, report_slot != '' AND run_attempt = newest_attempt) OVER (PARTITION BY repo_id, run_id) AS newest_legacy_ids",
		"groupUniqArrayArrayIf(legacy_suite_ids, report_slot != '' AND slot_retired = 1) OVER (PARTITION BY repo_id, run_id) AS retired_legacy_ids",
		"toUInt8(report_slot != '' AND retracted = 0 AND slot_retired = 0) AS slot_alive",
		"toUInt8(slot_alive = 1 AND run_attempt = newest_attempt) AS kept_slotted",
		"toUInt8(report_slot = '' AND NOT has(newest_legacy_ids, suite_id) AND NOT has(retired_legacy_ids, suite_id)) AS legacy_kept",
		"toUInt8(report_slot = '' AND retracted = 0 AND NOT has(retired_legacy_ids, suite_id)) AS legacy_alive",
	} {
		if !strings.Contains(sql, want) {
			t.Errorf("CaseSuiteRows does not hold %q:\n%s", want, sql)
		}
	}
	for _, want := range []string{
		"groupUniqArrayArrayIf(legacy_suite_ids, report_slot != '' AND run_attempt = newest_attempt) OVER (PARTITION BY repo_id, run_id) AS newest_legacy_ids",
		"groupUniqArrayArrayIf(legacy_suite_ids, report_slot != '' AND slot_retired = 1) OVER (PARTITION BY repo_id, run_id) AS retired_legacy_ids",
		"argMax(retracted, (run_attempt, last_synced, retracted)) OVER (PARTITION BY repo_id, run_id, report_slot) AS slot_retired",
	} {
		if !strings.Contains(suiteRawRowsRuled, want) {
			t.Errorf("the pooled windowed rule no longer holds %q: the two windowed texts drifted", want)
		}
	}
}

// Arm R: only a kept slotted row (the newest attempt of a live slot) pushes its legacy ids, onto its slot's day.
func TestCaseSuiteDaysPushesLegacyIDsOfKeptRowsOnly(t *testing.T) {
	sql := CaseSuiteDays(caseDaysHistory)
	if !strings.Contains(sql, "if(kept_slotted = 1, legacy_suite_ids, emptyArrayString())") {
		t.Errorf("the legacy ids are not pushed from kept slotted rows only:\n%s", sql)
	}
	if !strings.Contains(sql, "minIf(ts, kept_slotted = 1) OVER (PARTITION BY repo_id, run_id, report_slot) AS slot_day") {
		t.Errorf("the slot's day is not the first day of its kept rows:\n%s", sql)
	}
}

func TestCaseDaysHostileNamesPanic(t *testing.T) {
	for _, name := range []string{"", "repo ids", "repo_ids}; DROP", "Repo", "1repo", "repo'", "a.b"} {
		for field := 0; field < 5; field++ {
			days := caseDaysHistory
			switch field {
			case 0:
				days.RepoIDsParam = name
			case 1:
				days.RunsFromParam = name
			case 2:
				days.StartParam = name
			case 3:
				days.EndParam = name
			case 4:
				days.HistoryStartParam = name
			}
			func() {
				defer func() {
					if recover() == nil {
						t.Errorf("case-day field %d = %q did not panic", field, name)
					}
				}()
				CaseSuiteDays(days)
			}()
		}
	}
}
