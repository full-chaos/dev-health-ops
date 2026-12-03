package testopspooled

import "fmt"

// CaseDays names the bound parameters of the case-day read (CHAOS-13930): {<RepoIDsParam>:Array(UUID)}, the window of runs
// [{<RunsFromParam>}, {<EndParam>}) whose suite rows it reads, the day [{<StartParam>}, {<EndParam>}) and the history start
// {<HistoryStartParam>}, each a DateTime64(3, 'UTC'). Names only: the predicates are rendered here.
type CaseDays struct {
	RepoIDsParam      string
	RunsFromParam     string
	StartParam        string
	EndParam          string
	HistoryStartParam string
}

func (d CaseDays) validate() {
	for _, name := range []string{d.RepoIDsParam, d.RunsFromParam, d.StartParam, d.EndParam, d.HistoryStartParam} {
		if !paramPattern.MatchString(name) {
			panic(fmt.Sprintf("testopspooled: case-day parameter name %q is not a lower-case identifier", name))
		}
	}
}

func dateParam(name string) string { return "{" + name + ":DateTime64(3, 'UTC')}" }

// CaseSuiteRows is every suite row of the runs with a suite in the window of runs, read ONCE (FINAL), with the rule of
// SuiteRowsNewestAttempt and SuiteRowsNotRetired computed per row by window functions (as suiteRawRowsRuled does):
// kept_slotted and legacy_kept are the rows SuiteRowsNewestAttempt keeps, slot_alive and legacy_alive the rows
// SuiteRowsNotRetired keeps. Every window is partitioned by one run (repo_id, run_id) or one slot of it. It binds {org_id:String}.
func CaseSuiteRows(d CaseDays) string {
	d.validate()
	repos := "{" + d.RepoIDsParam + ":Array(UUID)}"
	return `(
            SELECT *,
                toUInt8(report_slot != '' AND retracted = 0 AND slot_retired = 0) AS slot_alive,
                toUInt8(slot_alive = 1 AND run_attempt = newest_attempt) AS kept_slotted,
                toUInt8(report_slot = '' AND NOT has(newest_legacy_ids, suite_id) AND NOT has(retired_legacy_ids, suite_id)) AS legacy_kept,
                toUInt8(report_slot = '' AND retracted = 0 AND NOT has(retired_legacy_ids, suite_id)) AS legacy_alive
            FROM (
                SELECT *,
                    groupUniqArrayArrayIf(legacy_suite_ids, report_slot != '' AND run_attempt = newest_attempt) OVER (PARTITION BY repo_id, run_id) AS newest_legacy_ids,
                    groupUniqArrayArrayIf(legacy_suite_ids, report_slot != '' AND slot_retired = 1) OVER (PARTITION BY repo_id, run_id) AS retired_legacy_ids
                FROM (
                    SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, legacy_suite_ids,
                        coalesce(started_at, finished_at) AS ts,
                        max(run_attempt) OVER (PARTITION BY repo_id, run_id, report_slot) AS newest_attempt,
                        argMax(retracted, (run_attempt, last_synced, retracted)) OVER (PARTITION BY repo_id, run_id, report_slot) AS slot_retired
                    FROM test_suite_results FINAL
                    WHERE org_id = {org_id:String} AND repo_id IN ` + repos + `
                      AND run_id IN (SELECT run_id` + SuiteWindowSource(d.RepoIDsParam, d.RunsFromParam, d.EndParam) + `)
                )
            )
        )`
}

// CaseSuiteDays is the case-day read (CHAOS-13930): one row per (repo_id, run_id, suite_id) key a case row can name, over ONE
// read of the suite rows (CaseSuiteRows), with
//
//   - on_day: a case row of the key counts on the day. A slotted row of any attempt of a live slot counts on the slot's day, the
//     first day of its kept rows; a kept slotted row's legacy_suite_ids count there too (the pre-slot copies it replaces); a kept
//     legacy row counts while its run has a kept suite on the day and it started before the day's end (the run-level rule).
//   - own_history: the key's own live suite row started in [history start, day start).
//   - run_on_day: the key's run has a kept suite on the day.
//
// It binds {org_id:String} and the parameters named by d.
func CaseSuiteDays(d CaseDays) string {
	rows := CaseSuiteRows(d)
	start, end, history := dateParam(d.StartParam), dateParam(d.EndParam), dateParam(d.HistoryStartParam)
	slotOnDay := "ifNull(slot_day >= " + start + " AND slot_day < " + end + ", 0)"
	return `(
    SELECT repo_id, run_id, case_key AS suite_id, max(key_on_day) AS on_day, max(key_history) AS own_history, max(row_run_on_day) AS run_on_day
    FROM (
        SELECT repo_id, run_id, row_run_on_day, k.1 AS case_key, k.2 AS key_on_day, k.3 AS key_history
        FROM (
            SELECT *,
                minIf(ts, kept_slotted = 1) OVER (PARTITION BY repo_id, run_id, report_slot) AS slot_day,
                max(toUInt8((kept_slotted = 1 OR legacy_kept = 1) AND ifNull(ts >= ` + start + ` AND ts < ` + end + `, 0))) OVER (PARTITION BY repo_id, run_id) AS row_run_on_day
            FROM ` + rows + `
        )
        ARRAY JOIN arrayConcat(
            [tuple(suite_id,
                toUInt8((slot_alive = 1 AND ` + slotOnDay + `) OR (legacy_kept = 1 AND row_run_on_day = 1 AND ifNull(ts < ` + end + `, 0))),
                toUInt8((slot_alive = 1 OR legacy_alive = 1) AND ifNull(ts >= ` + history + ` AND ts < ` + start + `, 0)))],
            arrayMap(id -> tuple(id, toUInt8(` + slotOnDay + `), toUInt8(0)), if(kept_slotted = 1, legacy_suite_ids, emptyArrayString()))
        ) AS k
    )
    GROUP BY repo_id, run_id, case_key
)`
}
