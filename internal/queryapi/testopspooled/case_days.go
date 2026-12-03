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

// caseSuiteEntries is every suite row of the runs with a suite in the window of runs, read ONCE (FINAL), each followed by one
// listing entry per id in its legacy_suite_ids (is_row = 0, entry_key = the listed id), with the rule of SuiteRowsNewestAttempt and
// SuiteRowsNotRetired computed by window functions: per slot, its newest attempt and whether it is retired; per (run, key), whether
// a slotted row of a slot's newest attempt, or any row of a retired slot, lists the key. Every column is a scalar and every window
// is partitioned by one run, one slot of it or one key of it, so memory is linear in the rows and the listed ids (a run-wide id
// array on each row would be rows x ids). It binds {org_id:String}.
func caseSuiteEntries(d CaseDays) string {
	d.validate()
	return `(
            SELECT *,
                toUInt8(report_slot != '' AND retracted = 0 AND slot_retired = 0) AS slot_alive,
                toUInt8(slot_alive = 1 AND run_attempt = newest_attempt) AS kept_slotted,
                toUInt8(report_slot = '' AND listed_newest = 0 AND listed_retired = 0) AS legacy_kept,
                toUInt8(report_slot = '' AND retracted = 0 AND listed_retired = 0) AS legacy_alive
            FROM (
                SELECT *,
                    max(toUInt8(is_row = 0 AND report_slot != '' AND run_attempt = newest_attempt)) OVER (PARTITION BY repo_id, run_id, entry_key) AS listed_newest,
                    max(toUInt8(is_row = 0 AND report_slot != '' AND slot_retired = 1)) OVER (PARTITION BY repo_id, run_id, entry_key) AS listed_retired
                FROM (
                    SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, ts, newest_attempt, slot_retired,
                        entry.1 AS entry_key, entry.2 AS is_row
                    FROM (
                        SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, legacy_suite_ids,
                            coalesce(started_at, finished_at) AS ts,
                            max(run_attempt) OVER (PARTITION BY repo_id, run_id, report_slot) AS newest_attempt,
                            argMax(retracted, (run_attempt, last_synced, retracted)) OVER (PARTITION BY repo_id, run_id, report_slot) AS slot_retired
                        FROM test_suite_results FINAL
                        WHERE org_id = {org_id:String} AND repo_id IN {` + d.RepoIDsParam + `:Array(UUID)}
                          AND run_id IN (SELECT run_id` + SuiteWindowSource(d.RepoIDsParam, d.RunsFromParam, d.EndParam) + `)
                    )
                    ARRAY JOIN arrayConcat([tuple(suite_id, toUInt8(1))], arrayMap(id -> tuple(id, toUInt8(0)), legacy_suite_ids)) AS entry
                )
            )
        )`
}

// CaseSuiteRows is every suite row of the runs with a suite in the window of runs, with the rule flags of caseSuiteEntries:
// kept_slotted and legacy_kept are the rows SuiteRowsNewestAttempt keeps, slot_alive and legacy_alive the rows SuiteRowsNotRetired
// keeps. It binds {org_id:String}.
func CaseSuiteRows(d CaseDays) string {
	return "(SELECT * FROM " + caseSuiteEntries(d) + " WHERE is_row = 1)"
}

// CaseSuiteDays is the case-day read (CHAOS-13930): one row per (repo_id, run_id, suite_id) key a case row can name, over ONE
// read of the suite rows (caseSuiteEntries), with
//
//   - on_day: a case row of the key counts on the day. A slotted row of any attempt of a live slot counts on the slot's day, the
//     first day of its kept rows; the ids a kept slotted row lists count there too (the pre-slot copies it replaces); a kept
//     legacy row counts while its run has a kept suite on the day and it started before the day's end (the run-level rule).
//   - own_history: the key's own live suite row started in [history start, day start).
//   - run_on_day: the key's run has a kept suite on the day.
//
// It binds {org_id:String} and the parameters named by d.
func CaseSuiteDays(d CaseDays) string {
	entries := caseSuiteEntries(d)
	start, end, history := dateParam(d.StartParam), dateParam(d.EndParam), dateParam(d.HistoryStartParam)
	slotOnDay := "ifNull(slot_day >= " + start + " AND slot_day < " + end + ", 0)"
	return `(
    SELECT repo_id, run_id, entry_key AS suite_id, max(key_on_day) AS on_day, max(key_history) AS own_history, max(row_run_on_day) AS run_on_day
    FROM (
        SELECT repo_id, run_id, entry_key, row_run_on_day,
            toUInt8(if(is_row = 1,
                (slot_alive = 1 AND ` + slotOnDay + `) OR (legacy_kept = 1 AND row_run_on_day = 1 AND ifNull(ts < ` + end + `, 0)),
                kept_slotted = 1 AND ` + slotOnDay + `)) AS key_on_day,
            toUInt8(is_row = 1 AND (slot_alive = 1 OR legacy_alive = 1) AND ifNull(ts >= ` + history + ` AND ts < ` + start + `, 0)) AS key_history
        FROM (
            SELECT *,
                minIf(ts, is_row = 1 AND kept_slotted = 1) OVER (PARTITION BY repo_id, run_id, report_slot) AS slot_day,
                max(toUInt8(is_row = 1 AND (kept_slotted = 1 OR legacy_kept = 1) AND ifNull(ts >= ` + start + ` AND ts < ` + end + `, 0))) OVER (PARTITION BY repo_id, run_id) AS row_run_on_day
            FROM ` + entries + `
        )
    )
    GROUP BY repo_id, run_id, entry_key
)`
}
