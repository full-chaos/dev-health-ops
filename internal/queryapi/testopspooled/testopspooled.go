// Package testopspooled holds the one definition of the pooled TestOps duration and queue measures. The tile
// (internal/queryapi/analytics) and the AI report registry (internal/jobs/report) both read it, so they cannot give two
// numbers for one window. The TestOps P95 durations and the queue time are pooled over the samples, never taken from the stored
// per-repository-day values: a p95 of a pool cannot be made from the p95s of its parts, and the stored rows hold no
// count of the runs with a queue sample. PIPELINE_DURATION_P95 is the 95th percentile of every run duration of the
// group; TEST_SUITE_DURATION_P95 the same over suite durations; PIPELINE_QUEUE_TIME the mean of the queue samples (their
// total seconds divided by the number of runs with a queue sample). Every series reads the same source and expression: a TEAM series (the owners at the
// request, a co-owned repository WHOLE for each owner), a REPO series, the ORG series (each run once), a breakdown and a
// sankey differ only in the rows they cover.
//
// A sample is the daily writer's own (internal/jobs/metrics/testops/compute.go, safeDurationSeconds and
// TestAccumulator.AddSuite), and a run with the stored status deleted is no sample (ExcludedFromPipelineCounts): a run
// duration is duration_seconds when it is not negative, else finished_at - started_at when that is not negative, else no
// sample; a queue sample is queue_seconds when not negative, else started_at -
// queued_at when not negative, and a re-run (retry_count above 0) has none; a suite duration is duration_seconds when not negative, with no timestamp fallback. A
// run belongs to the UTC day it started, a suite to the day it started (else finished), as the writer reads them. The
// samples of a repository-day are the ones the writer stored with its newest daily row, so every series covers the
// repository-days of the stored rows and reads their sample set; a repository-day whose newest row holds no samples
// (written before migration 161) reads its raw rows. The percentile is linear between closest ranks, the writer's rule
// (quantileExactInclusive).

package testopspooled

import "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse/liverow"

const (
	PipelineRunsAlias = "testops_pipeline_runs"
	SuiteRunsAlias    = "testops_suite_runs"

	DurationSample = "duration_sample"
	QueueSample    = "queue_sample"
)

// CountedRunPredicate leaves out a run whose stored status is deleted (the provider no longer has it), as the
// daily writer does. The text is the writer's own predicate (testops.StatusDeleted); query-api does not import the
// writer's package, so a test pins the two to each other.
const CountedRunPredicate = "lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted'"

// NewestStoredRows is the newest stored row (the newest computed_at, the stored-value readers' rule) of each
// repository-day of a daily table in the read window, with its pooled_samples_stored marker and the named columns.
func NewestStoredRows(table string, columns ...string) string {
	selected := ""
	for _, column := range columns {
		selected += ", " + column
	}
	return `(
            SELECT org_id, repo_id, day, pooled_samples_stored` + selected + `
            FROM ` + table + `
            WHERE org_id = {org_id:String} AND day >= {start_date:Date} AND day < {end_date:Date}
            ORDER BY computed_at DESC, cityHash64(tuple(*)) DESC
            LIMIT 1 BY org_id, repo_id, day
        )`
}

// LegacyRepoDays are the repository-days of the read window whose newest stored row holds no samples: a row written
// before migration 161 (pooled_samples_stored 0) or a row over the writers' cap of samples per row (2). Only their
// samples are read from the raw rows, with the daily writer's rules.
func LegacyRepoDays(table string) string {
	return `SELECT repo_id, day FROM ` + NewestStoredRows(table) + ` WHERE pooled_samples_stored != 1`
}

// LiveLegacyRepoDays is LegacyRepoDays without a day whose every row at its newest computed_at is a retraction. A
// same-second tie of a live row and a retraction is ambiguous, so that day stays in, as at base.
func LiveLegacyRepoDays(table string) string {
	return LegacyRepoDays(table) + ` AND (repo_id, day) NOT IN (
            SELECT repo_id, day FROM ` + table + `
            WHERE org_id = {org_id:String} AND day >= {start_date:Date} AND day < {end_date:Date}
            GROUP BY repo_id, day
            HAVING tupleElement(max((computed_at, 1 - retracted)), 2) = 0)`
}

// LiveRepoDays is the live gate of a pooled source, over BOTH of its arms: the repository-days of the read window whose
// NEWEST row of table is a measurement (package liverow). A retired repository-day (its newest row holds retracted = 1, a row
// written with the column defaults, so pooled_samples_stored 0) is left out: the retracted flag wins over the pooled marker,
// so neither the older row's stored samples nor a raw row synced after the retraction is a sample. The rule is applied to
// the newest row of a key, after the GROUP BY of the key. A same-second tie of a live row and a retraction row at the newest
// computed_at keeps the day: it is left out only when every row at the newest stamp is a retraction, the same rule as
// LiveLegacyRepoDays, so every read of the same rows gives the same answer (CHAOS-14616). A table with no Retracted column
// panics (liverow.NewestAnyLivePredicate).
func LiveRepoDays(table string) string {
	return `(repo_id, day) IN (
        SELECT repo_id, day FROM ` + table + `
        WHERE org_id = {org_id:String} AND day >= {start_date:Date} AND day < {end_date:Date}
        GROUP BY repo_id, day
        HAVING ` + liverow.NewestAnyLivePredicate(table, "") + `)`
}

// The pooled sources. Neither carries a team column: a TestOps team is the owner of the repository at the request. A
// repository-day's samples are the ones the daily writer stored with its newest row (one result row per stored run or
// suite), so a source and the stored value read one sample set; a row synced after the writer ran counts after its next
// run. Only a repository-day whose newest row holds no samples reads the raw rows.
var PipelineRunsSource = `(
    SELECT org_id, repo_id, service_id, day, duration_sample, queue_sample
    FROM (
        SELECT
            org_id,
            repo_id,
            stored_service_id AS service_id,
            day,
            stored_duration AS duration_sample,
            stored_queue AS queue_sample
        FROM ` + NewestStoredRows("testops_pipeline_metrics_daily", "pooled_service_ids", "pooled_durations", "pooled_queues") + `
        ARRAY JOIN pooled_service_ids AS stored_service_id, pooled_durations AS stored_duration, pooled_queues AS stored_queue
        WHERE pooled_samples_stored = 1
        UNION ALL
        SELECT
            org_id,
            repo_id,
            service_id,
            toDate(started_at) AS day,
            if(duration_seconds >= 0, duration_seconds,
                if(finished_at >= started_at, dateDiff('millisecond', started_at, finished_at) / 1000, NULL)) AS duration_sample,
            if(retry_count = 0, if(queue_seconds >= 0, queue_seconds,
                if(started_at >= queued_at, dateDiff('millisecond', queued_at, started_at) / 1000, NULL)), NULL) AS queue_sample
        FROM ci_pipeline_runs FINAL
        WHERE org_id = {org_id:String}
          AND toDate(started_at) >= {start_date:Date} AND toDate(started_at) < {end_date:Date}
          AND ` + CountedRunPredicate + `
          AND (repo_id, toDate(started_at)) IN (` + LegacyRepoDays("testops_pipeline_metrics_daily") + `)
    )
    WHERE ` + LiveRepoDays("testops_pipeline_metrics_daily") + `
) AS testops_pipeline_runs`

// SuiteRunsSource reads, for a repository-day without stored samples, the suite rows the readers count: the rule of
// SuiteRowsNewestAttempt (the newest attempt of each report slot, no retracted row and no row of a retired slot, a legacy row
// only when no row of the newest attempt of a slot and no row of a retired slot lists its id), computed with window
// functions over ONE read of the repositories that have such a day (suiteRawRowsRuled). A var: the fragment is built, not
// written. Both arms read only the keys whose NEWEST row is live (package liverow): a retired repository-day (newest row
// retracted = 1, a row that holds no samples) admits no stored sample and no raw suite.
var SuiteRunsSource = `(
    SELECT org_id, repo_id, service_id, day, duration_sample
    FROM (
        SELECT
            org_id,
            repo_id,
            stored_service_id AS service_id,
            day,
            stored_duration AS duration_sample
        FROM ` + NewestStoredRows("testops_test_metrics_daily", "pooled_service_ids", "pooled_durations") + `
        ARRAY JOIN pooled_service_ids AS stored_service_id, pooled_durations AS stored_duration
        WHERE pooled_samples_stored = 1
        UNION ALL
        SELECT org_id, repo_id, service_id, day, duration_sample
        FROM ` + suiteRawRowsRuled + `
        WHERE day >= {start_date:Date} AND day < {end_date:Date}
          AND (repo_id, day) IN (` + LiveLegacyRepoDays("testops_test_metrics_daily") + `)
          AND ((report_slot != '' AND run_attempt = newest_attempt AND retracted = 0 AND slot_retired = 0)
            OR (report_slot = '' AND listed_newest = 0 AND listed_retired = 0))
    )
    WHERE ` + LiveRepoDays("testops_test_metrics_daily") + `
) AS testops_suite_runs`

// suiteRawRowsRuled is every suite row of the repositories with a repository-day without stored samples, read ONCE (FINAL),
// with what SuiteRowsNewestAttempt decides per run: the newest attempt of the row's slot, whether the slot is retired (its
// newest row of its newest attempt is a retraction row), and whether the row's suite id is listed by the newest attempt of a
// slot of the run (listed_newest) or by a row of a retired slot (listed_retired). Each row is array-joined into itself and one
// listing entry per id in its legacy_suite_ids, and the listed flags are windows per (run, listed id): memory is linear in
// the rows and the listed ids (a run-wide id array on each row is rows x ids, CHAOS-14832). The table has no day key, so the
// read covers the repositories' whole history; the window functions read it once. An empty repository set reads nothing.
var suiteRawRowsRuled = `(
            SELECT org_id, repo_id, service_id, day, duration_sample, suite_id, report_slot, retracted, run_attempt, newest_attempt,
                slot_retired, listed_newest, listed_retired
            FROM (
                SELECT *,
                    max(toUInt8(is_row = 0 AND report_slot != '' AND run_attempt = newest_attempt)) OVER (PARTITION BY repo_id, run_id, entry_key) AS listed_newest,
                    max(toUInt8(is_row = 0 AND report_slot != '' AND slot_retired = 1)) OVER (PARTITION BY repo_id, run_id, entry_key) AS listed_retired
                FROM (
                    SELECT org_id, repo_id, run_id, service_id, day, duration_sample, suite_id, report_slot, retracted, run_attempt,
                        newest_attempt, slot_retired, entry.1 AS entry_key, entry.2 AS is_row
                    FROM (
                        SELECT org_id, repo_id, run_id, service_id, suite_id, report_slot, retracted, run_attempt, legacy_suite_ids,
                            toDate(coalesce(started_at, finished_at)) AS day,
                            if(duration_seconds >= 0, duration_seconds, NULL) AS duration_sample,
                            max(run_attempt) OVER (PARTITION BY repo_id, run_id, report_slot) AS newest_attempt,
                            argMax(retracted, (run_attempt, last_synced, retracted)) OVER (PARTITION BY repo_id, run_id, report_slot) AS slot_retired
                        FROM test_suite_results FINAL
                        WHERE org_id = {org_id:String}
                          AND repo_id IN (SELECT repo_id FROM (` + LiveLegacyRepoDays("testops_test_metrics_daily") + `))
                    )
                    ARRAY JOIN arrayConcat([tuple(suite_id, toUInt8(1))], arrayMap(id -> tuple(id, toUInt8(0)), legacy_suite_ids)) AS entry
                )
            )
            WHERE is_row = 1
        )`

// P95 is the 95th percentile of a group's duration samples, NULL for a group with none.
const P95 = "if(count(" + DurationSample + ") = 0, NULL, quantileExactInclusive(0.95)(" + DurationSample + "))"

// QueueMean is the mean of the queue samples of a group (exactSums takes it as the exact sum over the non-NULL
// count), NULL for a group with none.
const QueueMean = "AVG(" + QueueSample + ")"

// Median is the median of a group's duration samples (linear between the two middle samples of an even count, the writer's
// median), NULL for a group with none.
const Median = "if(count(" + DurationSample + ") = 0, NULL, quantileExactInclusive(0.5)(" + DurationSample + "))"

// QueueP95 is the 95th percentile of a group's queue samples, NULL for a group with none.
const QueueP95 = "if(count(" + QueueSample + ") = 0, NULL, quantileExactInclusive(0.95)(" + QueueSample + "))"

// MaxRowsToRead is the default row bound of one pooled statement; see analytics.TestopsPooledMaxRowsToRead.
const MaxRowsToRead uint64 = 5_000_000
