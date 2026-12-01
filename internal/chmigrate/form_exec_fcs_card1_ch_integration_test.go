//go:build integration

package chmigrate_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	clickhousestore "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// DO NOT MERGE. Executes the prod read CH-LIVE-1.sql (lane fcs-card1) on the head schema: each statement byte for byte as
// CH-LIVE-1.f0.sql (comment block cut to its first words, every prod literal swapped to a synthetic one; the sha256 below
// is the sha256 of that text). Each row plants a fixture per WANT arm and checks the out columns, fires each cost gate once
// (rows cap literal -> 0) and runs an org mutant (a row under another org prefix that must not count).
const card1CHSHA256 = "bc697fbcc5283752fa3c1535c2ba74ef0b0821694660f08a98af50b6bfff88da"

const card1CHSQL = `-- SR replica

SELECT count() AS replicas, uniqExact(h) AS hosts
FROM (SELECT hostName() AS h FROM clusterAllReplicas('default', system.one));

-- S0 INFO
SELECT l.t AS table_name, p.hosts AS hosts, p.max_rows AS table_rows, p.max_bytes AS disk_bytes
FROM (SELECT arrayJoin(['coverage_snapshots', 'daily_metrics_touched_days', 'git_pull_request_reviews', 'git_pull_requests', 'test_suite_results', 'testops_coverage_metrics_daily', 'testops_release_confidence', 'testops_run_report_completeness', 'testops_test_metrics_daily', 'user_metrics_daily', 'work_graph_issue_pr', 'work_item_cycle_times', 'work_item_team_attributions', 'work_item_transitions', 'work_items']) AS t FROM system.one) AS l
LEFT JOIN (
    SELECT tb, uniqExact(h) AS hosts, max(r) AS max_rows, max(b) AS max_bytes
    FROM (
        SELECT hostName() AS h, table AS tb, sum(rows) AS r, sum(bytes_on_disk) AS b
        FROM clusterAllReplicas('default', system.parts)
        WHERE active AND database = currentDatabase() AND table IN ('coverage_snapshots', 'daily_metrics_touched_days', 'git_pull_request_reviews', 'git_pull_requests', 'test_suite_results', 'testops_coverage_metrics_daily', 'testops_release_confidence', 'testops_run_report_completeness', 'testops_test_metrics_daily', 'user_metrics_daily', 'work_graph_issue_pr', 'work_item_cycle_times', 'work_item_team_attributions', 'work_item_transitions', 'work_items')
        GROUP BY h, tb
    )
    GROUP BY tb
) AS p ON p.tb = l.t
ORDER BY table_name;

-- S1 ORG-1
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('test_suite_results')) > 9900000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('test_suite_results')) > 4000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT uniqExact(org_id) AS orgs, count() AS org_rows
FROM test_suite_results
WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0;

-- S2 CHAOS-14673
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('git_pull_request_reviews', 'git_pull_requests', 'user_metrics_daily')) > 2400000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('git_pull_request_reviews', 'git_pull_requests', 'user_metrics_daily')) > 4000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT count() AS days_with_late, sum(late_reviews) AS late_reviews_total,
       countIf(counted_reviews_given > 0) AS days_late_and_counted,
       countIf(counted_reviews_given = 0) AS days_late_not_counted,
       (SELECT uniqExact(org_id) FROM user_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0
          AND day >= toDate('2026-08-07') AND day <= toDate('2026-08-10')) AS umd_orgs
FROM (
    SELECT l.day AS day, l.late_reviews AS late_reviews, ifNull(c.counted, 0) AS counted_reviews_given
    FROM (
        SELECT toDate(r.submitted_at, 'UTC') AS day, count() AS late_reviews
        FROM (SELECT repo_id, number, submitted_at, last_synced FROM git_pull_request_reviews FINAL
              WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0
                AND submitted_at >= toDateTime64('2026-08-07 00:00:00', 3, 'UTC') AND submitted_at < toDateTime64('2026-08-11 00:00:00', 3, 'UTC')
                AND last_synced >= toStartOfDay(submitted_at, 'UTC') + toIntervalDay(1)
                AND last_synced >= toDateTime64('2026-08-06 05:00:00', 3, 'UTC')) AS r
        INNER JOIN (SELECT repo_id, number, created_at FROM git_pull_requests FINAL
                    WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) AS p ON p.repo_id = r.repo_id AND p.number = r.number
        WHERE p.created_at < toStartOfDay(r.submitted_at, 'UTC') AND cost_gate = 0
        GROUP BY day
    ) AS l
    LEFT JOIN (
        SELECT day, sum(rg) AS counted
        FROM (SELECT repo_id, author_email, day, argMax(reviews_given, computed_at) AS rg, argMax(retracted, computed_at) AS rt
              FROM user_metrics_daily
              WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND day >= toDate('2026-08-07') AND day <= toDate('2026-08-10')
              GROUP BY repo_id, author_email, day)
        WHERE rt = 0 AND cost_gate = 0
        GROUP BY day
    ) AS c ON c.day = l.day
    WHERE cost_gate = 0
)
WHERE cost_gate = 0;

-- S3 CHAOS-14191
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_transitions', 'work_item_cycle_times')) > 2200000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_transitions', 'work_item_cycle_times')) > 2000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT uniqExact(t.work_item_id) AS tie_items_in_cycle,
       uniqExactIf(t.work_item_id, c.active_time_hours > 0 AND c.wait_time_hours > 0) AS tie_items_nonzero_split,
       uniqExactIf(t.work_item_id, c.active_time_hours = 0 OR c.wait_time_hours = 0) AS tie_items_one_sided,
       (SELECT tuple(uniqExact(org_id), sum(n), countIf(n > 1))
        FROM (SELECT org_id, count() AS n FROM work_item_transitions FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0
              GROUP BY org_id, repo_id, work_item_id, occurred_at)) AS ctl,
       tupleElement(ctl, 1) AS transition_orgs, tupleElement(ctl, 2) AS transition_rows, tupleElement(ctl, 3) AS tie_instants_all
FROM (SELECT work_item_id, occurred_at FROM work_item_transitions FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0
      GROUP BY repo_id, work_item_id, occurred_at HAVING count() > 1) AS t
INNER JOIN (SELECT work_item_id, active_time_hours, wait_time_hours, started_at, completed_at FROM work_item_cycle_times FINAL
            WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND started_at IS NOT NULL AND completed_at IS NOT NULL
              AND computed_at >= toDateTime('2026-08-04 10:00:00', 'UTC')) AS c ON c.work_item_id = t.work_item_id
WHERE t.occurred_at > c.started_at AND t.occurred_at < c.completed_at AND cost_gate = 0;

-- S4 CHAOS-14149
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_team_attributions')) > 2400000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_team_attributions')) > 2000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT uniqExact(org_id) AS orgs, count() AS org_rows
FROM work_item_team_attributions
WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0;

-- S5 CHAOS-14149
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_team_attributions', 'work_graph_issue_pr')) > 2400000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_item_team_attributions', 'work_graph_issue_pr')) > 2000000000,
  'STOP-COST-GATE')) AS cost_gate,
latest AS (
    SELECT org_id, work_item_id, max(computed_at) AS mc
    FROM work_item_team_attributions
    WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0
    GROUP BY org_id, work_item_id
),
named AS (
    SELECT a.org_id AS org_id, a.work_item_id AS work_item_id, a.is_primary AS is_primary, a.computed_at AS computed_at,
           extract(a.evidence, 'repo_ownership=([0-9a-f-]+)') AS repo,
           toUInt32OrZero(extract(a.evidence, 'work_graph_issue_pr=([0-9]+)')) AS pr,
           extract(a.evidence, 'tier=([a-z_]+)') AS tier
    FROM work_item_team_attributions AS a FINAL
    WHERE startsWith(a.org_id, 'f0f0f0f0') AND cost_gate = 0
      AND a.source = 'repo_ownership'
      AND position(a.evidence, 'work_graph_issue_pr=') > 0
      AND (a.org_id, a.work_item_id, a.computed_at) IN (SELECT org_id, work_item_id, mc FROM latest WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0)
),
links AS (
    SELECT org_id, work_item_id, toString(repo_id) AS repo, pr_number AS pr, provenance AS tier,
           multiIf(provenance = 'native', 3, provenance = 'explicit_text', 2, provenance = 'heuristic', 1, 0) AS rank
    FROM work_graph_issue_pr FINAL
    WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0
),
best AS (
    SELECT org_id, work_item_id, max(rank) AS best_rank
    FROM links
    WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0
    GROUP BY org_id, work_item_id
),
checked AS (
    SELECT n.org_id AS org_id, n.work_item_id AS work_item_id, n.is_primary AS is_primary, n.computed_at AS computed_at,
           l.rank AS link_rank, b.best_rank AS best_rank,
           multiIf(n.tier = 'native', 3, n.tier = 'explicit_text', 2, n.tier = 'heuristic', 1, 0) AS named_rank
    FROM named AS n
    LEFT JOIN links AS l ON l.org_id = n.org_id AND l.work_item_id = n.work_item_id AND l.repo = n.repo AND l.pr = n.pr
    LEFT JOIN best AS b ON b.org_id = n.org_id AND b.work_item_id = n.work_item_id
    WHERE startsWith(n.org_id, 'f0f0f0f0') AND cost_gate = 0
)
SELECT
    uniqExactIf(work_item_id, is_primary = 1) AS issues_primary_from_link,
    uniqExactIf(work_item_id, is_primary = 1 AND link_rank = 0) AS primary_named_link_gone,
    uniqExactIf(work_item_id, is_primary = 1 AND link_rank = 0 AND best_rank = 0) AS primary_no_link_at_all_now,
    uniqExactIf(work_item_id, is_primary = 1 AND link_rank > 0 AND link_rank < best_rank) AS primary_named_link_below_best_tier,
    uniqExactIf(work_item_id, is_primary = 1 AND link_rank > 0 AND link_rank != named_rank) AS primary_named_link_tier_changed,
    uniqExactIf(work_item_id, is_primary = 2 AND (link_rank = 0 OR link_rank < best_rank)) AS coowner_named_link_stale,
    toString(minIf(toDate(computed_at, 'UTC'), (is_primary = 1 AND (link_rank = 0 OR link_rank < best_rank OR link_rank != named_rank)) OR (is_primary = 2 AND (link_rank = 0 OR link_rank < best_rank)))) AS stale_oldest_row_day,
    toString(maxIf(toDate(computed_at, 'UTC'), (is_primary = 1 AND (link_rank = 0 OR link_rank < best_rank OR link_rank != named_rank)) OR (is_primary = 2 AND (link_rank = 0 OR link_rank < best_rank)))) AS stale_newest_row_day
FROM checked
WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0;

-- S6 CHAOS-14562
WITH (SELECT throwIf(
    (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('test_suite_results')) > 3000000
    OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('test_suite_results')) > 4294967296,
    'STOP-COST-GATE')) AS cost_gate
SELECT count()                                                                                  AS newest_keys,
       countIf(retracted = 1)                                                                   AS retracted_keys,
       countIf(retracted = 1 AND last_synced < toDateTime64('2026-08-04 10:00:00', 3, 'UTC'))   AS stamped_before_t332_keys,
       uniqExactIf((repo_id, run_id), retracted = 1)                                            AS retracted_runs,
       uniqExactIf(repo_id, retracted = 1)                                                      AS retracted_repos,
       toString(minIf(day, retracted = 1))                                                      AS first_retracted_day,
       toString(maxIf(day, retracted = 1))                                                      AS last_retracted_day,
       toString(minIf(toDate(last_synced, 'UTC'), retracted = 1))                               AS first_stamp_day,
       toString(maxIf(toDate(last_synced, 'UTC'), retracted = 1))                               AS last_stamp_day
FROM (
    SELECT repo_id, run_id, retracted, last_synced, toDate(coalesce(started_at, finished_at), 'UTC') AS day
    FROM test_suite_results FINAL
    WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0
)
WHERE cost_gate = 0;

-- S7 CHAOS-14562
WITH (SELECT throwIf(
    (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('daily_metrics_touched_days', 'test_suite_results', 'testops_test_metrics_daily')) > 3000000
    OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('daily_metrics_touched_days', 'test_suite_results', 'testops_test_metrics_daily')) > 4294967296,
    'STOP-COST-GATE')) AS cost_gate
SELECT count()                                                  AS expected_keys,
       uniqExact(repo_id)                                       AS repos,
       countIf(cls = 'norow')                                   AS norow,
       countIf(cls = 'missing_mark')                            AS missing_mark,
       countIf(cls = 'fresh')                                   AS fresh,
       countIf(cls = 'pending')                                 AS pending,
       countIf(cls = 'unmarked')                                AS unmarked,
       countIf(cls IN ('missing_mark', 'pending', 'unmarked'))  AS w_keys,
       uniqExactIf(repo_id, cls IN ('missing_mark', 'pending', 'unmarked')) AS w_repos,
       toString(minIf(rday_min, cls IN ('missing_mark', 'pending', 'unmarked'))) AS w_from,
       toString(maxIf(rday_max, cls IN ('missing_mark', 'pending', 'unmarked'))) AS w_to,
       toString(maxIf(day, cls IN ('missing_mark', 'pending', 'unmarked'))) AS w_through,
       arraySort(groupUniqArrayIf(substring(toString(repo_id), 1, 8), cls IN ('missing_mark', 'pending', 'unmarked'))) AS w_repo_cuts
FROM (
SELECT k.repo_id AS repo_id, k.day AS day, k.rday_min AS rday_min, k.rday_max AS rday_max, c.last_compute AS last_compute,
       if(empty(m.mats), toDateTime64(0, 3, 'UTC'), arrayMax(m.mats)) AS mark_at,
       multiIf(last_compute = toDateTime(0, 'UTC'), 'norow',
               k.no_record = 1 OR (mark_at > toDateTime64(0, 3, 'UTC') AND mark_at < k.landed), 'missing_mark',
               mark_at > toDateTime64(0, 3, 'UTC') AND toDateTime64(last_compute, 3, 'UTC') >= mark_at + toIntervalSecond(300), 'fresh',
               mark_at > toDateTime64(0, 3, 'UTC'), 'pending',
               'unmarked') AS cls
FROM (
    SELECT repo_id, addDays(base_day, o) AS day, max(run_landed) AS landed, min(run_rday_min) AS rday_min, max(run_rday_max) AS rday_max,
           max(run_no_record) AS no_record
    FROM (
        SELECT repo_id, groupArray(base_day) AS days, any(landed) AS run_landed, any(rday_min) AS run_rday_min, any(rday_max) AS run_rday_max,
               1 - min(has_rec) AS run_no_record,
               if(min(has_rec) = 1, toDate(min(rec_at), 'UTC'), toDate(now64(3), 'UTC')) AS cut_day
        FROM (
            SELECT b.repo_id AS repo_id, b.run_id AS run_id, b.base_day AS base_day, b.landed AS landed,
                   b.rday_min AS rday_min, b.rday_max AS rday_max,
                   arrayFilter(a -> a >= b.landed - toIntervalSecond(300), t.tats) AS tf,
                   toUInt8(notEmpty(tf)) AS has_rec,
                   if(empty(tf), toDateTime64(0, 3, 'UTC'), arrayMin(tf)) AS rec_at
            FROM (
                SELECT DISTINCT s.repo_id AS repo_id, s.run_id AS run_id, toDate(coalesce(s.started_at, s.finished_at), 'UTC') AS base_day,
                       r.landed AS landed, r.rday_min AS rday_min, r.rday_max AS rday_max
                FROM test_suite_results AS s
                INNER JOIN (
                    SELECT repo_id, run_id, max(last_synced) AS landed,
                           min(toDate(coalesce(started_at, finished_at), 'UTC')) AS rday_min,
                           max(toDate(coalesce(started_at, finished_at), 'UTC')) AS rday_max
                    FROM (SELECT repo_id, run_id, retracted, last_synced, started_at, finished_at FROM test_suite_results FINAL
                          WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0)
                    WHERE retracted = 1 AND cost_gate = 0
                    GROUP BY repo_id, run_id
                ) AS r ON r.repo_id = s.repo_id AND r.run_id = s.run_id
                WHERE startsWith(s.org_id, 'f0f0f0f0') AND cost_gate = 0 AND coalesce(s.started_at, s.finished_at) IS NOT NULL
            ) AS b
            LEFT JOIN (
                SELECT repo_id, day, groupArray(at) AS tats
                FROM daily_metrics_touched_days
                WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND kind = 'touched'
                GROUP BY repo_id, day
            ) AS t ON t.repo_id = b.repo_id AND t.day = b.base_day
            WHERE cost_gate = 0
        )
        GROUP BY repo_id, run_id
    )
    ARRAY JOIN days AS base_day
    ARRAY JOIN range(0, 30) AS o
    WHERE addDays(base_day, o) <= cut_day AND cost_gate = 0
    GROUP BY repo_id, day
) AS k
LEFT JOIN (
    SELECT repo_id, day, groupArray(at) AS mats
    FROM daily_metrics_touched_days
    WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND kind IN ('touched', 'touched_testops_window')
    GROUP BY repo_id, day
) AS m ON m.repo_id = k.repo_id AND m.day = k.day
LEFT JOIN (
    SELECT repo_id, day, max(computed_at) AS last_compute
    FROM testops_test_metrics_daily
    WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0
    GROUP BY repo_id, day
) AS c ON c.repo_id = k.repo_id AND c.day = k.day
WHERE cost_gate = 0
)
WHERE cost_gate = 0;

-- S8 CHAOS-14562
WITH (SELECT throwIf(
    (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('daily_metrics_touched_days', 'test_suite_results', 'testops_release_confidence')) > 3000000
    OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('daily_metrics_touched_days', 'test_suite_results', 'testops_release_confidence')) > 4294967296,
    'STOP-COST-GATE')) AS cost_gate
SELECT count()                                                  AS expected_keys,
       uniqExact(repo_id)                                       AS repos,
       countIf(cls = 'norow')                                   AS norow,
       countIf(cls = 'missing_mark')                            AS missing_mark,
       countIf(cls = 'fresh')                                   AS fresh,
       countIf(cls = 'pending')                                 AS pending,
       countIf(cls = 'unmarked')                                AS unmarked,
       countIf(cls IN ('missing_mark', 'pending', 'unmarked'))  AS w_keys,
       uniqExactIf(repo_id, cls IN ('missing_mark', 'pending', 'unmarked')) AS w_repos,
       toString(minIf(rday_min, cls IN ('missing_mark', 'pending', 'unmarked'))) AS w_from,
       toString(maxIf(rday_max, cls IN ('missing_mark', 'pending', 'unmarked'))) AS w_to,
       toString(maxIf(day, cls IN ('missing_mark', 'pending', 'unmarked'))) AS w_through,
       arraySort(groupUniqArrayIf(substring(toString(repo_id), 1, 8), cls IN ('missing_mark', 'pending', 'unmarked'))) AS w_repo_cuts
FROM (
SELECT k.repo_id AS repo_id, k.day AS day, k.rday_min AS rday_min, k.rday_max AS rday_max, c.last_compute AS last_compute,
       if(empty(m.mats), toDateTime64(0, 3, 'UTC'), arrayMax(m.mats)) AS mark_at,
       multiIf(last_compute = toDateTime(0, 'UTC'), 'norow',
               k.no_record = 1 OR (mark_at > toDateTime64(0, 3, 'UTC') AND mark_at < k.landed), 'missing_mark',
               mark_at > toDateTime64(0, 3, 'UTC') AND toDateTime64(last_compute, 3, 'UTC') >= mark_at + toIntervalSecond(300), 'fresh',
               mark_at > toDateTime64(0, 3, 'UTC'), 'pending',
               'unmarked') AS cls
FROM (
    SELECT repo_id, addDays(base_day, o) AS day, max(run_landed) AS landed, min(run_rday_min) AS rday_min, max(run_rday_max) AS rday_max,
           max(run_no_record) AS no_record
    FROM (
        SELECT repo_id, groupArray(base_day) AS days, any(landed) AS run_landed, any(rday_min) AS run_rday_min, any(rday_max) AS run_rday_max,
               1 - min(has_rec) AS run_no_record,
               if(min(has_rec) = 1, toDate(min(rec_at), 'UTC'), toDate(now64(3), 'UTC')) AS cut_day
        FROM (
            SELECT b.repo_id AS repo_id, b.run_id AS run_id, b.base_day AS base_day, b.landed AS landed,
                   b.rday_min AS rday_min, b.rday_max AS rday_max,
                   arrayFilter(a -> a >= b.landed - toIntervalSecond(300), t.tats) AS tf,
                   toUInt8(notEmpty(tf)) AS has_rec,
                   if(empty(tf), toDateTime64(0, 3, 'UTC'), arrayMin(tf)) AS rec_at
            FROM (
                SELECT DISTINCT s.repo_id AS repo_id, s.run_id AS run_id, toDate(coalesce(s.started_at, s.finished_at), 'UTC') AS base_day,
                       r.landed AS landed, r.rday_min AS rday_min, r.rday_max AS rday_max
                FROM test_suite_results AS s
                INNER JOIN (
                    SELECT repo_id, run_id, max(last_synced) AS landed,
                           min(toDate(coalesce(started_at, finished_at), 'UTC')) AS rday_min,
                           max(toDate(coalesce(started_at, finished_at), 'UTC')) AS rday_max
                    FROM (SELECT repo_id, run_id, retracted, last_synced, started_at, finished_at FROM test_suite_results FINAL
                          WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0)
                    WHERE retracted = 1 AND cost_gate = 0
                    GROUP BY repo_id, run_id
                ) AS r ON r.repo_id = s.repo_id AND r.run_id = s.run_id
                WHERE startsWith(s.org_id, 'f0f0f0f0') AND cost_gate = 0 AND coalesce(s.started_at, s.finished_at) IS NOT NULL
            ) AS b
            LEFT JOIN (
                SELECT repo_id, day, groupArray(at) AS tats
                FROM daily_metrics_touched_days
                WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND kind = 'touched'
                GROUP BY repo_id, day
            ) AS t ON t.repo_id = b.repo_id AND t.day = b.base_day
            WHERE cost_gate = 0
        )
        GROUP BY repo_id, run_id
    )
    ARRAY JOIN days AS base_day
    ARRAY JOIN range(0, 30) AS o
    WHERE addDays(base_day, o) <= cut_day AND cost_gate = 0
    GROUP BY repo_id, day
) AS k
LEFT JOIN (
    SELECT repo_id, day, groupArray(at) AS mats
    FROM daily_metrics_touched_days
    WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND kind IN ('touched', 'touched_testops_window')
    GROUP BY repo_id, day
) AS m ON m.repo_id = k.repo_id AND m.day = k.day
LEFT JOIN (
    SELECT repo_id, day, max(computed_at) AS last_compute
    FROM testops_release_confidence
    WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0
    GROUP BY repo_id, day
) AS c ON c.repo_id = k.repo_id AND c.day = k.day
WHERE cost_gate = 0
)
WHERE cost_gate = 0;

-- S9 CHAOS-13768
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('test_suite_results')) > 9900000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('test_suite_results')) > 4000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT uniqExact(org_id) AS orgs, count() AS org_suites_all,
       countIf(last_synced >= toDateTime64('2026-07-26 00:00:00', 3, 'UTC')) AS org_suites_since,
       uniqExactIf(run_id, last_synced >= toDateTime64('2026-07-26 00:00:00', 3, 'UTC') AND suite_name LIKE 'src/%.test.%') AS vitest_runs_since,
       countIf(last_synced >= toDateTime64('2026-07-26 00:00:00', 3, 'UTC') AND suite_name LIKE 'src/%.test.%') AS vitest_suite_rows_since,
       sumIf(total_count, last_synced >= toDateTime64('2026-07-26 00:00:00', 3, 'UTC') AND suite_name LIKE 'src/%.test.%') AS vitest_cases_since,
       uniqExactIf(repo_id, last_synced >= toDateTime64('2026-07-26 00:00:00', 3, 'UTC') AND suite_name LIKE 'src/%.test.%') AS vitest_repos,
       toString(maxIf(toDate(last_synced, 'UTC'), suite_name LIKE 'src/%.test.%')) AS vitest_last_day
FROM test_suite_results
WHERE startsWith(org_id, 'f0f0f0f0') AND retracted = 0 AND cost_gate = 0;

-- S10 CHAOS-14170
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_items', 'work_item_transitions')) > 4000000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('work_items', 'work_item_transitions')) > 3000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT github_open_checked, github_bad, gitlab_open_checked, gitlab_bad, item_orgs,
       (SELECT countIf(startsWith(to_status_raw, 'unlabeled:')) FROM work_item_transitions
        WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND last_synced >= toDateTime64('2026-08-02 10:00:00', 3, 'UTC')) AS unlabeled_rows_since
FROM (
    SELECT countIf(item_provider = 'github') AS github_open_checked,
           countIf(item_provider = 'github' AND last_terminal = 1) AS github_bad,
           countIf(item_provider = 'gitlab') AS gitlab_open_checked,
           countIf(item_provider = 'gitlab' AND last_terminal = 1) AS gitlab_bad,
           (SELECT uniqExact(org_id) FROM work_items WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) AS item_orgs
    FROM (
        SELECT i.item_provider AS item_provider, t.last_terminal AS last_terminal
        FROM (SELECT org_id, work_item_id, argMax(provider, last_synced) AS item_provider, argMax(status, last_synced) AS cur_status
              FROM work_items WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 GROUP BY org_id, work_item_id) AS i
        INNER JOIN (SELECT org_id, work_item_id, tupleElement(max(tuple(occurred_at, toUInt8(to_status IN ('done', 'canceled')))), 2) AS last_terminal
                    FROM work_item_transitions WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 GROUP BY org_id, work_item_id) AS t
        ON i.org_id = t.org_id AND i.work_item_id = t.work_item_id
        WHERE i.cur_status NOT IN ('done', 'canceled') AND cost_gate = 0
    )
    WHERE cost_gate = 0
)
WHERE cost_gate = 0;

-- S11 CHAOS-14006
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('testops_test_metrics_daily', 'test_suite_results')) > 3000000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('testops_test_metrics_daily', 'test_suite_results')) > 4000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT count() AS org_keys, uniqExact(org_id) AS orgs,
       countIf(newest_retracted = 1 AND newest_at >= toDateTime('2026-07-31 02:00:00', 'UTC')) AS retired_since_t,
       countIf(newest_at >= toDateTime('2026-07-31 02:00:00', 'UTC')) AS keys_written_since_t,
       sum(markers_since) AS markers_since_t,
       countIf(newest_retracted = 0 AND day >= toDate('2026-07-01') AND live_suites = 0 AND newest_at >= toDateTime('2026-07-31 02:00:00', 'UTC')) AS stale_since_t,
       countIf(newest_retracted = 0 AND day >= toDate('2026-07-01') AND live_suites = 0 AND newest_at < toDateTime('2026-07-31 02:00:00', 'UTC')) AS stale_before_t
FROM (
    SELECT k.org_id AS org_id, k.repo_id AS repo_id, k.day AS day, k.newest_retracted AS newest_retracted, k.newest_at AS newest_at,
           k.markers_since AS markers_since, ifNull(s.n, 0) AS live_suites
    FROM (
        SELECT org_id, repo_id, day, argMax(retracted, computed_at) AS newest_retracted, max(computed_at) AS newest_at,
               countIf(retracted = 1 AND computed_at >= toDateTime('2026-07-31 02:00:00', 'UTC')) AS markers_since
        FROM testops_test_metrics_daily
        WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0
        GROUP BY org_id, repo_id, day
    ) AS k
    LEFT JOIN (
        SELECT repo_id, toDate(coalesce(started_at, finished_at), 'UTC') AS day, count() AS n
        FROM (SELECT repo_id, started_at, finished_at, retracted FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0)
        WHERE retracted = 0 AND coalesce(started_at, finished_at) IS NOT NULL AND cost_gate = 0
        GROUP BY repo_id, day
    ) AS s ON s.repo_id = k.repo_id AND s.day = k.day
    WHERE cost_gate = 0
)
WHERE cost_gate = 0;

-- S12 CHAOS-13981
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('testops_run_report_completeness')) > 4000000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('testops_run_report_completeness')) > 2000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT uniqExact(org_id) AS orgs, count() AS org_rows,
       countIf(provider = 'gitlab_ci') AS gitlab_rows,
       countIf(provider = 'gitlab_ci' AND last_synced >= toDateTime64('2026-08-04 00:00:00', 3, 'UTC')) AS gitlab_rows_since,
       countIf(provider = 'gitlab_ci' AND last_synced >= toDateTime64('2026-08-04 00:00:00', 3, 'UTC') AND complete = 1) AS gitlab_complete_since,
       countIf(provider = 'gitlab_ci' AND last_synced >= toDateTime64('2026-08-04 00:00:00', 3, 'UTC') AND complete = 0) AS gitlab_partial_since,
       countIf(provider = 'gitlab_ci' AND last_synced >= toDateTime64('2026-08-04 00:00:00', 3, 'UTC') AND complete = 0 AND empty(reasons)) AS gitlab_partial_no_reason,
       uniqExactIf(repo_id, provider = 'gitlab_ci') AS gitlab_repos,
       toString(maxIf(toDate(last_synced, 'UTC'), provider = 'gitlab_ci')) AS gitlab_last_day
FROM testops_run_report_completeness FINAL
WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0;

-- S13 COVERAGE
WITH (SELECT throwIf(
  (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('coverage_snapshots', 'testops_coverage_metrics_daily', 'work_items')) > 9900000
  OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('coverage_snapshots', 'testops_coverage_metrics_daily', 'work_items')) > 8000000000,
  'STOP-COST-GATE')) AS cost_gate
SELECT * FROM (
    SELECT uniqExact(org_id) AS cov_orgs, count() AS cov_rows,
           countIf(report_format = 'lcov' AND last_synced >= toDateTime64('2026-07-31 15:00:00', 3, 'UTC')) AS cov_post_lcov,
           countIf(report_format = 'cobertura' AND last_synced >= toDateTime64('2026-07-31 15:00:00', 3, 'UTC')) AS cov_post_cob,
           countIf(report_format = 'lcov' AND last_synced >= toDateTime64('2026-07-31 15:00:00', 3, 'UTC') AND lines_total > 0 AND lines_covered = 0) AS cov_post_lcov_lines_zero,
           countIf(report_format = 'lcov' AND last_synced >= toDateTime64('2026-07-31 15:00:00', 3, 'UTC') AND ((branches_total > 0 AND branches_covered = 0) OR (functions_total > 0 AND functions_covered = 0))) AS cov_post_lcov_brfn_zero,
           countIf(report_format = 'lcov' AND last_synced >= toDateTime64('2026-07-31 15:00:00', 3, 'UTC') AND lines_total > 0 AND lines_covered IS NULL) AS cov_post_lines_null,
           countIf(report_format = 'lcov' AND last_synced >= toDateTime64('2026-07-31 15:00:00', 3, 'UTC') AND ((branches_total > 0 AND branches_covered IS NULL) OR (functions_total > 0 AND functions_covered IS NULL))) AS cov_post_brfn_null,
           countIf(report_format = 'lcov' AND last_synced < toDateTime64('2026-07-31 15:00:00', 3, 'UTC') AND lines_total > 0 AND lines_covered IS NULL) AS cov_pre_lines_null,
           countIf(report_format = 'lcov' AND last_synced < toDateTime64('2026-07-31 15:00:00', 3, 'UTC') AND ((branches_total > 0 AND branches_covered IS NULL) OR (functions_total > 0 AND functions_covered IS NULL))) AS cov_pre_brfn_null
    FROM coverage_snapshots
    WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND last_synced >= toDateTime64('2026-05-12 00:00:00', 3, 'UTC')
) AS cov
CROSS JOIN (
    SELECT uniqExact(org_id) AS day_orgs, count() AS day_rows,
           countIf(retracted = 0 AND lines_total > 0 AND lines_covered IS NULL) AS day_lines_null,
           countIf(retracted = 0 AND branches_total > 0 AND branches_covered IS NULL) AS day_br_null
    FROM testops_coverage_metrics_daily
    WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND day >= toDate('2026-05-12')
) AS dly
CROSS JOIN (
    SELECT uniqExact(o) AS wi_orgs, count() AS wi_board_items, countIf(tgt) AS wi_target, countIf(tgt AND last_at >= toDateTime64('2026-07-31 15:00:00', 3, 'UTC')) AS wi_target_post,
           countIf(bad) AS wi_bad, countIf(bad AND last_at >= toDateTime64('2026-07-31 15:00:00', 3, 'UTC')) AS wi_bad_post
    FROM (
        SELECT org_id AS o, max(last_synced) AS last_at,
               argMax(status, last_synced) AS st,
               arrayStringConcat(splitByWhitespace(lowerUTF8(argMax(status_raw, last_synced))), ' ') AS rawn,
               rawn IN ('needs review', 'wontfix', 'duplicate') AS tgt,
               (rawn IN ('wontfix', 'duplicate') AND st != 'canceled') OR (rawn = 'needs review' AND st != 'in_review') AS bad
        FROM work_items
        WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND provider = 'github' AND startsWith(project_id, 'ghprojv2:')
        GROUP BY org_id, repo_id, work_item_id
    )
    WHERE cost_gate = 0
) AS wi
WHERE cost_gate = 0;
`

// card1Org is the org the swapped text reads. card1Other must never count (org mutant).
const (
	card1Org   = "f0f0f0f0-c4d1-4000-8000-000000000001"
	card1Other = "e0e0e0e0-c4d1-4000-8000-000000000002"
)

type card1Result struct {
	columns []string
	rows    [][]string
}

type card1CH struct {
	ctx   context.Context
	conn  driver.Conn
	stmts map[string]string
	ids   []string
}

func card1CHStatements(t *testing.T, text string) ([]string, map[string]string) {
	t.Helper()
	marker := regexp.MustCompile(`^-- (S[0-9A-Z]+) `)
	var ids []string
	out := map[string]string{}
	for _, piece := range strings.Split(text, ";\n") {
		statement := strings.TrimSpace(piece)
		if statement == "" {
			continue
		}
		first := strings.SplitN(statement, "\n", 2)[0]
		m := marker.FindStringSubmatch(first + " ")
		if m == nil {
			t.Fatalf("a statement has no marker line:\n%s", statement)
		}
		if _, seen := out[m[1]]; seen {
			t.Fatalf("statement %s twice", m[1])
		}
		ids = append(ids, m[1])
		out[m[1]] = statement
	}
	return ids, out
}

func card1Query(ctx context.Context, conn driver.Conn, statement string) (card1Result, error) {
	rows, err := conn.Query(ctx, statement)
	if err != nil {
		return card1Result{}, err
	}
	defer func() { _ = rows.Close() }()
	result := card1Result{columns: rows.Columns()}
	types := rows.ColumnTypes()
	for rows.Next() {
		dest := make([]any, len(types))
		for index, columnType := range types {
			// A scalar subquery tuple is Nullable(Tuple(..)); its pointer ScanType is rejected by the Tuple column.
			if name := columnType.DatabaseTypeName(); strings.HasPrefix(name, "Tuple(") || strings.HasPrefix(name, "Nullable(Tuple(") {
				dest[index] = new([]any)
				continue
			}
			dest[index] = reflect.New(columnType.ScanType()).Interface()
		}
		if err := rows.Scan(dest...); err != nil {
			return card1Result{}, fmt.Errorf("scan: %w", err)
		}
		row := make([]string, len(dest))
		for index := range dest {
			value := reflect.ValueOf(dest[index]).Elem()
			for value.Kind() == reflect.Pointer && !value.IsNil() {
				value = value.Elem()
			}
			if value.Kind() == reflect.Pointer {
				row[index] = "NULL"
				continue
			}
			row[index] = fmt.Sprint(value.Interface())
		}
		result.rows = append(result.rows, row)
	}
	return result, rows.Err()
}

// exec runs a fixture statement (insert, truncate). A failure ends the test.
func (h *card1CH) exec(t *testing.T, statement string) {
	t.Helper()
	if err := h.conn.Exec(h.ctx, statement); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

// truncate empties the named tables (fixture reset between arms).
func (h *card1CH) truncate(t *testing.T, tables ...string) {
	t.Helper()
	for _, table := range tables {
		h.exec(t, "TRUNCATE TABLE "+table)
	}
}

// run executes statement id of the swapped text verbatim and logs its out as "CARD1 <label> <id> ...".
func (h *card1CH) run(t *testing.T, label, id string) card1Result {
	t.Helper()
	return h.runText(t, label, id, h.text(t, id))
}

// text returns the verbatim swapped text of statement id.
func (h *card1CH) text(t *testing.T, id string) string {
	t.Helper()
	statement, ok := h.stmts[id]
	if !ok {
		t.Fatalf("no statement %s", id)
	}
	return statement
}

// runText executes a statement text (the verbatim text, or a mutant of it) and logs its out. An error is a test error.
func (h *card1CH) runText(t *testing.T, label, id, statement string) card1Result {
	t.Helper()
	comment := fmt.Sprintf("card1-%s-%s-%d", id, strings.ReplaceAll(label, " ", "_"), time.Now().UnixNano())
	qctx := clickhouse.Context(h.ctx, clickhouse.WithSettings(clickhouse.Settings{"log_comment": comment}))
	result, err := card1Query(qctx, h.conn, statement)
	if err != nil {
		t.Errorf("CARD1 %s %s: %v", label, id, err)
		return result
	}
	t.Logf("CARD1 %s %s columns %v", label, id, result.columns)
	for index, row := range result.rows {
		t.Logf("CARD1 %s %s row %d %v", label, id, index, row)
	}
	h.logReadRows(t, label, id, comment)
	return result
}

// logReadRows logs the pass-path read_rows of a call (query_log, by log_comment, never the query text).
func (h *card1CH) logReadRows(t *testing.T, label, id, comment string) {
	t.Helper()
	if err := h.conn.Exec(h.ctx, "SYSTEM FLUSH LOGS"); err != nil {
		t.Logf("CARD1 %s %s flush logs: %v", label, id, err)
		return
	}
	var readRows uint64
	if err := h.conn.QueryRow(h.ctx, "SELECT sum(read_rows) FROM system.query_log WHERE log_comment = ? AND type = 'QueryFinish'", comment).Scan(&readRows); err != nil {
		t.Logf("CARD1 %s %s read_rows: %v", label, id, err)
		return
	}
	t.Logf("CARD1 %s %s read_rows %d", label, id, readRows)
}

// cell returns column col of row 0 ("" when absent).
func (r card1Result) cell(col string) string {
	if len(r.rows) == 0 {
		return ""
	}
	for index, name := range r.columns {
		if name == col {
			return r.rows[0][index]
		}
	}
	return ""
}

// want checks columns of one out row. A value ending in "*" is a prefix.
func (h *card1CH) want(t *testing.T, label string, r card1Result, row int, want map[string]string) {
	t.Helper()
	if row >= len(r.rows) {
		t.Errorf("%s: %d row(s), want a row %d", label, len(r.rows), row)
		return
	}
	for column, value := range want {
		found := false
		for index, name := range r.columns {
			if name != column {
				continue
			}
			found = true
			got := r.rows[row][index]
			if prefix, isPrefix := strings.CutSuffix(value, "*"); isPrefix {
				if !strings.HasPrefix(got, prefix) {
					t.Errorf("%s row %d %s = %s, want prefix %s", label, row, column, got, prefix)
				}
			} else if got != value {
				t.Errorf("%s row %d %s = %s, want %s", label, row, column, got, value)
			}
		}
		if !found {
			t.Errorf("%s: no column %s in %v", label, column, r.columns)
		}
	}
}

// mutate returns the text of id with old replaced by next exactly once (a mutant).
func (h *card1CH) mutate(t *testing.T, id, old, next string) string {
	t.Helper()
	text := h.text(t, id)
	if n := strings.Count(text, old); n != 1 {
		t.Fatalf("%s holds %q %d time(s), want 1", id, old, n)
	}
	return strings.Replace(text, old, next, 1)
}

// fire sets the rows cap literal of id to 0 and wants the named gate error STOP-COST-GATE (code 395), with no data
// table read (query_log ExceptionBeforeStart).
func (h *card1CH) fire(t *testing.T, id, capLiteral string) {
	t.Helper()
	statement := h.mutate(t, id, capLiteral, "> 0")
	comment := fmt.Sprintf("card1-fire-%s-%d", id, time.Now().UnixNano())
	qctx := clickhouse.Context(h.ctx, clickhouse.WithSettings(clickhouse.Settings{"log_comment": comment}))
	_, err := card1Query(qctx, h.conn, statement)
	if err == nil || !strings.Contains(err.Error(), "STOP-COST-GATE") {
		t.Errorf("CARD1 fire %s: err = %v, want STOP-COST-GATE", id, err)
		return
	}
	t.Logf("CARD1 fire %s: %v", id, err)
	if err := h.conn.Exec(h.ctx, "SYSTEM FLUSH LOGS"); err == nil {
		var typ string
		var readRows uint64
		if err := h.conn.QueryRow(h.ctx, "SELECT toString(type), read_rows FROM system.query_log WHERE log_comment = ? AND type != 'QueryStart' LIMIT 1", comment).Scan(&typ, &readRows); err == nil {
			t.Logf("CARD1 fire %s query_log type=%s read_rows=%d", id, typ, readRows)
			if typ != "ExceptionBeforeStart" {
				t.Errorf("CARD1 fire %s: query_log type %s, want ExceptionBeforeStart", id, typ)
			}
		}
	}
}

func card1StartCH(t *testing.T) *card1CH {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	t.Cleanup(cancel)
	instance, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer closeCancel()
		_ = instance.Close(closeCtx)
	})
	chschema.Apply(ctx, t, instance)
	conn, err := clickhousestore.Open(ctx, clickhousestore.DefaultConfig(instance.URI))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	sum := sha256.Sum256([]byte(card1CHSQL))
	if got := hex.EncodeToString(sum[:]); got != card1CHSHA256 {
		t.Fatalf("sha256 of the embedded text = %s, want %s (CH-LIVE-1.f0.sql)", got, card1CHSHA256)
	}
	prefixes := regexp.MustCompile(`startsWith\((?:[a-z]+\.)?org_id, '([^']*)'\)`).FindAllStringSubmatch(card1CHSQL, -1)
	if len(prefixes) == 0 {
		t.Fatalf("the embedded text holds no org prefix")
	}
	for _, m := range prefixes {
		if m[1] != "f0f0f0f0" {
			t.Fatalf("the embedded text holds an org prefix other than the synthetic f0f0f0f0")
		}
	}
	ids, stmts := card1CHStatements(t, card1CHSQL)
	if got := strings.Join(ids, ","); got != "SR,S0,S1,S2,S3,S4,S5,S6,S7,S8,S9,S10,S11,S12,S13" {
		t.Fatalf("statements = %s", got)
	}
	h := &card1CH{ctx: ctx, conn: conn, stmts: stmts, ids: ids}
	var version string
	if err := conn.QueryRow(ctx, "SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("CARD1 ClickHouse version %s", version)
	for _, table := range []string{"coverage_snapshots", "daily_metrics_touched_days", "git_pull_request_reviews", "git_pull_requests",
		"test_suite_results", "testops_coverage_metrics_daily", "testops_release_confidence", "testops_run_report_completeness",
		"testops_test_metrics_daily", "user_metrics_daily", "work_graph_issue_pr", "work_item_cycle_times",
		"work_item_team_attributions", "work_item_transitions", "work_items"} {
		h.exec(t, "SYSTEM STOP MERGES "+table)
	}
	return h
}

// TestFormExecFcsCard1CH runs every CH-LIVE-1 statement. One subtest per statement and WANT arm, so each green or red
// shows as a --- PASS / --- FAIL line of its own.
func TestFormExecFcsCard1CH(t *testing.T) {
	h := card1StartCH(t)
	t.Run("SR_S0_S1", func(t *testing.T) { card1CHRowMeta(t, h) })
	t.Run("S2_14673", func(t *testing.T) { card1CHRow14673(t, h) })
	t.Run("S3_14191", func(t *testing.T) { card1CHRow14191(t, h) })
	t.Run("S4_S5_14149", func(t *testing.T) { card1CHRow14149(t, h) })
	t.Run("S6_S7_S8_14562", func(t *testing.T) { card1CHRow14562(t, h) })
	t.Run("S9_13768", func(t *testing.T) { card1CHRow13768(t, h) })
	t.Run("S10_14170", func(t *testing.T) { card1CHRow14170(t, h) })
	t.Run("S11_14006", func(t *testing.T) { card1CHRow14006(t, h) })
	t.Run("S12_13981", func(t *testing.T) { card1CHRow13981(t, h) })
	t.Run("S13_coverage_14301", func(t *testing.T) { card1CHRowCoverage(t, h) })
}
