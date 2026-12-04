-- ==== FM1 ====
-- stmtF1
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sum(rows) AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` = 'daily_metrics_run_marker' GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT td.day AS day, m.marker_rows AS marker_rows, m.win_state AS win_state, m.win_xt AS win_xt, m.win_finalized_at AS win_finalized_at, m.xt_succeeded AS xt_succeeded, now('UTC') AS read_at
FROM (SELECT arrayJoin([toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')]) AS day) AS td
LEFT JOIN (SELECT target_day, count() AS marker_rows,
             tupleElement(argMax(tuple(state, toUInt8(startsWith(generation, 'manual-daily:xt-')), finalized_at), tuple(version, state = 'reopened')), 1) AS win_state,
             tupleElement(argMax(tuple(state, toUInt8(startsWith(generation, 'manual-daily:xt-')), finalized_at), tuple(version, state = 'reopened')), 2) AS win_xt,
             tupleElement(argMax(tuple(state, toUInt8(startsWith(generation, 'manual-daily:xt-')), finalized_at), tuple(version, state = 'reopened')), 3) AS win_finalized_at,
             countIf(state = 'succeeded' AND startsWith(generation, 'manual-daily:xt-')) AS xt_succeeded
           FROM daily_metrics_run_marker
           WHERE startsWith(org_id, 'aaaaaaaa') AND target_day IN (toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')) AND cost_gate = 0
           GROUP BY target_day) AS m ON m.target_day = td.day
ORDER BY day

-- ==== FMO ====
-- stmtF2 (org mutant: prefix zzzzzzzz)
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sum(rows) AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` = 'daily_metrics_run_marker' GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT td.day AS day, m.marker_rows AS marker_rows, m.win_state AS win_state, m.win_xt AS win_xt, m.win_finalized_at AS win_finalized_at, m.xt_succeeded AS xt_succeeded, now('UTC') AS read_at
FROM (SELECT arrayJoin([toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')]) AS day) AS td
LEFT JOIN (SELECT target_day, count() AS marker_rows,
             tupleElement(argMax(tuple(state, toUInt8(startsWith(generation, 'manual-daily:xt-')), finalized_at), tuple(version, state = 'reopened')), 1) AS win_state,
             tupleElement(argMax(tuple(state, toUInt8(startsWith(generation, 'manual-daily:xt-')), finalized_at), tuple(version, state = 'reopened')), 2) AS win_xt,
             tupleElement(argMax(tuple(state, toUInt8(startsWith(generation, 'manual-daily:xt-')), finalized_at), tuple(version, state = 'reopened')), 3) AS win_finalized_at,
             countIf(state = 'succeeded' AND startsWith(generation, 'manual-daily:xt-')) AS xt_succeeded
           FROM daily_metrics_run_marker
           WHERE startsWith(org_id, 'zzzzzzzz') AND target_day IN (toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')) AND cost_gate = 0
           GROUP BY target_day) AS m ON m.target_day = td.day
ORDER BY day
