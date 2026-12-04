-- ==== TS0 ====
-- stmtT0
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sum(rows) * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` = 'testops_test_metrics_daily' GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT `table` AS tbl, max(r) AS max_rows_per_replica, max(b) AS max_bytes_per_replica, max(p) AS max_parts_per_replica, count() AS replicas
FROM (SELECT hostName() AS h, `table`, sum(rows) AS r, sum(bytes_on_disk) AS b, count() AS p
      FROM clusterAllReplicas('default', system.parts)
      WHERE active AND database = currentDatabase() AND `table` = 'testops_test_metrics_daily' AND cost_gate = 0 GROUP BY h, `table`)
GROUP BY `table` ORDER BY tbl

-- ==== TD1 ====
-- stmtT1
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sum(rows) * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` = 'testops_test_metrics_daily' GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT td.day AS day, t.rows_raw AS rows_raw, t.keys AS keys, t.retracted_rows AS retracted_rows, t.max_computed_at AS max_computed_at,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'aaaaaaaa') AND cost_gate = 0) AS org_n
FROM (SELECT arrayJoin([toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')]) AS day) AS td
LEFT JOIN (SELECT day, count() AS rows_raw, uniqExact(repo_id) AS keys, countIf(retracted = 1) AS retracted_rows, max(computed_at) AS max_computed_at
           FROM testops_test_metrics_daily
           WHERE startsWith(org_id, 'aaaaaaaa') AND day IN (toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')) AND cost_gate = 0
           GROUP BY day) AS t ON t.day = td.day
ORDER BY day

-- ==== TMO ====
-- stmtT2 (org mutant: prefix zzzzzzzz, no org id starts with z)
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sum(rows) * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` = 'testops_test_metrics_daily' GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT td.day AS day, t.rows_raw AS rows_raw, t.keys AS keys, t.retracted_rows AS retracted_rows, t.max_computed_at AS max_computed_at,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0) AS org_n
FROM (SELECT arrayJoin([toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')]) AS day) AS td
LEFT JOIN (SELECT day, count() AS rows_raw, uniqExact(repo_id) AS keys, countIf(retracted = 1) AS retracted_rows, max(computed_at) AS max_computed_at
           FROM testops_test_metrics_daily
           WHERE startsWith(org_id, 'zzzzzzzz') AND day IN (toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')) AND cost_gate = 0
           GROUP BY day) AS t ON t.day = td.day
ORDER BY day
