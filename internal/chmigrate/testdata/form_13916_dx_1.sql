-- ==== DX1 ====
-- stmtD1 (the item's copies)
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 2 + sumIf(rows, `table` = 'work_items') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 1 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_items','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate,
items AS (
  SELECT work_item_id, sc, tm, cyc_at, row_number() OVER (ORDER BY cyc_at, work_item_id) AS item_n
  FROM (
    SELECT work_item_id, argMax(tuple(day, work_scope_id, ifNull(team_id, ''), status, completed_at), computed_at) AS nw, max(computed_at) AS cyc_at,
      tupleElement(nw, 1) AS d, tupleElement(nw, 2) AS sc, tupleElement(nw, 3) AS tm, tupleElement(nw, 4) AS st, tupleElement(nw, 5) AS ca
    FROM work_item_cycle_times
    WHERE startsWith(org_id, 'aaaaaaaa') AND provider = 'github' AND cost_gate = 0
    GROUP BY work_item_id)
  WHERE d = toDate('2026-01-20') AND st IN ('done', 'canceled') AND isNotNull(ca) AND toDate(assumeNotNull(ca), 'UTC') = toDate('2026-01-20'))
SELECT it.item_n AS item_n, count() AS copies, uniqExact(cp.repo_id) AS repos, uniqExact(cp.scope) AS scope_tuples,
  countIf(cp.st IN ('done', 'canceled') AND isNotNull(cp.ca) AND toDate(assumeNotNull(cp.ca), 'UTC') = toDate('2026-01-20')) AS copies_completed_on_day,
  countIf(NOT (cp.st IN ('done', 'canceled') AND isNotNull(cp.ca))) AS copies_open,
  max(cp.ls) AS newest_synced, min(cp.ls) AS oldest_synced
FROM items AS it
INNER JOIN (
  SELECT repo_id, work_item_id, argMax(tuple(status, completed_at, tuple(project_key, project_id, native_team_key, project_name)), last_synced) AS v, max(last_synced) AS ls,
    tupleElement(v, 1) AS st, tupleElement(v, 2) AS ca, tupleElement(v, 3) AS scope
  FROM work_items
  WHERE startsWith(org_id, 'aaaaaaaa') AND provider = 'github' AND work_item_id IN (SELECT work_item_id FROM items) AND cost_gate = 0
  GROUP BY repo_id, work_item_id) AS cp ON cp.work_item_id = it.work_item_id
GROUP BY it.item_n
ORDER BY item_n

-- ==== DX2 ====
-- stmtD2 (the item's cycle versions)
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 2 + sumIf(rows, `table` = 'work_items') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 1 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_items','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate,
items AS (
  SELECT work_item_id, sc, tm, cyc_at, row_number() OVER (ORDER BY cyc_at, work_item_id) AS item_n
  FROM (
    SELECT work_item_id, argMax(tuple(day, work_scope_id, ifNull(team_id, ''), status, completed_at), computed_at) AS nw, max(computed_at) AS cyc_at,
      tupleElement(nw, 1) AS d, tupleElement(nw, 2) AS sc, tupleElement(nw, 3) AS tm, tupleElement(nw, 4) AS st, tupleElement(nw, 5) AS ca
    FROM work_item_cycle_times
    WHERE startsWith(org_id, 'aaaaaaaa') AND provider = 'github' AND cost_gate = 0
    GROUP BY work_item_id)
  WHERE d = toDate('2026-01-20') AND st IN ('done', 'canceled') AND isNotNull(ca) AND toDate(assumeNotNull(ca), 'UTC') = toDate('2026-01-20'))
SELECT it.item_n AS item_n, row_number() OVER (PARTITION BY it.item_n ORDER BY c.computed_at, c.day) AS version_n, c.day AS day, c.computed_at AS computed_at,
  c.status AS status, if(isNull(c.completed_at), toDate('1970-01-01'), toDate(assumeNotNull(c.completed_at), 'UTC')) AS completed_day,
  toUInt8(c.work_scope_id = it.sc AND ifNull(c.team_id, '') = it.tm) AS at_newest_key
FROM items AS it
INNER JOIN (
  SELECT work_item_id, day, computed_at, status, completed_at, work_scope_id, team_id
  FROM work_item_cycle_times
  WHERE startsWith(org_id, 'aaaaaaaa') AND provider = 'github' AND work_item_id IN (SELECT work_item_id FROM items) AND cost_gate = 0) AS c ON c.work_item_id = it.work_item_id
ORDER BY item_n, version_n

-- ==== DX3 ====
-- stmtD3 (every org row version of the item's key K on the day)
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 2 + sumIf(rows, `table` = 'work_items') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 1 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_items','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate,
items AS (
  SELECT work_item_id, sc, tm, cyc_at, row_number() OVER (ORDER BY cyc_at, work_item_id) AS item_n
  FROM (
    SELECT work_item_id, argMax(tuple(day, work_scope_id, ifNull(team_id, ''), status, completed_at), computed_at) AS nw, max(computed_at) AS cyc_at,
      tupleElement(nw, 1) AS d, tupleElement(nw, 2) AS sc, tupleElement(nw, 3) AS tm, tupleElement(nw, 4) AS st, tupleElement(nw, 5) AS ca
    FROM work_item_cycle_times
    WHERE startsWith(org_id, 'aaaaaaaa') AND provider = 'github' AND cost_gate = 0
    GROUP BY work_item_id)
  WHERE d = toDate('2026-01-20') AND st IN ('done', 'canceled') AND isNotNull(ca) AND toDate(assumeNotNull(ca), 'UTC') = toDate('2026-01-20'))
SELECT it.item_n AS item_n, row_number() OVER (PARTITION BY it.item_n ORDER BY g.computed_at) AS version_n, g.computed_at AS computed_at,
  g.items_completed AS items_completed, g.items_started AS items_started, g.wip_count_end_of_day AS wip_count_end_of_day, g.new_items_count AS new_items_count,
  toUInt8(g.computed_at >= it.cyc_at) AS newer_than_cycle
FROM items AS it
INNER JOIN (
  SELECT work_scope_id, team_id, computed_at, items_completed, items_started, wip_count_end_of_day, new_items_count
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, 'aaaaaaaa') AND provider = 'github' AND row_view = 'org' AND day = toDate('2026-01-20') AND cost_gate = 0) AS g ON g.work_scope_id = it.sc AND g.team_id = it.tm
ORDER BY item_n, version_n

-- ==== DX4 ====
-- stmtD4 (every org key of the day: where the day's completions sit)
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 2 + sumIf(rows, `table` = 'work_items') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 1 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_items','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate,,
items AS (
  SELECT work_item_id, sc, tm, cyc_at, row_number() OVER (ORDER BY cyc_at, work_item_id) AS item_n
  FROM (
    SELECT work_item_id, argMax(tuple(day, work_scope_id, ifNull(team_id, ''), status, completed_at), computed_at) AS nw, max(computed_at) AS cyc_at,
      tupleElement(nw, 1) AS d, tupleElement(nw, 2) AS sc, tupleElement(nw, 3) AS tm, tupleElement(nw, 4) AS st, tupleElement(nw, 5) AS ca
    FROM work_item_cycle_times
    WHERE startsWith(org_id, 'aaaaaaaa') AND provider = 'github' AND cost_gate = 0
    GROUP BY work_item_id)
  WHERE d = toDate('2026-01-20') AND st IN ('done', 'canceled') AND isNotNull(ca) AND toDate(assumeNotNull(ca), 'UTC') = toDate('2026-01-20'))
SELECT toUInt8(g.work_scope_id = it.sc AND g.team_id = it.tm) AS is_item_key, count() AS versions, max(g.computed_at) AS newest_at,
  argMax(g.items_completed, g.computed_at) AS newest_ic, max(g.items_completed) AS max_ic, countIf(g.computed_at >= it.cyc_at) AS versions_after_cycle
FROM (SELECT sc, tm, cyc_at FROM items WHERE item_n = 1) AS it
CROSS JOIN (
  SELECT work_scope_id, team_id, computed_at, items_completed
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, 'aaaaaaaa') AND provider = 'github' AND row_view = 'org' AND day = toDate('2026-01-20') AND cost_gate = 0) AS g
GROUP BY g.work_scope_id, g.team_id, it.sc, it.tm, it.cyc_at
ORDER BY is_item_key DESC, newest_at

-- ==== DXM ====
-- stmtDM (org mutant: prefix zzzzzzzz, every table)
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 2 + sumIf(rows, `table` = 'work_items') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 1 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_items','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT
  (SELECT count() FROM (SELECT work_item_id FROM work_item_cycle_times WHERE startsWith(org_id, 'zzzzzzzz') AND provider = 'github' AND cost_gate = 0 GROUP BY work_item_id)) AS items,
  (SELECT count() FROM work_items WHERE startsWith(org_id, 'zzzzzzzz') AND provider = 'github' AND cost_gate = 0) AS copies,
  (SELECT count() FROM work_item_cycle_times WHERE startsWith(org_id, 'zzzzzzzz') AND provider = 'github' AND cost_gate = 0) AS cycle_rows,
  (SELECT count() FROM work_item_metrics_daily WHERE startsWith(org_id, 'zzzzzzzz') AND provider = 'github' AND row_view = 'org' AND day = toDate('2026-01-20') AND cost_gate = 0) AS org_rows
