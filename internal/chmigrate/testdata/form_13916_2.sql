-- FORM-13916-2 (CHAOS-13916). ClickHouse, SELECT only, one statement per block, each self-gating. NOT EXECUTED until a CI exec leg passes.
-- Replaces FORM-13916-1 stmt0-stmt2 (frozen, never run again): counts every live cycle item whose org-view daily row is missing or zero, with no row cap.
-- {ORG_PREFIX} (8 chars) goes into startsWith(org_id, ...) of every FROM on work_item_cycle_times and work_item_metrics_daily (column org_id of both).
-- Shapes of a live cycle item (newest cycle row terminal, completed_at set, row day = UTC day of completed_at) against the newest org-view daily row of its key (provider, day, work_scope_id, team_id):
--   counted = the newest org row has completed > 0.   A_no_org_row = no org-view row at the key.
--   B_daily_older_than_cycle = org row exists, completed 0, cycle row written after the daily row.
--   D_zeroed_after_count = org row completed 0 now, an older version had completed > 0.   C_never_counted = org row completed 0 in every version, written after the cycle row.
-- Run order: S0, P1, T1, T2, T3, A1, K1, L1, then every mutant (MO_*, MR_*, MD_P1, MV_P1). Stop on the first WANT miss; any error other than code 395 is a STOP, no re-run.
-- Gate: per statement, weighted rows over ALL replicas (max over hosts) <= 19,000,000 else STOP-COST-GATE (code 395). Weight = number of scans of that table in the statement.
-- Output: counts, months, days, shape labels, timestamps only. No ids, no hash cuts, no query text. No SET, no FINAL (argMax by computed_at on both ReplacingMergeTree tables).

-- ==== S0 ====
-- stmt0
-- WANT: exactly 2 rows (one per table), rows > 0 and bytes > 0 on both, replicas >= 1.
-- STOP: a missing row or rows = 0 = wrong table name or empty table. Reads system.parts only. No org column.
SELECT `table` AS tbl, max(r) AS max_rows_per_replica, max(b) AS max_bytes_per_replica, max(p) AS max_parts_per_replica, count() AS replicas
FROM (SELECT hostName() AS h, `table`, sum(rows) AS r, sum(bytes_on_disk) AS b, count() AS p
      FROM clusterAllReplicas('default', system.parts)
      WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h, `table`)
GROUP BY `table` ORDER BY tbl

-- ==== P1 ====
-- stmt1
-- WANT (positive control + census): one row per provider; live_items = counted + a_no_org_row + b_daily_older + c_never_counted + d_zeroed_after_count on every row; counted > 0 on at least one row; org_n = 1.
-- STOP: a row where the parts do not add up, or counted = 0 on every row (join keys do not meet the data); do not read T1-L1.
-- Work: cycle x1 + daily x2. Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT provider, count() AS live_items, countIf(shape = 'counted') AS counted,
  countIf(shape = 'A_no_org_row') AS a_no_org_row, countIf(shape = 'B_daily_older_than_cycle') AS b_daily_older,
  countIf(shape = 'C_never_counted') AS c_never_counted, countIf(shape = 'D_zeroed_after_count') AS d_zeroed_after_count, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
GROUP BY provider
ORDER BY provider

-- ==== T1 ====
-- stmt2
-- WANT: one row per (provider, shape, month) with no row cap (rows <= providers x 4 shapes x months); the sum of items over all rows = the sum of a, b, c, d of P1; org_n = 1.
-- STOP: sum differs from P1 = the statements disagree; stop.
-- Work: cycle x1 + daily x2. Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT provider, shape, toStartOfMonth(d) AS month, count() AS items, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
WHERE shape != 'counted'
GROUP BY provider, shape, month
ORDER BY provider, shape, month

-- ==== T2 ====
-- stmt3
-- WANT: one row per (provider, shape); items per row = the sum of T1 items of that (provider, shape); group_days <= items; first_day <= last_day; org_n = 1.
-- STOP: a mismatch with T1 or P1.
-- Work: cycle x1 + daily x2. Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT provider, shape, count() AS items, uniqExact(d) AS group_days, min(d) AS first_day, max(d) AS last_day, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
WHERE shape != 'counted'
GROUP BY provider, shape
ORDER BY provider, shape

-- ==== T3 ====
-- stmt4
-- WANT: at most 5 rows per (provider, shape), newest day first; prints provider, shape label and day only; org_n = 1.
-- STOP: more than 5 rows for a (provider, shape).
-- Work: cycle x1 + daily x2. Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT provider, shape, d AS day, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
WHERE shape != 'counted'
ORDER BY provider, shape, d DESC
LIMIT 5 BY provider, shape

-- ==== A1 ====
-- stmt5
-- WANT: rows only for shape A (no org row at the key); per (provider, month): items sums to the a_no_org_row of P1; with_legacy_row_at_key, with_scope_row_at_key, day_has_org_rows_at_other_keys + day_has_no_org_row = items (the last two partition items); org_n = 1.
-- STOP: the partition does not add up. Reading (code-argued, daily/work_item_native_clickhouse.go WriteWorkItemMetricsDaily): legacy rows at the key and no org row = the org view was never written for that day (a day written before the org view existed); day_has_no_org_row = the day was not recomputed at all; day_has_org_rows_at_other_keys = a key or team mismatch is possible. cycle_write_days = how many distinct days wrote the cycle rows (a few = one batch).
-- Work: cycle x1 + daily x4. Gate weights 1 and 4.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 4 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT x.provider AS provider, toStartOfMonth(x.d) AS month, count() AS items,
  countIf(k.legacy_n > 0) AS with_legacy_row_at_key, countIf(k.scope_n > 0) AS with_scope_row_at_key,
  countIf(dd.org_keys > 0) AS day_has_org_rows_at_other_keys, countIf(dd.org_keys = 0) AS day_has_no_org_row,
  min(x.cyc_at) AS cycle_first_written, max(x.cyc_at) AS cycle_last_written, uniqExact(toDate(x.cyc_at)) AS cycle_write_days, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, countIf(row_view = '') AS legacy_n, countIf(row_view = 'scope') AS scope_n
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view IN ('', 'scope') AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS k ON k.provider = x.provider AND k.day = x.d AND k.work_scope_id = x.sc AND k.team_id = x.tm
LEFT JOIN (
  SELECT provider, day, uniqExact((work_scope_id, team_id)) AS org_keys
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day
) AS dd ON dd.provider = x.provider AND dd.day = x.d
WHERE x.shape = 'A_no_org_row'
GROUP BY provider, month
ORDER BY provider, month

-- ==== K1 ====
-- stmt6
-- WANT: one row per (provider, shape) for the shapes A, B, C, D; on_days_daily_total_ge_cycle_live + on_days_daily_total_lt_cycle_live = items; org_n = 1.
-- STOP: the two counts do not add up to items. Reading (code-argued): ge = the day's newest org-view completions are at least the day's live cycle items, so the item is counted under another key (key mismatch, class K/E); lt = the day is short, a missed recompute or an exclusion by the daily rule.
-- Work: cycle x2 + daily x3. Gate weights 2 and 3.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 2 + sumIf(rows, `table` = 'work_item_metrics_daily') * 3 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT x.provider AS provider, x.shape AS shape, count() AS items,
  countIf(dt.total_n >= dl.live_n) AS on_days_daily_total_ge_cycle_live, countIf(dt.total_n < dl.live_n) AS on_days_daily_total_lt_cycle_live, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
LEFT JOIN (
  SELECT provider, d, count() AS live_n FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c GROUP BY provider, d
) AS dl ON dl.provider = x.provider AND dl.d = x.d
LEFT JOIN (
  SELECT provider, day, sum(ic) AS total_n FROM (
    SELECT provider, day, work_scope_id, team_id, argMax(items_completed, computed_at) AS ic
    FROM work_item_metrics_daily
    WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
    GROUP BY provider, day, work_scope_id, team_id
  ) GROUP BY provider, day
) AS dt ON dt.provider = x.provider AND dt.day = x.d
WHERE x.shape != 'counted'
GROUP BY provider, shape
ORDER BY provider, shape

-- ==== L1 ====
-- stmt7
-- WANT: one row per provider; terminal_items >= the live_items of P1 of that provider; completed_null and day_mismatch and stamp_later_than_day are counts (no WANT value on prod; code-argued 0 for day_mismatch: the writer sets the row day to the UTC day of completed_at); org_n = 1.
-- STOP: terminal_items < live_items of P1. A day_mismatch or stamp_later_than_day above 0 is a finding (class L, late or moved completion stamp), not a SQL error; report it.
-- Work: cycle x1 + daily x1. Gate weights 1 and 1.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 1 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT provider, count() AS terminal_items, countIf(ca IS NULL) AS completed_null,
  countIf(ca IS NOT NULL AND toDate(ca, 'UTC') != d) AS day_mismatch, countIf(ca IS NOT NULL AND toDate(ca, 'UTC') > d) AS stamp_later_than_day, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT provider, work_item_id, argMax(day, computed_at) AS d, argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled')
)
GROUP BY provider
ORDER BY provider

-- ==== MO_P1 ====
-- stmt8
-- WANT (org mutant of P1, prefix zzzzzzzz): 0 rows.
-- STOP: any row = the org prefix filter is missing from a FROM.
-- Work: cycle x1 + daily x2. Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT provider, count() AS live_items, countIf(shape = 'counted') AS counted,
  countIf(shape = 'A_no_org_row') AS a_no_org_row, countIf(shape = 'B_daily_older_than_cycle') AS b_daily_older,
  countIf(shape = 'C_never_counted') AS c_never_counted, countIf(shape = 'D_zeroed_after_count') AS d_zeroed_after_count, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, 'zzzzzzzz') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
GROUP BY provider
ORDER BY provider

-- ==== MO_T1 ====
-- stmt9
-- WANT (org mutant of T1, prefix zzzzzzzz): 0 rows.
-- STOP: any row = the org prefix filter is missing from a FROM.
-- Work: cycle x1 + daily x2. Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT provider, shape, toStartOfMonth(d) AS month, count() AS items, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, 'zzzzzzzz') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
WHERE shape != 'counted'
GROUP BY provider, shape, month
ORDER BY provider, shape, month

-- ==== MO_T2 ====
-- stmt10
-- WANT (org mutant of T2, prefix zzzzzzzz): 0 rows.
-- STOP: any row = the org prefix filter is missing from a FROM.
-- Work: cycle x1 + daily x2. Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT provider, shape, count() AS items, uniqExact(d) AS group_days, min(d) AS first_day, max(d) AS last_day, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, 'zzzzzzzz') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
WHERE shape != 'counted'
GROUP BY provider, shape
ORDER BY provider, shape

-- ==== MO_T3 ====
-- stmt11
-- WANT (org mutant of T3, prefix zzzzzzzz): 0 rows.
-- STOP: any row = the org prefix filter is missing from a FROM.
-- Work: cycle x1 + daily x2. Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT provider, shape, d AS day, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, 'zzzzzzzz') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
WHERE shape != 'counted'
ORDER BY provider, shape, d DESC
LIMIT 5 BY provider, shape

-- ==== MO_A1 ====
-- stmt12
-- WANT (org mutant of A1, prefix zzzzzzzz): 0 rows.
-- STOP: any row = the org prefix filter is missing from a FROM.
-- Work: cycle x1 + daily x4. Gate weights 1 and 4.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 4 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT x.provider AS provider, toStartOfMonth(x.d) AS month, count() AS items,
  countIf(k.legacy_n > 0) AS with_legacy_row_at_key, countIf(k.scope_n > 0) AS with_scope_row_at_key,
  countIf(dd.org_keys > 0) AS day_has_org_rows_at_other_keys, countIf(dd.org_keys = 0) AS day_has_no_org_row,
  min(x.cyc_at) AS cycle_first_written, max(x.cyc_at) AS cycle_last_written, uniqExact(toDate(x.cyc_at)) AS cycle_write_days, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, 'zzzzzzzz') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, countIf(row_view = '') AS legacy_n, countIf(row_view = 'scope') AS scope_n
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, 'zzzzzzzz') AND row_view IN ('', 'scope') AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS k ON k.provider = x.provider AND k.day = x.d AND k.work_scope_id = x.sc AND k.team_id = x.tm
LEFT JOIN (
  SELECT provider, day, uniqExact((work_scope_id, team_id)) AS org_keys
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, 'zzzzzzzz') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day
) AS dd ON dd.provider = x.provider AND dd.day = x.d
WHERE x.shape = 'A_no_org_row'
GROUP BY provider, month
ORDER BY provider, month

-- ==== MO_K1 ====
-- stmt13
-- WANT (org mutant of K1, prefix zzzzzzzz): 0 rows.
-- STOP: any row = the org prefix filter is missing from a FROM.
-- Work: cycle x2 + daily x3. Gate weights 2 and 3.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 2 + sumIf(rows, `table` = 'work_item_metrics_daily') * 3 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT x.provider AS provider, x.shape AS shape, count() AS items,
  countIf(dt.total_n >= dl.live_n) AS on_days_daily_total_ge_cycle_live, countIf(dt.total_n < dl.live_n) AS on_days_daily_total_lt_cycle_live, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, 'zzzzzzzz') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
LEFT JOIN (
  SELECT provider, d, count() AS live_n FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c GROUP BY provider, d
) AS dl ON dl.provider = x.provider AND dl.d = x.d
LEFT JOIN (
  SELECT provider, day, sum(ic) AS total_n FROM (
    SELECT provider, day, work_scope_id, team_id, argMax(items_completed, computed_at) AS ic
    FROM work_item_metrics_daily
    WHERE startsWith(org_id, 'zzzzzzzz') AND row_view = 'org' AND cost_gate = 0
    GROUP BY provider, day, work_scope_id, team_id
  ) GROUP BY provider, day
) AS dt ON dt.provider = x.provider AND dt.day = x.d
WHERE x.shape != 'counted'
GROUP BY provider, shape
ORDER BY provider, shape

-- ==== MO_L1 ====
-- stmt14
-- WANT (org mutant of L1, prefix zzzzzzzz): 0 rows.
-- STOP: any row = the org prefix filter is missing from a FROM.
-- Work: cycle x1 + daily x1. Gate weights 1 and 1.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 1 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT provider, count() AS terminal_items, countIf(ca IS NULL) AS completed_null,
  countIf(ca IS NOT NULL AND toDate(ca, 'UTC') != d) AS day_mismatch, countIf(ca IS NOT NULL AND toDate(ca, 'UTC') > d) AS stamp_later_than_day, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0) AS org_n
FROM (
  SELECT provider, work_item_id, argMax(day, computed_at) AS d, argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca
  FROM work_item_cycle_times
  WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled')
)
GROUP BY provider
ORDER BY provider

-- ==== MR_P1 ====
-- stmt15
-- WANT (status-clause mutant of P1, status 'zz_none'): 0 rows.
-- STOP: any row = the status clause does not filter.
-- Work: cycle x1 + daily x2. Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT provider, count() AS live_items, countIf(shape = 'counted') AS counted,
  countIf(shape = 'A_no_org_row') AS a_no_org_row, countIf(shape = 'B_daily_older_than_cycle') AS b_daily_older,
  countIf(shape = 'C_never_counted') AS c_never_counted, countIf(shape = 'D_zeroed_after_count') AS d_zeroed_after_count, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('zz_none') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
GROUP BY provider
ORDER BY provider

-- ==== MR_T1 ====
-- stmt16
-- WANT (status-clause mutant of T1, status 'zz_none'): 0 rows.
-- STOP: any row = the status clause does not filter.
-- Work: cycle x1 + daily x2. Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT provider, shape, toStartOfMonth(d) AS month, count() AS items, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('zz_none') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
WHERE shape != 'counted'
GROUP BY provider, shape, month
ORDER BY provider, shape, month

-- ==== MR_T2 ====
-- stmt17
-- WANT (status-clause mutant of T2, status 'zz_none'): 0 rows.
-- STOP: any row = the status clause does not filter.
-- Work: cycle x1 + daily x2. Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT provider, shape, count() AS items, uniqExact(d) AS group_days, min(d) AS first_day, max(d) AS last_day, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('zz_none') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
WHERE shape != 'counted'
GROUP BY provider, shape
ORDER BY provider, shape

-- ==== MR_T3 ====
-- stmt18
-- WANT (status-clause mutant of T3, status 'zz_none'): 0 rows.
-- STOP: any row = the status clause does not filter.
-- Work: cycle x1 + daily x2. Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT provider, shape, d AS day, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('zz_none') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
WHERE shape != 'counted'
ORDER BY provider, shape, d DESC
LIMIT 5 BY provider, shape

-- ==== MR_A1 ====
-- stmt19
-- WANT (status-clause mutant of A1, status 'zz_none'): 0 rows.
-- STOP: any row = the status clause does not filter.
-- Work: cycle x1 + daily x4. Gate weights 1 and 4.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 4 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT x.provider AS provider, toStartOfMonth(x.d) AS month, count() AS items,
  countIf(k.legacy_n > 0) AS with_legacy_row_at_key, countIf(k.scope_n > 0) AS with_scope_row_at_key,
  countIf(dd.org_keys > 0) AS day_has_org_rows_at_other_keys, countIf(dd.org_keys = 0) AS day_has_no_org_row,
  min(x.cyc_at) AS cycle_first_written, max(x.cyc_at) AS cycle_last_written, uniqExact(toDate(x.cyc_at)) AS cycle_write_days, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('zz_none') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, countIf(row_view = '') AS legacy_n, countIf(row_view = 'scope') AS scope_n
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view IN ('', 'scope') AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS k ON k.provider = x.provider AND k.day = x.d AND k.work_scope_id = x.sc AND k.team_id = x.tm
LEFT JOIN (
  SELECT provider, day, uniqExact((work_scope_id, team_id)) AS org_keys
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day
) AS dd ON dd.provider = x.provider AND dd.day = x.d
WHERE x.shape = 'A_no_org_row'
GROUP BY provider, month
ORDER BY provider, month

-- ==== MR_K1 ====
-- stmt20
-- WANT (status-clause mutant of K1, status 'zz_none'): 0 rows.
-- STOP: any row = the status clause does not filter.
-- Work: cycle x2 + daily x3. Gate weights 2 and 3.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 2 + sumIf(rows, `table` = 'work_item_metrics_daily') * 3 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT x.provider AS provider, x.shape AS shape, count() AS items,
  countIf(dt.total_n >= dl.live_n) AS on_days_daily_total_ge_cycle_live, countIf(dt.total_n < dl.live_n) AS on_days_daily_total_lt_cycle_live, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('zz_none') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
LEFT JOIN (
  SELECT provider, d, count() AS live_n FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('zz_none') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c GROUP BY provider, d
) AS dl ON dl.provider = x.provider AND dl.d = x.d
LEFT JOIN (
  SELECT provider, day, sum(ic) AS total_n FROM (
    SELECT provider, day, work_scope_id, team_id, argMax(items_completed, computed_at) AS ic
    FROM work_item_metrics_daily
    WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
    GROUP BY provider, day, work_scope_id, team_id
  ) GROUP BY provider, day
) AS dt ON dt.provider = x.provider AND dt.day = x.d
WHERE x.shape != 'counted'
GROUP BY provider, shape
ORDER BY provider, shape

-- ==== MR_L1 ====
-- stmt21
-- WANT (status-clause mutant of L1, status 'zz_none'): 0 rows.
-- STOP: any row = the status clause does not filter.
-- Work: cycle x1 + daily x1. Gate weights 1 and 1.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 1 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT provider, count() AS terminal_items, countIf(ca IS NULL) AS completed_null,
  countIf(ca IS NOT NULL AND toDate(ca, 'UTC') != d) AS day_mismatch, countIf(ca IS NOT NULL AND toDate(ca, 'UTC') > d) AS stamp_later_than_day, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT provider, work_item_id, argMax(day, computed_at) AS d, argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('zz_none')
)
GROUP BY provider
ORDER BY provider

-- ==== MD_P1 ====
-- stmt22
-- WANT (day-clause mutant of P1, completed day = row day + 1): 0 rows (code-argued: the row day is the UTC day of completed_at). A row = rows with a stamp later than the day, class L; report the counts.
-- STOP: any row is a finding (L1 shows it), not a SQL error.
-- Work: cycle x1 + daily x2. Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT provider, count() AS live_items, countIf(shape = 'counted') AS counted,
  countIf(shape = 'A_no_org_row') AS a_no_org_row, countIf(shape = 'B_daily_older_than_cycle') AS b_daily_older,
  countIf(shape = 'C_never_counted') AS c_never_counted, countIf(shape = 'D_zeroed_after_count') AS d_zeroed_after_count, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d + 1
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
GROUP BY provider
ORDER BY provider

-- ==== MV_P1 ====
-- stmt23
-- WANT (row_view mutant of P1, view 'zz_none'): one row per provider with a_no_org_row = live_items and counted = b = c = d = 0, org_n = 1.
-- STOP: any other value = the row_view clause does not filter.
-- Work: cycle x1 + daily x2. Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT provider, count() AS live_items, countIf(shape = 'counted') AS counted,
  countIf(shape = 'A_no_org_row') AS a_no_org_row, countIf(shape = 'B_daily_older_than_cycle') AS b_daily_older,
  countIf(shape = 'C_never_counted') AS c_never_counted, countIf(shape = 'D_zeroed_after_count') AS d_zeroed_after_count, (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT c.provider AS provider, c.d AS d, c.sc AS sc, c.tm AS tm, c.cyc_at AS cyc_at, g.n AS n, g.ic AS ic, g.max_ic AS max_ic, g.dly_at AS dly_at,
    multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
  FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d
) AS c
  LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'zz_none' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
) AS x
GROUP BY provider
ORDER BY provider
