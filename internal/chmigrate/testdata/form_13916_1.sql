-- FORM-13916-1 (CHAOS-13916). ClickHouse, SELECT only, one statement per block, each self-gating. NOT EXECUTED: needs a CI leg before pm runs it.
-- Tables: work_item_cycle_times, work_item_metrics_daily. Both carry org_id: {ORG_PREFIX} (8 chars) goes into startsWith(org_id, ...) of every FROM on those two tables.
-- Block order = run order. Run S0, C3, S1 first; stop on any WANT miss. Fill S2..S4 and C6..C8 params ONLY from the S1 output row:
--   {PROVIDER} = provider, {DAY} = day, {ITEM8} = item8, {SCOPE8} = scope8, {TEAM8} = team8.
-- Reading rule (code-argued): cycle table is ReplacingMergeTree(computed_at) keyed (org_id, provider, work_item_id), no row_view: newest row = argMax(.., computed_at) per item, never FINAL.
-- Daily table is ReplacingMergeTree(computed_at) keyed (org_id, provider, day, work_scope_id, team_id, row_view): org view = row_view 'org', newest = argMax(.., computed_at) per key.
-- Gate: per statement, weighted rows over ALL replicas (max over hosts) <= 19,000,000 else STOP-COST-GATE (code 395). Weight = number of scans of that table in the statement.
-- Output: counts, days, timestamps, 8-char hash cuts only. No query text, no ids in full.

-- ==== S0 ====
-- stmt0
-- WANT: exactly 2 rows (one per table), rows > 0 and bytes > 0 on both, replicas >= 1.
-- STOP: a missing row or rows = 0 = wrong table name or empty table; read sizes here, then check the pass-path math in the note.
-- Reads system.parts only. No org column.
SELECT `table` AS tbl, max(r) AS max_rows_per_replica, max(b) AS max_bytes_per_replica, max(p) AS max_parts_per_replica, count() AS replicas
FROM (SELECT hostName() AS h, `table`, sum(rows) AS r, sum(bytes_on_disk) AS b, count() AS p
      FROM clusterAllReplicas('default', system.parts)
      WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h, `table`)
GROUP BY `table` ORDER BY tbl

-- ==== C3 ====
-- stmt1
-- WANT (org mutant): live_cycle_items = 0, daily_nonzero = 0, daily_zero_row = 0, no_daily_row = 0, org_n = 0 (prefix zzzzzzzz hits no org).
-- STOP: any count > 0 = the org prefix filter is missing from a FROM.
-- Work: cycle x1 + daily x2 (join side + org_n). Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT count() AS live_cycle_items,
  countIf(g.n > 0 AND g.ic > 0) AS daily_nonzero,
  countIf(g.n > 0 AND g.ic = 0) AS daily_zero_row,
  countIf(g.n = 0) AS no_daily_row,
  (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0) AS org_n
FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca,'UTC') = d
) AS c
LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, 'zzzzzzzz') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm

-- ==== S1 ====
-- stmt2
-- WANT: exactly 1 row (the ticket's count at 11-16); daily_org_rows >= 1 (a row exists), daily_newest_completed = 0, org_n = 1 on the row.
-- STOP: 0 rows = the group-day healed since 11-16 (class H, report; no S2-S4). More than 1 row = drift; report all rows, run S2-S4 on the newest day only. org_n != 1 = prefix hits two orgs, STOP.
-- Work: cycle x1 + daily x2 (join side + org_n). Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT c.provider AS provider, c.d AS day,
  substring(lower(hex(cityHash64(toString(c.work_item_id)))),1,8) AS item8, substring(lower(hex(cityHash64(toString(c.sc)))),1,8) AS scope8, substring(lower(hex(cityHash64(toString(c.tm)))),1,8) AS team8,
  c.st AS status, toDate(c.ca, 'UTC') AS completed_day, c.cyc_at AS cycle_computed_at,
  g.n AS daily_org_rows, g.ic AS daily_newest_completed, g.max_ic AS daily_max_completed, g.dly_at AS daily_newest_at,
  c.cyc_at > g.dly_at AS cycle_newer_than_daily,
  (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca,'UTC') = d
) AS c
LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
WHERE g.ic = 0
ORDER BY c.d DESC, item8
LIMIT 20

-- ==== C1 ====
-- stmt3
-- WANT (positive control): live_cycle_items > 0, daily_nonzero > 0, daily_zero_row + no_daily_row = the row count of S1 (the S1 rows are exactly the zero and missing groups), org_n = 1.
-- STOP: live_cycle_items = 0 or daily_nonzero = 0 = the join keys or the live predicate do not meet the data; do not read S1 as a finding. daily_zero_row + no_daily_row != S1 row count = S1 and C1 disagree; STOP.
-- Work: cycle x1 + daily x2 (join side + org_n). Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT count() AS live_cycle_items,
  countIf(g.n > 0 AND g.ic > 0) AS daily_nonzero,
  countIf(g.n > 0 AND g.ic = 0) AS daily_zero_row,
  countIf(g.n = 0) AS no_daily_row,
  (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca,'UTC') = d
) AS c
LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm

-- ==== C2 ====
-- stmt4
-- WANT (rule mutant, row_view clause): daily_nonzero = 0 and daily_zero_row = 0 and no_daily_row = live_cycle_items of C1 (row_view 'zz_none' matches no row, so every live item has no daily row).
-- STOP: any daily row survives = the row_view clause does not filter; S1 would read legacy or scope rows.
-- Work: cycle x1 + daily x2 (join side + org_n). Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT count() AS live_cycle_items,
  countIf(g.n > 0 AND g.ic > 0) AS daily_nonzero,
  countIf(g.n > 0 AND g.ic = 0) AS daily_zero_row,
  countIf(g.n = 0) AS no_daily_row,
  (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca,'UTC') = d
) AS c
LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'zz_none' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm

-- ==== C4 ====
-- stmt5
-- WANT (rule mutant, status clause): live_cycle_items = 0 (status 'zz_none' matches no cycle row), org_n = 1.
-- STOP: live_cycle_items > 0 = the status clause does not filter.
-- Work: cycle x1 + daily x2 (join side + org_n). Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT count() AS live_cycle_items,
  countIf(g.n > 0 AND g.ic > 0) AS daily_nonzero,
  countIf(g.n > 0 AND g.ic = 0) AS daily_zero_row,
  countIf(g.n = 0) AS no_daily_row,
  (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('zz_none') AND ca IS NOT NULL AND toDate(ca,'UTC') = d
) AS c
LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm

-- ==== C5 ====
-- stmt6
-- WANT (rule mutant, day clause): live_cycle_items = 0 (code-argued: the cycle row day is the UTC day of completed_at, workitemmetrics/compute.go, Day: UTCDay(*completedAt), so completed_day = day + 1 never holds), org_n = 1.
-- STOP: live_cycle_items > 0 = rows exist whose day differs from the UTC day of completed_at (late or moved completion stamp, class L); report the count, it is a finding, not a SQL error.
-- Work: cycle x1 + daily x2 (join side + org_n). Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT count() AS live_cycle_items,
  countIf(g.n > 0 AND g.ic > 0) AS daily_nonzero,
  countIf(g.n > 0 AND g.ic = 0) AS daily_zero_row,
  countIf(g.n = 0) AS no_daily_row,
  (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM (
  SELECT provider, work_item_id,
    argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
    argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca, max(computed_at) AS cyc_at
  FROM work_item_cycle_times
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0
  GROUP BY provider, work_item_id
  HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca,'UTC') = d + 1
) AS c
LEFT JOIN (
  SELECT provider, day, work_scope_id, team_id, count() AS n,
    argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
  FROM work_item_metrics_daily
  WHERE startsWith(org_id, '{ORG_PREFIX}') AND row_view = 'org' AND cost_gate = 0
  GROUP BY provider, day, work_scope_id, team_id
) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm

-- ==== S2 ====
-- stmt7
-- Fill {PROVIDER} and {ITEM8} from the S1 row. WANT: 1..20 rows; the row with the largest computed_at has status done or canceled and completed_day = day (same as S1); org_n = 1.
-- STOP: 0 rows = wrong param or the row merged away; several days or several scope8/team8 across versions = the item moved between keys (class K), report. Versions shown are the unmerged ones only (code-argued: ReplacingMergeTree(computed_at), merged-away versions are not visible).
-- Work: cycle x1 + daily x1 (org_n). Gate weights 1 and 1.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 1 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT computed_at, day, status, toDate(completed_at, 'UTC') AS completed_day, toDate(completed_at, 'UTC') = day AS stamp_matches_day,
  substring(lower(hex(cityHash64(toString(work_scope_id)))),1,8) AS scope8, substring(lower(hex(cityHash64(toString(ifNull(team_id, ''))))),1,8) AS team8, count() OVER () AS versions_shown,
  (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM work_item_cycle_times
WHERE startsWith(org_id, '{ORG_PREFIX}') AND provider = '{PROVIDER}' AND substring(lower(hex(cityHash64(toString(work_item_id)))),1,8) = '{ITEM8}' AND cost_gate = 0
ORDER BY computed_at DESC
LIMIT 20

-- ==== C6 ====
-- stmt8
-- WANT (item mutant of S2): 0 rows (ITEM8 zzzzzzzz matches no item). Fill {PROVIDER} only.
-- STOP: any row = the item hash filter does not filter.
-- Work: cycle x1 + daily x1. Gate weights 1 and 1.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 1 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT computed_at, day, status
FROM work_item_cycle_times
WHERE startsWith(org_id, '{ORG_PREFIX}') AND provider = '{PROVIDER}' AND substring(lower(hex(cityHash64(toString(work_item_id)))),1,8) = 'zzzzzzzz' AND cost_gate = 0
LIMIT 20

-- ==== S3 ====
-- stmt9
-- Fill {PROVIDER}, {DAY}, {SCOPE8}, {TEAM8}, {ITEM8} from the S1 row. One row per row_view of the daily key ('' legacy, 'org', 'scope').
-- WANT: a row with row_view = 'org' (n >= 1) and newest_completed = 0 (as S1); cycle_newest_at equals S1 cycle_computed_at; org_n = 1.
-- STOP: no 'org' row = class A (no org row at the key); the S1 row and this one disagree = the key was rewritten between the two reads, report and stop.
-- Work: cycle x1 + daily x2 (key rows + org_n). Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT row_view, count() AS versions, argMax(items_completed, computed_at) AS newest_completed, max(items_completed) AS max_completed,
  uniqExact(items_completed) AS distinct_completed, min(computed_at) AS first_at, max(computed_at) AS newest_at,
  (SELECT max(computed_at) FROM work_item_cycle_times WHERE startsWith(org_id, '{ORG_PREFIX}') AND provider = '{PROVIDER}' AND substring(lower(hex(cityHash64(toString(work_item_id)))),1,8) = '{ITEM8}' AND cost_gate = 0) AS cycle_newest_at,
  (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
FROM work_item_metrics_daily
WHERE startsWith(org_id, '{ORG_PREFIX}') AND provider = '{PROVIDER}' AND day = '{DAY}'
  AND substring(lower(hex(cityHash64(toString(work_scope_id)))),1,8) = '{SCOPE8}' AND substring(lower(hex(cityHash64(toString(team_id)))),1,8) = '{TEAM8}' AND cost_gate = 0
GROUP BY row_view
ORDER BY row_view

-- ==== C7 ====
-- stmt10
-- WANT (key mutant of S3): 0 rows (SCOPE8 zzzzzzzz). Fill {PROVIDER} and {DAY} only.
-- STOP: any row = the scope hash filter does not filter.
-- Work: daily x1. Gate weights 0 and 1.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 0 + sumIf(rows, `table` = 'work_item_metrics_daily') * 1 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT row_view, count() AS versions
FROM work_item_metrics_daily
WHERE startsWith(org_id, '{ORG_PREFIX}') AND provider = '{PROVIDER}' AND day = '{DAY}' AND substring(lower(hex(cityHash64(toString(work_scope_id)))),1,8) = 'zzzzzzzz' AND cost_gate = 0
GROUP BY row_view

-- ==== S4 ====
-- stmt11
-- Fill {PROVIDER}, {DAY}, {SCOPE8}, {TEAM8} from the S1 row. One row per (scope, team) key of that provider-day in the org view, only keys where cycle_live != daily_newest, plus the item's own key.
-- Totals columns repeat on every row: total_cycle_live (live cycle items of the provider-day) and total_daily (sum of newest org-view completions).
-- WANT: the item's own key row (is_item_key = 1) with cycle_live >= 1 and daily_newest = 0; org_n = 1.
-- STOP: no is_item_key row = wrong params. Another row with daily_newest > cycle_live and a gap of the same size = class E (the item is counted on another key).
-- Work: cycle x1 + daily x2 (key side + org_n). Gate weights 1 and 2.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 2 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT substring(lower(hex(cityHash64(toString(sc)))),1,8) AS scope8, substring(lower(hex(cityHash64(toString(tm)))),1,8) AS team8, cycle_live, daily_newest, t_cycle AS total_cycle_live, t_daily AS total_daily,
  (substring(lower(hex(cityHash64(toString(sc)))),1,8) = '{SCOPE8}' AND substring(lower(hex(cityHash64(toString(tm)))),1,8) = '{TEAM8}') AS is_item_key, org_n
FROM (
  SELECT sc, tm, cycle_live, daily_newest, sum(cycle_live) OVER () AS t_cycle, sum(daily_newest) OVER () AS t_daily,
    (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, '{ORG_PREFIX}') AND cost_gate = 0) AS org_n
  FROM (
    SELECT sc, tm, count() AS cycle_live FROM (
      SELECT work_item_id, argMax(day, computed_at) AS d, argMax(work_scope_id, computed_at) AS sc, argMax(ifNull(team_id, ''), computed_at) AS tm,
        argMax(status, computed_at) AS st, argMax(completed_at, computed_at) AS ca
      FROM work_item_cycle_times
      WHERE startsWith(org_id, '{ORG_PREFIX}') AND provider = '{PROVIDER}' AND cost_gate = 0
      GROUP BY work_item_id
      HAVING st IN ('done','canceled') AND ca IS NOT NULL AND toDate(ca, 'UTC') = d AND d = '{DAY}'
    ) GROUP BY sc, tm
  ) AS c
  FULL JOIN (
    SELECT work_scope_id AS sc, team_id AS tm, argMax(items_completed, computed_at) AS daily_newest
    FROM work_item_metrics_daily
    WHERE startsWith(org_id, '{ORG_PREFIX}') AND provider = '{PROVIDER}' AND day = '{DAY}' AND row_view = 'org' AND cost_gate = 0
    GROUP BY work_scope_id, team_id
  ) AS g USING (sc, tm)
)
WHERE cycle_live != daily_newest OR is_item_key = 1
ORDER BY is_item_key DESC, abs(toInt64(cycle_live) - toInt64(daily_newest)) DESC
LIMIT 50

-- ==== C8 ====
-- stmt12
-- WANT (day mutant of S4): 0 rows (DAY 1970-01-02 holds no cycle item and no daily row). Fill {PROVIDER} only.
-- STOP: any row = the day filter does not filter.
-- Work: cycle x1 + daily x1. Gate weights 1 and 1.
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 1 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT work_scope_id, team_id, count() AS n
FROM work_item_metrics_daily
WHERE startsWith(org_id, '{ORG_PREFIX}') AND provider = '{PROVIDER}' AND day = '1970-01-02' AND row_view = 'org' AND cost_gate = 0
GROUP BY work_scope_id, team_id
