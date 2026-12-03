

-- ==== S0 ====
-- stmt0
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 3 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT `table` AS tbl, max(r) AS max_rows_per_replica, max(b) AS max_bytes_per_replica, max(p) AS max_parts_per_replica, count() AS replicas
FROM (SELECT hostName() AS h, `table`, sum(rows) AS r, sum(bytes_on_disk) AS b, count() AS p
      FROM clusterAllReplicas('default', system.parts)
      WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') AND cost_gate = 0 GROUP BY h, `table`)
GROUP BY `table` ORDER BY tbl

-- ==== D1 ====
-- stmt1
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 3 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT tp.provider AS provider, tp.day AS day,
  lv.live_items AS live_items, lv.live_items_f2 AS live_items_f2,
  lv.counted AS counted, lv.a_no_org_row AS a_no_org_row, lv.b_daily_older AS b_daily_older,
  lv.c_never_counted AS c_never_counted, lv.d_zeroed_after_count AS d_zeroed_after_count,
  lv.live_items - lv.counted AS not_counted,
  og.org_keys AS org_keys, og.org_completed_total AS org_completed_total,
  if(og.org_completed_total >= lv.live_items, 'ge', 'lt') AS k1,
  if(lv.live_items = lv.counted AND og.org_completed_total >= lv.live_items, 1, 0) AS day_ok,
  og.org_newest_at AS org_newest_at, lv.cycle_newest_at AS cycle_newest_at,
  (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, 'aaaaaaaa') AND cost_gate = 0) AS org_n
FROM (SELECT tupleElement(p, 1) AS provider, tupleElement(p, 2) AS day FROM (SELECT arrayJoin([tuple('jira', toDate('2026-01-03')), tuple('jira', toDate('2026-01-05')), tuple('jira', toDate('2026-01-07')), tuple('jira', toDate('2026-01-09')), tuple('github', toDate('2026-01-20')), tuple('github', toDate('2026-01-27'))]) AS p)) AS tp
LEFT JOIN (
  SELECT provider, d AS day,
    countIf(live_t = 1) AS live_items, countIf(live_f2 = 1) AS live_items_f2,
    countIf(live_t = 1 AND shape = 'counted') AS counted, countIf(live_t = 1 AND shape = 'A_no_org_row') AS a_no_org_row,
    countIf(live_t = 1 AND shape = 'B_daily_older_than_cycle') AS b_daily_older, countIf(live_t = 1 AND shape = 'C_never_counted') AS c_never_counted,
    countIf(live_t = 1 AND shape = 'D_zeroed_after_count') AS d_zeroed_after_count, maxIf(cyc_at, live_t = 1) AS cycle_newest_at
  FROM (
    SELECT c.provider AS provider, c.d AS d, c.live_t AS live_t, c.live_f2 AS live_f2, c.cyc_at AS cyc_at,
      multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
    FROM (
      SELECT provider, d, sc, tm, cyc_at,
        if(st IN ('done','canceled') AND isNotNull(ca) AND toDate(assumeNotNull(ca), 'UTC') = d, 1, 0) AS live_t,
        if(st IN ('done','canceled') AND isNotNull(ca_f2) AND toDate(assumeNotNull(ca_f2), 'UTC') = d, 1, 0) AS live_f2
      FROM (
        SELECT provider, work_item_id,
          argMax(tuple(day, work_scope_id, ifNull(team_id, ''), status, completed_at), computed_at) AS nw,
          tupleElement(nw, 1) AS d, tupleElement(nw, 2) AS sc, tupleElement(nw, 3) AS tm, tupleElement(nw, 4) AS st, tupleElement(nw, 5) AS ca,
          argMax(completed_at, computed_at) AS ca_f2, max(computed_at) AS cyc_at
        FROM work_item_cycle_times
        WHERE startsWith(org_id, 'aaaaaaaa') AND cost_gate = 0
        GROUP BY provider, work_item_id
      )
      WHERE d IN (toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')) AND (live_t = 1 OR live_f2 = 1)
    ) AS c
    LEFT JOIN (
      SELECT provider, day, work_scope_id, team_id, count() AS n,
        argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
      FROM work_item_metrics_daily
      WHERE startsWith(org_id, 'aaaaaaaa') AND row_view = 'org' AND day IN (toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')) AND cost_gate = 0
      GROUP BY provider, day, work_scope_id, team_id
    ) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
  )
  GROUP BY provider, day
) AS lv ON lv.provider = tp.provider AND lv.day = tp.day
LEFT JOIN (
  SELECT provider, day, count() AS org_keys, sum(ic) AS org_completed_total, max(dly_at) AS org_newest_at
  FROM (
    SELECT provider, day, work_scope_id, team_id, argMax(items_completed, computed_at) AS ic, max(computed_at) AS dly_at
    FROM work_item_metrics_daily
    WHERE startsWith(org_id, 'aaaaaaaa') AND row_view = 'org' AND day IN (toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')) AND cost_gate = 0
    GROUP BY provider, day, work_scope_id, team_id
  )
  GROUP BY provider, day
) AS og ON og.provider = tp.provider AND og.day = tp.day
ORDER BY tp.provider, tp.day

-- ==== MO ====
-- stmt2
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 3 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT tp.provider AS provider, tp.day AS day,
  lv.live_items AS live_items, lv.live_items_f2 AS live_items_f2,
  lv.counted AS counted, lv.a_no_org_row AS a_no_org_row, lv.b_daily_older AS b_daily_older,
  lv.c_never_counted AS c_never_counted, lv.d_zeroed_after_count AS d_zeroed_after_count,
  lv.live_items - lv.counted AS not_counted,
  og.org_keys AS org_keys, og.org_completed_total AS org_completed_total,
  if(og.org_completed_total >= lv.live_items, 'ge', 'lt') AS k1,
  if(lv.live_items = lv.counted AND og.org_completed_total >= lv.live_items, 1, 0) AS day_ok,
  og.org_newest_at AS org_newest_at, lv.cycle_newest_at AS cycle_newest_at,
  (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0) AS org_n
FROM (SELECT tupleElement(p, 1) AS provider, tupleElement(p, 2) AS day FROM (SELECT arrayJoin([tuple('jira', toDate('2026-01-03')), tuple('jira', toDate('2026-01-05')), tuple('jira', toDate('2026-01-07')), tuple('jira', toDate('2026-01-09')), tuple('github', toDate('2026-01-20')), tuple('github', toDate('2026-01-27'))]) AS p)) AS tp
LEFT JOIN (
  SELECT provider, d AS day,
    countIf(live_t = 1) AS live_items, countIf(live_f2 = 1) AS live_items_f2,
    countIf(live_t = 1 AND shape = 'counted') AS counted, countIf(live_t = 1 AND shape = 'A_no_org_row') AS a_no_org_row,
    countIf(live_t = 1 AND shape = 'B_daily_older_than_cycle') AS b_daily_older, countIf(live_t = 1 AND shape = 'C_never_counted') AS c_never_counted,
    countIf(live_t = 1 AND shape = 'D_zeroed_after_count') AS d_zeroed_after_count, maxIf(cyc_at, live_t = 1) AS cycle_newest_at
  FROM (
    SELECT c.provider AS provider, c.d AS d, c.live_t AS live_t, c.live_f2 AS live_f2, c.cyc_at AS cyc_at,
      multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
    FROM (
      SELECT provider, d, sc, tm, cyc_at,
        if(st IN ('done','canceled') AND isNotNull(ca) AND toDate(assumeNotNull(ca), 'UTC') = d, 1, 0) AS live_t,
        if(st IN ('done','canceled') AND isNotNull(ca_f2) AND toDate(assumeNotNull(ca_f2), 'UTC') = d, 1, 0) AS live_f2
      FROM (
        SELECT provider, work_item_id,
          argMax(tuple(day, work_scope_id, ifNull(team_id, ''), status, completed_at), computed_at) AS nw,
          tupleElement(nw, 1) AS d, tupleElement(nw, 2) AS sc, tupleElement(nw, 3) AS tm, tupleElement(nw, 4) AS st, tupleElement(nw, 5) AS ca,
          argMax(completed_at, computed_at) AS ca_f2, max(computed_at) AS cyc_at
        FROM work_item_cycle_times
        WHERE startsWith(org_id, 'zzzzzzzz') AND cost_gate = 0
        GROUP BY provider, work_item_id
      )
      WHERE d IN (toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')) AND (live_t = 1 OR live_f2 = 1)
    ) AS c
    LEFT JOIN (
      SELECT provider, day, work_scope_id, team_id, count() AS n,
        argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
      FROM work_item_metrics_daily
      WHERE startsWith(org_id, 'zzzzzzzz') AND row_view = 'org' AND day IN (toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')) AND cost_gate = 0
      GROUP BY provider, day, work_scope_id, team_id
    ) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
  )
  GROUP BY provider, day
) AS lv ON lv.provider = tp.provider AND lv.day = tp.day
LEFT JOIN (
  SELECT provider, day, count() AS org_keys, sum(ic) AS org_completed_total, max(dly_at) AS org_newest_at
  FROM (
    SELECT provider, day, work_scope_id, team_id, argMax(items_completed, computed_at) AS ic, max(computed_at) AS dly_at
    FROM work_item_metrics_daily
    WHERE startsWith(org_id, 'zzzzzzzz') AND row_view = 'org' AND day IN (toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')) AND cost_gate = 0
    GROUP BY provider, day, work_scope_id, team_id
  )
  GROUP BY provider, day
) AS og ON og.provider = tp.provider AND og.day = tp.day
ORDER BY tp.provider, tp.day

-- ==== MR ====
-- stmt3
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 3 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT tp.provider AS provider, tp.day AS day,
  lv.live_items AS live_items, lv.live_items_f2 AS live_items_f2,
  lv.counted AS counted, lv.a_no_org_row AS a_no_org_row, lv.b_daily_older AS b_daily_older,
  lv.c_never_counted AS c_never_counted, lv.d_zeroed_after_count AS d_zeroed_after_count,
  lv.live_items - lv.counted AS not_counted,
  og.org_keys AS org_keys, og.org_completed_total AS org_completed_total,
  if(og.org_completed_total >= lv.live_items, 'ge', 'lt') AS k1,
  if(lv.live_items = lv.counted AND og.org_completed_total >= lv.live_items, 1, 0) AS day_ok,
  og.org_newest_at AS org_newest_at, lv.cycle_newest_at AS cycle_newest_at,
  (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, 'aaaaaaaa') AND cost_gate = 0) AS org_n
FROM (SELECT tupleElement(p, 1) AS provider, tupleElement(p, 2) AS day FROM (SELECT arrayJoin([tuple('jira', toDate('2026-01-03')), tuple('jira', toDate('2026-01-05')), tuple('jira', toDate('2026-01-07')), tuple('jira', toDate('2026-01-09')), tuple('github', toDate('2026-01-20')), tuple('github', toDate('2026-01-27'))]) AS p)) AS tp
LEFT JOIN (
  SELECT provider, d AS day,
    countIf(live_t = 1) AS live_items, countIf(live_f2 = 1) AS live_items_f2,
    countIf(live_t = 1 AND shape = 'counted') AS counted, countIf(live_t = 1 AND shape = 'A_no_org_row') AS a_no_org_row,
    countIf(live_t = 1 AND shape = 'B_daily_older_than_cycle') AS b_daily_older, countIf(live_t = 1 AND shape = 'C_never_counted') AS c_never_counted,
    countIf(live_t = 1 AND shape = 'D_zeroed_after_count') AS d_zeroed_after_count, maxIf(cyc_at, live_t = 1) AS cycle_newest_at
  FROM (
    SELECT c.provider AS provider, c.d AS d, c.live_t AS live_t, c.live_f2 AS live_f2, c.cyc_at AS cyc_at,
      multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
    FROM (
      SELECT provider, d, sc, tm, cyc_at,
        if(st IN ('zz_none') AND isNotNull(ca) AND toDate(assumeNotNull(ca), 'UTC') = d, 1, 0) AS live_t,
        if(st IN ('zz_none') AND isNotNull(ca_f2) AND toDate(assumeNotNull(ca_f2), 'UTC') = d, 1, 0) AS live_f2
      FROM (
        SELECT provider, work_item_id,
          argMax(tuple(day, work_scope_id, ifNull(team_id, ''), status, completed_at), computed_at) AS nw,
          tupleElement(nw, 1) AS d, tupleElement(nw, 2) AS sc, tupleElement(nw, 3) AS tm, tupleElement(nw, 4) AS st, tupleElement(nw, 5) AS ca,
          argMax(completed_at, computed_at) AS ca_f2, max(computed_at) AS cyc_at
        FROM work_item_cycle_times
        WHERE startsWith(org_id, 'aaaaaaaa') AND cost_gate = 0
        GROUP BY provider, work_item_id
      )
      WHERE d IN (toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')) AND (live_t = 1 OR live_f2 = 1)
    ) AS c
    LEFT JOIN (
      SELECT provider, day, work_scope_id, team_id, count() AS n,
        argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
      FROM work_item_metrics_daily
      WHERE startsWith(org_id, 'aaaaaaaa') AND row_view = 'org' AND day IN (toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')) AND cost_gate = 0
      GROUP BY provider, day, work_scope_id, team_id
    ) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
  )
  GROUP BY provider, day
) AS lv ON lv.provider = tp.provider AND lv.day = tp.day
LEFT JOIN (
  SELECT provider, day, count() AS org_keys, sum(ic) AS org_completed_total, max(dly_at) AS org_newest_at
  FROM (
    SELECT provider, day, work_scope_id, team_id, argMax(items_completed, computed_at) AS ic, max(computed_at) AS dly_at
    FROM work_item_metrics_daily
    WHERE startsWith(org_id, 'aaaaaaaa') AND row_view = 'org' AND day IN (toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')) AND cost_gate = 0
    GROUP BY provider, day, work_scope_id, team_id
  )
  GROUP BY provider, day
) AS og ON og.provider = tp.provider AND og.day = tp.day
ORDER BY tp.provider, tp.day

-- ==== MV ====
-- stmt4
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 3 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT tp.provider AS provider, tp.day AS day,
  lv.live_items AS live_items, lv.live_items_f2 AS live_items_f2,
  lv.counted AS counted, lv.a_no_org_row AS a_no_org_row, lv.b_daily_older AS b_daily_older,
  lv.c_never_counted AS c_never_counted, lv.d_zeroed_after_count AS d_zeroed_after_count,
  lv.live_items - lv.counted AS not_counted,
  og.org_keys AS org_keys, og.org_completed_total AS org_completed_total,
  if(og.org_completed_total >= lv.live_items, 'ge', 'lt') AS k1,
  if(lv.live_items = lv.counted AND og.org_completed_total >= lv.live_items, 1, 0) AS day_ok,
  og.org_newest_at AS org_newest_at, lv.cycle_newest_at AS cycle_newest_at,
  (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, 'aaaaaaaa') AND cost_gate = 0) AS org_n
FROM (SELECT tupleElement(p, 1) AS provider, tupleElement(p, 2) AS day FROM (SELECT arrayJoin([tuple('jira', toDate('2026-01-03')), tuple('jira', toDate('2026-01-05')), tuple('jira', toDate('2026-01-07')), tuple('jira', toDate('2026-01-09')), tuple('github', toDate('2026-01-20')), tuple('github', toDate('2026-01-27'))]) AS p)) AS tp
LEFT JOIN (
  SELECT provider, d AS day,
    countIf(live_t = 1) AS live_items, countIf(live_f2 = 1) AS live_items_f2,
    countIf(live_t = 1 AND shape = 'counted') AS counted, countIf(live_t = 1 AND shape = 'A_no_org_row') AS a_no_org_row,
    countIf(live_t = 1 AND shape = 'B_daily_older_than_cycle') AS b_daily_older, countIf(live_t = 1 AND shape = 'C_never_counted') AS c_never_counted,
    countIf(live_t = 1 AND shape = 'D_zeroed_after_count') AS d_zeroed_after_count, maxIf(cyc_at, live_t = 1) AS cycle_newest_at
  FROM (
    SELECT c.provider AS provider, c.d AS d, c.live_t AS live_t, c.live_f2 AS live_f2, c.cyc_at AS cyc_at,
      multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
    FROM (
      SELECT provider, d, sc, tm, cyc_at,
        if(st IN ('done','canceled') AND isNotNull(ca) AND toDate(assumeNotNull(ca), 'UTC') = d, 1, 0) AS live_t,
        if(st IN ('done','canceled') AND isNotNull(ca_f2) AND toDate(assumeNotNull(ca_f2), 'UTC') = d, 1, 0) AS live_f2
      FROM (
        SELECT provider, work_item_id,
          argMax(tuple(day, work_scope_id, ifNull(team_id, ''), status, completed_at), computed_at) AS nw,
          tupleElement(nw, 1) AS d, tupleElement(nw, 2) AS sc, tupleElement(nw, 3) AS tm, tupleElement(nw, 4) AS st, tupleElement(nw, 5) AS ca,
          argMax(completed_at, computed_at) AS ca_f2, max(computed_at) AS cyc_at
        FROM work_item_cycle_times
        WHERE startsWith(org_id, 'aaaaaaaa') AND cost_gate = 0
        GROUP BY provider, work_item_id
      )
      WHERE d IN (toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')) AND (live_t = 1 OR live_f2 = 1)
    ) AS c
    LEFT JOIN (
      SELECT provider, day, work_scope_id, team_id, count() AS n,
        argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
      FROM work_item_metrics_daily
      WHERE startsWith(org_id, 'aaaaaaaa') AND row_view = 'zz_none' AND day IN (toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')) AND cost_gate = 0
      GROUP BY provider, day, work_scope_id, team_id
    ) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
  )
  GROUP BY provider, day
) AS lv ON lv.provider = tp.provider AND lv.day = tp.day
LEFT JOIN (
  SELECT provider, day, count() AS org_keys, sum(ic) AS org_completed_total, max(dly_at) AS org_newest_at
  FROM (
    SELECT provider, day, work_scope_id, team_id, argMax(items_completed, computed_at) AS ic, max(computed_at) AS dly_at
    FROM work_item_metrics_daily
    WHERE startsWith(org_id, 'aaaaaaaa') AND row_view = 'zz_none' AND day IN (toDate('2026-01-03'), toDate('2026-01-05'), toDate('2026-01-07'), toDate('2026-01-09'), toDate('2026-01-20'), toDate('2026-01-27')) AND cost_gate = 0
    GROUP BY provider, day, work_scope_id, team_id
  )
  GROUP BY provider, day
) AS og ON og.provider = tp.provider AND og.day = tp.day
ORDER BY tp.provider, tp.day

-- ==== MD ====
-- stmt5
WITH (SELECT throwIf((SELECT max(w) FROM (SELECT hostName() AS h, sumIf(rows, `table` = 'work_item_cycle_times') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 3 AS w FROM clusterAllReplicas('default', system.parts) WHERE active AND database = currentDatabase() AND `table` IN ('work_item_cycle_times','work_item_metrics_daily') GROUP BY h)) > 19000000, 'STOP-COST-GATE')) AS cost_gate
SELECT tp.provider AS provider, tp.day AS day,
  lv.live_items AS live_items, lv.live_items_f2 AS live_items_f2,
  lv.counted AS counted, lv.a_no_org_row AS a_no_org_row, lv.b_daily_older AS b_daily_older,
  lv.c_never_counted AS c_never_counted, lv.d_zeroed_after_count AS d_zeroed_after_count,
  lv.live_items - lv.counted AS not_counted,
  og.org_keys AS org_keys, og.org_completed_total AS org_completed_total,
  if(og.org_completed_total >= lv.live_items, 'ge', 'lt') AS k1,
  if(lv.live_items = lv.counted AND og.org_completed_total >= lv.live_items, 1, 0) AS day_ok,
  og.org_newest_at AS org_newest_at, lv.cycle_newest_at AS cycle_newest_at,
  (SELECT uniqExact(org_id) FROM work_item_metrics_daily WHERE startsWith(org_id, 'aaaaaaaa') AND cost_gate = 0) AS org_n
FROM (SELECT tupleElement(p, 1) AS provider, tupleElement(p, 2) AS day FROM (SELECT arrayJoin([tuple('jira', toDate('2026-01-03')), tuple('jira', toDate('2026-01-05')), tuple('jira', toDate('2026-01-07')), tuple('jira', toDate('2026-01-09')), tuple('github', toDate('2026-01-20')), tuple('github', toDate('2026-01-27'))]) AS p)) AS tp
LEFT JOIN (
  SELECT provider, d AS day,
    countIf(live_t = 1) AS live_items, countIf(live_f2 = 1) AS live_items_f2,
    countIf(live_t = 1 AND shape = 'counted') AS counted, countIf(live_t = 1 AND shape = 'A_no_org_row') AS a_no_org_row,
    countIf(live_t = 1 AND shape = 'B_daily_older_than_cycle') AS b_daily_older, countIf(live_t = 1 AND shape = 'C_never_counted') AS c_never_counted,
    countIf(live_t = 1 AND shape = 'D_zeroed_after_count') AS d_zeroed_after_count, maxIf(cyc_at, live_t = 1) AS cycle_newest_at
  FROM (
    SELECT c.provider AS provider, c.d AS d, c.live_t AS live_t, c.live_f2 AS live_f2, c.cyc_at AS cyc_at,
      multiIf(g.n = 0, 'A_no_org_row', g.ic > 0, 'counted', c.cyc_at > g.dly_at, 'B_daily_older_than_cycle', g.max_ic > 0, 'D_zeroed_after_count', 'C_never_counted') AS shape
    FROM (
      SELECT provider, d, sc, tm, cyc_at,
        if(st IN ('done','canceled') AND isNotNull(ca) AND toDate(assumeNotNull(ca), 'UTC') = d, 1, 0) AS live_t,
        if(st IN ('done','canceled') AND isNotNull(ca_f2) AND toDate(assumeNotNull(ca_f2), 'UTC') = d, 1, 0) AS live_f2
      FROM (
        SELECT provider, work_item_id,
          argMax(tuple(day, work_scope_id, ifNull(team_id, ''), status, completed_at), computed_at) AS nw,
          tupleElement(nw, 1) AS d, tupleElement(nw, 2) AS sc, tupleElement(nw, 3) AS tm, tupleElement(nw, 4) AS st, tupleElement(nw, 5) AS ca,
          argMax(completed_at, computed_at) AS ca_f2, max(computed_at) AS cyc_at
        FROM work_item_cycle_times
        WHERE startsWith(org_id, 'aaaaaaaa') AND cost_gate = 0
        GROUP BY provider, work_item_id
      )
      WHERE d IN (toDate('1999-11-29'), toDate('1999-12-02'), toDate('1999-12-04'), toDate('1999-12-06'), toDate('1999-01-11'), toDate('1999-04-30')) AND (live_t = 1 OR live_f2 = 1)
    ) AS c
    LEFT JOIN (
      SELECT provider, day, work_scope_id, team_id, count() AS n,
        argMax(items_completed, computed_at) AS ic, max(items_completed) AS max_ic, max(computed_at) AS dly_at
      FROM work_item_metrics_daily
      WHERE startsWith(org_id, 'aaaaaaaa') AND row_view = 'org' AND day IN (toDate('1999-11-29'), toDate('1999-12-02'), toDate('1999-12-04'), toDate('1999-12-06'), toDate('1999-01-11'), toDate('1999-04-30')) AND cost_gate = 0
      GROUP BY provider, day, work_scope_id, team_id
    ) AS g ON g.provider = c.provider AND g.day = c.d AND g.work_scope_id = c.sc AND g.team_id = c.tm
  )
  GROUP BY provider, day
) AS lv ON lv.provider = tp.provider AND lv.day = tp.day
LEFT JOIN (
  SELECT provider, day, count() AS org_keys, sum(ic) AS org_completed_total, max(dly_at) AS org_newest_at
  FROM (
    SELECT provider, day, work_scope_id, team_id, argMax(items_completed, computed_at) AS ic, max(computed_at) AS dly_at
    FROM work_item_metrics_daily
    WHERE startsWith(org_id, 'aaaaaaaa') AND row_view = 'org' AND day IN (toDate('1999-11-29'), toDate('1999-12-02'), toDate('1999-12-04'), toDate('1999-12-06'), toDate('1999-01-11'), toDate('1999-04-30')) AND cost_gate = 0
    GROUP BY provider, day, work_scope_id, team_id
  )
  GROUP BY provider, day
) AS og ON og.provider = tp.provider AND og.day = tp.day
ORDER BY tp.provider, tp.day
